// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Streaming uploads and their durable quota reservations.

use std::{
    future::{Future, poll_fn},
    pin::pin,
    task::Poll,
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::time::{Instant, timeout_at};

use crate::{
    files::{
        catalog::{CatalogError, FileCatalog, FileCharge, FileCompletion, NewFile},
        contracts::{FilePurpose, InvalidField},
        model::{FileId, FileInfo, FileUploadMetadata},
        service::{FileServiceError, FileUploadSession, default::DefaultFileService},
        store::{FileStore, FileStoreWriter},
    },
    ids::RandomSource,
    owner::StateOwner,
};

/// Who creates a file, which decides its quota charge, size limit and
/// deadlines.
#[derive(Clone, Copy, Debug)]
pub(crate) enum UploadKind {
    /// A client upload with an optional upper bound on its size.
    Client {
        /// Upper bound from the request, such as its `Content-Length`.
        size_hint: Option<u64>,
    },
    /// A system-created file with an optional exact size.
    System {
        /// Exact content length, when known.
        size: Option<u64>,
    },
}

/// The byte limit of one upload.
#[derive(Clone, Copy, Debug)]
enum ByteLimit {
    /// A client upload limited by its quota reservation.
    Reserved {
        /// Capacity requested from the catalog.
        ask: u64,
        /// Capacity granted by the catalog.
        reserved: u64,
    },
    /// A client upload charged on completion, limited to the largest file.
    Capped(u64),
    /// A system file of a declared exact size.
    Declared(u64),
    /// A system file of unknown size.
    Unbounded,
}

impl ByteLimit {
    /// The limit passed to the byte-store writer.
    const fn writer_limit(self) -> u64 {
        match self {
            Self::Reserved { reserved, .. } => reserved,
            Self::Capped(size) | Self::Declared(size) => size,
            Self::Unbounded => u64::MAX,
        }
    }

    /// The error for a write crossing the limit.
    fn exceeded(self) -> FileServiceError {
        match self {
            Self::Reserved { ask, reserved } if reserved < ask => FileServiceError::QuotaExceeded,
            Self::Reserved { .. } | Self::Capped(_) | Self::Unbounded => {
                FileServiceError::UploadTooLarge
            }
            Self::Declared(_) => FileServiceError::Content(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "content is longer than its declared size",
            )),
        }
    }
}

/// State retained from reservation until completion or abandonment.
pub(crate) struct Upload<'a> {
    #[cfg(feature = "failpoints")]
    failpoints: &'a crate::failpoints::Failpoints,
    /// Catalog that owns the pending entry.
    catalog: &'a dyn FileCatalog,
    /// Tenant scope of the entry.
    owner: StateOwner,
    /// Identifier of the pending entry.
    id: FileId,
    /// Writer, taken when the upload closes.
    writer: Option<Box<dyn FileStoreWriter>>,
    /// Whether a chunk write started without completing successfully.
    write_incomplete: bool,
    /// Whether discarding the upload still needs to mark the catalog row failed.
    needs_catalog_cleanup: bool,
    /// Byte limit of the upload.
    limit: ByteLimit,
    /// Bytes handed to the writer.
    written: u64,
    /// Deadline for reservation, byte writes, publication and catalog completion.
    deadline: Instant,
    /// Deadline for catalog recovery or cleanup, shortened when cleanup starts.
    reconciliation_deadline: Instant,
    /// Time allowed to stop the writer and record an upload failure.
    reconciliation_timeout: Duration,
}

impl<'a> Upload<'a> {
    /// Insert the pending file, reserving tenant capacity for a client
    /// upload, then open the writer.
    pub(crate) async fn begin<C: FileCatalog, S: FileStore, R: RandomSource>(
        service: &'a DefaultFileService<C, S, R>,
        owner: &StateOwner,
        filename: String,
        kind: UploadKind,
    ) -> Result<Self, FileServiceError> {
        let started = Instant::now();
        let limits = service.limits();
        let (write, charge, unreserved) = match kind {
            UploadKind::Client { size_hint } => {
                let max_bytes = size_hint
                    .unwrap_or(limits.max_file_bytes)
                    .min(limits.max_file_bytes);
                let charge = if limits.enforce_tenant_quota {
                    FileCharge::Reserve { max_bytes }
                } else {
                    FileCharge::OnCompletion
                };
                (limits.client, charge, ByteLimit::Capped(max_bytes))
            }
            UploadKind::System { size } => (
                limits.system,
                FileCharge::OnCompletion,
                size.map_or(ByteLimit::Unbounded, ByteLimit::Declared),
            ),
        };
        let deadline = deadline_after(started, write.write_timeout)?;
        let reconciliation_deadline = deadline_after(deadline, write.reconciliation_timeout)?;
        let pending = new_file(service, owner, filename, charge, write.abandon_after)?;
        let (limit, writer) = reserve_and_open(
            service,
            &pending,
            unreserved,
            deadline,
            reconciliation_deadline,
            write.reconciliation_timeout,
        )
        .await?;
        Ok(Self {
            #[cfg(feature = "failpoints")]
            failpoints: &service.failpoints,
            catalog: service.catalog(),
            owner: pending.owner,
            id: pending.id,
            writer: Some(writer),
            write_incomplete: false,
            needs_catalog_cleanup: true,
            limit,
            written: 0,
            deadline,
            reconciliation_deadline,
            reconciliation_timeout: write.reconciliation_timeout,
        })
    }

    /// Stop any remaining byte writes and make the catalog entry eligible for
    /// cleanup. The writer is taken before the returned future is polled, so
    /// the session closes even if the future is dropped.
    fn discard(&mut self) -> impl Future<Output = Result<(), FileServiceError>> + Send + '_ {
        let writer = self.writer.take();
        self.reconciliation_deadline =
            cleanup_deadline(self.reconciliation_deadline, self.reconciliation_timeout);
        async move {
            if !self.needs_catalog_cleanup {
                return Ok(());
            }
            before_deadline(self.reconciliation_deadline, async {
                let aborted = match writer {
                    Some(writer) => writer.abort().await.map_err(FileServiceError::from),
                    None => Ok(()),
                };
                let marked = self
                    .catalog
                    .fail_upload(&self.owner, &self.id)
                    .await
                    .map_err(FileServiceError::from);
                self.needs_catalog_cleanup = marked.is_err();
                aborted.and(marked)
            })
            .await
        }
    }

    /// Check a chunk against the reservation, then give it to the writer.
    async fn append(&mut self, chunk: Bytes) -> Result<(), FileServiceError> {
        let limit = self.limit;
        let written = u64::try_from(chunk.len())
            .ok()
            .and_then(|size| self.written.checked_add(size))
            .filter(|&total| total <= limit.writer_limit())
            .ok_or_else(|| limit.exceeded())?;
        let writer = self
            .writer
            .as_deref_mut()
            .ok_or(FileServiceError::SessionClosed)?;
        before_deadline(self.deadline, writer.write_chunk(chunk)).await?;
        self.written = written;
        Ok(())
    }

    /// Publish the object before making its catalog row visible.
    async fn commit(
        &mut self,
        purpose: FilePurpose,
        expires_after: Option<Duration>,
    ) -> Result<FileInfo, FileServiceError> {
        let bytes = before_deadline(self.deadline, async {
            let writer = self.writer.take().ok_or(FileServiceError::SessionClosed)?;
            writer.finish().await.map_err(FileServiceError::from)
        })
        .await?;
        // Failpoint files/after-publish: bytes exist, but the catalog
        // still marks this upload pending. Crash before complete_upload;
        // the file must stay invisible and abandoned-upload GC must reclaim
        // its bytes and quota. Returning an error instead exercises discard.
        #[cfg(feature = "failpoints")]
        self.failpoints
            .hit("files/after-publish")
            .await
            .map_err(|error| {
                CatalogError::Backend(crate::files::catalog::CatalogBackendError::new(
                    crate::files::catalog::BackendFailure::Retryable,
                    error.to_string(),
                ))
            })?;
        let completion = FileCompletion {
            bytes,
            purpose,
            expires_after,
        };
        let complete = |deadline| {
            before_deadline(
                deadline,
                self.catalog
                    .complete_upload(&self.owner, &self.id, &completion),
            )
        };
        let result = match complete(self.deadline).await {
            Err(FileServiceError::Catalog(CatalogError::Backend(_))) => {
                complete(self.deadline).await
            }
            result => result,
        };
        if matches!(result, Err(FileServiceError::UploadTimedOut)) {
            return complete(self.reconciliation_deadline).await.or(result);
        }
        result
    }

    /// Publish and commit with a stored purpose, cleaning up on failure.
    pub(crate) async fn complete(
        mut self,
        purpose: FilePurpose,
        expires_after: Option<Duration>,
    ) -> Result<FileInfo, FileServiceError> {
        if self.writer.is_none() {
            return Err(FileServiceError::SessionClosed);
        }
        if self.write_incomplete {
            log_cleanup_result(&self.discard().await);
            return Err(FileServiceError::SessionClosed);
        }
        if let ByteLimit::Declared(size) = self.limit
            && self.written != size
        {
            log_cleanup_result(&self.discard().await);
            return Err(FileServiceError::Content(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "content is shorter than its declared size",
            )));
        }
        let result = self.commit(purpose, expires_after).await;
        if self.writer.is_some()
            || result
                .as_ref()
                .is_err_and(|error| !matches!(error, FileServiceError::UploadTimedOut))
        {
            log_cleanup_result(&self.discard().await);
        }
        result
    }

    /// Write one chunk, closing the session on any failure.
    pub(crate) async fn write(&mut self, chunk: Bytes) -> Result<(), FileServiceError> {
        if self.write_incomplete {
            if self.writer.is_some() {
                log_cleanup_result(&self.discard().await);
            }
            return Err(FileServiceError::SessionClosed);
        }
        self.write_incomplete = true;
        let result = self.append(chunk).await;
        if result.is_ok() {
            self.write_incomplete = false;
        } else {
            log_cleanup_result(&self.discard().await);
        }
        result
    }

    /// Stop the writer and mark the pending file failed.
    pub(crate) async fn abandon(mut self) -> Result<(), FileServiceError> {
        self.discard().await
    }
}

#[async_trait]
impl FileUploadSession for Upload<'_> {
    async fn write_chunk(&mut self, chunk: Bytes) -> Result<(), FileServiceError> {
        self.write(chunk).await
    }

    async fn finish(
        self: Box<Self>,
        metadata: FileUploadMetadata,
    ) -> Result<FileInfo, FileServiceError> {
        self.complete(metadata.purpose.into(), metadata.expires_after)
            .await
    }

    async fn abort(self: Box<Self>) -> Result<(), FileServiceError> {
        self.abandon().await
    }
}

/// Insert the pending entry and open the writer limited by the reservation,
/// or by `unreserved` when the charge reserves nothing, marking the entry
/// failed if either step fails after a possible commit.
async fn reserve_and_open<C: FileCatalog, S: FileStore, R: RandomSource>(
    service: &DefaultFileService<C, S, R>,
    pending: &NewFile,
    unreserved: ByteLimit,
    deadline: Instant,
    reconciliation_deadline: Instant,
    reconciliation_timeout: Duration,
) -> Result<(ByteLimit, Box<dyn FileStoreWriter>), FileServiceError> {
    let opened = match before_deadline(deadline, service.catalog().create_pending(pending)).await {
        Ok(reserved) => {
            let limit = match pending.charge {
                FileCharge::Reserve { max_bytes } => ByteLimit::Reserved {
                    ask: max_bytes,
                    reserved,
                },
                FileCharge::OnCompletion => unreserved,
            };
            before_deadline(
                deadline,
                service
                    .store()
                    .begin_write(&pending.storage_key, limit.writer_limit()),
            )
            .await
            .map(|writer| (limit, writer))
        }
        Err(
            error @ (FileServiceError::UploadTimedOut
            | FileServiceError::Catalog(CatalogError::Backend(_))),
        ) => Err(error),
        Err(error) => return Err(error),
    };
    if opened.is_err() {
        let deadline = cleanup_deadline(reconciliation_deadline, reconciliation_timeout);
        let cleanup = service.catalog().fail_upload(&pending.owner, &pending.id);
        log_cleanup_result(&before_deadline(deadline, cleanup).await);
    }
    opened
}

/// Validate the filename and allocate an identifier and storage key.
fn new_file<C: FileCatalog, S: FileStore, R: RandomSource>(
    service: &DefaultFileService<C, S, R>,
    owner: &StateOwner,
    filename: String,
    charge: FileCharge,
    abandon_after: Duration,
) -> Result<NewFile, FileServiceError> {
    validate_filename(&filename)?;
    let id = FileId::generate(service.random()).map_err(FileServiceError::IdGeneration)?;
    Ok(NewFile {
        storage_key: storage_key(owner.tenant_id(), &id, &filename),
        id,
        owner: owner.clone(),
        filename,
        charge,
        abandon_after,
    })
}

/// Byte-store key of file `id` of `tenant`, as the Go gateway lays it out:
/// `t-` and the first 61 hex digits of SHA-256 over the tenant ID, then the
/// file ID with the filename's extension, `.jsonl` when it has none. An
/// extension holding a control character is replaced by `.jsonl`, since no
/// object store accepts it in a key.
fn storage_key(tenant: &str, id: &FileId, filename: &str) -> String {
    let digest = openssl::sha::sha256(tenant.as_bytes());
    let name = filename.rsplit('/').next().unwrap_or(filename);
    let extension = name
        .rfind('.')
        .and_then(|dot| name.get(dot..))
        .filter(|ext| !ext.chars().any(|c| c.is_ascii_control()))
        .unwrap_or(".jsonl");
    let mut key = String::with_capacity(2 + 61 + 1 + id.as_str().len() + extension.len());
    key.push_str("t-");
    if let Some(prefix) = digest.get(..30) {
        crate::ids::push_hex(&mut key, prefix);
    }
    if let Some(&last) = digest.get(30) {
        key.push(char::from(crate::ids::hex_nibble(last >> 4)));
    }
    key.push('/');
    key.push_str(id.as_str());
    key.push_str(extension);
    key
}

/// Reject an empty filename or one containing NUL.
pub(crate) fn validate_filename(filename: &str) -> Result<(), FileServiceError> {
    if filename.is_empty() || filename.contains('\0') {
        return Err(FileServiceError::InvalidField(InvalidField::new(
            "file",
            "must have a nonempty filename without NUL characters",
        )));
    }
    Ok(())
}

/// Compute a deadline without overflowing the monotonic clock.
fn deadline_after(started: Instant, timeout: Duration) -> Result<Instant, FileServiceError> {
    started
        .checked_add(timeout)
        .ok_or(FileServiceError::UploadTimedOut)
}

/// Run `operation` unless `deadline` has passed, including time spent between
/// body callbacks.
async fn before_deadline<T, E: Into<FileServiceError>>(
    deadline: Instant,
    operation: impl Future<Output = Result<T, E>>,
) -> Result<T, FileServiceError> {
    let mut operation = pin!(operation);
    let guarded = poll_fn(|cx| {
        if Instant::now() >= deadline {
            return Poll::Ready(Err(FileServiceError::UploadTimedOut));
        }
        operation
            .as_mut()
            .poll(cx)
            .map(|result| result.map_err(Into::into))
    });
    timeout_at(deadline, guarded)
        .await
        .map_err(|_elapsed| FileServiceError::UploadTimedOut)?
}

/// Cap cleanup at the existing deadline.
fn cleanup_deadline(existing: Instant, timeout: Duration) -> Instant {
    Instant::now()
        .checked_add(timeout)
        .map_or(existing, |deadline| existing.min(deadline))
}

/// Log a cleanup failure; the abandonment sweep recovers the entry.
fn log_cleanup_result(result: &Result<(), FileServiceError>) {
    if let Err(error) = result {
        tracing::warn!(error = %error, "failed to schedule file upload cleanup");
    }
}

#[cfg(test)]
mod tests {
    use crate::files::{
        model::FileId,
        service::{
            FileServiceError,
            upload::{storage_key, validate_filename},
        },
    };

    #[test]
    fn storage_keys_follow_the_go_layout() {
        let id: FileId = "file-0123456789abcdef0123456789abcdef".parse().unwrap();
        let folder = "t-2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e";
        assert_eq!(folder.len(), 63);
        for (filename, extension) in [
            ("input.jsonl", ".jsonl"),
            ("input.txt", ".txt"),
            ("archive.tar.gz", ".gz"),
            ("noext", ".jsonl"),
            ("dir.d/noext", ".jsonl"),
            ("../client-\u{00e9}.\u{00e9}", ".\u{00e9}"),
            (".hidden", ".hidden"),
            ("trailing.", "."),
            ("bad.\u{7}", ".jsonl"),
        ] {
            assert_eq!(
                storage_key("foo", &id, filename),
                format!("{folder}/{id}{extension}"),
                "{filename:?}"
            );
        }
        assert_ne!(
            storage_key("bar", &id, "a.jsonl"),
            storage_key("foo", &id, "a.jsonl")
        );
    }

    #[test]
    fn filenames_must_be_nonempty_without_nul() {
        validate_filename("../client-\u{00e9}.jsonl").unwrap();
        for bad in ["", "a\0b"] {
            assert!(matches!(
                validate_filename(bad),
                Err(FileServiceError::InvalidField(field)) if field.field == "file"
            ));
        }
    }
}
