// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! [`FileStore`] over any [`ObjectStore`], with a local filesystem constructor.

use std::{
    path::{Path as FsPath, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt as _;
use object_store::{
    GetOptions, ObjectStore, ObjectStoreExt as _, buffered::BufWriter, local::LocalFileSystem,
    path::Path,
};
use tokio::io::AsyncWriteExt as _;

use crate::files::{
    model::FileStream,
    store::{FileStore, FileStoreError, FileStoreWriter, StoreIdentity},
};

/// Size of one multipart part, and the threshold below which an upload is
/// sent as a single PUT.
pub const MULTIPART_PART_BYTES: usize = 8 * 1024 * 1024;

/// Minimum size for an input chunk to keep its own zero-copy part segment.
const MIN_ZERO_COPY_CHUNK_BYTES: usize = 8 * 1024;

/// File bytes in an object store.
#[derive(Clone, Debug)]
pub struct ObjectStoreFileStore {
    /// The configured store.
    store: Arc<dyn ObjectStore>,
    /// Where the store keeps its objects.
    identity: StoreIdentity,
    /// Local root and the longest a write can remain active.
    local_staging: Option<(PathBuf, Duration)>,
}

/// The local filesystem byte store could not be opened.
#[derive(Debug, thiserror::Error)]
pub enum LocalStoreError {
    /// The root directory could not be created.
    #[error("create file store root directory")]
    CreateRoot(#[source] std::io::Error),
    /// The root directory could not be resolved to a canonical path.
    #[error("resolve file store root directory")]
    Canonicalize(#[source] std::io::Error),
    /// The root directory could not be opened as an object store.
    #[error("open file store root directory")]
    Open(#[source] object_store::Error),
}

impl ObjectStoreFileStore {
    /// Wrap a configured object store whose objects live at `identity`.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, identity: StoreIdentity) -> Self {
        Self {
            store,
            identity,
            local_staging: None,
        }
    }

    /// The object store behind this byte store, for other objects that
    /// share it under their own prefix.
    #[must_use]
    pub fn object_store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.store)
    }

    /// Store files under `root` on the local filesystem, creating the
    /// directory if needed. Writes are fsynced before they are reported
    /// durable. The identity is the canonical root path.
    ///
    /// Staging files of interrupted writes older than `stale_after` are
    /// removed; pass the longest a write can stay in progress.
    ///
    /// A local root serves a single replica: nothing detects two gateway
    /// replicas pointed at different disks under the same path, which would
    /// each see only their own objects.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] if the directory cannot be created,
    /// resolved or opened.
    pub fn local(root: &FsPath, stale_after: Duration) -> Result<Self, LocalStoreError> {
        std::fs::create_dir_all(root).map_err(LocalStoreError::CreateRoot)?;
        let root = std::fs::canonicalize(root).map_err(LocalStoreError::Canonicalize)?;
        if let Err(error) = remove_stale_staging(&root, stale_after) {
            tracing::warn!(%error, "failed to sweep local staging files at startup");
        }
        let store = LocalFileSystem::new_with_prefix(&root)
            .map_err(LocalStoreError::Open)?
            .with_fsync(true)
            .with_automatic_cleanup(true);
        let identity = StoreIdentity::new(format!("file://{}", root.display()));
        Ok(Self {
            store: Arc::new(store),
            identity,
            local_staging: Some((root, stale_after)),
        })
    }

    /// Parse a key without changing the object name.
    fn location(key: &str) -> Result<Path, FileStoreError> {
        let location = Path::parse(key).map_err(|_invalid| FileStoreError::InvalidKey)?;
        if location.is_root() || location.as_ref() != key {
            return Err(FileStoreError::InvalidKey);
        }
        Ok(location)
    }
}

/// Whether `name` is a local staging file: an object name followed by
/// `#<digits>`. File keys never contain `#`.
fn is_staging_file(name: &str) -> bool {
    name.rsplit_once('#').is_some_and(|(object, suffix)| {
        !object.is_empty() && !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit())
    })
}

/// Remove old local staging files. Missing entries are harmless when
/// another GC pass or a finishing writer removes them during the scan.
fn remove_stale_staging(dir: &FsPath, stale_after: Duration) -> std::io::Result<u64> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    let mut removed = 0_u64;
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        let kind = match entry.file_type() {
            Ok(kind) => kind,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if kind.is_dir() {
            removed += remove_stale_staging(&path, stale_after)?;
            continue;
        }
        if !kind.is_file() || !entry.file_name().to_str().is_some_and(is_staging_file) {
            continue;
        }
        let modified = match entry.metadata().and_then(|metadata| metadata.modified()) {
            Ok(modified) => modified,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if SystemTime::now()
            .duration_since(modified)
            .is_ok_and(|age| age > stale_after)
        {
            match std::fs::remove_file(&path) {
                Ok(()) => removed += 1,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
    }
    Ok(removed)
}

/// Remove an object whose final PUT or multipart completion may have
/// succeeded despite returning an error. Keys are unique, so this cannot
/// affect another file; the reaper retries if it fails.
async fn clean_failed_commit(store: &dyn ObjectStore, location: &Path) {
    if let Err(error) = store.delete(location).await
        && !matches!(error, object_store::Error::NotFound { .. })
    {
        tracing::warn!(error = %error, "failed to remove file object after a write error");
    }
}

/// One upload with its own limit, byte count, and multipart state.
pub(crate) struct ObjectStoreFileWriter {
    /// Store for cleanup after an uncertain commit.
    store: Arc<dyn ObjectStore>,
    /// Object location.
    location: Path,
    /// Buffers small files and streams larger files as multipart uploads.
    writer: BufWriter,
    /// Byte limit of this upload.
    reserved_bytes: u64,
    /// Bytes passed to the writer so far.
    written: u64,
}

impl ObjectStoreFileWriter {
    /// Append `chunk`.
    pub(crate) async fn write_chunk_inner(
        &mut self,
        mut chunk: Bytes,
    ) -> Result<(), FileStoreError> {
        let written = u64::try_from(chunk.len())
            .ok()
            .and_then(|size| self.written.checked_add(size))
            .filter(|total| *total <= self.reserved_bytes)
            .ok_or(FileStoreError::UploadTooLarge)?;
        while chunk.len() >= MIN_ZERO_COPY_CHUNK_BYTES {
            self.writer
                .put(chunk.split_to(chunk.len().min(MULTIPART_PART_BYTES)))
                .await
                .map_err(FileStoreError::ObjectStore)?;
        }
        if !chunk.is_empty() {
            self.writer
                .write_all(&chunk)
                .await
                .map_err(FileStoreError::Io)?;
        }
        self.written = written;
        Ok(())
    }

    /// Commit the staged object.
    pub(crate) async fn finish_inner(mut self) -> Result<u64, FileStoreError> {
        if let Err(error) = self.writer.shutdown().await {
            clean_failed_commit(self.store.as_ref(), &self.location).await;
            return Err(FileStoreError::Io(error));
        }
        Ok(self.written)
    }

    /// Abort the staged object.
    pub(crate) async fn abort_inner(mut self) -> Result<(), FileStoreError> {
        self.writer
            .abort()
            .await
            .map_err(FileStoreError::ObjectStore)
    }
}

#[async_trait]
impl FileStoreWriter for ObjectStoreFileWriter {
    async fn write_chunk(&mut self, chunk: Bytes) -> Result<(), FileStoreError> {
        self.write_chunk_inner(chunk).await
    }

    async fn finish(self: Box<Self>) -> Result<u64, FileStoreError> {
        self.finish_inner().await
    }

    async fn abort(self: Box<Self>) -> Result<(), FileStoreError> {
        self.abort_inner().await
    }
}

impl ObjectStoreFileStore {
    /// Open an [`ObjectStoreFileWriter`] for `key` that accepts at most
    /// `reserved_bytes`.
    pub(crate) fn begin_write_concrete(
        &self,
        key: &str,
        reserved_bytes: u64,
    ) -> Result<ObjectStoreFileWriter, FileStoreError> {
        let location = Self::location(key)?;
        let writer = BufWriter::with_capacity(
            Arc::clone(&self.store),
            location.clone(),
            MULTIPART_PART_BYTES,
        )
        .with_max_concurrency(1);
        Ok(ObjectStoreFileWriter {
            store: Arc::clone(&self.store),
            location,
            writer,
            reserved_bytes,
            written: 0,
        })
    }
}

#[async_trait]
impl FileStore for ObjectStoreFileStore {
    async fn reap_staging(&self) -> Result<u64, FileStoreError> {
        let Some((root, stale_after)) = self.local_staging.clone() else {
            return Ok(0);
        };
        tokio::task::spawn_blocking(move || remove_stale_staging(&root, stale_after))
            .await
            .map_err(|error| FileStoreError::Io(std::io::Error::other(error)))?
            .map_err(FileStoreError::Io)
    }

    fn identity(&self) -> &StoreIdentity {
        &self.identity
    }

    async fn begin_write(
        &self,
        key: &str,
        reserved_bytes: u64,
    ) -> Result<Box<dyn FileStoreWriter>, FileStoreError> {
        Ok(Box::new(self.begin_write_concrete(key, reserved_bytes)?))
    }

    async fn read(&self, key: &str) -> Result<FileStream<FileStoreError>, FileStoreError> {
        let location = Self::location(key)?;
        let result = match self.store.get_opts(&location, GetOptions::default()).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Err(FileStoreError::NotFound),
            Err(error) => return Err(FileStoreError::ObjectStore(error)),
        };
        Ok(Box::pin(
            result
                .into_stream()
                .map(|chunk| chunk.map_err(FileStoreError::ObjectStore)),
        ))
    }

    async fn copy(&self, from: &str, to: &str) -> Result<(), FileStoreError> {
        let (from, to) = (Self::location(from)?, Self::location(to)?);
        match self.store.copy(&from, &to).await {
            Ok(()) => Ok(()),
            Err(object_store::Error::NotFound { .. }) => Err(FileStoreError::NotFound),
            Err(error) => Err(FileStoreError::ObjectStore(error)),
        }
    }

    async fn delete(&self, key: &str) -> Result<(), FileStoreError> {
        let location = Self::location(key)?;
        match self.store.delete(&location).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(FileStoreError::ObjectStore(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::files::store::object_store_adapter::is_staging_file;

    #[test]
    fn staging_files_are_recognized() {
        for staging in ["0123abcd#1", "x#42", "a#b#7"] {
            assert!(is_staging_file(staging), "{staging}");
        }
        for object in ["0123abcd", "#1", "x#", "x#1a", "x#-1", ""] {
            assert!(!is_staging_file(object), "{object}");
        }
    }
}
