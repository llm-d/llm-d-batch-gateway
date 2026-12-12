// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Files operations for HTTP handlers, the batch worker and the reaper.

pub mod default;
mod upload;

use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;

use crate::{
    files::{
        catalog::CatalogError,
        contracts::{FilePurpose, InvalidField},
        model::{FileId, FileInfo, FileListQuery, FilePage, FileStream, FileUploadMetadata},
        store::FileStoreError,
    },
    ids::RandomError,
    owner::StateOwner,
};

/// Failures of the Files service.
#[derive(Debug, thiserror::Error)]
pub enum FileServiceError {
    /// No visible file exists in the tenant scope.
    #[error("file not found")]
    NotFound,
    /// The `after` list cursor names no file in the tenant scope.
    #[error("file list cursor not found")]
    CursorNotFound,
    /// A request field is invalid.
    #[error(transparent)]
    InvalidField(InvalidField),
    /// The upload session already failed, finished or was aborted.
    #[error("file upload session is closed")]
    SessionClosed,
    /// The upload crossed the per-file size limit.
    #[error("file exceeds the upload size limit")]
    UploadTooLarge,
    /// No capacity could be reserved in the tenant's remaining quota, or the
    /// upload crossed a reservation smaller than the per-file limit.
    #[error("file storage limit exceeded")]
    QuotaExceeded,
    /// The upload or its cleanup exceeded its deadline.
    #[error("file upload timed out")]
    UploadTimedOut,
    /// Randomness for the file identifier or byte-store key was unavailable.
    #[error("could not generate file identifier")]
    IdGeneration(#[source] RandomError),
    /// The caller's content stream failed.
    #[error("file content stream failed")]
    Content(#[source] std::io::Error),
    /// A metadata operation failed.
    #[error("file catalog error")]
    Catalog(#[source] CatalogError),
    /// A byte-store operation failed.
    #[error("file store error")]
    Store(#[source] FileStoreError),
}

impl From<CatalogError> for FileServiceError {
    fn from(error: CatalogError) -> Self {
        match error {
            CatalogError::InvalidCursor => Self::CursorNotFound,
            other => Self::Catalog(other),
        }
    }
}

impl From<FileStoreError> for FileServiceError {
    fn from(error: FileStoreError) -> Self {
        Self::Store(error)
    }
}

/// A content stream and the metadata needed to form a download response.
pub struct FileDownload {
    /// Metadata of the file being downloaded.
    pub info: FileInfo,
    /// Bytes delivered incrementally; late byte-store failures arrive as items.
    pub content: FileStream<FileServiceError>,
}

/// Metadata of a system-created file, such as a batch's output or error
/// file, written from a stream without a multipart form.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NewFileContent {
    /// File name reported on the wire.
    pub filename: String,
    /// Recorded purpose.
    pub purpose: FilePurpose,
    /// Expiration from creation; `None` never expires.
    pub expires_after: Option<Duration>,
    /// Exact size of the content, when known in advance. Content of any
    /// other length fails with [`FileServiceError::Content`].
    pub size: Option<u64>,
}

/// An upload whose file bytes can arrive before its other multipart fields.
/// The session owns the pending file and its durable reservation until
/// completion or abandonment.
#[async_trait]
pub trait FileUploadSession: Send {
    /// Write one chunk. A chunk that would take the total past the reservation
    /// `R` is never forwarded: the error is [`FileServiceError::QuotaExceeded`]
    /// when `R` is below the requested capacity, otherwise
    /// [`FileServiceError::UploadTooLarge`].
    ///
    /// # Errors
    ///
    /// Returns the bound-specific error above, [`FileServiceError::Store`] for
    /// a byte-store failure, [`FileServiceError::UploadTimedOut`] past the
    /// deadline, or [`FileServiceError::SessionClosed`] after an earlier
    /// failure. Any failure closes the session and schedules byte cleanup.
    async fn write_chunk(&mut self, chunk: Bytes) -> Result<(), FileServiceError>;

    /// Publish the bytes and commit the file with its actual size. `batch`
    /// uploads without an explicit expiration expire after thirty days.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceError`] for a failed byte or catalog operation.
    /// The pending file is marked failed for the reaper unless the outcome is
    /// uncertain after a timeout, in which case the abandonment sweep reclaims
    /// it.
    async fn finish(
        self: Box<Self>,
        metadata: FileUploadMetadata,
    ) -> Result<FileInfo, FileServiceError>;

    /// Abandon an upload after a malformed form or body-read error: stop the
    /// writer and mark the pending file failed for the reaper.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceError`] if cleanup could not be recorded; the
    /// abandonment sweep then reclaims the entry.
    async fn abort(self: Box<Self>) -> Result<(), FileServiceError>;
}

/// Coordinates the metadata catalog and byte store.
///
/// Scoping is per tenant: any subject in a tenant can retrieve, list, download
/// and delete that tenant's files, and all subjects share one quota.
///
/// An upload inserts a pending catalog entry that reserves
/// `R = min(ask, remaining_quota)`, where `ask = min(size_hint,
/// max_file_bytes)`, writes at most `R` bytes, then replaces `R` with the
/// actual size once the byte store has published the object. Pending and
/// failed entries are never visible. A delete only makes the catalog marker
/// durable; the reaper removes the bytes and releases the quota.
#[async_trait]
pub trait FileService: Send + Sync {
    /// Start an upload before all multipart fields are known. `size_hint` is
    /// an upper bound on the file, such as the request `Content-Length`; a
    /// hint above the per-file maximum is clamped, never rejected.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceError::QuotaExceeded`] if no capacity can be
    /// reserved, [`FileServiceError::InvalidField`] for an empty filename or
    /// one containing NUL, or another [`FileServiceError`] for a catalog or
    /// store failure.
    async fn begin_upload<'a>(
        &'a self,
        owner: &StateOwner,
        filename: String,
        size_hint: Option<u64>,
    ) -> Result<Box<dyn FileUploadSession + 'a>, FileServiceError>;

    /// Create a system file, such as a batch's output or error file, from a
    /// stream of bytes. The batch worker stores its results through this
    /// method, so results are never dropped for quota or size: nothing is
    /// reserved up front, no per-file size limit applies, and the tenant is
    /// charged the actual size at completion even past its limit, which later
    /// client uploads then see. The write has its own deadline, the system
    /// write timeout, which the abandonment sweep honors for this file.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceError::Content`] when `content` yields an error or
    /// its length differs from [`NewFileContent::size`],
    /// [`FileServiceError::UploadTimedOut`] past the deadline,
    /// [`FileServiceError::InvalidField`] for an invalid filename, or another
    /// [`FileServiceError`] for a catalog or store failure. A failed file is
    /// left for cleanup.
    async fn create_file(
        &self,
        owner: &StateOwner,
        file: NewFileContent,
        content: BoxStream<'_, Result<Bytes, std::io::Error>>,
    ) -> Result<FileInfo, FileServiceError>;

    /// Retrieve a visible file's metadata.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceError::NotFound`] for missing, hidden, reaped or
    /// other tenants' files, or [`FileServiceError::Catalog`]. An expired
    /// file is visible until the reaper marks it for deletion.
    async fn retrieve(&self, owner: &StateOwner, id: &FileId)
    -> Result<FileInfo, FileServiceError>;

    /// List visible files with keyset pagination.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceError::CursorNotFound`] for an unknown cursor, or
    /// [`FileServiceError::Catalog`].
    async fn list(
        &self,
        owner: &StateOwner,
        query: &FileListQuery,
    ) -> Result<FilePage, FileServiceError>;

    /// Open a visible file's bytes as a stream, with its metadata.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceError::NotFound`] for a file that is not visible,
    /// [`FileServiceError::Store`] with [`FileStoreError::NotFound`] for a
    /// visible file whose bytes are missing (a broken invariant, logged at
    /// error level), or another [`FileServiceError`] if metadata or byte
    /// storage is unavailable.
    async fn content(
        &self,
        owner: &StateOwner,
        id: &FileId,
    ) -> Result<FileDownload, FileServiceError>;

    /// Copy a visible file's bytes to `key` in the byte store, outside the
    /// catalog, so they outlive the file; the caller owns the copy and
    /// deletes it.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceError::NotFound`] for a file that is not visible,
    /// [`FileServiceError::Store`] for a missing object or a failed copy, or
    /// [`FileServiceError::Catalog`].
    async fn copy_content(
        &self,
        owner: &StateOwner,
        id: &FileId,
        key: &str,
    ) -> Result<FileInfo, FileServiceError>;

    /// Hide a visible file and mark it for asynchronous deletion. Its bytes
    /// stay charged to the tenant until the reaper removes them. When the
    /// catalog commit is ambiguous and retried, a deletion that succeeded can
    /// report [`FileServiceError::NotFound`].
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceError::NotFound`] for files that are not visible,
    /// including one already deleted, or [`FileServiceError::Catalog`].
    async fn delete(&self, owner: &StateOwner, id: &FileId) -> Result<(), FileServiceError>;
}

/// Outcome of one reaper pass.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReapReport {
    /// Abandoned local staging files removed independently of catalog rows.
    pub staging_removed: u64,
    /// Expired ready files newly marked for deletion.
    pub expired: u32,
    /// Abandoned pending uploads newly marked failed.
    pub abandoned: u32,
    /// Cleanup rows leased in this pass.
    pub claimed: u32,
    /// Rows whose bytes were deleted and whose quota was released.
    pub purged: u32,
    /// Claims fenced by a newer claim before they could purge.
    pub superseded: u32,
    /// Claims whose byte or catalog cleanup failed; retried when the lease ends.
    pub deferred: u32,
}

/// Physical cleanup of expired, deleted and failed files, across tenants.
#[async_trait]
pub trait FileReaper: Send + Sync {
    /// Run one pass: mark expired files for deletion, fail abandoned uploads,
    /// then lease cleanup rows, delete their bytes, purge them and sweep staging bytes.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceError::Catalog`] when marking or claiming fails.
    /// Returns [`FileServiceError::Store`] when staging cleanup fails.
    /// Per-claim failures are counted in [`ReapReport::deferred`].
    async fn reap_once(&self) -> Result<ReapReport, FileServiceError>;
}
