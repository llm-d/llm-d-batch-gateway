// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Streaming byte I/O for local or remote file storage.

pub mod cloud;
pub mod crypto;
pub mod object_store_adapter;
pub mod observed;

use std::fmt;

use async_trait::async_trait;
use bytes::Bytes;

use crate::files::model::FileStream;

/// Failures while writing or reading file bytes.
#[derive(Debug, thiserror::Error)]
pub enum FileStoreError {
    /// The upload exceeded the writer's byte limit.
    #[error("file exceeds the writer byte limit")]
    UploadTooLarge,
    /// No object exists under the key.
    #[error("file object not found")]
    NotFound,
    /// The key is not a canonical, non-root object path.
    #[error("invalid file storage key")]
    InvalidKey,
    /// The object store failed.
    #[error("object store failed")]
    ObjectStore(#[source] object_store::Error),
    /// Writing to the object store's buffered writer failed.
    #[error("object store write failed")]
    Io(#[source] std::io::Error),
}

impl FileStoreError {
    /// Whether a retry could get past this failure: anything but a missing
    /// or existing object, a precondition, an invalid key or path, or a size
    /// limit.
    #[must_use]
    pub const fn is_transient(&self) -> bool {
        match self {
            Self::UploadTooLarge | Self::NotFound | Self::InvalidKey => false,
            Self::ObjectStore(error) => !matches!(
                error,
                object_store::Error::NotFound { .. }
                    | object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. }
                    | object_store::Error::NotModified { .. }
                    | object_store::Error::InvalidPath { .. }
            ),
            Self::Io(_) => true,
        }
    }
}

/// Stable name of the place a [`FileStore`] keeps its objects: scheme and
/// bucket for a cloud store (`s3://bucket`, `gs://bucket`), or the canonical
/// root directory for the local filesystem (`file:///srv/files`). A catalog
/// records it on first use so it never serves rows from a different store.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct StoreIdentity(String);

impl StoreIdentity {
    /// An identity from a URI naming a bucket or root directory.
    #[must_use]
    pub fn new(uri: impl Into<String>) -> Self {
        Self(uri.into())
    }

    /// The identity of an S3 bucket.
    #[must_use]
    pub fn s3(bucket: &str) -> Self {
        Self(format!("s3://{bucket}"))
    }

    /// The identity of a Google Cloud Storage bucket.
    #[must_use]
    pub fn gcs(bucket: &str) -> Self {
        Self(format!("gs://{bucket}"))
    }

    /// The identity of the objects under key prefix `prefix` of this store.
    #[must_use]
    pub fn with_prefix(self, prefix: &str) -> Self {
        Self(format!("{}/{prefix}", self.0))
    }

    /// The URI.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for StoreIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An incremental byte-store upload, independent of file metadata and HTTP.
/// Only [`Self::finish`] publishes a complete object under the storage key.
/// Dropping an unfinished writer never publishes an object.
#[async_trait]
pub trait FileStoreWriter: Send {
    /// Move one chunk to the store without buffering the entire file, applying
    /// backpressure.
    ///
    /// # Errors
    ///
    /// Returns [`FileStoreError::UploadTooLarge`] when the cumulative size
    /// exceeds the limit passed to [`FileStore::begin_write`], or another
    /// [`FileStoreError`] for a storage failure. The caller aborts after an
    /// unsuccessful write.
    async fn write_chunk(&mut self, chunk: Bytes) -> Result<(), FileStoreError>;

    /// Commit the complete object and return the number of bytes written. A
    /// successful return means the object is durable.
    ///
    /// # Errors
    ///
    /// Returns [`FileStoreError`] if the object could not be committed; any
    /// object an uncertain commit published is removed where possible.
    async fn finish(self: Box<Self>) -> Result<u64, FileStoreError>;

    /// Discard an unfinished upload and remove partial bytes where possible.
    ///
    /// # Errors
    ///
    /// Returns [`FileStoreError`] if cleanup needs a later retry.
    async fn abort(self: Box<Self>) -> Result<(), FileStoreError>;
}

/// Byte storage independent of file metadata and HTTP transport. Keys come
/// from trusted catalog entries, never client filenames.
#[async_trait]
pub trait FileStore: Send + Sync {
    /// Where this store keeps its objects.
    fn identity(&self) -> &StoreIdentity;

    /// Start a byte write to `key` limited to `reserved_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`FileStoreError`] if the writer cannot be opened.
    async fn begin_write(
        &self,
        key: &str,
        reserved_bytes: u64,
    ) -> Result<Box<dyn FileStoreWriter>, FileStoreError>;

    /// Open `key` as a stream. Failures after opening are items in the stream.
    ///
    /// # Errors
    ///
    /// Returns [`FileStoreError::NotFound`] for a missing object, or another
    /// [`FileStoreError`] if the object cannot be opened.
    async fn read(&self, key: &str) -> Result<FileStream<FileStoreError>, FileStoreError>;

    /// Copy the object under `from` to `to`, replacing any object there.
    ///
    /// # Errors
    ///
    /// Returns [`FileStoreError::NotFound`] when `from` is missing, or
    /// another [`FileStoreError`] if the copy fails.
    async fn copy(&self, from: &str, to: &str) -> Result<(), FileStoreError>;

    /// Physically remove `key`. Deleting an absent object succeeds, so reapers
    /// can retry safely.
    ///
    /// # Errors
    ///
    /// Returns [`FileStoreError`] on a storage failure that needs a retry.
    async fn delete(&self, key: &str) -> Result<(), FileStoreError>;

    /// Remove abandoned staging bytes, returning the number of files removed.
    /// Stores without local staging leave cleanup to their backend lifecycle.
    ///
    /// # Errors
    ///
    /// Returns [`FileStoreError`] when cleanup needs a later retry.
    async fn reap_staging(&self) -> Result<u64, FileStoreError> {
        Ok(0)
    }
}
