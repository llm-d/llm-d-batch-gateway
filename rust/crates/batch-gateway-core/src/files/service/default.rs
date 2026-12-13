// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Default implementation of the Files service and reaper.

use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _, stream::BoxStream};
use tokio::time::Instant;

use crate::{
    files::{
        catalog::{CleanupClaim, FileCatalog},
        model::{FileId, FileInfo, FileListQuery, FilePage},
        service::{
            FileDownload, FileReaper, FileService, FileServiceError, FileUploadSession,
            NewFileContent, ReapReport,
            upload::{Upload, UploadKind},
        },
        store::{FileStore, FileStoreError},
    },
    ids::{OpensslRandom, RandomSource},
    owner::StateOwner,
};

/// Smallest [`FileServiceConfig::abandon_margin`]. Catalog timestamps are
/// whole seconds, so a smaller margin lets a late publish land after the
/// reaper purged its row.
pub const MIN_ABANDON_MARGIN: Duration = Duration::from_secs(5);

/// Default [`FileServiceConfig::system_write_timeout`].
pub const DEFAULT_SYSTEM_WRITE_TIMEOUT: Duration = Duration::from_secs(60 * 60);

/// Limits and reaper settings of [`DefaultFileService`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FileServiceConfig {
    /// Maximum size of one client-uploaded file in bytes. System-created
    /// files have no size limit.
    pub max_file_bytes: u64,
    /// Time allowed for a client upload's reservation, streaming,
    /// publication and normal catalog completion.
    pub upload_timeout: Duration,
    /// Extra time for catalog completion recovery or failed upload cleanup.
    /// Zero skips the recovery retry and leaves cleanup to the reaper.
    pub reconciliation_timeout: Duration,
    /// Age after which the reaper treats a pending client upload as
    /// abandoned. Must be at least
    /// `upload_timeout + reconciliation_timeout + abandon_margin`.
    pub abandon_after: Duration,
    /// Slack between the end of the longest possible write and its abandon
    /// deadline; at least [`MIN_ABANDON_MARGIN`].
    pub abandon_margin: Duration,
    /// Time allowed for a system-created file's write, publication and
    /// catalog completion. Such a file is abandoned
    /// `system_write_timeout + reconciliation_timeout + abandon_margin` after
    /// creation.
    pub system_write_timeout: Duration,
    /// Lease a reaper holds on a cleanup row; also the retry delay after a
    /// failed byte deletion.
    pub cleanup_lease: Duration,
    /// Most rows each reaper step handles per pass.
    pub reap_batch_size: u32,
    /// Whether a client upload reserves capacity against its tenant's
    /// quota before any byte is written. When false a client upload is
    /// charged to its tenant on completion like a system-created file, with
    /// no quota lock and no limit.
    pub enforce_tenant_quota: bool,
}

impl Default for FileServiceConfig {
    fn default() -> Self {
        Self {
            max_file_bytes: 200 * 1024 * 1024,
            upload_timeout: Duration::from_secs(10 * 60),
            reconciliation_timeout: Duration::from_secs(30),
            abandon_after: Duration::from_secs(15 * 60),
            abandon_margin: MIN_ABANDON_MARGIN,
            system_write_timeout: DEFAULT_SYSTEM_WRITE_TIMEOUT,
            cleanup_lease: Duration::from_secs(5 * 60),
            reap_batch_size: 100,
            enforce_tenant_quota: true,
        }
    }
}

/// Invalid configuration for [`DefaultFileService`].
#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub enum FileServiceConfigError {
    /// Client uploads must be allowed at least one byte.
    #[error("max_file_bytes must be greater than zero")]
    ZeroMaxFileBytes,
    /// The upload deadline must allow time for the upload to run.
    #[error("upload_timeout must be greater than zero")]
    ZeroUploadTimeout,
    /// The system write deadline must allow time for the write to run.
    #[error("system_write_timeout must be greater than zero")]
    ZeroSystemWriteTimeout,
    /// The combined timeouts cannot form a monotonic clock deadline.
    #[error("a write timeout plus reconciliation_timeout and abandon_margin is out of range")]
    UploadDeadlineOutOfRange,
    /// The margin cannot absorb whole-second catalog timestamps.
    #[error("abandon_margin must be at least 5 seconds")]
    AbandonMarginTooSmall,
    /// The reaper could fail an upload that is still active.
    #[error(
        "abandon_after must be at least upload_timeout plus reconciliation_timeout plus abandon_margin"
    )]
    AbandonBeforeUploadDeadline,
    /// The reaper lease must be positive to fence concurrent reapers.
    #[error("cleanup_lease must be greater than zero")]
    ZeroCleanupLease,
    /// The reaper must handle at least one row per pass.
    #[error("reap_batch_size must be greater than zero")]
    ZeroReapBatchSize,
}

/// Deadlines of one kind of write.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WriteLimits {
    /// Deadline of the normal write path, from its start.
    pub(crate) write_timeout: Duration,
    /// Extra time for recovery and cleanup.
    pub(crate) reconciliation_timeout: Duration,
    /// Age at which the catalog treats the pending file as abandoned.
    pub(crate) abandon_after: Duration,
}

/// Upload limits derived from [`FileServiceConfig`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct UploadLimits {
    /// Maximum size of one client-uploaded file in bytes.
    pub(crate) max_file_bytes: u64,
    /// Whether client uploads reserve tenant quota.
    pub(crate) enforce_tenant_quota: bool,
    /// Deadlines of client uploads.
    pub(crate) client: WriteLimits,
    /// Deadlines of system-created files.
    pub(crate) system: WriteLimits,
}

impl FileServiceConfig {
    /// Check the configuration.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceConfigError`] for a zero size limit, timeout,
    /// lease or batch size, a margin under [`MIN_ABANDON_MARGIN`], timeouts
    /// that cannot form a deadline, or an abandonment threshold below the
    /// longest client upload plus the margin.
    pub fn validate(&self) -> Result<(), FileServiceConfigError> {
        self.limits().map(|_limits| ())
    }

    /// Longest any pending file of this service can stay in progress before
    /// it is abandoned: the larger of the client and system abandon
    /// thresholds. Staging data older than this belongs to no live write.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceConfigError`] for an invalid configuration.
    pub fn stale_write_after(&self) -> Result<Duration, FileServiceConfigError> {
        let limits = self.limits()?;
        Ok(limits.client.abandon_after.max(limits.system.abandon_after))
    }

    /// Validate and derive the upload limits.
    fn limits(&self) -> Result<UploadLimits, FileServiceConfigError> {
        if self.max_file_bytes == 0 {
            return Err(FileServiceConfigError::ZeroMaxFileBytes);
        }
        if self.upload_timeout.is_zero() {
            return Err(FileServiceConfigError::ZeroUploadTimeout);
        }
        if self.system_write_timeout.is_zero() {
            return Err(FileServiceConfigError::ZeroSystemWriteTimeout);
        }
        if self.cleanup_lease.is_zero() {
            return Err(FileServiceConfigError::ZeroCleanupLease);
        }
        if self.reap_batch_size == 0 {
            return Err(FileServiceConfigError::ZeroReapBatchSize);
        }
        if self.abandon_margin < MIN_ABANDON_MARGIN {
            return Err(FileServiceConfigError::AbandonMarginTooSmall);
        }
        let client_minimum = self.abandon_threshold(self.upload_timeout)?;
        if self.abandon_after < client_minimum {
            return Err(FileServiceConfigError::AbandonBeforeUploadDeadline);
        }
        let in_range = |duration: Duration| {
            Instant::now()
                .checked_add(duration)
                .map(|_deadline| duration)
                .ok_or(FileServiceConfigError::UploadDeadlineOutOfRange)
        };
        Ok(UploadLimits {
            max_file_bytes: self.max_file_bytes,
            enforce_tenant_quota: self.enforce_tenant_quota,
            client: WriteLimits {
                write_timeout: self.upload_timeout,
                reconciliation_timeout: self.reconciliation_timeout,
                abandon_after: in_range(self.abandon_after)?,
            },
            system: WriteLimits {
                write_timeout: self.system_write_timeout,
                reconciliation_timeout: self.reconciliation_timeout,
                abandon_after: self.abandon_threshold(self.system_write_timeout)?,
            },
        })
    }

    /// `write_timeout + reconciliation_timeout + abandon_margin`, checked
    /// against the monotonic clock range.
    fn abandon_threshold(
        &self,
        write_timeout: Duration,
    ) -> Result<Duration, FileServiceConfigError> {
        write_timeout
            .checked_add(self.reconciliation_timeout)
            .and_then(|duration| duration.checked_add(self.abandon_margin))
            .filter(|&duration| Instant::now().checked_add(duration).is_some())
            .ok_or(FileServiceConfigError::UploadDeadlineOutOfRange)
    }
}

/// Default implementation of [`FileService`] and [`FileReaper`] over a
/// [`FileCatalog`] `C` and a [`FileStore`] `S`, drawing identifiers from `R`.
#[derive(Clone, Debug)]
pub struct DefaultFileService<C, S, R = OpensslRandom> {
    #[cfg(feature = "failpoints")]
    pub(crate) failpoints: crate::failpoints::Failpoints,
    /// Metadata catalog.
    catalog: C,
    /// Byte store.
    store: S,
    /// Source of identifiers and storage keys.
    random: R,
    /// Validated configuration.
    config: FileServiceConfig,
    /// Upload limits derived from the configuration.
    limits: UploadLimits,
}

impl<C: FileCatalog, S: FileStore, R: RandomSource> DefaultFileService<C, S, R> {
    /// Create a service over a catalog, a byte store and a random source.
    /// The catalog must have been opened against the same byte store.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceConfigError`] for an invalid configuration; see
    /// [`FileServiceConfig::validate`].
    pub fn new(
        catalog: C,
        store: S,
        random: R,
        config: FileServiceConfig,
    ) -> Result<Self, FileServiceConfigError> {
        let limits = config.limits()?;
        Ok(Self {
            #[cfg(feature = "failpoints")]
            failpoints: crate::failpoints::Failpoints::default(),
            catalog,
            store,
            random,
            config,
            limits,
        })
    }

    /// Attach instance-scoped fault gates for recovery tests.
    #[cfg(feature = "failpoints")]
    #[must_use]
    pub fn with_failpoints(mut self, failpoints: crate::failpoints::Failpoints) -> Self {
        self.failpoints = failpoints;
        self
    }

    /// Longest a client upload can stay active, including reconciliation.
    #[must_use]
    pub fn max_upload_duration(&self) -> Duration {
        self.limits
            .client
            .write_timeout
            .saturating_add(self.limits.client.reconciliation_timeout)
    }

    /// The metadata catalog.
    pub(crate) fn catalog(&self) -> &dyn FileCatalog {
        &self.catalog
    }

    /// The byte store.
    pub(crate) fn store(&self) -> &dyn FileStore {
        &self.store
    }

    /// The identifier source.
    pub(crate) fn random(&self) -> &dyn RandomSource {
        &self.random
    }

    /// Upload limits.
    pub(crate) const fn limits(&self) -> UploadLimits {
        self.limits
    }

    /// Delete a claim's bytes and purge its row.
    async fn clean(&self, claim: &CleanupClaim, report: &mut ReapReport) {
        if let Err(error) = self.store.delete(&claim.storage_key).await {
            tracing::warn!(file_id = %claim.id, error = %error, "failed to delete file bytes");
            report.deferred = report.deferred.saturating_add(1);
            return;
        }
        match self.catalog.complete_cleanup(claim).await {
            Ok(true) => report.purged = report.purged.saturating_add(1),
            Ok(false) => report.superseded = report.superseded.saturating_add(1),
            Err(error) => {
                tracing::warn!(file_id = %claim.id, error = %error, "failed to purge file row");
                report.deferred = report.deferred.saturating_add(1);
            }
        }
    }
}

#[async_trait]
impl<C: FileCatalog, S: FileStore, R: RandomSource> FileService for DefaultFileService<C, S, R> {
    async fn begin_upload<'a>(
        &'a self,
        owner: &StateOwner,
        filename: String,
        size_hint: Option<u64>,
    ) -> Result<Box<dyn FileUploadSession + 'a>, FileServiceError> {
        let session =
            Upload::begin(self, owner, filename, UploadKind::Client { size_hint }).await?;
        Ok(Box::new(session))
    }

    async fn create_file(
        &self,
        owner: &StateOwner,
        file: NewFileContent,
        mut content: BoxStream<'_, Result<Bytes, std::io::Error>>,
    ) -> Result<FileInfo, FileServiceError> {
        let mut upload = Upload::begin(
            self,
            owner,
            file.filename,
            UploadKind::System { size: file.size },
        )
        .await?;
        while let Some(chunk) = content.next().await {
            match chunk {
                Ok(bytes) => upload.write(bytes).await?,
                Err(error) => {
                    if let Err(cleanup) = upload.abandon().await {
                        tracing::warn!(error = %cleanup, "failed to schedule file cleanup");
                    }
                    return Err(FileServiceError::Content(error));
                }
            }
        }
        upload.complete(file.purpose, file.expires_after).await
    }

    async fn retrieve(
        &self,
        owner: &StateOwner,
        id: &FileId,
    ) -> Result<FileInfo, FileServiceError> {
        let stored = self
            .catalog
            .get_ready(owner, id)
            .await?
            .ok_or(FileServiceError::NotFound)?;
        Ok(stored.info)
    }

    async fn list(
        &self,
        owner: &StateOwner,
        query: &FileListQuery,
    ) -> Result<FilePage, FileServiceError> {
        Ok(self.catalog.list_ready(owner, query).await?)
    }

    async fn content(
        &self,
        owner: &StateOwner,
        id: &FileId,
    ) -> Result<FileDownload, FileServiceError> {
        let stored = self
            .catalog
            .get_ready(owner, id)
            .await?
            .ok_or(FileServiceError::NotFound)?;
        let content = match self.store.read(&stored.storage_key).await {
            Ok(content) => content,
            Err(FileStoreError::NotFound) => {
                tracing::error!(file_id = %id, "ready file has no bytes in the byte store");
                return Err(FileServiceError::Store(FileStoreError::NotFound));
            }
            Err(error) => return Err(FileServiceError::Store(error)),
        };
        Ok(FileDownload {
            info: stored.info,
            content: Box::pin(content.map_err(FileServiceError::Store)),
        })
    }

    async fn copy_content(
        &self,
        owner: &StateOwner,
        id: &FileId,
        key: &str,
    ) -> Result<FileInfo, FileServiceError> {
        let stored = self
            .catalog
            .get_ready(owner, id)
            .await?
            .ok_or(FileServiceError::NotFound)?;
        if let Err(error) = self.store.copy(&stored.storage_key, key).await {
            if matches!(error, FileStoreError::NotFound) {
                tracing::error!(file_id = %id, "ready file has no bytes in the byte store");
            }
            return Err(FileServiceError::Store(error));
        }
        Ok(stored.info)
    }

    async fn delete(&self, owner: &StateOwner, id: &FileId) -> Result<(), FileServiceError> {
        if self.catalog.mark_for_deletion(owner, id).await? {
            Ok(())
        } else {
            Err(FileServiceError::NotFound)
        }
    }
}

#[async_trait]
impl<C: FileCatalog, S: FileStore, R: RandomSource> FileReaper for DefaultFileService<C, S, R> {
    async fn reap_once(&self) -> Result<ReapReport, FileServiceError> {
        let batch = self.config.reap_batch_size;
        let expired = self.catalog.mark_expired_for_deletion(batch).await?;
        let abandoned = self.catalog.fail_abandoned_uploads(batch).await?;
        let claims = self
            .catalog
            .claim_cleanup(self.config.cleanup_lease, batch)
            .await?;
        let mut report = ReapReport {
            expired,
            abandoned,
            claimed: u32::try_from(claims.len()).unwrap_or(u32::MAX),
            ..ReapReport::default()
        };
        for claim in &claims {
            self.clean(claim, &mut report).await;
        }
        report.staging_removed = self.store.reap_staging().await?;
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::files::service::default::{
        DEFAULT_SYSTEM_WRITE_TIMEOUT, FileServiceConfig, FileServiceConfigError, MIN_ABANDON_MARGIN,
    };

    fn config() -> FileServiceConfig {
        FileServiceConfig {
            max_file_bytes: 100,
            upload_timeout: Duration::from_secs(60),
            reconciliation_timeout: Duration::from_secs(10),
            abandon_after: Duration::from_secs(120),
            abandon_margin: Duration::from_secs(5),
            system_write_timeout: Duration::from_secs(600),
            cleanup_lease: Duration::from_secs(60),
            reap_batch_size: 10,
            enforce_tenant_quota: true,
        }
    }

    #[test]
    fn config_validation() {
        config().validate().unwrap();
        FileServiceConfig::default().validate().unwrap();
        assert_eq!(
            FileServiceConfig::default().system_write_timeout,
            DEFAULT_SYSTEM_WRITE_TIMEOUT
        );
        let cases = [
            (
                FileServiceConfig {
                    max_file_bytes: 0,
                    ..config()
                },
                FileServiceConfigError::ZeroMaxFileBytes,
            ),
            (
                FileServiceConfig {
                    upload_timeout: Duration::ZERO,
                    ..config()
                },
                FileServiceConfigError::ZeroUploadTimeout,
            ),
            (
                FileServiceConfig {
                    system_write_timeout: Duration::ZERO,
                    ..config()
                },
                FileServiceConfigError::ZeroSystemWriteTimeout,
            ),
            (
                FileServiceConfig {
                    cleanup_lease: Duration::ZERO,
                    ..config()
                },
                FileServiceConfigError::ZeroCleanupLease,
            ),
            (
                FileServiceConfig {
                    reap_batch_size: 0,
                    ..config()
                },
                FileServiceConfigError::ZeroReapBatchSize,
            ),
            (
                FileServiceConfig {
                    upload_timeout: Duration::MAX,
                    ..config()
                },
                FileServiceConfigError::UploadDeadlineOutOfRange,
            ),
            (
                FileServiceConfig {
                    system_write_timeout: Duration::MAX,
                    ..config()
                },
                FileServiceConfigError::UploadDeadlineOutOfRange,
            ),
        ];
        for (config, expected) in cases {
            assert_eq!(config.validate(), Err(expected));
        }
    }

    #[test]
    fn abandon_threshold_needs_the_margin() {
        let exact = FileServiceConfig {
            abandon_after: Duration::from_secs(75),
            ..config()
        };
        exact.validate().unwrap();
        assert_eq!(
            FileServiceConfig {
                abandon_after: Duration::from_millis(74_999),
                ..config()
            }
            .validate(),
            Err(FileServiceConfigError::AbandonBeforeUploadDeadline)
        );
        assert_eq!(
            FileServiceConfig {
                abandon_after: Duration::from_secs(70),
                ..config()
            }
            .validate(),
            Err(FileServiceConfigError::AbandonBeforeUploadDeadline),
            "the old threshold without a margin is rejected"
        );
        assert_eq!(
            FileServiceConfig {
                abandon_margin: MIN_ABANDON_MARGIN - Duration::from_millis(1),
                ..config()
            }
            .validate(),
            Err(FileServiceConfigError::AbandonMarginTooSmall)
        );
        let wider = FileServiceConfig {
            abandon_margin: Duration::from_secs(30),
            abandon_after: Duration::from_secs(99),
            ..config()
        };
        assert_eq!(
            wider.validate(),
            Err(FileServiceConfigError::AbandonBeforeUploadDeadline)
        );
        FileServiceConfig {
            abandon_after: Duration::from_secs(100),
            ..wider
        }
        .validate()
        .unwrap();
    }

    #[test]
    fn stale_write_threshold_covers_both_kinds_of_write() {
        assert_eq!(
            config().stale_write_after(),
            Ok(Duration::from_secs(600 + 10 + 5))
        );
        assert_eq!(
            FileServiceConfig {
                abandon_after: Duration::from_secs(7_200),
                ..config()
            }
            .stale_write_after(),
            Ok(Duration::from_secs(7_200))
        );
        assert_eq!(
            FileServiceConfig {
                max_file_bytes: 0,
                ..config()
            }
            .stale_write_after(),
            Err(FileServiceConfigError::ZeroMaxFileBytes)
        );
    }
}
