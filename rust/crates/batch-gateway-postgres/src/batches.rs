//! Postgres implementations of the [`BatchCatalog`] and of the worker's
//! batch ownership and request ledger.
//!
//! Each transition is one conditional statement in its own transaction;
//! `create` is one statement outside a transaction. `create`,
//! `request_cancel` and the reads are retried on retryable failures.

pub mod notify;
pub mod quota;
mod request;
pub mod schema;
pub mod worker;

use crate::{pool::Database, retry::with_retry, schema::TableName};
use async_trait::async_trait;
use batch_gateway_core::{
    batches::{
        catalog::{BatchCatalog, BatchCatalogError, NewBatch},
        model::{BatchId, BatchInfo, BatchListQuery, BatchPage, BatchStatus},
    },
    files::catalog::CatalogBackendError,
    owner::StateOwner,
};

/// Postgres-backed batch catalog. One table holds every batch row across all
/// tenants.
#[derive(Clone, Debug)]
pub struct PostgresBatchCatalog {
    /// Connection pool and error redaction.
    db: Database,
    /// Batches table.
    batches: TableName,
    /// Whether creates and cancellation requests send `NOTIFY`.
    notifications: bool,
    quota: Option<quota::BatchQuota>,
}

impl PostgresBatchCatalog {
    /// The catalog of the migrated table `batches` over `db`. Creates and
    /// cancellation requests send `NOTIFY` (see [`notify`]).
    #[must_use]
    pub const fn new(db: Database, batches: TableName) -> Self {
        Self {
            db,
            batches,
            notifications: true,
            quota: None,
        }
    }

    /// This catalog, sending `NOTIFY` on creates and cancellation requests
    /// only when `notifications` is true.
    #[must_use]
    pub const fn with_notifications(mut self, notifications: bool) -> Self {
        self.notifications = notifications;
        self
    }

    /// Enforce this per-tenant budget on creation. Reservations and batches
    /// commit together; terminal worker writes settle them through migration 5.
    #[must_use]
    pub fn with_quota(mut self, quota: quota::BatchQuota) -> Self {
        self.quota = Some(quota);
        self
    }

    /// The batches table.
    #[must_use]
    pub fn table(&self) -> &TableName {
        &self.batches
    }

    /// The statement [`BatchCatalog::list`] runs, for plan inspection.
    /// Parameters: `$1` tenant, then the cursor's `created_at` and ID if
    /// `paged`, then the row limit.
    #[must_use]
    pub fn list_statement(&self, paged: bool) -> String {
        request::page_sql(self.batches.as_str(), paged)
    }

    /// A classified catalog error for `error`, with connection secrets
    /// removed.
    fn backend_error(&self, error: &sqlx::Error) -> CatalogBackendError {
        self.db.backend_error(error)
    }
}

/// A business outcome decided inside a retried transaction.
#[derive(Debug)]
enum Domain {
    /// Maps to [`BatchCatalogError::Conflict`].
    Conflict,
    QuotaExceeded,
    /// Maps to [`BatchCatalogError::InvalidCursor`].
    Cursor,
    /// Maps to [`BatchCatalogError::NotCancellable`].
    NotCancellable(BatchStatus),
}

/// Result of one transaction attempt: a backend failure, which may be
/// retried, or a business outcome, which never is.
type Attempt<T> = Result<Result<T, Domain>, CatalogBackendError>;

/// Flatten an attempt into the trait error.
fn finish<T>(result: Attempt<T>) -> Result<T, BatchCatalogError> {
    match result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(Domain::QuotaExceeded)) => Err(BatchCatalogError::QuotaExceeded),
        Ok(Err(Domain::Conflict)) => Err(BatchCatalogError::Conflict),
        Ok(Err(Domain::Cursor)) => Err(BatchCatalogError::InvalidCursor),
        Ok(Err(Domain::NotCancellable(status))) => {
            Err(BatchCatalogError::NotCancellable { status })
        }
        Err(e) => Err(BatchCatalogError::Backend(e)),
    }
}

#[async_trait]
impl BatchCatalog for PostgresBatchCatalog {
    async fn create(&self, batch: &NewBatch) -> Result<BatchInfo, BatchCatalogError> {
        finish(with_retry(|| request::create_once(self, batch)).await)
    }

    async fn get(
        &self,
        owner: &StateOwner,
        id: &BatchId,
    ) -> Result<Option<BatchInfo>, BatchCatalogError> {
        with_retry(|| request::get(self, owner, id))
            .await
            .map_err(BatchCatalogError::Backend)
    }

    async fn list(
        &self,
        owner: &StateOwner,
        query: &BatchListQuery,
    ) -> Result<BatchPage, BatchCatalogError> {
        finish(with_retry(|| request::list(self, owner, query)).await)
    }

    async fn request_cancel(
        &self,
        owner: &StateOwner,
        id: &BatchId,
    ) -> Result<Option<BatchInfo>, BatchCatalogError> {
        finish(with_retry(|| request::request_cancel_once(self, owner, id)).await)
    }
}
