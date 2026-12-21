// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Postgres implementation of the [`FileCatalog`].
//!
//! Request-path operations run one conditional statement per transition and
//! are retried only where a repeat is a no-op by state check:
//! `create_pending`, `complete_upload`, `fail_upload`, `mark_for_deletion` and
//! `complete_cleanup`. Reads are retried too. Claims and sweeps are not
//! retried; the reaper repeats them on its next pass. Quota reservations of
//! one tenant that arrive together share a transaction (`reserve`).

mod cleanup;
mod request;
mod reserve;
pub mod schema;

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use batch_gateway_core::{
    files::{
        catalog::{
            CatalogBackendError, CatalogError, CleanupClaim, FileCatalog, FileCharge,
            FileCompletion, NewFile, StoredFile,
        },
        model::{FileId, FileInfo, FileListQuery, FilePage},
        store::StoreIdentity,
    },
    owner::StateOwner,
};
use sqlx::{AssertSqlSafe, Postgres, Transaction};

use crate::{
    files::{
        reserve::Reservations,
        schema::{store_binding_table, usage_table},
    },
    pool::{BEGIN_REQUEST, Database},
    retry::{invalid, with_retry},
    schema::TableName,
};

/// Postgres-backed file catalog. One table holds every file row across all
/// tenants. Tenant usage is `sum(bytes)` over the tenant's rows, kept in a
/// usage ledger: every statement that changes a row's bytes appends the
/// change, and a reservation folds the tenant's entries into one under a
/// per-tenant advisory lock that serializes the tenant's reservations.
/// Reservations of one tenant that arrive together share one transaction;
/// clones of a catalog share their queues.
///
/// Requires Postgres 13 or newer. A delete whose commit acknowledgment is
/// lost is retried, and the retry finds the row already marked, so the
/// caller can see a 404 for a delete that took effect.
#[derive(Clone, Debug)]
pub struct PostgresFileCatalog {
    /// Connection pool and error redaction.
    db: Database,
    /// Files table.
    files: TableName,
    /// Usage ledger table of `files`.
    usage: String,
    /// Per-tenant byte limit enforced at reservation time.
    tenant_limit_bytes: i64,
    /// Reservations waiting for their tenant's group in flight.
    reservations: Arc<Reservations>,
}

/// The file catalog could not be opened.
#[derive(Debug, thiserror::Error)]
pub enum FileCatalogInitError {
    /// The tenant limit does not fit the `BIGINT` usage column.
    #[error("tenant_limit_bytes {0} exceeds the Postgres BIGINT maximum")]
    TenantLimitTooLarge(u64),
    /// The store binding could not be read or written.
    #[error("check the store binding of the file catalog")]
    Binding(#[source] sqlx::Error),
    /// The catalog is bound to a different byte store than the one
    /// configured. Point the gateway back at the bound store, or use another
    /// files table for the new store.
    #[error("file catalog is bound to byte store `{bound}` but `{configured}` is configured")]
    StoreMismatch {
        /// The store recorded by the first catalog opened on the table.
        bound: StoreIdentity,
        /// The store this process was configured with.
        configured: StoreIdentity,
    },
}

impl PostgresFileCatalog {
    /// Open the catalog of the migrated table `files` over `db`, binding the
    /// table to `store` when it is not bound yet. `tenant_limit_bytes` is the
    /// one storage quota every tenant gets.
    ///
    /// The first catalog opened on a table records `store`; every later one
    /// must name the same store, so a catalog never points at rows whose
    /// bytes live elsewhere.
    ///
    /// # Errors
    ///
    /// Returns [`FileCatalogInitError::TenantLimitTooLarge`] before touching
    /// the database when the limit exceeds `i64::MAX`,
    /// [`FileCatalogInitError::StoreMismatch`] when `files` is bound to a
    /// different store, and [`FileCatalogInitError::Binding`] when the
    /// binding cannot be read or written.
    pub async fn new(
        db: Database,
        files: TableName,
        tenant_limit_bytes: u64,
        store: &StoreIdentity,
    ) -> Result<Self, FileCatalogInitError> {
        let limit = i64::try_from(tenant_limit_bytes)
            .map_err(|_overflow| FileCatalogInitError::TenantLimitTooLarge(tenant_limit_bytes))?;
        let binding = store_binding_table(&files);
        let bound: Option<String> = sqlx::query_scalar(AssertSqlSafe(format!(
            "WITH bound AS (INSERT INTO {binding} (store_id) VALUES ($1) \
             ON CONFLICT (singleton) DO NOTHING RETURNING store_id) \
             SELECT store_id FROM bound UNION ALL SELECT store_id FROM {binding} LIMIT 1"
        )))
        .bind(store.as_str())
        .fetch_optional(db.pool())
        .await
        .map_err(FileCatalogInitError::Binding)?;
        let bound = match bound {
            Some(bound) => bound,
            None => sqlx::query_scalar(AssertSqlSafe(format!("SELECT store_id FROM {binding}")))
                .fetch_one(db.pool())
                .await
                .map_err(FileCatalogInitError::Binding)?,
        };
        if bound != store.as_str() {
            return Err(FileCatalogInitError::StoreMismatch {
                bound: StoreIdentity::new(bound),
                configured: store.clone(),
            });
        }
        tracing::info!(files = %files, store = %store, "postgres file catalog opened");
        Ok(Self {
            db,
            usage: usage_table(&files),
            files,
            tenant_limit_bytes: limit,
            reservations: Arc::default(),
        })
    }

    /// The files table.
    #[must_use]
    pub fn table(&self) -> &TableName {
        &self.files
    }

    /// The statement [`FileCatalog::list_ready`] runs for `query`, for plan
    /// inspection. Parameters: `$1` tenant, then the purpose if filtered, then
    /// the cursor's `created_at` and ID if paged, then the row limit.
    #[must_use]
    pub fn list_statement(&self, query: &FileListQuery) -> String {
        request::page_sql(self.files.as_str(), query)
    }

    /// A classified catalog error for `error`, with connection secrets
    /// removed.
    fn backend_error(&self, error: &sqlx::Error) -> CatalogBackendError {
        self.db.backend_error(error)
    }

    /// Open a transaction with local lock and statement timeouts. The short
    /// lock timeout makes a contended tenant quota lock fail fast.
    async fn begin(&self) -> Result<Transaction<'_, Postgres>, CatalogBackendError> {
        self.db.begin(BEGIN_REQUEST).await
    }
}

/// Takes a tenant's quota lock for the rest of the transaction. Binds the
/// files table name (`$1`) and the tenant (`$2`); the key includes the table's
/// OID, so catalogs on different tables never contend.
pub const QUOTA_LOCK_SQL: &str = "SELECT pg_advisory_xact_lock(hashtext('batch-gateway-files-quota'), \
     hashtext(($1::text::regclass::oid)::text || ':' || $2::text))";

/// SQL for the database clock in Unix seconds.
pub(crate) const NOW: &str = "extract(epoch FROM now())::bigint";

/// A business outcome decided inside a retried transaction.
#[derive(Debug)]
enum Domain {
    /// Maps to [`CatalogError::Conflict`].
    Conflict,
    /// Maps to [`CatalogError::InvalidCursor`].
    Cursor,
}

/// Result of one transaction attempt: a backend failure, which may be
/// retried, or a business outcome, which never is.
type Attempt<T> = Result<Result<T, Domain>, CatalogBackendError>;

/// Flatten an attempt into the trait error.
fn finish<T>(result: Attempt<T>) -> Result<T, CatalogError> {
    match result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(Domain::Conflict)) => Err(CatalogError::Conflict),
        Ok(Err(Domain::Cursor)) => Err(CatalogError::InvalidCursor),
        Err(e) => Err(CatalogError::Backend(e)),
    }
}

/// Map a backend-only result onto the trait error.
fn backend<T>(result: Result<T, CatalogBackendError>) -> Result<T, CatalogError> {
    result.map_err(CatalogError::Backend)
}

/// Convert a byte count to `BIGINT`.
pub(crate) fn to_i64(value: u64, what: &str) -> Result<i64, CatalogBackendError> {
    i64::try_from(value).map_err(|_overflow| invalid(format!("{what} exceeds the BIGINT range")))
}

/// Convert a stored `BIGINT` to a byte count; a negative value is corrupt.
pub(crate) fn to_u64(value: i64, what: &str) -> Result<u64, CatalogBackendError> {
    u64::try_from(value).map_err(|_negative| invalid(format!("stored {what} is negative")))
}

/// Whole seconds of a duration, rounded up.
fn secs_ceil(d: Duration) -> Result<i64, CatalogBackendError> {
    to_i64(
        d.as_secs().saturating_add(u64::from(d.subsec_nanos() > 0)),
        "duration",
    )
}

/// Convert an affected row count to the trait's counter type.
fn to_u32(count: u64) -> Result<u32, CatalogBackendError> {
    u32::try_from(count).map_err(|_overflow| invalid("affected row count out of range"))
}

#[async_trait]
impl FileCatalog for PostgresFileCatalog {
    async fn create_pending(&self, file: &NewFile) -> Result<u64, CatalogError> {
        finish(match file.charge {
            FileCharge::Reserve { max_bytes } => reserve::reserve(self, file, max_bytes).await,
            FileCharge::OnCompletion => {
                with_retry(|| request::create_unreserved_once(self, file)).await
            }
        })
    }

    async fn complete_upload(
        &self,
        owner: &StateOwner,
        id: &FileId,
        completion: &FileCompletion,
    ) -> Result<FileInfo, CatalogError> {
        finish(with_retry(|| request::complete_upload_once(self, owner, id, completion)).await)
    }

    async fn fail_upload(&self, owner: &StateOwner, id: &FileId) -> Result<(), CatalogError> {
        finish(with_retry(|| request::fail_upload_once(self, owner, id)).await)
    }

    async fn get_ready(
        &self,
        owner: &StateOwner,
        id: &FileId,
    ) -> Result<Option<StoredFile>, CatalogError> {
        backend(with_retry(|| request::get_ready(self, owner, id)).await)
    }

    async fn list_ready(
        &self,
        owner: &StateOwner,
        query: &FileListQuery,
    ) -> Result<FilePage, CatalogError> {
        finish(with_retry(|| request::list_ready(self, owner, query)).await)
    }

    async fn mark_for_deletion(
        &self,
        owner: &StateOwner,
        id: &FileId,
    ) -> Result<bool, CatalogError> {
        backend(with_retry(|| request::mark_for_deletion_once(self, owner, id)).await)
    }

    async fn mark_expired_for_deletion(&self, limit: u32) -> Result<u32, CatalogError> {
        backend(cleanup::mark_expired(self, limit).await)
    }

    async fn fail_abandoned_uploads(&self, limit: u32) -> Result<u32, CatalogError> {
        backend(cleanup::fail_abandoned(self, limit).await)
    }

    async fn claim_cleanup(
        &self,
        lease: Duration,
        limit: u32,
    ) -> Result<Vec<CleanupClaim>, CatalogError> {
        backend(cleanup::claim(self, lease, limit).await)
    }

    async fn complete_cleanup(&self, claim: &CleanupClaim) -> Result<bool, CatalogError> {
        backend(with_retry(|| cleanup::complete_once(self, claim)).await)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::files::{secs_ceil, to_i64, to_u32, to_u64};

    #[test]
    fn conversions_reject_out_of_range_values() {
        assert_eq!(to_i64(5, "bytes").unwrap(), 5);
        assert!(to_i64(u64::MAX, "bytes").is_err());
        assert_eq!(to_u64(5, "bytes").unwrap(), 5);
        assert!(to_u64(-1, "bytes").is_err());
        assert_eq!(to_u32(7).unwrap(), 7);
        assert!(to_u32(u64::MAX).is_err());
    }

    #[test]
    fn durations_round_up_to_whole_seconds() {
        assert_eq!(secs_ceil(Duration::ZERO).unwrap(), 0);
        assert_eq!(secs_ceil(Duration::from_millis(1)).unwrap(), 1);
        assert_eq!(secs_ceil(Duration::from_secs(90)).unwrap(), 90);
        assert_eq!(secs_ceil(Duration::from_millis(90_001)).unwrap(), 91);
        assert!(secs_ceil(Duration::MAX).is_err());
    }
}
