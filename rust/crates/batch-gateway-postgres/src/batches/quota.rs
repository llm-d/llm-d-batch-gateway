//! Durable batch token reservations. Admission holds one tenant lock and
//! commits the reservation with the batch. A database trigger settles from
//! terminal usage, including writes from older workers during a rolling upgrade.

use batch_gateway_core::{batches::catalog::NewBatch, files::catalog::CatalogBackendError};
use serde::Deserialize;
use sqlx::{AssertSqlSafe, PgConnection};

use super::{PostgresBatchCatalog, schema::CLOCK};
use crate::{
    migrations::{SchemaTables, Step},
    schema::ExpectedTable,
};

/// Per-tenant rolling token budget, configured by the admitting gateway.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(try_from = "Config")]
pub struct BatchQuota {
    capacity: i64,
    reserved_tokens: i64,
    window_seconds: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    capacity: u64,
    reserved_tokens: u64,
    window_seconds: u64,
}

/// Invalid quota settings.
#[derive(Debug, thiserror::Error)]
#[error(
    "batch quota requires 0 < reserved_tokens <= capacity <= i64::MAX and 0 < window_seconds <= i64::MAX"
)]
pub struct InvalidBatchQuota;

impl BatchQuota {
    /// Configure a rolling budget. Pending reservations never age out; settled
    /// charges remain in the window measured from settlement, not admission.
    ///
    /// # Errors
    /// Returns [`InvalidBatchQuota`] for zero, oversized or inconsistent limits.
    pub fn new(
        capacity: u64,
        reserved_tokens: u64,
        window_seconds: u64,
    ) -> Result<Self, InvalidBatchQuota> {
        if reserved_tokens == 0 || reserved_tokens > capacity || window_seconds == 0 {
            return Err(InvalidBatchQuota);
        }
        Ok(Self {
            capacity: i64::try_from(capacity).map_err(|_| InvalidBatchQuota)?,
            reserved_tokens: i64::try_from(reserved_tokens).map_err(|_| InvalidBatchQuota)?,
            window_seconds: i64::try_from(window_seconds).map_err(|_| InvalidBatchQuota)?,
        })
    }
}

impl TryFrom<Config> for BatchQuota {
    type Error = InvalidBatchQuota;
    fn try_from(config: Config) -> Result<Self, Self::Error> {
        Self::new(
            config.capacity,
            config.reserved_tokens,
            config.window_seconds,
        )
    }
}

pub(crate) async fn lock(
    c: &PostgresBatchCatalog,
    connection: &mut PgConnection,
    tenant: &str,
) -> Result<(), CatalogBackendError> {
    // One parameterized key per table and trusted tenant. A hash collision only
    // serializes unrelated tenants; it cannot merge their accounting.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("batch-quota:{}:{tenant}", c.batches))
        .execute(connection)
        .await
        .map_err(|e| c.backend_error(&e))?;
    Ok(())
}

pub(crate) async fn reserve(
    c: &PostgresBatchCatalog,
    connection: &mut PgConnection,
    batch: &NewBatch,
    quota: &BatchQuota,
) -> Result<bool, CatalogBackendError> {
    // NUMERIC arithmetic keeps a provider's u64 token total and sums exact.
    // Unknown terminal usage keeps the original reservation; it is never free.
    let allowed: bool = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT COALESCE(sum(charged_tokens), 0) + $2::bigint::numeric <= $3::bigint::numeric \
         FROM (SELECT tenant_id, charged_tokens, settled_at FROM {0}_quota UNION ALL SELECT tenant_id, charged_tokens, settled_at FROM {0}_quota_history) charges WHERE tenant_id = $1 AND (settled_at IS NULL OR settled_at > {CLOCK} - $4)",
        c.batches
    )))
    .bind(batch.owner.tenant_id())
    .bind(quota.reserved_tokens)
    .bind(quota.capacity)
    .bind(quota.window_seconds)
    .fetch_one(&mut *connection)
    .await
    .map_err(|e| c.backend_error(&e))?;
    if !allowed {
        return Ok(false);
    }
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {}_quota (batch_id, tenant_id, reserved_tokens, charged_tokens) VALUES ($1, $2, $3::bigint, $3::bigint)", c.batches
    )))
        .bind(batch.id.as_str()).bind(batch.owner.tenant_id()).bind(quota.reserved_tokens)
        .execute(connection).await.map_err(|e| c.backend_error(&e))?;
    Ok(true)
}

pub(crate) fn migration(tables: &SchemaTables) -> Vec<Step> {
    let b = &tables.batches;
    vec![Step::Sql(format!(
        r#"
CREATE TABLE {b}_quota (
    batch_id TEXT PRIMARY KEY REFERENCES {b}(id),
    tenant_id TEXT NOT NULL,
    reserved_tokens BIGINT NOT NULL CHECK (reserved_tokens > 0),
    charged_tokens NUMERIC NOT NULL CHECK (charged_tokens >= 0),
    settled_at BIGINT
);
CREATE INDEX {b}_quota_ix ON {b}_quota (tenant_id, settled_at);
CREATE FUNCTION {b}_quota_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status IN ('completed', 'failed', 'expired', 'cancelled') THEN
        UPDATE {b}_quota SET
            charged_tokens = CASE
                WHEN NEW.usage IS NOT NULL THEN (NEW.usage->>'total_tokens')::numeric
                WHEN NEW.in_progress_at IS NULL THEN 0
                ELSE reserved_tokens
            END,
            settled_at = floor(extract(epoch FROM statement_timestamp()))::bigint
        WHERE batch_id = NEW.id AND tenant_id = NEW.tenant_id AND settled_at IS NULL;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER {b}_quota_trg AFTER UPDATE OF status ON {b}
    FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status)
    EXECUTE FUNCTION {b}_quota_fn();
"#
    ))]
}

pub(crate) fn history_migration(tables: &SchemaTables) -> Vec<Step> {
    let b = &tables.batches;
    vec![Step::Sql(format!(
        "CREATE TABLE {b}_quota_history (batch_id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, reserved_tokens BIGINT NOT NULL CHECK (reserved_tokens > 0), charged_tokens NUMERIC NOT NULL CHECK (charged_tokens >= 0), settled_at BIGINT NOT NULL); CREATE INDEX {b}_qhist_ix ON {b}_quota_history (tenant_id, settled_at)"
    ))]
}

pub(crate) fn contracts(tables: &SchemaTables) -> Vec<(String, ExpectedTable)> {
    ["quota", "quota_history"]
        .into_iter()
        .map(|suffix| {
            (
                format!("{}_{suffix}", tables.batches),
                ExpectedTable {
                    columns: &[
                        "batch_id",
                        "tenant_id",
                        "reserved_tokens",
                        "charged_tokens",
                        "settled_at",
                    ],
                    primary_key: &["batch_id"],
                    unique_indexes: &[],
                },
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::BatchQuota;
    #[test]
    fn bounds_are_validated() {
        for (capacity, reserve, window, valid) in [
            (100, 20, 60, true),
            (0, 1, 60, false),
            (100, 0, 60, false),
            (10, 20, 60, false),
            (100, 20, 0, false),
            (u64::MAX, 20, 60, false),
            (100, 20, u64::MAX, false),
        ] {
            assert_eq!(BatchQuota::new(capacity, reserve, window).is_ok(), valid);
        }
    }
}
