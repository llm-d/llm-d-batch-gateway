//! Operations of the batch catalog.
//!
//! Every `*_once` function is one attempt, a statement or a transaction of
//! its own, so the retry wrapper can repeat it. Lookups filter by `tenant_id` and `id`; the
//! full creating owner is only stored.

use std::collections::BTreeMap;

use batch_gateway_core::{
    batches::{
        catalog::NewBatch,
        contracts::BatchUsage,
        metadata::Metadata,
        model::{
            BatchErrorEntry, BatchId, BatchInfo, BatchListQuery, BatchPage, BatchStatus,
            BatchTimestamps, RequestCounts,
        },
    },
    files::{catalog::CatalogBackendError, model::FileExpiration},
    owner::StateOwner,
    pagination::Page,
};
use serde::{Deserialize, Serialize};
use sqlx::{AssertSqlSafe, PgConnection, PgExecutor, Row as _, postgres::PgRow, types::Json};

use crate::{
    batches::{
        Attempt, Domain, PostgresBatchCatalog,
        notify::{CANCELLED_CHANNEL, CREATED_CHANNEL, notify},
        schema::{CLOCK, stamp},
    },
    files::{to_i64, to_u64},
    retry::invalid,
};

/// Columns selected for a client-visible record.
pub(crate) const RECORD_COLUMNS: &str = "id, endpoint, input_file_id, completion_window, metadata, \
     output_expires_after, status, output_file_id, error_file_id, errors, total_requests, \
     completed_requests, failed_requests, created_at, expires_at, in_progress_at, finalizing_at, \
     completed_at, failed_at, expired_at, cancelling_at, cancelled_at, usage";

/// One element of the `errors` JSON array.
#[derive(Deserialize, Serialize)]
pub(crate) struct StoredError {
    /// Error code.
    pub(crate) code: String,
    /// Human-readable description.
    pub(crate) message: String,
    /// Parameter that caused the error.
    #[serde(default)]
    pub(crate) param: Option<String>,
    /// Input file line of the error.
    #[serde(default)]
    pub(crate) line: Option<u64>,
}

/// Decode a record row. A malformed stored value is corrupt.
pub(crate) fn record_from_row(row: &PgRow) -> Result<BatchInfo, CatalogBackendError> {
    let decode = |e: sqlx::Error| invalid(e.to_string());
    let text = |column: &str| row.try_get::<String, _>(column).map_err(decode);
    let at = |column: &str| row.try_get::<Option<i64>, _>(column).map_err(decode);
    let file = |column: &str| {
        row.try_get::<Option<String>, _>(column)
            .map_err(decode)?
            .map(|id| id.parse())
            .transpose()
            .map_err(|_malformed| invalid(format!("stored {column} is malformed")))
    };
    let metadata: Option<Json<BTreeMap<String, String>>> =
        row.try_get("metadata").map_err(decode)?;
    let errors: Json<Vec<StoredError>> = row.try_get("errors").map_err(decode)?;
    let expires_after: Option<i64> = row.try_get("output_expires_after").map_err(decode)?;
    Ok(BatchInfo {
        id: text("id")?
            .parse()
            .map_err(|_malformed| invalid("stored batch id is malformed"))?,
        endpoint: text("endpoint")?
            .parse()
            .map_err(|_malformed| invalid("stored endpoint is malformed"))?,
        input_file_id: text("input_file_id")?
            .parse()
            .map_err(|_malformed| invalid("stored input_file_id is malformed"))?,
        completion_window: text("completion_window")?
            .parse()
            .map_err(|_malformed| invalid("stored completion_window is malformed"))?,
        status: status(&text("status")?)?,
        output_file_id: file("output_file_id")?,
        error_file_id: file("error_file_id")?,
        errors: errors
            .0
            .into_iter()
            .map(|error| BatchErrorEntry {
                code: error.code,
                message: error.message,
                param: error.param,
                line: error.line,
            })
            .collect(),
        request_counts: RequestCounts {
            total: to_u64(
                row.try_get("total_requests").map_err(decode)?,
                "total_requests",
            )?,
            completed: to_u64(
                row.try_get("completed_requests").map_err(decode)?,
                "completed_requests",
            )?,
            failed: to_u64(
                row.try_get("failed_requests").map_err(decode)?,
                "failed_requests",
            )?,
        },
        usage: row
            .try_get::<Option<Json<BatchUsage>>, _>("usage")
            .map_err(decode)?
            .map(|Json(usage)| usage),
        timestamps: BatchTimestamps {
            created_at: row.try_get("created_at").map_err(decode)?,
            expires_at: row.try_get("expires_at").map_err(decode)?,
            in_progress_at: at("in_progress_at")?,
            finalizing_at: at("finalizing_at")?,
            completed_at: at("completed_at")?,
            failed_at: at("failed_at")?,
            expired_at: at("expired_at")?,
            cancelling_at: at("cancelling_at")?,
            cancelled_at: at("cancelled_at")?,
        },
        metadata: metadata
            .map(|Json(pairs)| Metadata::try_from(pairs))
            .transpose()
            .map_err(|_over_limit| invalid("stored metadata exceeds its limits"))?,
        output_expires_after: expires_after
            .map(|seconds| {
                u32::try_from(seconds)
                    .ok()
                    .and_then(|seconds| FileExpiration::try_from(seconds).ok())
                    .ok_or_else(|| invalid("stored output_expires_after is out of range"))
            })
            .transpose()?,
    })
}

/// Decode a stored status.
pub(crate) fn status(value: &str) -> Result<BatchStatus, CatalogBackendError> {
    value
        .parse()
        .map_err(|_unknown| invalid("stored batch status is unknown"))
}

/// One attempt of `create`: insert the row in one statement, or accept an
/// identical retry. The sealed headers are not compared: sealing is
/// randomized, and the first stored ciphertext is kept. Notifies
/// [`CREATED_CHANNEL`] after the insert commits.
pub(crate) async fn create_once(c: &PostgresBatchCatalog, batch: &NewBatch) -> Attempt<BatchInfo> {
    let (record, inserted) = if let Some(quota) = &c.quota {
        let mut tx =
            c.db.pool()
                .begin_with(crate::pool::BEGIN_REQUEST)
                .await
                .map_err(|e| c.backend_error(&e))?;
        super::quota::lock(c, &mut tx, batch.owner.tenant_id()).await?;
        let (record, inserted) = match create_on(c, batch, &mut tx).await? {
            Ok(value) => value,
            Err(error) => return Ok(Err(error)),
        };
        if inserted && !super::quota::reserve(c, &mut tx, batch, quota).await? {
            return Ok(Err(Domain::QuotaExceeded));
        }
        tx.commit().await.map_err(|e| c.backend_error(&e))?;
        (record, inserted)
    } else {
        let mut connection =
            c.db.pool()
                .acquire()
                .await
                .map_err(|e| c.backend_error(&e))?;
        match create_on(c, batch, &mut connection).await? {
            Ok(value) => value,
            Err(error) => return Ok(Err(error)),
        }
    };
    if inserted {
        // Notification is best effort after commit; polling discovers the batch
        // even if this connection or the client disappears here.
        if let Ok(mut connection) = c.db.pool().acquire().await {
            notify_committed(c, &mut *connection, CREATED_CHANNEL, &record.id).await;
        }
    }
    Ok(Ok(record))
}

async fn create_on(
    c: &PostgresBatchCatalog,
    batch: &NewBatch,
    connection: &mut PgConnection,
) -> Attempt<(BatchInfo, bool)> {
    let window = to_i64(batch.completion_window.seconds(), "completion window")?;
    let metadata = batch
        .metadata
        .as_ref()
        .map(|metadata| Json(metadata.as_map()));
    let expires_after = batch
        .output_expires_after
        .map(|expiration| i64::from(expiration.seconds()));
    let traceparent = batch
        .trace_context
        .as_ref()
        .map(|trace| trace.traceparent().to_string());
    let tracestate = batch
        .trace_context
        .as_ref()
        .and_then(|trace| trace.tracestate())
        .map(|state| state.as_str());
    let inserted = sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {} (id, tenant_id, owner_issuer, owner_subject, endpoint, input_file_id, \
                         completion_window, metadata, output_expires_after, pass_through_headers, \
                         status, created_at, expires_at, traceparent, tracestate) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'validating', {CLOCK}, {CLOCK} + $11, \
                 $12, $13) \
         ON CONFLICT (id) DO NOTHING RETURNING {RECORD_COLUMNS}",
        c.batches
    )))
    .bind(batch.id.as_str())
    .bind(batch.owner.tenant_id())
    .bind(batch.owner.issuer())
    .bind(batch.owner.subject())
    .bind(batch.endpoint.as_str())
    .bind(batch.input_file_id.as_str())
    .bind(batch.completion_window.as_str())
    .bind(metadata)
    .bind(expires_after)
    .bind(batch.sealed_headers.as_bytes())
    .bind(window)
    .bind(&traceparent)
    .bind(tracestate)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|e| c.backend_error(&e))?;
    if let Some(row) = inserted {
        let record = record_from_row(&row)?;
        return Ok(Ok((record, true)));
    }
    let identical = sqlx::query(AssertSqlSafe(format!(
        "SELECT {RECORD_COLUMNS} FROM {} WHERE id = $1 AND tenant_id = $2 AND owner_issuer = $3 \
         AND owner_subject = $4 AND endpoint = $5 AND input_file_id = $6 \
         AND completion_window = $7 AND metadata IS NOT DISTINCT FROM $8 \
         AND output_expires_after IS NOT DISTINCT FROM $9 \
         AND traceparent IS NOT DISTINCT FROM $10 AND tracestate IS NOT DISTINCT FROM $11",
        c.batches
    )))
    .bind(batch.id.as_str())
    .bind(batch.owner.tenant_id())
    .bind(batch.owner.issuer())
    .bind(batch.owner.subject())
    .bind(batch.endpoint.as_str())
    .bind(batch.input_file_id.as_str())
    .bind(batch.completion_window.as_str())
    .bind(metadata)
    .bind(expires_after)
    .bind(&traceparent)
    .bind(tracestate)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|e| c.backend_error(&e))?;
    match identical {
        Some(row) => Ok(Ok((record_from_row(&row)?, false))),
        None => Ok(Err(Domain::Conflict)),
    }
}

/// Notify `channel` of `batch` over `executor` after the change it
/// announces committed, when the catalog sends notifications. A failure is logged and not
/// returned: the change stands, and workers find it by polling.
async fn notify_committed<'e>(
    c: &PostgresBatchCatalog,
    executor: impl PgExecutor<'e>,
    channel: &str,
    batch: &BatchId,
) {
    if !c.notifications {
        return;
    }
    if let Err(error) = notify(executor, channel, batch).await {
        tracing::warn!(
            batch_id = %batch,
            channel,
            error = %c.backend_error(&error),
            "batch notification failed; workers find the batch by polling"
        );
    }
}

/// A batch of the tenant.
pub(crate) async fn get(
    c: &PostgresBatchCatalog,
    owner: &StateOwner,
    id: &BatchId,
) -> Result<Option<BatchInfo>, CatalogBackendError> {
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {RECORD_COLUMNS} FROM {} WHERE tenant_id = $1 AND id = $2",
        c.batches
    )))
    .bind(owner.tenant_id())
    .bind(id.as_str())
    .fetch_optional(c.db.pool())
    .await
    .map_err(|e| c.backend_error(&e))?;
    row.as_ref().map(record_from_row).transpose()
}

/// Keyset paging over the tenant's batches, newest first.
pub(crate) async fn list(
    c: &PostgresBatchCatalog,
    owner: &StateOwner,
    query: &BatchListQuery,
) -> Attempt<BatchPage> {
    let tenant = owner.tenant_id();
    let mut connection =
        c.db.pool()
            .acquire()
            .await
            .map_err(|e| c.backend_error(&e))?;
    let cursor = match &query.after {
        None => None,
        Some(after) => {
            let created_at: Option<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT created_at FROM {} WHERE tenant_id = $1 AND id = $2",
                c.batches
            )))
            .bind(tenant)
            .bind(after.as_str())
            .fetch_optional(&mut *connection)
            .await
            .map_err(|e| c.backend_error(&e))?;
            match created_at {
                Some(created_at) => Some((created_at, after.as_str())),
                None => return Ok(Err(Domain::Cursor)),
            }
        }
    };
    let mut statement = sqlx::query(AssertSqlSafe(page_sql(
        c.batches.as_str(),
        cursor.is_some(),
    )))
    .bind(tenant);
    if let Some((created_at, id)) = cursor {
        statement = statement.bind(created_at).bind(id);
    }
    let rows = statement
        .bind(Page::<BatchInfo>::fetch_size(query.limit.get()))
        .fetch_all(&mut *connection)
        .await
        .map_err(|e| c.backend_error(&e))?;
    let records = rows
        .iter()
        .map(record_from_row)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Ok(Page::from_overfetched(records, query.limit.get())))
}

/// The paging statement. Parameters: `$1` tenant, then cursor `created_at`
/// and `id` if `paged`, then the row limit.
pub(crate) fn page_sql(batches: &str, paged: bool) -> String {
    let (after, limit) = if paged {
        (" AND (created_at, id) < ($2, $3)", "$4")
    } else {
        ("", "$2")
    };
    format!(
        "SELECT {RECORD_COLUMNS} FROM {batches} WHERE tenant_id = $1{after} \
         ORDER BY created_at DESC, id DESC LIMIT {limit}"
    )
}

/// One attempt of `request_cancel`: one conditional update, then a re-read
/// that decides between an unchanged cancellation, a conflict and not-found.
pub(crate) async fn request_cancel_once(
    c: &PostgresBatchCatalog,
    owner: &StateOwner,
    id: &BatchId,
) -> Attempt<Option<BatchInfo>> {
    let never_claimed = "status = 'validating' AND worker_id IS NULL AND epoch = 0";
    let stamp = stamp();
    let mut connection =
        c.db.pool()
            .acquire()
            .await
            .map_err(|e| c.backend_error(&e))?;
    let updated = sqlx::query(AssertSqlSafe(format!(
        "UPDATE {} SET \
           status = CASE WHEN {never_claimed} THEN 'cancelled' ELSE 'cancelling' END, \
           cancelling_at = {stamp}, \
           cancelled_at = CASE WHEN {never_claimed} THEN {stamp} END, \
           pass_through_headers = CASE WHEN {never_claimed} THEN NULL \
                                       ELSE pass_through_headers END \
         WHERE tenant_id = $1 AND id = $2 AND status IN ('validating', 'in_progress') \
         RETURNING {RECORD_COLUMNS}",
        c.batches
    )))
    .bind(owner.tenant_id())
    .bind(id.as_str())
    .fetch_optional(&mut *connection)
    .await
    .map_err(|e| c.backend_error(&e))?;
    let notifies = updated.is_some();
    let row = match updated {
        Some(row) => row,
        None => {
            let current = sqlx::query(AssertSqlSafe(format!(
                "SELECT {RECORD_COLUMNS} FROM {} WHERE tenant_id = $1 AND id = $2",
                c.batches
            )))
            .bind(owner.tenant_id())
            .bind(id.as_str())
            .fetch_optional(&mut *connection)
            .await
            .map_err(|e| c.backend_error(&e))?;
            let Some(row) = current else {
                return Ok(Ok(None));
            };
            row
        }
    };
    let record = record_from_row(&row)?;
    if notifies && record.status == BatchStatus::Cancelling {
        notify_committed(c, &mut *connection, CANCELLED_CHANNEL, &record.id).await;
    }
    Ok(match record.status {
        BatchStatus::Cancelling | BatchStatus::Cancelled => Ok(Some(record)),
        other => Err(Domain::NotCancellable(other)),
    })
}

#[cfg(test)]
mod tests {
    use crate::batches::request::page_sql;

    #[test]
    fn page_sql_numbers_parameters_with_and_without_a_cursor() {
        let first = page_sql("b", false);
        assert!(
            first.ends_with(
                "FROM b WHERE tenant_id = $1 ORDER BY created_at DESC, id DESC LIMIT $2"
            )
        );
        let next = page_sql("b", true);
        assert!(next.ends_with(
            "FROM b WHERE tenant_id = $1 AND (created_at, id) < ($2, $3) \
             ORDER BY created_at DESC, id DESC LIMIT $4"
        ));
        assert!(next.starts_with("SELECT id, endpoint, input_file_id, completion_window, "));
    }
}
