//! Statements of [`BatchLedger`](batch_gateway_core::batches::ledger::BatchLedger).

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashSet},
};

use batch_gateway_core::{
    batches::{
        ledger::{
            BATCH_CANCELLED, BATCH_EXPIRED, BATCH_FAILED, BatchRequestId, DispatchCursor,
            DispatchLine, DispatchToken, Enqueued, FinishedKind, FinishedLine, LedgerProgress,
            LedgerSummary, LineOutcome, LineResult, LineSpan, NewLine, PrefixHash, RecordedLine,
            ResponseBody, TokenAssignment,
        },
        model::{BatchId, BatchStatus},
        ownership::BatchLease,
    },
    files::catalog::CatalogBackendError,
};
use sqlx::{AssertSqlSafe, Row as _, postgres::PgRow};

use crate::{
    batches::{
        schema::TERMINAL_STATUSES,
        worker::{PostgresWorkerCatalog, storable},
    },
    files::{to_i64, to_u64},
    retry::invalid,
};

/// Statuses in which lines may change after ingest.
const OPEN_STATUSES: &str = "'in_progress', 'cancelling'";

/// An `after` ordinal as bound: -1 when absent.
fn after_ordinal(after: Option<u64>) -> Result<i64, CatalogBackendError> {
    after.map_or(Ok(-1), |ordinal| to_i64(ordinal, "ordinal"))
}

/// Ordinals as `BIGINT`.
fn ordinals(values: impl Iterator<Item = u64>) -> Result<Vec<i64>, CatalogBackendError> {
    values.map(|ordinal| to_i64(ordinal, "ordinal")).collect()
}

/// Record ingested lines of a `validating` batch, leaving existing
/// ordinals alone.
pub(crate) async fn insert_lines(
    c: &PostgresWorkerCatalog,
    batch: &BatchId,
    lines: &[NewLine],
) -> Result<(), CatalogBackendError> {
    if lines.is_empty() {
        return Ok(());
    }
    let ordinal = ordinals(lines.iter().map(|line| line.ordinal))?;
    let custom_id: Vec<Cow<'_, str>> = lines.iter().map(|line| storable(&line.custom_id)).collect();
    let request_id: Vec<&str> = lines.iter().map(|line| line.request_id.as_str()).collect();
    let model: Vec<Option<Cow<'_, str>>> = lines
        .iter()
        .map(|line| line.model.as_deref().map(storable))
        .collect();
    let prefix_hash: Vec<i64> = lines
        .iter()
        .map(|line| i64::from(line.prefix_hash.value()))
        .collect();
    let offset = lines
        .iter()
        .map(|line| to_i64(line.span.offset, "line_offset"))
        .collect::<Result<Vec<_>, _>>()?;
    let length = lines
        .iter()
        .map(|line| to_i64(line.span.length, "line_length"))
        .collect::<Result<Vec<_>, _>>()?;
    let mut tx = c.begin().await?;
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {ledger} (batch_id, ordinal, custom_id, request_id, model, state, \
                               prefix_hash, line_offset, line_length) \
         SELECT $1, d.ordinal, d.custom_id, d.request_id, d.model, 'pending', \
                d.prefix_hash, d.line_offset, d.line_length \
         FROM unnest($2::bigint[], $3::text[], $4::text[], $5::text[], $6::bigint[], \
                     $7::bigint[], $8::bigint[]) \
              AS d(ordinal, custom_id, request_id, model, prefix_hash, line_offset, line_length) \
         WHERE EXISTS (SELECT 1 FROM {batches} b WHERE b.id = $1 AND b.status = 'validating') \
         ON CONFLICT (batch_id, ordinal) DO NOTHING",
        ledger = c.ledger,
        batches = c.batches,
    )))
    .bind(batch.as_str())
    .bind(ordinal)
    .bind(custom_id)
    .bind(request_id)
    .bind(model)
    .bind(prefix_hash)
    .bind(offset)
    .bind(length)
    .execute(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))
}

/// The SQL sort key of a line's model: the empty string for none, compared
/// bytewise.
const MODEL_KEY: &str = "(COALESCE(model, '') COLLATE \"C\")";

/// The dispatch scan: `pending` and `assigned` lines in dispatch order,
/// after the position `($2, $3, $4)`. Each state is read through the order
/// index and the two short lists are merged.
pub(crate) fn dispatch_sql(ledger: &str, batches: &str) -> String {
    let part = |state: &str| {
        format!(
            "(SELECT ordinal, request_id, model, prefix_hash, line_offset, line_length, token, \
                     attempts, {MODEL_KEY} AS model_key FROM {ledger} \
              WHERE batch_id = $1 AND state = '{state}' \
                AND ({MODEL_KEY}, prefix_hash, ordinal) > ($2 COLLATE \"C\", $3, $4) \
              ORDER BY {MODEL_KEY}, prefix_hash, ordinal LIMIT $5)"
        )
    };
    format!(
        "SELECT l.* FROM ({} UNION ALL {}) l \
         WHERE EXISTS (SELECT 1 FROM {batches} b WHERE b.id = $1 AND b.status = 'in_progress') \
         ORDER BY l.model_key COLLATE \"C\", l.prefix_hash, l.ordinal LIMIT $5",
        part("pending"),
        part("assigned")
    )
}

/// Lines still to submit.
pub(crate) async fn dispatchable(
    c: &PostgresWorkerCatalog,
    batch: &BatchId,
    after: Option<&DispatchCursor>,
    limit: u32,
) -> Result<Vec<DispatchLine>, CatalogBackendError> {
    let decode = |e: sqlx::Error| invalid(e.to_string());
    let (model, prefix_hash, ordinal) = match after {
        Some(cursor) => (
            cursor.model.as_deref().map(storable).unwrap_or_default(),
            i64::from(cursor.prefix_hash.value()),
            to_i64(cursor.ordinal, "ordinal")?,
        ),
        None => (Cow::Borrowed(""), -1, -1),
    };
    let mut tx = c.begin().await?;
    let rows = sqlx::query(AssertSqlSafe(dispatch_sql(&c.ledger, c.batches.as_str())))
        .bind(batch.as_str())
        .bind(model)
        .bind(prefix_hash)
        .bind(ordinal)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    rows.iter()
        .map(|row| {
            let ordinal: i64 = row.try_get("ordinal").map_err(decode)?;
            let attempts: i32 = row.try_get("attempts").map_err(decode)?;
            let prefix_hash: i64 = row.try_get("prefix_hash").map_err(decode)?;
            let offset: Option<i64> = row.try_get("line_offset").map_err(decode)?;
            let length: Option<i64> = row.try_get("line_length").map_err(decode)?;
            let span = match (offset, length) {
                (Some(offset), Some(length)) => Some(LineSpan {
                    offset: to_u64(offset, "line_offset")?,
                    length: to_u64(length, "line_length")?,
                }),
                _ => None,
            };
            Ok(DispatchLine {
                ordinal: to_u64(ordinal, "ordinal")?,
                request_id: request_id(row)?,
                model: row.try_get("model").map_err(decode)?,
                prefix_hash: u32::try_from(prefix_hash)
                    .map(PrefixHash::from)
                    .map_err(|_range| invalid("stored prefix hash is out of range"))?,
                span,
                token: row
                    .try_get::<Option<String>, _>("token")
                    .map_err(decode)?
                    .map(|token| token.parse::<DispatchToken>())
                    .transpose()
                    .map_err(|_malformed| invalid("stored dispatch token is malformed"))?,
                attempts: u32::try_from(attempts)
                    .map_err(|_negative| invalid("stored attempts is negative"))?,
            })
        })
        .collect()
}

/// Decode a stored request ID.
fn request_id(row: &PgRow) -> Result<BatchRequestId, CatalogBackendError> {
    row.try_get::<String, _>("request_id")
        .map_err(|e| invalid(e.to_string()))?
        .parse()
        .map_err(|_malformed| invalid("stored request id is malformed"))
}

/// Persist tokens of lines of an `in_progress` batch.
pub(crate) async fn assign(
    c: &PostgresWorkerCatalog,
    batch: &BatchId,
    assignments: &[TokenAssignment],
) -> Result<Vec<u64>, CatalogBackendError> {
    if assignments.is_empty() {
        return Ok(Vec::new());
    }
    let ordinal = ordinals(assignments.iter().map(|a| a.ordinal))?;
    let current: Vec<Option<&str>> = assignments
        .iter()
        .map(|a| a.current.as_ref().map(DispatchToken::as_str))
        .collect();
    let next: Vec<&str> = assignments.iter().map(|a| a.next.as_str()).collect();
    let holds = "((d.current IS NULL AND r.state = 'pending') \
                  OR (r.state = 'assigned' AND r.token = d.current))";
    let mut tx = c.begin().await?;
    let assigned: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "WITH d AS (SELECT * FROM unnest($2::bigint[], $3::text[], $4::text[]) \
                    AS d(ordinal, current, next)), \
              locked AS MATERIALIZED ( \
                SELECT r.ordinal FROM {ledger} r JOIN d ON d.ordinal = r.ordinal \
                WHERE r.batch_id = $1 AND {holds} \
                  AND EXISTS (SELECT 1 FROM {batches} b WHERE b.id = $1 \
                              AND b.status = 'in_progress') \
                ORDER BY r.ordinal FOR UPDATE OF r) \
         UPDATE {ledger} r SET state = 'assigned', token = d.next, attempts = r.attempts + 1 \
         FROM locked JOIN d ON d.ordinal = locked.ordinal \
         WHERE r.batch_id = $1 AND r.ordinal = locked.ordinal AND {holds} \
         RETURNING r.ordinal",
        ledger = c.ledger,
        batches = c.batches,
    )))
    .bind(batch.as_str())
    .bind(ordinal)
    .bind(current)
    .bind(next)
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    let mut assigned = assigned
        .into_iter()
        .map(|ordinal| to_u64(ordinal, "ordinal"))
        .collect::<Result<Vec<_>, _>>()?;
    assigned.sort_unstable();
    Ok(assigned)
}

/// Move confirmed submissions to `enqueued`.
pub(crate) async fn mark_enqueued(
    c: &PostgresWorkerCatalog,
    batch: &BatchId,
    lines: &[Enqueued],
) -> Result<u64, CatalogBackendError> {
    if lines.is_empty() {
        return Ok(0);
    }
    let ordinal = ordinals(lines.iter().map(|line| line.ordinal))?;
    let token: Vec<&str> = lines.iter().map(|line| line.token.as_str()).collect();
    let mut tx = c.begin().await?;
    let moved = sqlx::query(AssertSqlSafe(format!(
        "WITH locked AS MATERIALIZED ( \
           SELECT r.ordinal FROM {ledger} r \
           JOIN unnest($2::bigint[], $3::text[]) AS d(ordinal, token) \
             ON d.ordinal = r.ordinal AND d.token = r.token \
           WHERE r.batch_id = $1 AND r.state = 'assigned' \
             AND EXISTS (SELECT 1 FROM {batches} b WHERE b.id = $1 \
                         AND b.status IN ({OPEN_STATUSES})) \
           ORDER BY r.ordinal FOR UPDATE OF r) \
         UPDATE {ledger} r SET state = 'enqueued' FROM locked \
         WHERE r.batch_id = $1 AND r.ordinal = locked.ordinal AND r.state = 'assigned'",
        ledger = c.ledger,
        batches = c.batches,
    )))
    .bind(batch.as_str())
    .bind(ordinal)
    .bind(token)
    .execute(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?
    .rows_affected();
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    Ok(moved)
}

/// The bulk completion of a batch's unfinished lines: lock them in ordinal
/// order, then finish them.
pub(crate) fn fail_unfinished_sql(batches: &str, ledger: &str) -> String {
    format!(
        "WITH open AS MATERIALIZED ( \
           SELECT batch_id, ordinal FROM {ledger} \
           WHERE batch_id = $1 AND state <> 'done' \
             AND EXISTS (SELECT 1 FROM {batches} b WHERE b.id = $1 \
                         AND b.status IN ({OPEN_STATUSES})) \
           ORDER BY ordinal FOR UPDATE) \
         UPDATE {ledger} r SET state = 'done', error_code = $2, error_message = $3 \
         FROM open WHERE r.batch_id = open.batch_id AND r.ordinal = open.ordinal"
    )
}

/// Finish lines with an error: the given ordinals, or every unfinished line
/// when `only` is `None`. Bumps the batch's failed count by the lines
/// finished.
pub(crate) async fn fail_lines(
    c: &PostgresWorkerCatalog,
    lease: &BatchLease,
    only: Option<&[u64]>,
    code: &str,
    message: &str,
) -> Result<u64, CatalogBackendError> {
    let batch = &lease.batch;
    let (code, message) = (storable(code), storable(message));
    let (code, message) = (code.as_ref(), message.as_ref());
    let mut tx = c.begin().await?;
    // Lock lines before the batch, matching checkpoint's lock order. The
    // batch lock then serializes this decision with takeover and cancellation;
    // an EXISTS predicate alone could authorize a stale snapshot after waiting.
    let selected = only
        .map(|values| ordinals(values.iter().copied()))
        .transpose()?;
    sqlx::query(AssertSqlSafe(format!(
        "SELECT ordinal FROM {} WHERE batch_id = $1 AND state <> 'done' \
         AND ($2::bigint[] IS NULL OR ordinal = ANY($2)) ORDER BY ordinal FOR UPDATE",
        c.ledger,
    )))
    .bind(batch.as_str())
    .bind(selected)
    .execute(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    let owned: Option<String> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = $1 AND worker_id = $2 AND epoch = $3 \
         AND status IN ({OPEN_STATUSES}) FOR UPDATE",
        c.batches,
    )))
    .bind(batch.as_str())
    .bind(lease.worker.as_str())
    .bind(to_i64(lease.epoch, "epoch")?)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    if owned.is_none() {
        return Ok(0);
    }
    let done = match only {
        None => sqlx::query(AssertSqlSafe(fail_unfinished_sql(
            c.batches.as_str(),
            &c.ledger,
        )))
        .bind(batch.as_str())
        .bind(code)
        .bind(message)
        .execute(&mut *tx)
        .await
        .map_err(|e| c.backend_error(&e))?,
        Some(only) => sqlx::query(AssertSqlSafe(format!(
            "WITH open AS MATERIALIZED ( \
               SELECT batch_id, ordinal FROM {ledger} \
               WHERE batch_id = $1 AND ordinal = ANY($2) AND state <> 'done' \
                 AND EXISTS (SELECT 1 FROM {batches} b WHERE b.id = $1 \
                             AND b.status IN ({OPEN_STATUSES})) \
               ORDER BY ordinal FOR UPDATE) \
             UPDATE {ledger} r SET state = 'done', error_code = $3, error_message = $4 \
             FROM open WHERE r.batch_id = open.batch_id AND r.ordinal = open.ordinal",
            ledger = c.ledger,
            batches = c.batches,
        )))
        .bind(batch.as_str())
        .bind(ordinals(only.iter().copied())?)
        .bind(code)
        .bind(message)
        .execute(&mut *tx)
        .await
        .map_err(|e| c.backend_error(&e))?,
    };
    let count = done.rows_affected();
    if count > 0 {
        bump(c, &mut tx, batch, 0, count).await?;
    }
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    Ok(count)
}

/// Grow a batch's counters.
async fn bump(
    c: &PostgresWorkerCatalog,
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    batch: &BatchId,
    completed: u64,
    failed: u64,
) -> Result<(), CatalogBackendError> {
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE {} SET completed_requests = completed_requests + $2, \
                       failed_requests = failed_requests + $3 \
         WHERE id = $1 AND status IN ({OPEN_STATUSES})",
        c.batches
    )))
    .bind(batch.as_str())
    .bind(to_i64(completed, "completed")?)
    .bind(to_i64(failed, "failed")?)
    .execute(&mut **tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    Ok(())
}

/// Request IDs of lines stopped while their requests may be queued.
pub(crate) async fn stopped(
    c: &PostgresWorkerCatalog,
    batch: &BatchId,
    after: Option<u64>,
    limit: u32,
) -> Result<Vec<(u64, BatchRequestId)>, CatalogBackendError> {
    let mut tx = c.begin().await?;
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT ordinal, request_id FROM {} \
         WHERE batch_id = $1 AND ordinal > $2 AND state = 'done' AND token IS NOT NULL \
           AND error_code IN ($4, $5, $6) \
         ORDER BY ordinal LIMIT $3",
        c.ledger
    )))
    .bind(batch.as_str())
    .bind(after_ordinal(after)?)
    .bind(i64::from(limit))
    .bind(BATCH_CANCELLED)
    .bind(BATCH_EXPIRED)
    .bind(BATCH_FAILED)
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    rows.iter()
        .map(|row| {
            let ordinal: i64 = row.try_get("ordinal").map_err(|e| invalid(e.to_string()))?;
            Ok((to_u64(ordinal, "ordinal")?, request_id(row)?))
        })
        .collect()
}

/// The progress count: unfinished lines per state, through the dispatch
/// index.
pub(crate) fn progress_sql(ledger: &str, batches: &str) -> String {
    format!(
        "SELECT b.status, l.state, l.lines FROM {batches} b \
         LEFT JOIN (SELECT state, count(*) AS lines FROM {ledger} \
                    WHERE batch_id = $1 AND state <> 'done' GROUP BY state) l ON true \
         WHERE b.id = $1"
    )
}

/// Unfinished lines per state, and the batch status.
pub(crate) async fn progress(
    c: &PostgresWorkerCatalog,
    batch: &BatchId,
) -> Result<LedgerProgress, CatalogBackendError> {
    let mut tx = c.begin().await?;
    let rows: Vec<(String, Option<String>, Option<i64>)> =
        sqlx::query_as(AssertSqlSafe(progress_sql(&c.ledger, c.batches.as_str())))
            .bind(batch.as_str())
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    let mut progress = LedgerProgress::default();
    for (status, state, count) in rows {
        progress.status = Some(
            status
                .parse::<BatchStatus>()
                .map_err(|_| invalid("stored batch status is unknown"))?,
        );
        let (Some(state), Some(count)) = (state, count) else {
            continue;
        };
        let count = to_u64(count, "count")?;
        match state.as_str() {
            "pending" => progress.pending = count,
            "assigned" => progress.assigned = count,
            "enqueued" => progress.enqueued = count,
            _ => return Err(invalid("stored line state is unknown")),
        }
    }
    Ok(progress)
}

/// Totals over a batch's lines.
pub(crate) async fn summary(
    c: &PostgresWorkerCatalog,
    batch: &BatchId,
) -> Result<LedgerSummary, CatalogBackendError> {
    let mut tx = c.begin().await?;
    let (total, responses, errors, completed, expired): (i64, i64, i64, i64, i64) =
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT count(*), count(status_code), count(error_code), \
                    count(*) FILTER (WHERE status_code BETWEEN 200 AND 299), \
                    count(*) FILTER (WHERE error_code = $2) \
             FROM {} WHERE batch_id = $1",
            c.ledger
        )))
        .bind(batch.as_str())
        .bind(BATCH_EXPIRED)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    Ok(LedgerSummary {
        total: to_u64(total, "count")?,
        responses: to_u64(responses, "count")?,
        errors: to_u64(errors, "count")?,
        completed: to_u64(completed, "count")?,
        expired: to_u64(expired, "count")?,
    })
}

/// The finished-line scan: `done` lines of one kind in ordinal order,
/// through the primary key, up to `$3` lines and cut after the line whose
/// inline body brings the page past `$4` bytes.
pub(crate) fn finished_sql(ledger: &str, kind: FinishedKind) -> String {
    let filter = match kind {
        FinishedKind::Responses => "status_code IS NOT NULL",
        FinishedKind::Errors => "error_code IS NOT NULL",
    };
    let columns = "ordinal, request_id, custom_id, status_code, response_request_id, body, \
                   body_key, error_code, error_message";
    format!(
        "SELECT {columns} FROM ( \
           SELECT {columns}, \
                  sum(COALESCE(octet_length(body), 0)) OVER (ORDER BY ordinal \
                    ROWS UNBOUNDED PRECEDING) - COALESCE(octet_length(body), 0) AS before \
           FROM (SELECT {columns} FROM {ledger} \
                 WHERE batch_id = $1 AND ordinal > $2 AND {filter} \
                 ORDER BY ordinal LIMIT $3) page) budgeted \
         WHERE before < $4 ORDER BY ordinal"
    )
}

/// Decode a finished line.
fn finished_from_row(row: &PgRow) -> Result<FinishedLine, CatalogBackendError> {
    let decode = |e: sqlx::Error| invalid(e.to_string());
    let ordinal: i64 = row.try_get("ordinal").map_err(decode)?;
    let status_code: Option<i32> = row.try_get("status_code").map_err(decode)?;
    let outcome = match status_code {
        Some(status_code) => {
            let body: Option<Vec<u8>> = row.try_get("body").map_err(decode)?;
            let key: Option<String> = row.try_get("body_key").map_err(decode)?;
            LineOutcome::Response {
                status_code: u16::try_from(status_code)
                    .map_err(|_range| invalid("stored status code is out of range"))?,
                request_id: row.try_get("response_request_id").map_err(decode)?,
                body: match (body, key) {
                    (Some(body), None) => ResponseBody::Inline(body.into()),
                    (None, Some(key)) => ResponseBody::Spilled(key),
                    _ => return Err(invalid("stored response body is inconsistent")),
                },
            }
        }
        None => LineOutcome::Error {
            code: row.try_get("error_code").map_err(decode)?,
            message: row.try_get("error_message").map_err(decode)?,
        },
    };
    Ok(FinishedLine {
        ordinal: to_u64(ordinal, "ordinal")?,
        request_id: request_id(row)?,
        custom_id: row.try_get("custom_id").map_err(decode)?,
        outcome,
    })
}

/// `done` lines of one kind.
pub(crate) async fn finished(
    c: &PostgresWorkerCatalog,
    batch: &BatchId,
    kind: FinishedKind,
    after: Option<u64>,
    limit: u32,
    max_bytes: u64,
) -> Result<Vec<FinishedLine>, CatalogBackendError> {
    let mut tx = c.begin().await?;
    let rows = sqlx::query(AssertSqlSafe(finished_sql(&c.ledger, kind)))
        .bind(batch.as_str())
        .bind(after_ordinal(after)?)
        .bind(i64::from(limit))
        .bind(i64::try_from(max_bytes.max(1)).unwrap_or(i64::MAX))
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    rows.iter().map(finished_from_row).collect()
}

/// The open lines that results answer, joined to batches that accept
/// results. Parameters: `$1` request IDs, `$2` tokens. `i` is the 1-based
/// position of the key.
fn open_lines_sql(batches: &str, ledger: &str) -> String {
    format!(
        "SELECT d.i, r.batch_id, r.ordinal, r.model \
         FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS d(request_id, token, i) \
         JOIN {ledger} r ON r.request_id = d.request_id AND r.token = d.token \
         JOIN {batches} b ON b.id = r.batch_id \
         WHERE r.state IN ('assigned', 'enqueued') AND b.status IN ({OPEN_STATUSES})"
    )
}

/// The statement that locks the lines results answer, in
/// `(batch_id, ordinal)` order.
pub(crate) fn lock_results_sql(batches: &str, ledger: &str) -> String {
    format!(
        "{} ORDER BY r.batch_id, r.ordinal FOR UPDATE OF r",
        open_lines_sql(batches, ledger)
    )
}

/// Request IDs and tokens as bound arrays.
fn key_arrays<'a>(
    keys: impl Iterator<Item = (&'a BatchRequestId, &'a DispatchToken)>,
) -> (Vec<&'a str>, Vec<&'a str>) {
    keys.map(|(id, token)| (id.as_str(), token.as_str()))
        .unzip()
}

/// A located line: position of its key, batch and ordinal.
fn located(row: &PgRow) -> Result<(usize, BatchId, i64), CatalogBackendError> {
    let decode = |e: sqlx::Error| invalid(e.to_string());
    let position: i64 = row.try_get("i").map_err(decode)?;
    let batch: String = row.try_get("batch_id").map_err(decode)?;
    Ok((
        usize::try_from(position.saturating_sub(1))
            .map_err(|_range| invalid("key position out of range"))?,
        batch
            .parse()
            .map_err(|_malformed| invalid("stored batch id is malformed"))?,
        row.try_get("ordinal").map_err(decode)?,
    ))
}

/// The batch of each open line.
pub(crate) async fn locate(
    c: &PostgresWorkerCatalog,
    keys: &[(BatchRequestId, DispatchToken)],
) -> Result<Vec<Option<BatchId>>, CatalogBackendError> {
    let mut found = vec![None; keys.len()];
    if keys.is_empty() {
        return Ok(found);
    }
    let (ids, tokens) = key_arrays(keys.iter().map(|(id, token)| (id, token)));
    let mut tx = c.begin().await?;
    let rows = sqlx::query(AssertSqlSafe(open_lines_sql(c.batches.as_str(), &c.ledger)))
        .bind(ids)
        .bind(tokens)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    for row in &rows {
        let (position, batch, _ordinal) = located(row)?;
        if let Some(slot) = found.get_mut(position) {
            *slot = Some(batch);
        }
    }
    Ok(found)
}

/// The statement that grows the counters of the open batches among `$1`,
/// by `$2` completed and `$3` failed lines, after locking their rows in
/// `id` order.
fn bump_many_sql(batches: &str) -> String {
    format!(
        "WITH open AS MATERIALIZED ( \
           SELECT id FROM {batches} \
           WHERE id = ANY($1::text[]) AND status IN ({OPEN_STATUSES}) \
           ORDER BY id FOR UPDATE) \
         UPDATE {batches} b SET completed_requests = b.completed_requests + d.completed, \
                                failed_requests = b.failed_requests + d.failed \
         FROM unnest($1::text[], $2::bigint[], $3::bigint[]) AS d(id, completed, failed) \
         JOIN open ON open.id = d.id \
         WHERE b.id = d.id"
    )
}

/// Grow counters for one or more batches in a single statement.
async fn bump_many(
    c: &PostgresWorkerCatalog,
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    counts: &BTreeMap<BatchId, (u64, u64)>,
) -> Result<(), CatalogBackendError> {
    if counts.is_empty() {
        return Ok(());
    }
    let mut ids = Vec::with_capacity(counts.len());
    let mut completed = Vec::with_capacity(counts.len());
    let mut failed = Vec::with_capacity(counts.len());
    for (batch, &(ok, err)) in counts {
        ids.push(batch.as_str());
        completed.push(to_i64(ok, "completed")?);
        failed.push(to_i64(err, "failed")?);
    }
    sqlx::query(AssertSqlSafe(bump_many_sql(c.batches.as_str())))
        .bind(ids)
        .bind(completed)
        .bind(failed)
        .execute(&mut **tx)
        .await
        .map_err(|e| c.backend_error(&e))?;
    Ok(())
}

/// Column arrays of the lines a checkpoint finishes, borrowed from their
/// [`LineResult`]s.
struct Finishes<'a> {
    /// Batch of each line.
    batch_id: Vec<String>,
    /// Ordinal of each line.
    ordinal: Vec<i64>,
    /// Response status, or null for an error.
    status_code: Vec<Option<i32>>,
    /// Response request ID.
    response_request_id: Vec<Option<Cow<'a, str>>>,
    /// Inline body.
    body: Vec<Option<&'a [u8]>>,
    /// Spilled body key.
    body_key: Vec<Option<&'a str>>,
    /// Error code.
    error_code: Vec<Option<Cow<'a, str>>>,
    /// Error message.
    error_message: Vec<Option<Cow<'a, str>>>,
}

impl<'a> Finishes<'a> {
    /// Preallocate column arrays for `capacity` finished lines.
    fn with_capacity(capacity: usize) -> Self {
        Self {
            batch_id: Vec::with_capacity(capacity),
            ordinal: Vec::with_capacity(capacity),
            status_code: Vec::with_capacity(capacity),
            response_request_id: Vec::with_capacity(capacity),
            body: Vec::with_capacity(capacity),
            body_key: Vec::with_capacity(capacity),
            error_code: Vec::with_capacity(capacity),
            error_message: Vec::with_capacity(capacity),
        }
    }

    /// Add one finished line.
    fn push(&mut self, batch: &BatchId, ordinal: i64, outcome: &'a LineOutcome) {
        self.batch_id.push(batch.as_str().to_owned());
        self.ordinal.push(ordinal);
        match outcome {
            LineOutcome::Response {
                status_code,
                request_id,
                body,
            } => {
                self.status_code.push(Some(i32::from(*status_code)));
                self.response_request_id.push(Some(storable(request_id)));
                match body {
                    ResponseBody::Inline(bytes) => {
                        self.body.push(Some(bytes.as_ref()));
                        self.body_key.push(None);
                    }
                    ResponseBody::Spilled(key) => {
                        self.body.push(None);
                        self.body_key.push(Some(key.as_str()));
                    }
                }
                self.error_code.push(None);
                self.error_message.push(None);
            }
            LineOutcome::Error { code, message } => {
                self.status_code.push(None);
                self.response_request_id.push(None);
                self.body.push(None);
                self.body_key.push(None);
                self.error_code.push(Some(storable(code)));
                self.error_message.push(Some(storable(message)));
            }
        }
    }
}

/// Record results: lock the open lines they answer, finish each once, then
/// grow each batch's counters once.
pub(crate) async fn checkpoint(
    c: &PostgresWorkerCatalog,
    results: &[LineResult],
) -> Result<Vec<Option<RecordedLine>>, CatalogBackendError> {
    if results.is_empty() {
        return Ok(Vec::new());
    }
    let mut recorded = vec![None; results.len()];
    let mut seen = HashSet::with_capacity(results.len());
    let first: Vec<bool> = results
        .iter()
        .map(|result| seen.insert((&result.request_id, &result.token)))
        .collect();
    let (ids, tokens) = key_arrays(
        results
            .iter()
            .map(|result| (&result.request_id, &result.token)),
    );
    let mut tx = c.begin().await?;
    let rows = sqlx::query(AssertSqlSafe(lock_results_sql(
        c.batches.as_str(),
        &c.ledger,
    )))
    .bind(ids)
    .bind(tokens)
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    let mut finishes = Finishes::with_capacity(rows.len());
    let mut counts: BTreeMap<BatchId, (u64, u64)> = BTreeMap::new();
    for row in &rows {
        let (position, batch, ordinal) = located(row)?;
        let (Some(result), Some(true)) = (results.get(position), first.get(position)) else {
            continue;
        };
        finishes.push(&batch, ordinal, &result.outcome);
        let model: Option<String> = row
            .try_get("model")
            .map_err(|e: sqlx::Error| invalid(e.to_string()))?;
        let entry = counts.entry(batch.clone()).or_default();
        if result.outcome.is_completed() {
            entry.0 = entry.0.saturating_add(1);
        } else {
            entry.1 = entry.1.saturating_add(1);
        }
        if let Some(slot) = recorded.get_mut(position) {
            *slot = Some(RecordedLine { batch, model });
        }
    }
    if !finishes.ordinal.is_empty() {
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {} r SET state = 'done', status_code = d.status_code, \
                 response_request_id = d.response_request_id, body = d.body, \
                 body_key = d.body_key, error_code = d.error_code, \
                 error_message = d.error_message \
             FROM unnest($1::text[], $2::bigint[], $3::int[], $4::text[], $5::bytea[], \
                         $6::text[], $7::text[], $8::text[]) \
                  AS d(batch_id, ordinal, status_code, response_request_id, body, body_key, \
                       error_code, error_message) \
             WHERE r.batch_id = d.batch_id AND r.ordinal = d.ordinal",
            c.ledger
        )))
        .bind(finishes.batch_id)
        .bind(finishes.ordinal)
        .bind(finishes.status_code)
        .bind(finishes.response_request_id)
        .bind(finishes.body)
        .bind(finishes.body_key)
        .bind(finishes.error_code)
        .bind(finishes.error_message)
        .execute(&mut *tx)
        .await
        .map_err(|e| c.backend_error(&e))?;
    }
    bump_many(c, &mut tx, &counts).await?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    Ok(recorded)
}

/// Delete a batch's lines.
pub(crate) async fn delete_lines(
    c: &PostgresWorkerCatalog,
    batch: &BatchId,
) -> Result<u64, CatalogBackendError> {
    let mut tx = c.begin().await?;
    let deleted = sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM {} WHERE batch_id = $1",
        c.ledger
    )))
    .bind(batch.as_str())
    .execute(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?
    .rows_affected();
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    Ok(deleted)
}

/// The stranded-ledger sweep: the distinct batches of the ledger, found by
/// skipping through its primary key, that are terminal.
pub(crate) fn stranded_sql(batches: &str, ledger: &str) -> String {
    format!(
        "WITH RECURSIVE ids(batch_id) AS ( \
           (SELECT batch_id FROM {ledger} ORDER BY batch_id LIMIT 1) \
           UNION ALL \
           SELECT (SELECT r.batch_id FROM {ledger} r WHERE r.batch_id > ids.batch_id \
                   ORDER BY r.batch_id LIMIT 1) \
           FROM ids WHERE ids.batch_id IS NOT NULL) \
         SELECT b.id FROM ids JOIN {batches} b ON b.id = ids.batch_id \
         WHERE b.status IN ({TERMINAL_STATUSES}) ORDER BY b.id LIMIT $1"
    )
}

/// Terminal batches that still have lines.
pub(crate) async fn stranded(
    c: &PostgresWorkerCatalog,
    limit: u32,
) -> Result<Vec<BatchId>, CatalogBackendError> {
    let mut tx = c.begin().await?;
    let ids: Vec<String> =
        sqlx::query_scalar(AssertSqlSafe(stranded_sql(c.batches.as_str(), &c.ledger)))
            .bind(i64::from(limit))
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    ids.into_iter()
        .map(|id| {
            id.parse()
                .map_err(|_malformed| invalid("stored batch id is malformed"))
        })
        .collect()
}
