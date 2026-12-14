//! Statements of [`BatchOwnership`](batch_gateway_core::batches::ownership::BatchOwnership).

use std::time::Duration;

use batch_gateway_core::{
    batches::{
        contracts::BatchUsage,
        model::{BatchErrorEntry, BatchId, BatchInfo},
        ownership::{
            BatchLease, BatchResults, FinalizeAttempt, LeaseStatus, OwnedBatch, OwnershipError,
            Transition, WorkerId,
        },
    },
    files::catalog::CatalogBackendError,
    owner::StateOwner,
    sealing::SealedBytes,
    trace_context::TraceContext,
};
use sqlx::{AssertSqlSafe, Postgres, Row as _, Transaction, postgres::PgRow, types::Json};

use crate::{
    batches::{
        request::{RECORD_COLUMNS, StoredError, record_from_row, status},
        schema::{ACTIVE_STATUSES, CLOCK, TERMINAL_STATUSES, claim_statement, stamp},
        worker::{PostgresWorkerCatalog, storable},
    },
    files::{to_i64, to_u64},
    retry::{invalid, with_retry},
};

/// Assignments that end ownership and drop the sealed headers.
const RELEASE: &str = "worker_id = NULL, lease_expires_at = NULL, epoch = epoch + 1, \
                       pass_through_headers = NULL";

/// Whole seconds of a lease, rounded up, at least one.
fn lease_seconds(ttl: Duration) -> Result<i64, CatalogBackendError> {
    let seconds = ttl
        .as_secs()
        .saturating_add(u64::from(ttl.subsec_nanos() > 0))
        .max(1);
    to_i64(seconds, "lease")
}

/// The epoch of a lease as `BIGINT`.
fn epoch(lease: &BatchLease) -> Result<i64, CatalogBackendError> {
    to_i64(lease.epoch, "epoch")
}

/// Decode an owned batch row.
fn owned_from_row(row: &PgRow, worker: &WorkerId) -> Result<OwnedBatch, CatalogBackendError> {
    let decode = |e: sqlx::Error| invalid(e.to_string());
    let info = record_from_row(row)?;
    let text = |column: &str| row.try_get::<String, _>(column).map_err(decode);
    let owner = StateOwner::from_trusted_parts(
        text("tenant_id")?,
        text("owner_issuer")?,
        text("owner_subject")?,
    )
    .map_err(|_malformed| invalid("stored batch owner is malformed"))?;
    let sealed: Option<Vec<u8>> = row.try_get("pass_through_headers").map_err(decode)?;
    let traceparent: Option<String> = row.try_get("traceparent").map_err(decode)?;
    let tracestate: Option<String> = row.try_get("tracestate").map_err(decode)?;
    let epoch: i64 = row.try_get("epoch").map_err(decode)?;
    let takeovers: i64 = row.try_get("takeovers").map_err(decode)?;
    Ok(OwnedBatch {
        lease: BatchLease {
            batch: info.id.clone(),
            worker: worker.clone(),
            epoch: to_u64(epoch, "epoch")?,
        },
        info,
        owner,
        sealed_headers: sealed.map(SealedBytes::from_stored),
        trace_context: traceparent.and_then(|traceparent| {
            TraceContext::from_stored(&traceparent, tracestate.as_deref())
                .inspect_err(|error| {
                    tracing::warn!(error = %error, "stored trace context is malformed, ignoring it");
                })
                .ok()
        }),
        takeovers: to_u64(takeovers, "takeovers")?,
        clock: row.try_get("clock").map_err(decode)?,
    })
}

/// Error code recorded on a claimed batch whose stored record cannot be
/// read.
const UNREADABLE_CODE: &str = "batch_unreadable";

/// Error message recorded with [`UNREADABLE_CODE`].
const UNREADABLE_MESSAGE: &str = "the stored batch record could not be read";

/// Claim batches for `worker`, earliest deadline first. Rows are decoded
/// before the claim commits; a row that does not decode is failed in the
/// same transaction instead of being returned.
pub(crate) async fn claim(
    c: &PostgresWorkerCatalog,
    worker: &WorkerId,
    ttl: Duration,
    limit: u32,
) -> Result<Vec<OwnedBatch>, CatalogBackendError> {
    let mut tx = c.begin().await?;
    let rows = sqlx::query(AssertSqlSafe(claim_statement(&c.batches)))
        .bind(worker.as_str())
        .bind(lease_seconds(ttl)?)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| c.backend_error(&e))?;
    let mut batches = Vec::with_capacity(rows.len());
    let mut unreadable = Vec::new();
    for row in &rows {
        match owned_from_row(row, worker) {
            Ok(owned) => batches.push(owned),
            Err(error) => {
                let id: String = row.try_get("id").map_err(|e| invalid(e.to_string()))?;
                tracing::error!(batch_id = %id, error = %error, "claimed batch record is unreadable, failing it");
                unreadable.push(id);
            }
        }
    }
    if !unreadable.is_empty() {
        let errors = vec![StoredError {
            code: UNREADABLE_CODE.to_owned(),
            message: UNREADABLE_MESSAGE.to_owned(),
            param: None,
            line: None,
        }];
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {} SET status = 'failed', failed_at = {}, errors = $3, {RELEASE} \
             WHERE id = ANY($1) AND worker_id = $2",
            c.batches,
            stamp()
        )))
        .bind(unreadable)
        .bind(worker.as_str())
        .bind(Json(errors))
        .execute(&mut *tx)
        .await
        .map_err(|e| c.backend_error(&e))?;
    }
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    batches.sort_by(|a, b| {
        (a.info.timestamps.expires_at, &a.info.id).cmp(&(b.info.timestamps.expires_at, &b.info.id))
    });
    Ok(batches)
}

/// Decide why a fenced write changed no row: lost ownership, or a status
/// other than the expected one.
async fn diagnose(
    c: &PostgresWorkerCatalog,
    tx: &mut Transaction<'_, Postgres>,
    lease: &BatchLease,
) -> Result<OwnershipError, OwnershipError> {
    let row: Option<(String, Option<String>, i64)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT status, worker_id, epoch FROM {} WHERE id = $1",
        c.batches
    )))
    .bind(lease.batch.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| OwnershipError::Backend(c.backend_error(&e)))?;
    let Some((current, worker, stored_epoch)) = row else {
        return Ok(OwnershipError::Lost);
    };
    let still_owned = worker.as_deref() == Some(lease.worker.as_str())
        && u64::try_from(stored_epoch).ok() == Some(lease.epoch);
    if !still_owned {
        return Ok(OwnershipError::Lost);
    }
    Ok(OwnershipError::StatusChanged {
        status: status(&current).map_err(OwnershipError::Backend)?,
    })
}

/// Extend a lease and read the batch status.
pub(crate) async fn renew(
    c: &PostgresWorkerCatalog,
    lease: &BatchLease,
    ttl: Duration,
) -> Result<LeaseStatus, OwnershipError> {
    let backend = |e: sqlx::Error| OwnershipError::Backend(c.backend_error(&e));
    let mut tx = c.begin().await.map_err(OwnershipError::Backend)?;
    let row: Option<(String, i64)> = sqlx::query_as(AssertSqlSafe(format!(
        "UPDATE {} SET lease_expires_at = {CLOCK} + $4 \
         WHERE id = $1 AND worker_id = $2 AND epoch = $3 AND status IN ({ACTIVE_STATUSES}) \
         RETURNING status, {CLOCK}",
        c.batches
    )))
    .bind(lease.batch.as_str())
    .bind(lease.worker.as_str())
    .bind(epoch(lease).map_err(OwnershipError::Backend)?)
    .bind(lease_seconds(ttl).map_err(OwnershipError::Backend)?)
    .fetch_optional(&mut *tx)
    .await
    .map_err(backend)?;
    tx.commit().await.map_err(backend)?;
    let (current, clock) = row.ok_or(OwnershipError::Lost)?;
    Ok(LeaseStatus {
        status: status(&current).map_err(OwnershipError::Backend)?,
        clock,
    })
}

/// Give up ownership, bumping the epoch; retried while it fails
/// retryably. A retry after a release that committed without an answer
/// finds the epoch moved and returns [`OwnershipError::Lost`].
pub(crate) async fn release(
    c: &PostgresWorkerCatalog,
    lease: &BatchLease,
) -> Result<(), OwnershipError> {
    match with_retry(|| release_once(c, lease)).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(OwnershipError::Lost),
        Err(error) => Err(OwnershipError::Backend(error)),
    }
}

/// One attempt to release the lease; whether it was still held.
async fn release_once(
    c: &PostgresWorkerCatalog,
    lease: &BatchLease,
) -> Result<bool, CatalogBackendError> {
    let mut tx = c.begin().await?;
    let released = sqlx::query(AssertSqlSafe(format!(
        "UPDATE {} SET worker_id = NULL, lease_expires_at = NULL, epoch = epoch + 1 \
         WHERE id = $1 AND worker_id = $2 AND epoch = $3",
        c.batches
    )))
    .bind(lease.batch.as_str())
    .bind(lease.worker.as_str())
    .bind(epoch(lease)?)
    .execute(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?
    .rows_affected();
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    Ok(released == 1)
}

/// The `errors` array of a failed batch.
fn stored_errors(errors: &[BatchErrorEntry]) -> Vec<StoredError> {
    errors
        .iter()
        .map(|error| StoredError {
            code: storable(&error.code).into_owned(),
            message: storable(&error.message).into_owned(),
            param: error
                .param
                .as_deref()
                .map(|param| storable(param).into_owned()),
            line: error.line,
        })
        .collect()
}

/// The values a transition binds after the fence parameters.
enum Bound {
    /// No extra parameter.
    Nothing,
    /// `$5` total requests.
    Total(i64),
    /// `$5` errors JSON.
    Errors(Vec<StoredError>),
    /// `$5` output file, `$6` error file, `$7` total, `$8` completed, `$9`
    /// failed, `$10` usage JSON.
    Results([Option<String>; 2], [i64; 3], Option<BatchUsage>),
    /// `$5` errors JSON, then files and counts as [`Bound::Results`] from
    /// `$6`.
    ErrorsAndResults(
        Vec<StoredError>,
        [Option<String>; 2],
        [i64; 3],
        Option<BatchUsage>,
    ),
}

/// The SET clause and bound values of a transition. `$1..$4` are the batch,
/// worker, epoch and source status.
fn assignments(transition: &Transition) -> Result<(String, Bound), CatalogBackendError> {
    let stamp = stamp();
    let values = |results: &BatchResults| -> Result<_, CatalogBackendError> {
        Ok((
            [
                results.output_file_id.as_ref().map(|id| id.to_string()),
                results.error_file_id.as_ref().map(|id| id.to_string()),
            ],
            [
                to_i64(results.counts.total, "total")?,
                to_i64(results.counts.completed, "completed")?,
                to_i64(results.counts.failed, "failed")?,
            ],
        ))
    };
    let results = |results: &BatchResults| -> Result<Bound, CatalogBackendError> {
        let (files, counts) = values(results)?;
        Ok(Bound::Results(files, counts, results.usage))
    };
    let files_and_counts = "output_file_id = $5, error_file_id = $6, total_requests = $7, \
                            completed_requests = $8, failed_requests = $9, usage = $10";
    Ok(match transition {
        Transition::Start { total } => (
            format!("status = 'in_progress', in_progress_at = {stamp}, total_requests = $5"),
            Bound::Total(to_i64(*total, "total")?),
        ),
        Transition::Fail { errors } => (
            format!("status = 'failed', failed_at = {stamp}, errors = $5, {RELEASE}"),
            Bound::Errors(stored_errors(errors)),
        ),
        Transition::ExpireUnstarted => (
            format!("status = 'expired', expired_at = {stamp}, {RELEASE}"),
            Bound::Nothing,
        ),
        Transition::Finalize => (
            format!("status = 'finalizing', finalizing_at = {stamp}"),
            Bound::Nothing,
        ),
        Transition::Finish {
            results: values, ..
        } => {
            let target = transition.to();
            (
                format!(
                    "status = '{target}', {target}_at = {stamp}, {files_and_counts}, {RELEASE}"
                ),
                results(values)?,
            )
        }
        Transition::Cancel { results: values } => (
            format!("status = 'cancelled', cancelled_at = {stamp}, {files_and_counts}, {RELEASE}"),
            results(values)?,
        ),
        Transition::Abort {
            errors,
            results: None,
            ..
        } => (
            format!("status = 'failed', failed_at = {stamp}, errors = $5, {RELEASE}"),
            Bound::Errors(stored_errors(errors)),
        ),
        Transition::Abort {
            errors,
            results: Some(written),
            ..
        } => {
            let (files, counts) = values(written)?;
            (
                format!(
                    "status = 'failed', failed_at = {stamp}, errors = $5, output_file_id = $6, \
                     error_file_id = $7, total_requests = $8, completed_requests = $9, \
                     failed_requests = $10, usage = $11, {RELEASE}"
                ),
                Bound::ErrorsAndResults(stored_errors(errors), files, counts, written.usage),
            )
        }
    })
}

/// Apply a fenced transition.
pub(crate) async fn transition(
    c: &PostgresWorkerCatalog,
    lease: &BatchLease,
    transition: &Transition,
) -> Result<BatchInfo, OwnershipError> {
    let (from, to) = (transition.from(), transition.to());
    if !from.can_transition_to(to) {
        return Err(OwnershipError::IllegalTransition { from, to });
    }
    let backend = |e: sqlx::Error| OwnershipError::Backend(c.backend_error(&e));
    let (set, bound) = assignments(transition).map_err(OwnershipError::Backend)?;
    let sql = format!(
        "UPDATE {} SET {set} WHERE id = $1 AND worker_id = $2 AND epoch = $3 AND status = $4 \
         RETURNING {RECORD_COLUMNS}",
        c.batches
    );
    let mut tx = c.begin().await.map_err(OwnershipError::Backend)?;
    let mut statement = sqlx::query(AssertSqlSafe(sql))
        .bind(lease.batch.as_str())
        .bind(lease.worker.as_str())
        .bind(epoch(lease).map_err(OwnershipError::Backend)?)
        .bind(from.as_str());
    statement = match bound {
        Bound::Nothing => statement,
        Bound::Total(total) => statement.bind(total),
        Bound::Errors(errors) => statement.bind(Json(errors)),
        Bound::Results([output, error], [total, completed, failed], usage) => statement
            .bind(output)
            .bind(error)
            .bind(total)
            .bind(completed)
            .bind(failed)
            .bind(usage.map(Json)),
        Bound::ErrorsAndResults(errors, [output, error], [total, completed, failed], usage) => {
            statement
                .bind(Json(errors))
                .bind(output)
                .bind(error)
                .bind(total)
                .bind(completed)
                .bind(failed)
                .bind(usage.map(Json))
        }
    };
    let row = statement.fetch_optional(&mut *tx).await.map_err(backend)?;
    let Some(row) = row else {
        let reason = diagnose(c, &mut tx, lease).await?;
        tx.commit().await.map_err(backend)?;
        return Err(reason);
    };
    let info = record_from_row(&row).map_err(OwnershipError::Backend)?;
    tx.commit().await.map_err(backend)?;
    Ok(info)
}

/// Record a finalization attempt for the lease's epoch.
pub(crate) async fn begin_attempt(
    c: &PostgresWorkerCatalog,
    lease: &BatchLease,
) -> Result<(), OwnershipError> {
    let backend = |e: sqlx::Error| OwnershipError::Backend(c.backend_error(&e));
    let mut tx = c.begin().await.map_err(OwnershipError::Backend)?;
    let fenced: Option<String> = sqlx::query_scalar(AssertSqlSafe(format!(
        "WITH owned AS (SELECT id, epoch, status FROM {batches} \
                        WHERE id = $1 AND worker_id = $2 AND epoch = $3 \
                          AND status IN ('finalizing', 'cancelling') FOR SHARE), \
              recorded AS (INSERT INTO {attempts} (batch_id, epoch, started_at) \
                           SELECT id, epoch, {CLOCK} FROM owned \
                           ON CONFLICT (batch_id, epoch) DO NOTHING) \
         SELECT status FROM owned",
        batches = c.batches,
        attempts = c.attempts,
    )))
    .bind(lease.batch.as_str())
    .bind(lease.worker.as_str())
    .bind(epoch(lease).map_err(OwnershipError::Backend)?)
    .fetch_optional(&mut *tx)
    .await
    .map_err(backend)?;
    if fenced.is_some() {
        tx.commit().await.map_err(backend)?;
        return Ok(());
    }
    let reason = diagnose(c, &mut tx, lease).await?;
    tx.commit().await.map_err(backend)?;
    Err(reason)
}

/// Forget a finalization attempt.
pub(crate) async fn end_attempt(
    c: &PostgresWorkerCatalog,
    batch: &BatchId,
    attempt_epoch: u64,
) -> Result<(), CatalogBackendError> {
    let mut tx = c.begin().await?;
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM {} WHERE batch_id = $1 AND epoch = $2",
        c.attempts
    )))
    .bind(batch.as_str())
    .bind(to_i64(attempt_epoch, "epoch")?)
    .execute(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))
}

/// Finalization attempts of terminal batches older than `grace`.
pub(crate) async fn stale_attempts(
    c: &PostgresWorkerCatalog,
    grace: Duration,
    limit: u32,
) -> Result<Vec<FinalizeAttempt>, CatalogBackendError> {
    let decode = |e: sqlx::Error| invalid(e.to_string());
    let mut tx = c.begin().await?;
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT f.batch_id, f.epoch, f.started_at, b.tenant_id, b.owner_issuer, \
                b.owner_subject, b.output_file_id, b.error_file_id \
         FROM {attempts} f JOIN {batches} b ON b.id = f.batch_id \
         WHERE b.status IN ({TERMINAL_STATUSES}) AND f.started_at < {CLOCK} - $1 \
         ORDER BY f.started_at, f.batch_id, f.epoch LIMIT $2",
        attempts = c.attempts,
        batches = c.batches,
    )))
    .bind(lease_seconds(grace)?)
    .bind(i64::from(limit))
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    rows.iter()
        .map(|row| {
            let text = |column: &str| row.try_get::<String, _>(column).map_err(decode);
            let file = |column: &str| {
                row.try_get::<Option<String>, _>(column)
                    .map_err(decode)?
                    .map(|id| id.parse())
                    .transpose()
                    .map_err(|_malformed| invalid(format!("stored {column} is malformed")))
            };
            let attempt_epoch: i64 = row.try_get("epoch").map_err(decode)?;
            Ok(FinalizeAttempt {
                batch: text("batch_id")?
                    .parse()
                    .map_err(|_malformed| invalid("stored batch id is malformed"))?,
                epoch: to_u64(attempt_epoch, "epoch")?,
                started_at: row.try_get("started_at").map_err(decode)?,
                owner: StateOwner::from_trusted_parts(
                    text("tenant_id")?,
                    text("owner_issuer")?,
                    text("owner_subject")?,
                )
                .map_err(|_malformed| invalid("stored batch owner is malformed"))?,
                output_file_id: file("output_file_id")?,
                error_file_id: file("error_file_id")?,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use batch_gateway_core::batches::{
        model::{BatchErrorEntry, BatchStatus},
        ownership::{BatchResults, TerminalStatus, Transition},
    };

    use crate::batches::worker::ownership::{assignments, lease_seconds, stored_errors};

    #[test]
    fn leases_round_up_to_whole_seconds() {
        assert_eq!(lease_seconds(Duration::ZERO).unwrap(), 1);
        assert_eq!(lease_seconds(Duration::from_millis(1)).unwrap(), 1);
        assert_eq!(lease_seconds(Duration::from_millis(1_001)).unwrap(), 2);
        assert_eq!(lease_seconds(Duration::from_secs(30)).unwrap(), 30);
        assert!(lease_seconds(Duration::MAX).is_err());
    }

    #[test]
    fn terminal_transitions_release_and_clear_headers() {
        for transition in [
            Transition::Fail { errors: Vec::new() },
            Transition::ExpireUnstarted,
            Transition::Finish {
                status: TerminalStatus::Completed,
                results: BatchResults::default(),
            },
            Transition::Finish {
                status: TerminalStatus::Expired,
                results: BatchResults::default(),
            },
            Transition::Cancel {
                results: BatchResults::default(),
            },
            Transition::Abort {
                from: BatchStatus::Finalizing,
                errors: Vec::new(),
                results: None,
            },
            Transition::Abort {
                from: BatchStatus::Cancelling,
                errors: Vec::new(),
                results: Some(BatchResults::default()),
            },
        ] {
            let (set, _) = assignments(&transition).unwrap();
            assert!(set.contains("worker_id = NULL"), "{set}");
            assert!(set.contains("epoch = epoch + 1"), "{set}");
            assert!(set.contains("pass_through_headers = NULL"), "{set}");
            assert!(
                set.starts_with(&format!("status = '{}'", transition.to())),
                "{set}"
            );
            assert!(
                set.contains(&format!("{}_at = GREATEST(", transition.to())),
                "{set}"
            );
        }
        for transition in [Transition::Start { total: 1 }, Transition::Finalize] {
            let (set, _) = assignments(&transition).unwrap();
            assert!(!set.contains("worker_id"), "{set}");
            assert!(!set.contains("pass_through_headers"), "{set}");
        }
    }

    #[test]
    fn stored_errors_drop_nul() {
        let stored = stored_errors(&[BatchErrorEntry {
            code: "c\0".to_owned(),
            message: "a\0b".to_owned(),
            param: Some("\0".to_owned()),
            line: Some(3),
        }]);
        let [error] = stored.as_slice() else {
            panic!("one error");
        };
        assert_eq!(error.code, "c\u{fffd}");
        assert_eq!(error.message, "a\u{fffd}b");
        assert_eq!(error.param.as_deref(), Some("\u{fffd}"));
        assert_eq!(error.line, Some(3));
    }
}
