//! Durable, bounded-cardinality progress snapshots. Only active batches and
//! files awaiting cleanup are scanned; request bodies and tenant IDs never leave
//! the database. These reads do not renew ownership or change application state.

use batch_gateway_core::files::catalog::CatalogBackendError;
use sqlx::{AssertSqlSafe, FromRow};

use crate::{
    migrations::{SchemaTables, Step},
    pool::Database,
};

/// One aggregate in a progress snapshot. Names come from fixed SQL literals.
#[derive(Debug, FromRow)]
pub struct ProgressRow {
    /// `batch` or `file`.
    pub kind: String,
    /// Batch status or file cleanup reason.
    pub state: String,
    /// Active batches or cleanup candidates.
    pub items: i64,
    /// Oldest time since durable progress, or since file cleanup became due.
    pub oldest_age: i64,
    /// Known unfinished request count; zero for files.
    pub pending_requests: i64,
    /// Batches without a live ownership lease; zero for files.
    pub unowned: i64,
    /// Oldest time a batch has been claimable; zero for files.
    pub unowned_age: i64,
    /// Nonterminal batches past their completion deadline; zero for files.
    pub overdue: i64,
}

/// Read one consistent snapshot, with a server-side five-second query limit.
/// The caller additionally bounds pool acquisition and the whole collection.
///
/// # Errors
/// Returns a redacted catalog error if the database cannot supply the snapshot.
pub async fn snapshot(
    db: &Database,
    tables: &SchemaTables,
) -> Result<Vec<ProgressRow>, CatalogBackendError> {
    let mut tx = db
        .begin("BEGIN READ ONLY; SET LOCAL statement_timeout = '5s'; SET LOCAL lock_timeout = '1s'")
        .await?;
    let rows = sqlx::query_as::<_, ProgressRow>(AssertSqlSafe(query(tables)))
        .fetch_all(&mut *tx)
        .await
        .map_err(|error| db.backend_error(&error))?;
    tx.commit()
        .await
        .map_err(|error| db.backend_error(&error))?;
    Ok(rows)
}

/// The partial predicates match the existing claim, expiry, pending and lease
/// indexes. No historical terminal batches or live, unexpired files are counted.
fn query(tables: &SchemaTables) -> String {
    format!(
        r#"
WITH clock AS (SELECT floor(extract(epoch FROM statement_timestamp()))::bigint AS now),
active AS MATERIALIZED (
  SELECT status, total_requests, completed_requests, failed_requests, expires_at,
         lease_expires_at, created_at,
         greatest(created_at, in_progress_at, finalizing_at, cancelling_at, last_progress_at) AS progress_at
  FROM {batches} WHERE status IN ('validating', 'in_progress', 'finalizing', 'cancelling')
),
states(state) AS (VALUES ('validating'), ('in_progress'), ('finalizing'), ('cancelling'))
SELECT 'batch'::text AS kind, states.state,
       count(a.status)::bigint AS items,
       greatest(0, coalesce(max(c.now - a.progress_at), 0))::bigint AS oldest_age,
       coalesce(sum(greatest(0, a.total_requests - a.completed_requests - a.failed_requests)), 0)::bigint AS pending_requests,
       count(a.status) FILTER (WHERE coalesce(a.lease_expires_at, 0) < c.now)::bigint AS unowned,
       greatest(0, coalesce(max(c.now - coalesce(a.lease_expires_at, a.created_at))
           FILTER (WHERE coalesce(a.lease_expires_at, 0) < c.now), 0))::bigint AS unowned_age,
       count(a.status) FILTER (WHERE a.expires_at < c.now)::bigint AS overdue
FROM states CROSS JOIN clock c LEFT JOIN active a ON a.status = states.state
GROUP BY states.state
UNION ALL
SELECT 'file', 'abandoned', count(*)::bigint,
       greatest(0, coalesce(max(c.now - f.abandon_at), 0))::bigint, 0::bigint, 0::bigint, 0::bigint, 0::bigint
FROM {files} f CROSS JOIN clock c WHERE f.state = 'pending' AND f.abandon_at < c.now
UNION ALL
SELECT 'file', 'expired', count(*)::bigint,
       greatest(0, coalesce(max(c.now - f.expires_at), 0))::bigint, 0::bigint, 0::bigint, 0::bigint, 0::bigint
FROM {files} f CROSS JOIN clock c WHERE f.state = 'ready' AND f.expires_at IS NOT NULL AND f.expires_at < c.now
UNION ALL
SELECT 'file', 'deletion', count(*)::bigint,
       greatest(0, coalesce(max(c.now - coalesce(f.cleanup_since, f.lease_until)), 0))::bigint, 0::bigint, 0::bigint, 0::bigint, 0::bigint
FROM {files} f CROSS JOIN clock c WHERE f.state IN ('failed', 'deletion_pending')
"#,
        batches = tables.batches,
        files = tables.files
    )
}

/// Add nullable timestamps without rewriting historical rows. Triggers keep
/// older writers correct during a compatible rolling upgrade. Ownership churn,
/// result redelivery and cleanup lease retries must not reset these clocks.
pub(crate) fn migration(tables: &SchemaTables) -> Vec<Step> {
    let batches = &tables.batches;
    let files = &tables.files;
    let batch_fn = batches.derived("_progress_fn");
    let file_fn = files.derived("_cleanup_fn");
    vec![
        Step::Sql(format!(
            "ALTER TABLE {batches} ADD COLUMN last_progress_at BIGINT"
        )),
        Step::Sql(format!(
            "ALTER TABLE {files} ADD COLUMN cleanup_since BIGINT"
        )),
        Step::Sql(format!(
            r#"CREATE FUNCTION {batch_fn}() RETURNS trigger LANGUAGE plpgsql AS $body$
BEGIN
  IF TG_OP = 'INSERT' THEN
    NEW.last_progress_at := NEW.created_at;
  ELSIF ROW(NEW.status, NEW.total_requests, NEW.completed_requests, NEW.failed_requests)
        IS DISTINCT FROM ROW(OLD.status, OLD.total_requests, OLD.completed_requests, OLD.failed_requests) THEN
    NEW.last_progress_at := greatest(OLD.last_progress_at, OLD.created_at,
        floor(extract(epoch FROM statement_timestamp()))::bigint);
  END IF;
  RETURN NEW;
END;
$body$"#
        )),
        Step::Sql(format!(
            "CREATE TRIGGER {} BEFORE INSERT OR UPDATE OF status, total_requests, completed_requests, failed_requests ON {batches} FOR EACH ROW EXECUTE FUNCTION {batch_fn}()",
            batches.derived("_progress_trg")
        )),
        Step::Sql(format!(
            r#"CREATE FUNCTION {file_fn}() RETURNS trigger LANGUAGE plpgsql AS $body$
DECLARE clock bigint := floor(extract(epoch FROM statement_timestamp()))::bigint;
BEGIN
  IF NEW.state IN ('failed', 'deletion_pending') THEN
    IF TG_OP = 'INSERT' THEN
      NEW.cleanup_since := clock;
    ELSE
      NEW.cleanup_since := coalesce(OLD.cleanup_since,
        CASE OLD.state
          WHEN 'pending' THEN least(clock, OLD.abandon_at)
          WHEN 'ready' THEN least(clock, coalesce(OLD.expires_at, clock))
          ELSE least(clock, OLD.lease_until)
        END);
    END IF;
  ELSE
    NEW.cleanup_since := NULL;
  END IF;
  RETURN NEW;
END;
$body$"#
        )),
        Step::Sql(format!(
            "CREATE TRIGGER {} BEFORE INSERT OR UPDATE OF state, lease_until ON {files} FOR EACH ROW EXECUTE FUNCTION {file_fn}()",
            files.derived("_cleanup_trg")
        )),
    ]
}
