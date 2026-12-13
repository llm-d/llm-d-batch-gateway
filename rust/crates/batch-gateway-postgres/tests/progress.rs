//! Durable clocks must survive old writers, ownership churn and cleanup retries.
#![allow(
    clippy::unwrap_used,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use batch_gateway_postgres::{
    migrations::SchemaTables,
    progress::{ProgressRow, snapshot},
};
use common::Postgres;
use sqlx::AssertSqlSafe;

async fn exec(pg: &Postgres, tables: &SchemaTables, sql: &str) {
    sqlx::raw_sql(AssertSqlSafe(
        sql.replace("{b}", tables.batches.as_str())
            .replace("{f}", tables.files.as_str()),
    ))
    .execute(&pg.pool)
    .await
    .unwrap();
}

fn row<'a>(rows: &'a [ProgressRow], state: &str) -> &'a ProgressRow {
    rows.iter().find(|row| row.state == state).unwrap()
}

#[tokio::test]
async fn batch_progress_ignores_leases_and_replays_but_tracks_committed_work() {
    let pg = Postgres::start().await;
    let tables = pg.migrated("progress").await;
    let empty = snapshot(&pg.db, &tables).await.unwrap();
    assert_eq!(empty.len(), 7);
    assert!(
        empty
            .iter()
            .all(|row| row.items == 0 && row.oldest_age == 0)
    );
    // Omit the new column, exactly as a pre-migration writer would.
    exec(&pg, &tables, "INSERT INTO {b} (id, tenant_id, owner_issuer, owner_subject, endpoint, input_file_id, completion_window, status, created_at, expires_at, in_progress_at, total_requests)
        SELECT id, 'tenant', 'issuer', 'subject', '/v1/chat/completions', 'input', '24h', 'in_progress', 100, 200, 100, 10 FROM (VALUES ('stuck'), ('healthy')) ids(id)").await;
    exec(&pg, &tables, "UPDATE {b} SET worker_id = 'worker', lease_expires_at = 9999999999, epoch = epoch + 1; UPDATE {b} SET completed_requests = completed_requests").await;
    let rows = snapshot(&pg.db, &tables).await.unwrap();
    let active = row(&rows, "in_progress");
    assert_eq!(active.items, 2);
    assert_eq!(active.pending_requests, 20);
    assert_eq!(active.unowned, 0);
    assert_eq!(active.overdue, 2);
    assert!(active.oldest_age > 1000);
    let stamps: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT last_progress_at FROM {}",
        tables.batches
    )))
    .fetch_all(&pg.pool)
    .await
    .unwrap();
    assert_eq!(stamps, vec![100, 100]);
    exec(
        &pg,
        &tables,
        "UPDATE {b} SET completed_requests = 1 WHERE id = 'healthy'",
    )
    .await;
    let rows = snapshot(&pg.db, &tables).await.unwrap();
    assert_eq!(row(&rows, "in_progress").pending_requests, 19);
    assert!(
        row(&rows, "in_progress").oldest_age > 1000,
        "a healthy batch must not hide stuck work"
    );
    exec(&pg, &tables, "DELETE FROM {b} WHERE id = 'stuck'").await;
    assert!(row(&snapshot(&pg.db, &tables).await.unwrap(), "in_progress").oldest_age < 10);
    exec(&pg, &tables, "UPDATE {b} SET last_progress_at = 100").await;
    exec(
        &pg,
        &tables,
        "BEGIN; UPDATE {b} SET completed_requests = 2; ROLLBACK",
    )
    .await;
    assert!(row(&snapshot(&pg.db, &tables).await.unwrap(), "in_progress").oldest_age > 1000);
    exec(
        &pg,
        &tables,
        "UPDATE {b} SET last_progress_at = NULL, worker_id = NULL, lease_expires_at = NULL",
    )
    .await;
    let rows = snapshot(&pg.db, &tables).await.unwrap();
    assert_eq!(row(&rows, "in_progress").unowned, 1);
    assert!(row(&rows, "in_progress").unowned_age > 1000);
    assert!(
        row(&rows, "in_progress").oldest_age > 1000,
        "legacy rows use lifecycle timestamps"
    );
    exec(&pg, &tables, "UPDATE {b} SET status = 'finalizing', finalizing_at = floor(extract(epoch FROM statement_timestamp()))::bigint").await;
    let rows = snapshot(&pg.db, &tables).await.unwrap();
    assert_eq!(row(&rows, "in_progress").items, 0);
    assert!(row(&rows, "finalizing").oldest_age < 10);
}

#[tokio::test]
async fn cleanup_age_survives_claims_retries_and_state_changes() {
    let pg = Postgres::start().await;
    let tables = pg.migrated("cleanup").await;
    exec(&pg, &tables, "INSERT INTO {f} (id, tenant_id, owner_issuer, owner_subject, storage_key, filename, state, bytes, created_at, abandon_at, expires_at)
      SELECT id, 'tenant', 'issuer', 'subject', id, id, state, 0, 100, due, due FROM
      (VALUES ('abandoned', 'pending', 200::bigint), ('expired', 'ready', 200), ('live', 'pending', 9999999999), ('fresh', 'ready', 9999999999)) fixtures(id, state, due)").await;
    let rows = snapshot(&pg.db, &tables).await.unwrap();
    for state in ["abandoned", "expired"] {
        assert_eq!(row(&rows, state).items, 1);
        assert!(row(&rows, state).oldest_age > 1000);
    }
    exec(&pg, &tables, "UPDATE {f} SET state = 'deletion_pending', lease_until = 9999999999 WHERE id IN ('abandoned', 'expired')").await;
    let rows = snapshot(&pg.db, &tables).await.unwrap();
    assert_eq!(row(&rows, "deletion").items, 2);
    assert!(row(&rows, "deletion").oldest_age > 1000);
    exec(&pg, &tables, "UPDATE {f} SET state = 'failed', lease_until = 9999999998 WHERE state = 'deletion_pending'").await;
    let stamps: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT cleanup_since FROM {} WHERE state = 'failed'",
        tables.files
    )))
    .fetch_all(&pg.pool)
    .await
    .unwrap();
    assert_eq!(stamps, vec![200, 200]);
    exec(&pg, &tables, "DELETE FROM {f} WHERE state = 'failed'; UPDATE {f} SET state = 'deletion_pending' WHERE id = 'fresh'").await;
    assert!(
        row(&snapshot(&pg.db, &tables).await.unwrap(), "deletion").oldest_age < 10,
        "deleting an old file starts a new clock"
    );
    exec(&pg, &tables, "UPDATE {f} SET lease_until = 100 WHERE id = 'fresh'; UPDATE {f} SET cleanup_since = NULL WHERE id = 'fresh'; UPDATE {f} SET lease_until = 9999999999 WHERE id = 'fresh'").await;
    assert!(
        row(&snapshot(&pg.db, &tables).await.unwrap(), "deletion").oldest_age > 1000,
        "first legacy retry freezes its original due time"
    );
    exec(&pg, &tables, "DELETE FROM {f}").await;
    assert!(
        snapshot(&pg.db, &tables)
            .await
            .unwrap()
            .iter()
            .all(|row| row.items == 0 && row.oldest_age == 0)
    );
}

#[tokio::test]
async fn locked_catalog_fails_within_the_server_deadline() {
    let pg = Postgres::start().await;
    let tables = pg.migrated("locked").await;
    let mut tx = pg.pool.begin().await.unwrap();
    sqlx::raw_sql(AssertSqlSafe(format!(
        "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
        tables.batches
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    let result = tokio::time::timeout(std::time::Duration::from_secs(3), snapshot(&pg.db, &tables))
        .await
        .unwrap();
    assert!(result.is_err());
    tx.rollback().await.unwrap();
    assert_eq!(snapshot(&pg.db, &tables).await.unwrap().len(), 7);
}
