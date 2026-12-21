//! The migration runner against a real Postgres: a fresh schema migrated
//! once by concurrent runs, the migration lock, the history checks, the
//! version check serving processes run, the rebuild of an invalid index,
//! table contracts, tables it refuses to adopt, and the server version.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::time::Duration;

use batch_gateway_core::secret::Secret;
use batch_gateway_postgres::{
    batches::{schema::batches_table, worker::schema::ledger_table},
    files::schema::{files_table, store_binding_table, usage_table},
    migrations::{
        self, HISTORY_TABLE, LATEST_MIGRATION, MIGRATIONS, MigrationError, SchemaCheckError,
        SchemaTables, SchemaVersion,
    },
    pool::{PostgresSettings, SslMode},
    schema::{MAX_TABLE_NAME_LEN, POSTGRES_MAX_IDENTIFIER_LEN, SchemaError},
};
use common::Postgres;
use sqlx::{AssertSqlSafe, PgPool};
use testcontainers::{
    GenericImage, ImageExt as _,
    core::{IntoContainerPort as _, WaitFor},
    runners::AsyncRunner as _,
};
use tokio::task::JoinSet;

/// Fresh table names, not migrated.
fn fresh(pg: &Postgres, prefix: &str) -> SchemaTables {
    SchemaTables {
        files: files_table(&pg.table_name(&format!("{prefix}_files"))).unwrap(),
        batches: batches_table(&pg.table_name(&format!("{prefix}_batches"))).unwrap(),
    }
}

/// Run `sql` with `{f}` and `{b}` replaced by the files and batches tables.
async fn exec(pool: &PgPool, tables: &SchemaTables, sql: &str) {
    sqlx::raw_sql(AssertSqlSafe(
        sql.replace("{f}", tables.files.as_str())
            .replace("{b}", tables.batches.as_str())
            .replace("{h}", HISTORY_TABLE),
    ))
    .execute(pool)
    .await
    .unwrap();
}

/// `(number, name, min_compatible, adopted_from)` of each history row.
async fn history(pool: &PgPool, tables: &SchemaTables) -> Vec<(i32, String, i32, Option<String>)> {
    sqlx::query_as(AssertSqlSafe(format!(
        "SELECT number, name, min_compatible, adopted_from FROM {HISTORY_TABLE} \
         WHERE files_table = $1 AND batches_table = $2 ORDER BY number"
    )))
    .bind(tables.files.as_str())
    .bind(tables.batches.as_str())
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn index_names(pool: &PgPool, table: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT indexname::text FROM pg_indexes WHERE tablename = $1 ORDER BY indexname",
    )
    .bind(table)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn exists(pool: &PgPool, name: &str) -> bool {
    sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(name)
        .fetch_one(pool)
        .await
        .unwrap()
}

fn suffixed(table: &str, suffixes: &[&str]) -> Vec<String> {
    suffixes
        .iter()
        .map(|suffix| format!("{table}{suffix}"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fresh_schema_is_migrated_once_by_concurrent_runs() {
    let pg = Postgres::start().await;
    let tables = fresh(&pg, "fresh");
    assert!(matches!(
        migrations::check(&pg.db, &tables).await,
        Err(SchemaCheckError::NotMigrated { .. })
    ));
    let status = migrations::status(&pg.db, &tables).await.unwrap();
    assert!(status.applied.is_empty());
    assert_eq!(status.pending.len(), MIGRATIONS.len());
    assert_eq!(status.legacy, None);
    assert!(!status.is_current());

    let mut tasks = JoinSet::new();
    for _ in 0..6 {
        let (db, tables) = (pg.db.clone(), tables.clone());
        tasks.spawn(async move { migrations::apply(&db, &tables).await });
    }
    let mut applied = Vec::new();
    while let Some(result) = tasks.join_next().await {
        let report = result.unwrap().unwrap();
        assert_eq!(report.adopted, None);
        assert!(report.status.is_current());
        applied.extend(report.applied.iter().map(|migration| migration.number));
    }
    applied.sort();
    assert_eq!(
        applied,
        MIGRATIONS
            .iter()
            .map(|migration| migration.number)
            .collect::<Vec<_>>(),
        "each migration ran once"
    );
    assert_eq!(
        history(&pg.pool, &tables).await,
        [
            (1, "baseline".to_owned(), 1, None),
            (2, "ledger_dispatch_order_index".to_owned(), 1, None),
            (3, "durable_progress_timestamps".to_owned(), 1, None),
            (4, "batch_usage".to_owned(), 1, None),
            (5, "batch_quota".to_owned(), 1, None),
            (6, "batch_quota_history".to_owned(), 6, None),
        ]
    );
    let status = migrations::status(&pg.db, &tables).await.unwrap();
    for (applied, migration) in status.applied.iter().zip(MIGRATIONS) {
        assert_eq!(applied.checksum, migration.checksum(&tables).as_str());
        assert!(applied.applied_at.ends_with('Z'), "{}", applied.applied_at);
    }

    let (files, batches) = (tables.files.as_str(), tables.batches.as_str());
    assert_eq!(
        index_names(&pg.pool, files).await,
        suffixed(
            files,
            &[
                "_expiry_idx",
                "_lease_idx",
                "_list_idx",
                "_pending_idx",
                "_pkey",
                "_storage_uq"
            ]
        )
    );
    assert_eq!(
        index_names(&pg.pool, &store_binding_table(&tables.files)).await,
        suffixed(files, &["_store_pkey"])
    );
    assert_eq!(
        index_names(&pg.pool, &usage_table(&tables.files)).await,
        suffixed(files, &["_usage_idx"])
    );
    assert_eq!(
        index_names(&pg.pool, batches).await,
        suffixed(batches, &["_claim_idx", "_list_idx", "_pkey"])
    );
    assert_eq!(
        index_names(&pg.pool, &ledger_table(&tables.batches)).await,
        suffixed(
            batches,
            &["_req_disp_idx", "_req_ord_idx", "_req_pkey", "_req_tok_idx"]
        )
    );
    assert_eq!(
        index_names(&pg.pool, &format!("{batches}_fin")).await,
        suffixed(batches, &["_fin_pkey"])
    );

    let again = migrations::apply(&pg.db, &tables).await.unwrap();
    assert!(again.applied.is_empty());
    assert_eq!(
        migrations::check(&pg.db, &tables).await.unwrap(),
        SchemaVersion {
            database: LATEST_MIGRATION,
            min_compatible: LATEST_MIGRATION,
        }
    );
    assert!(
        migrations::verify(&pg.db, &tables)
            .await
            .unwrap()
            .is_current()
    );
    assert!(
        matches!(
            migrations::check(&pg.db, &fresh(&pg, "other")).await,
            Err(SchemaCheckError::NotMigrated { .. })
        ),
        "another pair of tables has no history"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_waits_for_the_migration_lock() {
    let pg = Postgres::start().await;
    let tables = fresh(&pg, "lock");
    let mut holder = pg.pool.acquire().await.unwrap();
    sqlx::query(
        "SELECT pg_advisory_lock(hashtext('batch-gateway-migrate'), hashtext(current_schema()))",
    )
    .execute(&mut *holder)
    .await
    .unwrap();
    let run = {
        let (db, tables) = (pg.db.clone(), tables.clone());
        tokio::spawn(async move { migrations::apply(&db, &tables).await })
    };
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(!run.is_finished());
    assert!(!exists(&pg.pool, tables.files.as_str()).await);
    sqlx::query(
        "SELECT pg_advisory_unlock(hashtext('batch-gateway-migrate'), hashtext(current_schema()))",
    )
    .execute(&mut *holder)
    .await
    .unwrap();
    let report = run.await.unwrap().unwrap();
    assert_eq!(report.applied.len(), MIGRATIONS.len());
}

#[tokio::test]
async fn an_edited_migration_is_refused() {
    let pg = Postgres::start().await;
    let tables = pg.migrated("edited").await;
    exec(
        &pg.pool,
        &tables,
        "UPDATE {h} SET checksum = 'beef' WHERE files_table = '{f}' AND number = 1",
    )
    .await;
    for error in [
        migrations::apply(&pg.db, &tables).await.unwrap_err(),
        migrations::status(&pg.db, &tables).await.unwrap_err(),
        migrations::verify(&pg.db, &tables).await.unwrap_err(),
    ] {
        assert!(
            matches!(&error, MigrationError::Modified { stored_checksum, .. } if stored_checksum == "beef"),
            "{error:?}"
        );
    }
    migrations::check(&pg.db, &tables)
        .await
        .expect("serving processes read the version only");
}

#[tokio::test]
async fn newer_migrations_are_accepted_only_when_compatible() {
    let pg = Postgres::start().await;
    let tables = pg.migrated("newer").await;
    exec(
        &pg.pool,
        &tables,
        "INSERT INTO {h} (files_table, batches_table, number, name, checksum, min_compatible) \
         VALUES ('{f}', '{b}', 7, 'from_the_future', 'aa', 6)",
    )
    .await;
    let version = migrations::check(&pg.db, &tables).await.unwrap();
    assert_eq!(version.database.get(), 7);
    let report = migrations::apply(&pg.db, &tables).await.unwrap();
    assert!(report.applied.is_empty());
    assert_eq!(report.status.database().map(|n| n.get()), Some(7));
    assert!(
        migrations::verify(&pg.db, &tables)
            .await
            .unwrap()
            .is_current()
    );

    exec(
        &pg.pool,
        &tables,
        "UPDATE {h} SET min_compatible = 7 WHERE number = 7",
    )
    .await;
    let error = migrations::check(&pg.db, &tables).await.unwrap_err();
    assert!(
        matches!(
            error,
            SchemaCheckError::TooNew { database, min_compatible, supported }
                if database.get() == 7 && min_compatible.get() == 7 && supported == LATEST_MIGRATION
        ),
        "{error:?}"
    );
    assert!(error.to_string().contains("supports up to 0006"), "{error}");
    for error in [
        migrations::apply(&pg.db, &tables).await.unwrap_err(),
        migrations::status(&pg.db, &tables).await.unwrap_err(),
    ] {
        assert!(matches!(error, MigrationError::TooNew { .. }), "{error:?}");
    }
}

#[tokio::test]
async fn a_schema_handed_off_to_go_is_refused_until_handed_back() {
    let pg = Postgres::start().await;
    let tables = pg.migrated("handoff").await;
    let other = pg.migrated("handoff_other").await;
    exec(
        &pg.pool,
        &tables,
        "CREATE TABLE batch_gateway_handoff (singleton BOOLEAN PRIMARY KEY, active_side TEXT NOT NULL, \
         files_table TEXT NOT NULL, batches_table TEXT NOT NULL); \
         INSERT INTO batch_gateway_handoff VALUES (true, 'go', '{f}', '{b}')",
    )
    .await;
    let error = migrations::check(&pg.db, &tables).await.unwrap_err();
    assert!(matches!(error, SchemaCheckError::HandoffToGo), "{error:?}");
    migrations::check(&pg.db, &other).await.unwrap();

    exec(
        &pg.pool,
        &tables,
        "UPDATE batch_gateway_handoff SET active_side = 'rust'",
    )
    .await;
    migrations::check(&pg.db, &tables).await.unwrap();
}

#[tokio::test]
async fn a_database_behind_the_binary_is_refused_until_migrated() {
    let pg = Postgres::start().await;
    let tables = pg.migrated("behind").await;
    exec(
        &pg.pool,
        &tables,
        "DROP TRIGGER {b}_quota_trg ON {b}; DROP FUNCTION {b}_quota_fn(); DROP TABLE {b}_quota; DROP TABLE {b}_quota_history; \
         DELETE FROM {h} WHERE files_table = '{f}' AND number >= 5",
    )
    .await;
    let error = migrations::check(&pg.db, &tables).await.unwrap_err();
    assert!(
        matches!(error, SchemaCheckError::Behind { database, required }
            if database.get() == 4 && required == LATEST_MIGRATION),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("batch-gateway migrate"),
        "{error}"
    );
    let status = migrations::verify(&pg.db, &tables).await.unwrap();
    assert!(!status.is_current());
    assert_eq!(
        status
            .pending
            .iter()
            .map(|migration| migration.name)
            .collect::<Vec<_>>(),
        ["batch_quota", "batch_quota_history"]
    );
    let report = migrations::apply(&pg.db, &tables).await.unwrap();
    assert_eq!(report.applied.len(), 2);
    migrations::check(&pg.db, &tables).await.unwrap();

    exec(
        &pg.pool,
        &tables,
        "DELETE FROM {h} WHERE files_table = '{f}' AND number = 1",
    )
    .await;
    let error = migrations::status(&pg.db, &tables).await.unwrap_err();
    assert!(
        matches!(error, MigrationError::HistoryGap { expected, found }
            if expected.get() == 1 && found.get() == 2),
        "{error:?}"
    );
}

#[tokio::test]
async fn an_invalid_index_left_by_a_failed_build_is_rebuilt() {
    let pg = Postgres::start().await;
    let tables = pg.migrated("invalid").await;
    let order = tables.batches.derived("_req_ord_idx");
    exec(
        &pg.pool,
        &tables,
        &format!(
            "DROP TRIGGER {{b}}_quota_trg ON {{b}}; DROP FUNCTION {{b}}_quota_fn(); DROP TABLE {{b}}_quota; DROP TABLE {{b}}_quota_history; \
             DROP TRIGGER {{b}}_progress_trg ON {{b}}; DROP FUNCTION {{b}}_progress_fn(); \
             DROP TRIGGER {{f}}_cleanup_trg ON {{f}}; DROP FUNCTION {{f}}_cleanup_fn(); \
             ALTER TABLE {{b}} DROP COLUMN usage; ALTER TABLE {{b}} DROP COLUMN last_progress_at; ALTER TABLE {{f}} DROP COLUMN cleanup_since; \
             DELETE FROM {{h}} WHERE files_table = '{{f}}' AND number >= 2; \
             DROP INDEX {order}; \
             INSERT INTO {{b}} (id, tenant_id, owner_issuer, owner_subject, endpoint, \
               input_file_id, completion_window, status, created_at, expires_at) \
             VALUES ('batch_1', 't', 'i', 's', '/v1/chat/completions', 'file-1', '24h', \
               'validating', 1, 2); \
             INSERT INTO {{b}}_req (batch_id, ordinal, custom_id, request_id, state) \
             VALUES ('batch_1', 0, 'a', 'r0', 'pending'), ('batch_1', 1, 'b', 'r1', 'pending')"
        ),
    )
    .await;
    let failed = sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE UNIQUE INDEX CONCURRENTLY {order} ON {}_req (batch_id)",
        tables.batches
    )))
    .execute(&pg.pool)
    .await;
    assert!(failed.is_err(), "duplicate keys fail the build");
    let valid = || async {
        sqlx::query_scalar::<_, bool>(
            "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass($1)",
        )
        .bind(&order)
        .fetch_one(&pg.pool)
        .await
        .unwrap()
    };
    assert!(!valid().await, "the failed build leaves an invalid index");

    let report = migrations::apply(&pg.db, &tables).await.unwrap();
    assert_eq!(report.applied.len(), 5);
    assert!(valid().await);
    let definition: String = sqlx::query_scalar("SELECT pg_get_indexdef(to_regclass($1))")
        .bind(&order)
        .fetch_one(&pg.pool)
        .await
        .unwrap();
    assert!(definition.contains("prefix_hash"), "{definition}");
    assert!(!definition.contains("UNIQUE"), "{definition}");
}

/// Migrate a fresh pair, run `sql` against it, and return what
/// verification reports.
async fn drifted(pg: &Postgres, sql: &str) -> String {
    let tables = pg.migrated("drift").await;
    exec(&pg.pool, &tables, sql).await;
    let error = migrations::verify(&pg.db, &tables).await.unwrap_err();
    let MigrationError::Schema(SchemaError::Incompatible(message)) = &error else {
        panic!("expected Incompatible, got {error:?}");
    };
    let applied = migrations::apply(&pg.db, &tables).await.unwrap_err();
    assert!(
        matches!(
            applied,
            MigrationError::Schema(SchemaError::Incompatible(_))
        ),
        "the run checks the tables too: {applied:?}"
    );
    message
        .replace(tables.files.as_str(), "F")
        .replace(tables.batches.as_str(), "B")
}

#[tokio::test]
async fn tables_that_drift_from_their_contracts_fail_verification() {
    let pg = Postgres::start().await;
    let message = drifted(&pg, "ALTER TABLE {f} DROP COLUMN claim_token").await;
    assert!(
        message.contains("table 'F' is missing columns: claim_token"),
        "{message}"
    );
    let message = drifted(&pg, "ALTER TABLE {b} DROP COLUMN takeovers").await;
    assert!(
        message.contains("table 'B' is missing columns: takeovers"),
        "{message}"
    );
    let message = drifted(&pg, "ALTER TABLE {b}_req DROP COLUMN line_offset CASCADE").await;
    assert!(
        message.contains("table 'B_req' is missing columns: line_offset"),
        "{message}"
    );
    let message = drifted(
        &pg,
        "ALTER TABLE {b}_req DROP CONSTRAINT {b}_req_fkey; \
         ALTER TABLE {b} DROP CONSTRAINT {b}_pkey CASCADE; \
         ALTER TABLE {b} ADD CONSTRAINT {b}_pkey PRIMARY KEY (tenant_id, id)",
    )
    .await;
    assert!(
        message.contains("table 'B' has primary key (tenant_id, id), expected (id)"),
        "{message}"
    );
    let message = drifted(
        &pg,
        "CREATE UNIQUE INDEX {f}_name_uq ON {f} (tenant_id, filename)",
    )
    .await;
    assert!(
        message
            .contains("table 'F' has unexpected unique index 'F_name_uq' on (tenant_id, filename)"),
        "{message}"
    );
    let message = drifted(
        &pg,
        "CREATE UNIQUE INDEX {f}_store_binding_uq ON {f}_store_binding (store_id); \
         ALTER TABLE {f}_usage ADD PRIMARY KEY (tenant_id)",
    )
    .await;
    assert!(
        message.contains(
            "table 'F_store_binding' has unexpected unique index 'F_store_binding_uq' on (store_id)"
        ),
        "{message}"
    );
    assert!(
        message.contains("table 'F_usage' has primary key (tenant_id), expected ()"),
        "{message}"
    );
}

#[tokio::test]
async fn tables_without_a_history_or_an_earlier_version_are_not_adopted() {
    let pg = Postgres::start().await;
    let bare = fresh(&pg, "bare");
    exec(&pg.pool, &bare, "CREATE TABLE {f} (id TEXT PRIMARY KEY)").await;
    let error = migrations::apply(&pg.db, &bare).await.unwrap_err();
    assert!(
        matches!(error, MigrationError::Unrecognized(_)),
        "{error:?}"
    );
    assert!(error.to_string().contains("files group"), "{error}");
    assert!(
        !exists(&pg.pool, bare.batches.as_str()).await,
        "nothing is created"
    );

    let migrated = pg.migrated("shared").await;
    let sharing = SchemaTables {
        files: migrated.files.clone(),
        batches: fresh(&pg, "sharing").batches,
    };
    let error = migrations::status(&pg.db, &sharing).await.unwrap_err();
    assert!(
        matches!(error, MigrationError::Unrecognized(_)),
        "a files table migrated with another batches table: {error:?}"
    );

    let orphan = fresh(&pg, "orphan");
    exec(
        &pg.pool,
        &orphan,
        "CREATE TABLE {b}_req (batch_id TEXT); CREATE TABLE {b}_fin (batch_id TEXT); \
         CREATE TABLE {b}_wrk_version (version BIGINT); INSERT INTO {b}_wrk_version VALUES (2)",
    )
    .await;
    let error = migrations::apply(&pg.db, &orphan).await.unwrap_err();
    assert!(
        error.to_string().contains("without the batches table"),
        "{error}"
    );
}

#[tokio::test]
async fn the_longest_names_sharing_a_prefix_get_distinct_objects() {
    let pg = Postgres::start().await;
    let pair = |last: char| SchemaTables {
        files: files_table(&format!("{}{last}", "f".repeat(MAX_TABLE_NAME_LEN - 1))).unwrap(),
        batches: batches_table(&format!("{}{last}", "b".repeat(MAX_TABLE_NAME_LEN - 1))).unwrap(),
    };
    let (a, b) = (pair('a'), pair('b'));
    migrations::apply(&pg.db, &a).await.unwrap();
    migrations::apply(&pg.db, &b).await.unwrap();
    migrations::apply(&pg.db, &a).await.unwrap();
    let objects = |tables: SchemaTables| {
        let pool = pg.pool.clone();
        async move {
            sqlx::query_scalar::<_, String>(
                "SELECT relname::text FROM pg_class WHERE relname LIKE $1 OR relname LIKE $2",
            )
            .bind(format!("{}%", tables.files))
            .bind(format!("{}%", tables.batches))
            .fetch_all(&pool)
            .await
            .unwrap()
        }
    };
    let (a_objects, b_objects) = (objects(a).await, objects(b).await);
    assert_eq!(a_objects.len(), b_objects.len());
    assert!(a_objects.len() >= 20, "{a_objects:?}");
    for name in a_objects.iter().chain(&b_objects) {
        assert!(name.len() <= POSTGRES_MAX_IDENTIFIER_LEN, "{name}");
    }
    assert!(a_objects.iter().all(|name| !b_objects.contains(name)));
}

#[tokio::test]
async fn servers_older_than_13_are_refused() {
    let container = GenericImage::new("postgres", "12-alpine")
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .start()
        .await
        .unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let settings = PostgresSettings {
        ssl_mode: SslMode::Disable,
        ..PostgresSettings::new(Secret::new(format!(
            "postgres://postgres:postgres@{host}:{port}/postgres"
        )))
    };
    let mut connected = settings.connect().await;
    for _ in 0..60 {
        if connected.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        connected = settings.connect().await;
    }
    let db = connected.unwrap();
    let tables = SchemaTables {
        files: files_table("files_old").unwrap(),
        batches: batches_table("batches_old").unwrap(),
    };
    let error = migrations::apply(&db, &tables).await.unwrap_err();
    let MigrationError::Schema(SchemaError::UnsupportedServer { version_num }) = error else {
        panic!("expected UnsupportedServer, got {error:?}");
    };
    assert!((120_000..130_000).contains(&version_num), "{version_num}");
    assert!(
        !exists(db.pool(), HISTORY_TABLE).await,
        "nothing is created on an unsupported server"
    );
}
