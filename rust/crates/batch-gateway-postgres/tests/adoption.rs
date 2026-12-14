//! Adoption of the schemas builds before migrations created, against a real
//! Postgres: every combination of files (absent, 1, 2), batches (absent, 1,
//! 2, 3) and worker tables (absent, 1, 2) is seeded with rows, migrated, and
//! checked for kept rows, a filled usage ledger, retired version tables and
//! working catalogs. Also concurrent adoption, a rollback on a table that
//! breaks its contract, and versions this build cannot adopt.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::time::Duration;

use batch_gateway_core::{
    batches::{
        catalog::BatchCatalog as _,
        ledger::{BatchLedger as _, BatchRequestId, PrefixHash},
        model::{BatchId, BatchStatus},
        ownership::{BatchOwnership as _, WorkerId},
    },
    ids::OpensslRandom,
};
use batch_gateway_postgres::{
    batches::{PostgresBatchCatalog, schema::batches_table, worker::PostgresWorkerCatalog},
    files::{
        PostgresFileCatalog,
        schema::{files_table, usage_table},
    },
    migrations::{self, HISTORY_TABLE, LegacySchema, MIGRATIONS, MigrationError, SchemaTables},
    schema::SchemaError,
};
use common::{Postgres, fid, owner, test_store};
use sqlx::{AssertSqlSafe, PgPool};
use tokio::task::JoinSet;

/// The files table, its store binding and version table at schema version
/// 1, before the usage ledger; `{f}` is the files table.
const FILES_V1_DDL: &str = "\
CREATE TABLE IF NOT EXISTS {f} (
  id            TEXT   CONSTRAINT {f}_pkey PRIMARY KEY,
  tenant_id     TEXT   NOT NULL,
  owner_issuer  TEXT   NOT NULL,
  owner_subject TEXT   NOT NULL,
  storage_key   TEXT   NOT NULL CONSTRAINT {f}_storage_uq UNIQUE,
  filename      TEXT   NOT NULL,
  purpose       TEXT,
  state         TEXT   NOT NULL
                CHECK (state IN ('pending','ready','failed','deletion_pending')),
  bytes         BIGINT NOT NULL CHECK (bytes >= 0),
  created_at    BIGINT NOT NULL DEFAULT extract(epoch FROM now())::bigint,
  expires_at    BIGINT,
  lease_until   BIGINT NOT NULL DEFAULT extract(epoch FROM now())::bigint,
  claim_token   TEXT,
  charge_on_completion BOOLEAN NOT NULL DEFAULT false,
  abandon_at    BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS {f}_list_idx ON {f} (tenant_id, state, created_at, id);
CREATE INDEX IF NOT EXISTS {f}_expiry_idx ON {f} (expires_at) \
  WHERE state = 'ready' AND expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS {f}_pending_idx ON {f} (abandon_at) WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS {f}_lease_idx ON {f} (lease_until) \
  WHERE state IN ('failed', 'deletion_pending');
CREATE TABLE IF NOT EXISTS {f}_schema_version (version BIGINT CONSTRAINT {f}_ver_pkey PRIMARY KEY);
CREATE TABLE IF NOT EXISTS {f}_store_binding (\
  singleton BOOLEAN CONSTRAINT {f}_store_pkey PRIMARY KEY DEFAULT true CHECK (singleton), \
  store_id TEXT NOT NULL);
INSERT INTO {f}_schema_version (version) VALUES (1);
";

/// What version 2 added to version 1: the usage ledger, filled.
const FILES_V2_UPGRADE: &str = "\
CREATE TABLE IF NOT EXISTS {f}_usage (tenant_id TEXT NOT NULL, bytes BIGINT NOT NULL);
CREATE INDEX IF NOT EXISTS {f}_usage_idx ON {f}_usage (tenant_id);
INSERT INTO {f}_usage (tenant_id, bytes) \
  SELECT tenant_id, sum(bytes)::bigint FROM {f} GROUP BY tenant_id HAVING sum(bytes) <> 0;
UPDATE {f}_schema_version SET version = 2;
";

/// The batches table and its version table at schema version 1, before
/// the trace context columns; `{b}` is the batches table.
const BATCHES_V1_DDL: &str = "\
CREATE TABLE IF NOT EXISTS {b} (
  id                   TEXT   CONSTRAINT {b}_pkey PRIMARY KEY,
  tenant_id            TEXT   NOT NULL,
  owner_issuer         TEXT   NOT NULL,
  owner_subject        TEXT   NOT NULL,
  endpoint             TEXT   NOT NULL,
  input_file_id        TEXT   NOT NULL,
  completion_window    TEXT   NOT NULL,
  metadata             JSONB,
  output_expires_after BIGINT,
  pass_through_headers BYTEA,
  status               TEXT   NOT NULL
                       CHECK (status IN ('validating','failed','in_progress','finalizing',
                                         'completed','expired','cancelling','cancelled')),
  output_file_id       TEXT,
  error_file_id        TEXT,
  errors               JSONB  NOT NULL DEFAULT '[]',
  total_requests       BIGINT NOT NULL DEFAULT 0 CHECK (total_requests >= 0),
  completed_requests   BIGINT NOT NULL DEFAULT 0 CHECK (completed_requests >= 0),
  failed_requests      BIGINT NOT NULL DEFAULT 0 CHECK (failed_requests >= 0),
  created_at           BIGINT NOT NULL,
  expires_at           BIGINT NOT NULL,
  in_progress_at       BIGINT,
  finalizing_at        BIGINT,
  completed_at         BIGINT,
  failed_at            BIGINT,
  expired_at           BIGINT,
  cancelling_at        BIGINT,
  cancelled_at         BIGINT,
  worker_id            TEXT,
  epoch                BIGINT NOT NULL DEFAULT 0 CHECK (epoch >= 0),
  lease_expires_at     BIGINT,
  CHECK ((worker_id IS NULL) = (lease_expires_at IS NULL)),
  CHECK (expires_at >= created_at),
  CHECK (completed_requests + failed_requests <= total_requests),
  CHECK (status <> 'in_progress' OR in_progress_at IS NOT NULL),
  CHECK (status <> 'finalizing' OR finalizing_at IS NOT NULL),
  CHECK (status <> 'cancelling' OR cancelling_at IS NOT NULL),
  CHECK (status <> 'cancelled' OR (cancelling_at IS NOT NULL AND cancelled_at IS NOT NULL)),
  CHECK (status <> 'completed' OR completed_at IS NOT NULL),
  CHECK (status <> 'failed' OR failed_at IS NOT NULL),
  CHECK (status <> 'expired' OR expired_at IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS {b}_list_idx ON {b} (tenant_id, created_at, id);
CREATE INDEX IF NOT EXISTS {b}_claim_idx ON {b} ((COALESCE(lease_expires_at, 0)), expires_at) \
  WHERE status IN ('validating', 'in_progress', 'finalizing', 'cancelling');
CREATE TABLE IF NOT EXISTS {b}_schema_version (version BIGINT CONSTRAINT {b}_ver_pkey PRIMARY KEY);
INSERT INTO {b}_schema_version (version) VALUES (1);
";

/// What version 2 added to version 1: the trace context columns.
const BATCHES_V2_UPGRADE: &str = "\
ALTER TABLE {b} ADD COLUMN traceparent TEXT, ADD COLUMN tracestate TEXT;
ALTER TABLE {b} ADD CONSTRAINT {b}_trace_chk CHECK (tracestate IS NULL OR traceparent IS NOT NULL);
UPDATE {b} SET traceparent = 'kept' WHERE status = 'completed';
UPDATE {b}_schema_version SET version = 2;
";

/// What version 3 added to version 2: the takeover counter.
const BATCHES_V3_UPGRADE: &str = "\
ALTER TABLE {b} ADD COLUMN IF NOT EXISTS takeovers BIGINT NOT NULL DEFAULT 0 \
  CHECK (takeovers >= 0);
UPDATE {b}_schema_version SET version = 3;
";

/// The worker tables and their version table at schema version 1, before
/// the dispatch columns; `{b}` is the batches table.
const WORKER_V1_DDL: &str = "\
CREATE TABLE {b}_req (
  batch_id            TEXT    NOT NULL CONSTRAINT {b}_req_fkey REFERENCES {b} (id) ON DELETE CASCADE,
  ordinal             BIGINT  NOT NULL CHECK (ordinal >= 0),
  custom_id           TEXT    NOT NULL,
  request_id          TEXT    NOT NULL,
  model               TEXT,
  state               TEXT    NOT NULL CHECK (state IN ('pending','assigned','enqueued','done')),
  token               TEXT,
  attempts            INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  status_code         INTEGER CHECK (status_code BETWEEN 100 AND 599),
  response_request_id TEXT,
  body                BYTEA,
  body_key            TEXT,
  error_code          TEXT,
  error_message       TEXT,
  CONSTRAINT {b}_req_pkey PRIMARY KEY (batch_id, ordinal),
  CHECK (state <> 'pending' OR token IS NULL),
  CHECK (state NOT IN ('assigned','enqueued') OR token IS NOT NULL),
  CHECK ((state = 'done') = (status_code IS NOT NULL OR error_code IS NOT NULL)),
  CHECK (status_code IS NULL OR error_code IS NULL),
  CHECK ((status_code IS NULL) = (response_request_id IS NULL)),
  CHECK (status_code IS NULL OR ((body IS NULL) <> (body_key IS NULL))),
  CHECK (status_code IS NOT NULL OR (body IS NULL AND body_key IS NULL)),
  CHECK ((error_code IS NULL) = (error_message IS NULL))
);
CREATE TABLE {b}_fin (
  batch_id   TEXT   NOT NULL CONSTRAINT {b}_fin_fkey REFERENCES {b} (id) ON DELETE CASCADE,
  epoch      BIGINT NOT NULL CHECK (epoch > 0),
  started_at BIGINT NOT NULL,
  CONSTRAINT {b}_fin_pkey PRIMARY KEY (batch_id, epoch)
);
CREATE INDEX {b}_req_disp_idx ON {b}_req (batch_id, state, ordinal) WHERE state <> 'done';
CREATE INDEX {b}_req_tok_idx ON {b}_req (request_id, token);
CREATE TABLE {b}_wrk_version (version BIGINT CONSTRAINT {b}_wrk_ver_pkey PRIMARY KEY);
INSERT INTO {b}_wrk_version (version) VALUES (1);
";

/// What version 2 added to version 1: the dispatch columns, and the order
/// index every start of that build created.
const WORKER_V2_UPGRADE: &str = "\
ALTER TABLE {b}_req \
  ADD COLUMN IF NOT EXISTS prefix_hash BIGINT NOT NULL DEFAULT 4294967295 \
  CHECK (prefix_hash BETWEEN 0 AND 4294967295), \
  ADD COLUMN IF NOT EXISTS line_offset BIGINT CHECK (line_offset >= 0), \
  ADD COLUMN IF NOT EXISTS line_length BIGINT CHECK (line_length >= 0);
ALTER TABLE {b}_req ADD CONSTRAINT {b}_req_span_chk \
  CHECK ((line_offset IS NULL) = (line_length IS NULL));
CREATE INDEX IF NOT EXISTS {b}_req_ord_idx ON {b}_req \
  (batch_id, state, (COALESCE(model, '') COLLATE \"C\"), prefix_hash, ordinal) \
  WHERE state IN ('pending', 'assigned');
UPDATE {b}_wrk_version SET version = 2;
";

/// The per-tenant byte totals of the seeded files.
const SEEDED_LEDGER: [(&str, i64); 2] = [("t1", 440), ("t3", 900)];

fn bid(n: u32) -> BatchId {
    format!("batch_{n:032x}").parse().unwrap()
}

fn pair(pg: &Postgres, prefix: &str) -> SchemaTables {
    SchemaTables {
        files: files_table(&pg.table_name(&format!("{prefix}_f"))).unwrap(),
        batches: batches_table(&pg.table_name(&format!("{prefix}_b"))).unwrap(),
    }
}

async fn exec(pool: &PgPool, tables: &SchemaTables, sql: &str) {
    sqlx::raw_sql(AssertSqlSafe(
        sql.replace("{f}", tables.files.as_str())
            .replace("{b}", tables.batches.as_str()),
    ))
    .execute(pool)
    .await
    .unwrap();
}

async fn exists(pool: &PgPool, name: &str) -> bool {
    sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(name)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn count(pool: &PgPool, table: &str) -> i64 {
    sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Files at `version` with ten rows across tenants in every state, bound
/// to [`test_store`].
async fn seed_files(pool: &PgPool, tables: &SchemaTables, version: i64) {
    exec(pool, tables, FILES_V1_DDL).await;
    exec(
        pool,
        tables,
        &format!(
            "INSERT INTO {{f}}_store_binding (store_id) VALUES ('{}')",
            test_store().as_str()
        ),
    )
    .await;
    let rows: [(&str, &str, &str, i64, bool); 10] = [
        ("t1", "pending", "", 100, false),
        ("t1", "ready", "batch", 40, false),
        ("t1", "failed", "", 30, false),
        ("t1", "deletion_pending", "user_data", 20, false),
        ("t1", "pending", "", 0, true),
        ("t1", "ready", "batch_output", 250, true),
        ("t2", "ready", "batch", 0, false),
        ("t2", "failed", "", 0, false),
        ("t3", "ready", "batch", 500, false),
        ("t3", "deletion_pending", "batch_output", 400, true),
    ];
    for (n, (tenant, state, purpose, bytes, on_completion)) in (1_u32..).zip(rows) {
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {} (id, tenant_id, owner_issuer, owner_subject, storage_key, \
             filename, purpose, state, bytes, charge_on_completion, abandon_at) \
             VALUES ($1, $2, 'issuer', 'alice', $3, 'f.jsonl', NULLIF($4, ''), $5, $6, $7, \
                     extract(epoch FROM now())::bigint + 900)",
            tables.files
        )))
        .bind(fid(n).as_str())
        .bind(tenant)
        .bind(format!("key-{}", fid(n)))
        .bind(purpose)
        .bind(state)
        .bind(bytes)
        .bind(on_completion)
        .execute(pool)
        .await
        .unwrap();
    }
    if version >= 2 {
        exec(pool, tables, FILES_V2_UPGRADE).await;
    }
}

/// Batches at `version` holding a validating and an in-progress batch,
/// unowned, and a completed one.
async fn seed_batches(pool: &PgPool, tables: &SchemaTables, version: i64) {
    exec(pool, tables, BATCHES_V1_DDL).await;
    exec(
        pool,
        tables,
        &format!(
            "INSERT INTO {{b}} (id, tenant_id, owner_issuer, owner_subject, endpoint, input_file_id, \
                               completion_window, pass_through_headers, status, created_at, \
                               expires_at, in_progress_at, completed_at, total_requests, \
                               completed_requests) VALUES \
             ('{one}', 't1', 'i', 'alice', '/v1/chat/completions', 'file-{f:032x}', '24h', \
              '\\x7365616c6564', 'validating', 100, 4000000000, NULL, NULL, 0, 0), \
             ('{two}', 't1', 'i', 'alice', '/v1/chat/completions', 'file-{f:032x}', '24h', \
              '\\x7365616c6564', 'in_progress', 101, 4000000001, 102, NULL, 3, 1), \
             ('{three}', 't1', 'i', 'alice', '/v1/chat/completions', 'file-{f:032x}', '24h', \
              NULL, 'completed', 50, 50 + 86400, 51, 52, 1, 1)",
            one = bid(1),
            two = bid(2),
            three = bid(3),
            f = 9
        ),
    )
    .await;
    if version >= 2 {
        exec(pool, tables, BATCHES_V2_UPGRADE).await;
    }
    if version >= 3 {
        exec(pool, tables, BATCHES_V3_UPGRADE).await;
    }
}

/// Worker tables at `version` holding three lines of the in-progress
/// batch: two pending, the first naming model `m`, and one done.
async fn seed_worker(pool: &PgPool, tables: &SchemaTables, version: i64) {
    exec(pool, tables, WORKER_V1_DDL).await;
    exec(
        pool,
        tables,
        &format!(
            "INSERT INTO {{b}}_req (batch_id, ordinal, custom_id, request_id, model, state, \
                                   status_code, response_request_id, body) VALUES \
             ('{two}', 0, 'a', '{a}', 'm', 'pending', NULL, NULL, NULL), \
             ('{two}', 1, 'b', '{b}', NULL, 'pending', NULL, NULL, NULL), \
             ('{two}', 2, 'c', '{c}', NULL, 'done', 200, 'r', '\\x7b7d')",
            two = bid(2),
            a = BatchRequestId::derive(&bid(2), "a"),
            b = BatchRequestId::derive(&bid(2), "b"),
            c = BatchRequestId::derive(&bid(2), "c"),
        ),
    )
    .await;
    if version >= 2 {
        exec(pool, tables, WORKER_V2_UPGRADE).await;
    }
}

async fn seed(pool: &PgPool, tables: &SchemaTables, legacy: LegacySchema) {
    if let Some(version) = legacy.files {
        seed_files(pool, tables, version).await;
    }
    if let Some(version) = legacy.batches {
        seed_batches(pool, tables, version).await;
    }
    if let Some(version) = legacy.worker {
        seed_worker(pool, tables, version).await;
    }
}

/// Every combination of table groups and versions builds before
/// migrations could leave behind, the empty one excluded.
fn matrix() -> Vec<LegacySchema> {
    let mut all = Vec::new();
    for files in [None, Some(1), Some(2)] {
        for batches in [None, Some(1), Some(2), Some(3)] {
            let workers: &[Option<i64>] = if batches.is_some() {
                &[None, Some(1), Some(2)]
            } else {
                &[None]
            };
            for &worker in workers {
                if files.is_some() || batches.is_some() {
                    all.push(LegacySchema {
                        files,
                        batches,
                        worker,
                    });
                }
            }
        }
    }
    all
}

/// Check that `legacy` was adopted into `tables` keeping every row, and
/// that the catalogs work over the result.
async fn assert_adopted(pg: &Postgres, tables: &SchemaTables, legacy: LegacySchema) {
    let (files, batches) = (&tables.files, &tables.batches);
    for version_table in [
        format!("{files}_schema_version"),
        format!("{batches}_schema_version"),
        format!("{batches}_wrk_version"),
    ] {
        assert!(
            !exists(&pg.pool, &version_table).await,
            "{legacy}: {version_table}"
        );
    }
    let history: Vec<(i32, Option<String>)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT number, adopted_from FROM {HISTORY_TABLE} \
         WHERE files_table = $1 AND batches_table = $2 ORDER BY number"
    )))
    .bind(files.as_str())
    .bind(batches.as_str())
    .fetch_all(&pg.pool)
    .await
    .unwrap();
    assert_eq!(
        history,
        [
            (1, Some(legacy.to_string())),
            (2, None),
            (3, None),
            (4, None),
            (5, None),
            (6, None)
        ]
    );
    migrations::check(&pg.db, tables).await.unwrap();
    assert!(
        migrations::verify(&pg.db, tables)
            .await
            .unwrap()
            .is_current()
    );

    let ledger: Vec<(String, i64)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT tenant_id, bytes FROM {} ORDER BY tenant_id",
        usage_table(files)
    )))
    .fetch_all(&pg.pool)
    .await
    .unwrap();
    let file_catalog = PostgresFileCatalog::new(pg.db.clone(), files.clone(), 1_000, &test_store())
        .await
        .unwrap();
    if legacy.files.is_some() {
        assert_eq!(count(&pg.pool, files.as_str()).await, 10, "{legacy}");
        let expected: Vec<(String, i64)> = SEEDED_LEDGER
            .iter()
            .map(|(tenant, bytes)| ((*tenant).to_owned(), *bytes))
            .collect();
        assert_eq!(ledger, expected, "{legacy}: filled once");
        pg.assert_ledger_matches_rows(&file_catalog).await;
    } else {
        assert_eq!(count(&pg.pool, files.as_str()).await, 0);
        assert_eq!(ledger, []);
    }

    let catalog = PostgresBatchCatalog::new(pg.db.clone(), batches.clone());
    let worker = PostgresWorkerCatalog::new(pg.db.clone(), batches.clone());
    if let Some(version) = legacy.batches {
        let alice = owner("t1", "alice");
        for (n, status) in [
            (1, BatchStatus::Validating),
            (2, BatchStatus::InProgress),
            (3, BatchStatus::Completed),
        ] {
            let kept = catalog.get(&alice, &bid(n)).await.unwrap().unwrap();
            assert_eq!(kept.status, status, "{legacy}: batch {n}");
        }
        let kept: Vec<(Option<String>, i64)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT traceparent, takeovers FROM {batches} ORDER BY id"
        )))
        .fetch_all(&pg.pool)
        .await
        .unwrap();
        let completed_trace = (version >= 2).then(|| "kept".to_owned());
        assert_eq!(
            kept,
            [(None, 0), (None, 0), (completed_trace, 0)],
            "{legacy}"
        );
        let me = WorkerId::generate(&OpensslRandom).unwrap();
        let mut claimed: Vec<BatchId> = worker
            .claim(&me, Duration::from_secs(60), 10)
            .await
            .unwrap()
            .into_iter()
            .map(|owned| owned.info.id)
            .collect();
        claimed.sort();
        assert_eq!(claimed, [bid(1), bid(2)], "{legacy}");
    } else {
        assert_eq!(count(&pg.pool, batches.as_str()).await, 0);
    }
    if legacy.worker.is_some() {
        let lines: Vec<(u64, Option<String>, PrefixHash)> = worker
            .dispatchable(&bid(2), None, 10)
            .await
            .unwrap()
            .into_iter()
            .map(|line| (line.ordinal, line.model, line.prefix_hash))
            .collect();
        assert_eq!(
            lines,
            [
                (1, None, PrefixHash::NONE),
                (0, Some("m".to_owned()), PrefixHash::NONE)
            ],
            "{legacy}"
        );
        assert_eq!(count(&pg.pool, &format!("{batches}_req")).await, 3);
    } else {
        assert_eq!(count(&pg.pool, &format!("{batches}_req")).await, 0);
    }
}

#[tokio::test]
async fn every_earlier_schema_is_adopted_without_losing_rows() {
    let pg = Postgres::start().await;
    let cases = matrix();
    assert_eq!(cases.len(), 29);
    for (n, legacy) in cases.into_iter().enumerate() {
        let tables = pair(&pg, &format!("m{n}"));
        seed(&pg.pool, &tables, legacy).await;
        let status = migrations::status(&pg.db, &tables).await.unwrap();
        assert_eq!(status.legacy, Some(legacy));
        assert!(status.applied.is_empty());
        let report = migrations::apply(&pg.db, &tables).await.unwrap();
        assert_eq!(report.adopted, Some(legacy));
        assert_eq!(
            report
                .applied
                .iter()
                .map(|migration| migration.number)
                .collect::<Vec<_>>(),
            [
                MIGRATIONS[1].number,
                MIGRATIONS[2].number,
                MIGRATIONS[3].number,
                MIGRATIONS[4].number,
                MIGRATIONS[5].number
            ],
            "{legacy}: the baseline is recorded, not run"
        );
        assert_adopted(&pg, &tables, legacy).await;
        let again = migrations::apply(&pg.db, &tables).await.unwrap();
        assert_eq!(again.adopted, None);
        assert!(again.applied.is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_runs_adopt_once() {
    let pg = Postgres::start().await;
    let tables = pair(&pg, "concurrent");
    let legacy = LegacySchema {
        files: Some(1),
        batches: Some(1),
        worker: Some(1),
    };
    seed(&pg.pool, &tables, legacy).await;
    let mut tasks = JoinSet::new();
    for _ in 0..4 {
        let (db, tables) = (pg.db.clone(), tables.clone());
        tasks.spawn(async move { migrations::apply(&db, &tables).await });
    }
    let mut adopted = 0;
    while let Some(result) = tasks.join_next().await {
        adopted += usize::from(result.unwrap().unwrap().adopted.is_some());
    }
    assert_eq!(adopted, 1);
    assert_adopted(&pg, &tables, legacy).await;
}

#[tokio::test]
async fn an_earlier_schema_that_breaks_its_contract_is_left_untouched() {
    let pg = Postgres::start().await;
    let tables = pair(&pg, "broken");
    let legacy = LegacySchema {
        files: Some(1),
        batches: Some(2),
        worker: None,
    };
    seed(&pg.pool, &tables, legacy).await;
    exec(&pg.pool, &tables, "ALTER TABLE {b} DROP COLUMN metadata").await;
    let error = migrations::apply(&pg.db, &tables).await.unwrap_err();
    let MigrationError::Schema(SchemaError::Incompatible(message)) = &error else {
        panic!("expected Incompatible, got {error:?}");
    };
    assert!(message.contains("missing columns: metadata"), "{message}");
    assert!(exists(&pg.pool, &format!("{}_schema_version", tables.files)).await);
    assert!(
        !exists(&pg.pool, &usage_table(&tables.files)).await,
        "rolled back"
    );
    assert!(!exists(&pg.pool, &format!("{}_req", tables.batches)).await);
    assert_eq!(
        migrations::status(&pg.db, &tables).await.unwrap().legacy,
        Some(legacy)
    );
}

#[tokio::test]
async fn versions_this_build_does_not_know_are_not_adopted() {
    let pg = Postgres::start().await;
    for (prefix, sql, table) in [
        (
            "future_f",
            "UPDATE {f}_schema_version SET version = 3",
            "_f",
        ),
        (
            "future_b",
            "UPDATE {b}_schema_version SET version = 4",
            "_b",
        ),
        ("future_w", "UPDATE {b}_wrk_version SET version = 3", "_b"),
    ] {
        let tables = pair(&pg, prefix);
        seed(
            &pg.pool,
            &tables,
            LegacySchema {
                files: Some(2),
                batches: Some(3),
                worker: Some(2),
            },
        )
        .await;
        exec(&pg.pool, &tables, sql).await;
        let error = migrations::apply(&pg.db, &tables).await.unwrap_err();
        let MigrationError::LegacyVersion { table: found, .. } = &error else {
            panic!("expected LegacyVersion, got {error:?}");
        };
        assert!(found.contains(table), "{found}");
        assert!(
            migrations::check(&pg.db, &tables).await.is_err(),
            "nothing recorded"
        );
    }
    let tables = pair(&pg, "two_rows");
    seed_files(&pg.pool, &tables, 2).await;
    exec(
        &pg.pool,
        &tables,
        "INSERT INTO {f}_schema_version VALUES (1)",
    )
    .await;
    let error = migrations::status(&pg.db, &tables).await.unwrap_err();
    assert!(error.to_string().contains("holds 2 versions"), "{error}");
}
