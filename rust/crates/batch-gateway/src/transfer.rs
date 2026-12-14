//! Offline, drained Go/Rust state handoff. The journal prevents merging divergent
//! histories; catalog publication, quota accounting and write fences commit together.
mod convert;

use crate::config::Config;
use anyhow::Context as _;
use batch_gateway_config::services::open_store;
use batch_gateway_core::files::store::{FileStore, FileStoreError};
use futures::TryStreamExt as _;
use serde_json::Value;
use sqlx::{AssertSqlSafe, PgConnection};
use std::collections::BTreeMap;

/// Destination implementation.
#[derive(Clone, Copy, Debug, clap::ValueEnum, PartialEq, Eq)]
pub enum Destination {
    /// Go API, processor and GC.
    Go,
    /// Rust API, worker and GC.
    Rust,
}
impl Destination {
    fn name(self) -> &'static str {
        match self {
            Self::Go => "go",
            Self::Rust => "rust",
        }
    }
    fn source(self) -> &'static str {
        match self {
            Self::Go => "rust",
            Self::Rust => "go",
        }
    }
}

/// Explicit maintenance-window choices.
#[derive(Debug)]
pub struct Options {
    /// Destination implementation.
    pub to: Destination,
    /// Commit the handoff; otherwise validate and roll back.
    pub apply: bool,
    /// Acknowledge that Go does not enforce the Rust token budget.
    pub disable_batch_quota: bool,
    /// Conservative charge for Go work whose usage is unknown on return to Rust.
    pub unknown_usage_tokens: Option<u64>,
}

/// Result without tenant identities or credentials.
#[derive(Debug, serde::Serialize)]
pub struct Report {
    destination: &'static str,
    applied: bool,
    already_active: bool,
    files: usize,
    batches: usize,
    verified_bytes: u64,
    copied_objects: usize,
    quota_enforcement: &'static str,
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct InvalidState(String);

fn require(valid: bool, message: String) -> Result<(), InvalidState> {
    if valid {
        Ok(())
    } else {
        Err(InvalidState(message))
    }
}

type Rows = Vec<Value>;

/// Validate and optionally publish a drained handoff using the configured database
/// and shared byte store. Both implementations' schemas must already exist.
///
/// # Errors
/// Refuses active work, live database clients, divergent destinations, missing bytes,
/// unrepresentable records, unexpected schema versions, or unacknowledged quota changes.
pub async fn run(config: &Config, options: &Options) -> anyhow::Result<Report> {
    let settings = config.shared.validate(&config.api.limits)?;
    let store = open_store(&settings.services)?;
    let mut postgres = config.shared.postgres.clone();
    postgres.max_connections = 1;
    let db = postgres.connect().await?;
    let schema = batch_gateway_postgres::migrations::verify(&db, &settings.services.tables).await?;
    require(
        schema.database() == Some(batch_gateway_postgres::migrations::LATEST_MIGRATION),
        "handoff requires this binary's exact schema version".into(),
    )?;
    let f = settings.services.tables.files.to_string();
    let b = settings.services.tables.batches.to_string();
    require(
        f != "file_items" && b != "batch_items",
        "Go and Rust catalog names must differ".to_owned(),
    )?;
    let mut tx = db.pool().begin().await?;
    sqlx::raw_sql("SET LOCAL lock_timeout = '5s'; SET LOCAL statement_timeout = '0'; SET LOCAL batch_gateway.handoff = 'on'").execute(&mut *tx).await?;
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtext('batch-gateway-handoff'), hashtext(current_schema()))").fetch_one(&mut *tx).await?;
    require(locked, "another handoff is running".to_owned())?;
    let clients: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND backend_type = 'client backend'").fetch_one(&mut *tx).await?;
    require(
        clients == 0,
        format!(
            "stop every API, worker, GC and other database client before handoff ({clients} connections remain)"
        ),
    )?;
    let rust_tables = vec![
        f.clone(),
        b.clone(),
        format!("{f}_usage"),
        format!("{b}_quota"),
        format!("{b}_quota_history"),
        format!("{b}_req"),
        format!("{b}_fin"),
    ];
    let go_tables = vec![
        "file_items".to_owned(),
        "batch_items".to_owned(),
        "batch_entries".to_owned(),
        "batch_events".to_owned(),
    ];
    for table in rust_tables.iter().chain(go_tables.iter()) {
        sqlx::raw_sql(AssertSqlSafe(format!(
            "LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE NOWAIT"
        )))
        .execute(&mut *tx)
        .await
        .context("lock catalogs (initialize both schemas before handoff)")?;
    }
    for (table, expected) in [
        (
            "file_items",
            &[
                "id",
                "tenant_id",
                "expiry",
                "tags",
                "purpose",
                "spec",
                "status",
            ][..],
        ),
        (
            "batch_items",
            &[
                "id",
                "tenant_id",
                "expiry",
                "tags",
                "spec",
                "status",
                "processor_id",
                "priority",
                "epoch",
                "recovery_attempts",
                "resumable",
                "owner_lease_expires_at",
            ][..],
        ),
    ] {
        let columns: Vec<String> = sqlx::query_scalar("SELECT attname::text FROM pg_attribute WHERE attrelid=to_regclass($1) AND attnum>0 AND NOT attisdropped ORDER BY attname")
            .bind(table).fetch_all(&mut *tx).await?;
        let mut expected = expected.to_vec();
        expected.sort_unstable();
        require(
            columns.iter().map(String::as_str).eq(expected),
            format!("unsupported Go schema for {table}"),
        )?;
    }
    sqlx::raw_sql(JOURNAL).execute(&mut *tx).await?;
    let previous: Option<(String, String, String, String)> = sqlx::query_as("SELECT active_side, files_table, batches_table, store_id FROM batch_gateway_handoff WHERE singleton").fetch_optional(&mut *tx).await?;
    let already_active = previous.as_ref().is_some_and(|p| p.0 == options.to.name());
    if let Some((_, files, batches, identity)) = &previous {
        require(
            files == &f && batches == &b && identity == store.identity().as_str(),
            "handoff journal belongs to different catalogs or byte storage".to_owned(),
        )?;
    }
    let active_rust: bool = sqlx::query_scalar(AssertSqlSafe(format!("SELECT EXISTS(SELECT 1 FROM {b} WHERE status NOT IN ('completed','failed','expired','cancelled')) OR EXISTS(SELECT 1 FROM {f} WHERE state <> 'ready')"))).fetch_one(&mut *tx).await?;
    let active_go: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM batch_items WHERE status IS NULL OR status->>'status' IS NULL OR status->>'status' NOT IN ('completed','failed','expired','cancelled'))").fetch_one(&mut *tx).await?;
    require(
        !active_rust && !active_go,
        "drain all batches and finish Rust file cleanup before handoff".to_owned(),
    )?;
    let quota: bool = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT EXISTS(SELECT 1 FROM {b}_quota) OR EXISTS(SELECT 1 FROM {b}_quota_history)"
    )))
    .fetch_one(&mut *tx)
    .await?;
    require(
        options.to != Destination::Go || !quota || options.disable_batch_quota,
        "Go will not enforce the token budget; use --disable-batch-quota to acknowledge this policy change".to_owned(),
    )?;
    let destination_tables = if options.to == Destination::Go {
        &go_tables
    } else {
        &rust_tables
    };
    if !already_active {
        for table in destination_tables {
            if previous.is_some() {
                unchanged(&mut tx, table).await?;
            } else {
                let occupied: bool = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT EXISTS(SELECT 1 FROM {table})"
                )))
                .fetch_one(&mut *tx)
                .await?;
                require(
                    !occupied,
                    format!("destination table {table} is not empty and has no handoff baseline"),
                )?;
            }
        }
    }
    let source = if already_active {
        options.to.name()
    } else {
        options.to.source()
    };
    let (files_table, batches_table) = if source == "rust" {
        (f.as_str(), b.as_str())
    } else {
        ("file_items", "batch_items")
    };
    let files = rows(&mut tx, files_table).await?;
    let batches = rows(&mut tx, batches_table).await?;
    let mut report = Report {
        destination: options.to.name(),
        applied: false,
        already_active,
        files: files.len(),
        batches: batches.len(),
        verified_bytes: 0,
        copied_objects: 0,
        quota_enforcement: if options.to == Destination::Go {
            "disabled"
        } else {
            "configure the admitting Rust adapter"
        },
    };
    let mut converted_files = Vec::new();
    let mut owners = BTreeMap::new();
    for row in &files {
        let (mut converted, from, to, size) = convert::file(row, source)?;
        owners.insert(
            convert::text(row, "id")?.to_owned(),
            convert::text(row, "tenant_id")?.to_owned(),
        );
        let digest = digest(&store, &from, size)
            .await
            .context("verify source file")?;
        report.verified_bytes = report
            .verified_bytes
            .checked_add(size)
            .context("total byte count overflow")?;
        if !already_active && from != to {
            match digest_optional(&store, &to, size).await? {
                Some(other) => require(
                    digest == other,
                    "destination object differs; refusing to overwrite it".to_owned(),
                )?,
                None if options.apply => {
                    store.copy(&from, &to).await?;
                    require(
                        digest
                            == digest_optional(&store, &to, size)
                                .await?
                                .context("copy disappeared")?,
                        "copied file checksum differs".to_owned(),
                    )?;
                    report.copied_objects += 1;
                }
                None => report.copied_objects += 1,
            }
        }
        if source == "go" && !already_active {
            restore_fields(
                &mut tx,
                &f,
                row,
                &mut converted,
                &["owner_issuer", "owner_subject"],
            )
            .await?;
        }
        if source == "rust" && !already_active {
            restore_go_metadata(&mut tx, "file_items", row, &mut converted).await?;
        }
        converted_files.push(converted);
    }
    let mut converted_batches = Vec::new();
    for row in &batches {
        let mut converted = convert::batch(row, source, &owners)?;
        if source == "go" && !already_active {
            restore_fields(
                &mut tx,
                &b,
                row,
                &mut converted,
                &[
                    "owner_issuer",
                    "owner_subject",
                    "pass_through_headers",
                    "traceparent",
                    "tracestate",
                    "takeovers",
                    "last_progress_at",
                    "epoch",
                ],
            )
            .await?;
        } else if source == "rust" && !already_active {
            restore_go_metadata(&mut tx, "batch_items", row, &mut converted).await?;
        }
        converted_batches.push(converted);
    }
    if already_active {
        tx.rollback().await?;
        return Ok(report);
    }
    // Validate target rows in temporary tables even during dry runs. PostgreSQL
    // checks every existing type, NOT NULL and CHECK constraint before publication.
    let (tf, tb) = if options.to == Destination::Go {
        ("file_items", "batch_items")
    } else {
        (f.as_str(), b.as_str())
    };
    stage(&mut tx, "handoff_files", tf, &converted_files).await?;
    stage(&mut tx, "handoff_batches", tb, &converted_batches).await?;
    if options.to == Destination::Go {
        sqlx::raw_sql("DELETE FROM batch_events; DELETE FROM batch_entries; DELETE FROM batch_items; DELETE FROM file_items").execute(&mut *tx).await?;
    } else {
        // Keep settled charges even if Go GC removed their batch metadata.
        sqlx::raw_sql(AssertSqlSafe(format!("INSERT INTO {b}_quota_history SELECT * FROM {b}_quota ON CONFLICT (batch_id) DO NOTHING; DELETE FROM {b}_quota; DELETE FROM {b}; DELETE FROM {f}; DELETE FROM {f}_usage"))).execute(&mut *tx).await?;
    }
    sqlx::raw_sql(AssertSqlSafe(format!("INSERT INTO {tf} SELECT * FROM handoff_files; INSERT INTO {tb} SELECT * FROM handoff_batches"))).execute(&mut *tx).await?;
    if options.to == Destination::Rust {
        sqlx::raw_sql(AssertSqlSafe(format!("UPDATE {b} b SET last_progress_at=s.last_progress_at FROM handoff_batches s WHERE b.id=s.id; INSERT INTO {f}_usage (tenant_id, bytes) SELECT tenant_id, sum(bytes) FROM {f} GROUP BY tenant_id"))).execute(&mut *tx).await?;
        if quota {
            settle_go_period(&mut tx, &b, options.unknown_usage_tokens).await?;
        }
    }
    if options.to == Destination::Rust {
        sqlx::query("DELETE FROM batch_gateway_handoff_go_usage")
            .execute(&mut *tx)
            .await?;
    }
    for table in rust_tables.iter().chain(go_tables.iter()) {
        snapshot(&mut tx, table).await?;
    }
    sqlx::query("INSERT INTO batch_gateway_handoff (singleton, active_side, files_table, batches_table, store_id) VALUES (true,$1,$2,$3,$4) ON CONFLICT (singleton) DO UPDATE SET active_side=EXCLUDED.active_side, generation=batch_gateway_handoff.generation+1")
        .bind(options.to.name()).bind(&f).bind(&b).bind(store.identity().as_str()).execute(&mut *tx).await?;
    for (side, tables) in [("rust", &rust_tables), ("go", &go_tables)] {
        for table in tables {
            sqlx::raw_sql(AssertSqlSafe(format!("DROP TRIGGER IF EXISTS handoff_write_fence ON {table}; CREATE TRIGGER handoff_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON {table} FOR EACH STATEMENT EXECUTE FUNCTION batch_gateway_handoff_fence('{side}')"))).execute(&mut *tx).await?;
        }
    }
    if options.apply {
        tx.commit().await?;
        report.applied = true;
    } else {
        tx.rollback().await?;
    }
    Ok(report)
}

async fn rows(c: &mut PgConnection, table: &str) -> anyhow::Result<Rows> {
    Ok(sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT to_jsonb(t) FROM {table} t ORDER BY id"
    )))
    .fetch_all(c)
    .await?)
}
async fn unchanged(c: &mut PgConnection, table: &str) -> anyhow::Result<()> {
    let differs: bool = sqlx::query_scalar(AssertSqlSafe(format!("SELECT EXISTS((SELECT to_jsonb(t) FROM {table} t EXCEPT ALL SELECT data FROM batch_gateway_handoff_rows WHERE table_name=$1) UNION ALL (SELECT data FROM batch_gateway_handoff_rows WHERE table_name=$1 EXCEPT ALL SELECT to_jsonb(t) FROM {table} t))"))).bind(table).fetch_one(c).await?;
    require(
        !differs,
        format!(
            "inactive destination {table} changed since the last handoff; refusing to merge divergent state"
        ),
    )?;
    Ok(())
}
async fn snapshot(c: &mut PgConnection, table: &str) -> anyhow::Result<()> {
    sqlx::query("DELETE FROM batch_gateway_handoff_rows WHERE table_name=$1")
        .bind(table)
        .execute(&mut *c)
        .await?;
    sqlx::query(AssertSqlSafe(format!("INSERT INTO batch_gateway_handoff_rows(table_name, data) SELECT $1, to_jsonb(t) FROM {table} t"))).bind(table).execute(c).await?;
    Ok(())
}
async fn restore_fields(
    c: &mut PgConnection,
    table: &str,
    source: &Value,
    target: &mut Value,
    fields: &[&str],
) -> anyhow::Result<()> {
    let old: Option<Value> = sqlx::query_scalar(
        "SELECT data FROM batch_gateway_handoff_rows WHERE table_name=$1 AND data->>'id'=$2",
    )
    .bind(table)
    .bind(convert::text(source, "id")?)
    .fetch_optional(c)
    .await?;
    if let Some(old) = old {
        require(
            old.get("tenant_id") == source.get("tenant_id"),
            "an existing ID changed tenant ownership".to_owned(),
        )?;
        let target = target
            .as_object_mut()
            .context("target record must be an object")?;
        for &field in fields {
            if let Some(value) = old.get(field) {
                target.insert(field.into(), value.clone());
            }
        }
    }
    Ok(())
}
async fn restore_go_metadata(
    c: &mut PgConnection,
    table: &str,
    source: &Value,
    target: &mut Value,
) -> anyhow::Result<()> {
    let old: Option<Value> = sqlx::query_scalar(
        "SELECT data FROM batch_gateway_handoff_rows WHERE table_name=$1 AND data->>'id'=$2",
    )
    .bind(table)
    .bind(convert::text(source, "id")?)
    .fetch_optional(c)
    .await?;
    if let Some(old) = old {
        require(
            old.get("tenant_id") == source.get("tenant_id"),
            "an existing ID changed tenant ownership".to_owned(),
        )?;
        let target = target.as_object_mut().context("target must be an object")?;
        // Go's catalog expiry is GC retention, not the batch execution deadline.
        if table == "batch_items" {
            target.insert(
                "expiry".into(),
                old.get("expiry").cloned().unwrap_or(Value::from(0)),
            );
            // A terminal Go batch may never have received an execution deadline.
            if old
                .get("status")
                .and_then(|v| v.get("expires_at"))
                .is_none_or(Value::is_null)
                && let Some(status) = target.get_mut("status").and_then(Value::as_object_mut)
            {
                status.insert("expires_at".into(), Value::Null);
            }
        }
        for field in ["spec", "status", "tags"] {
            if let Some(mut retained) = old.get(field).and_then(Value::as_object).cloned() {
                if let Some(current) = target.get(field).and_then(Value::as_object) {
                    retained.extend(current.clone());
                }
                target.insert(field.into(), Value::Object(retained));
            }
        }
    }
    Ok(())
}
async fn stage(
    c: &mut PgConnection,
    stage: &str,
    target: &str,
    rows: &[Value],
) -> anyhow::Result<()> {
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE TEMP TABLE {stage} (LIKE {target} INCLUDING ALL) ON COMMIT DROP"
    )))
    .execute(&mut *c)
    .await?;
    for row in rows {
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {stage} SELECT * FROM jsonb_populate_record(NULL::{target}, $1)"
        )))
        .bind(row)
        .execute(&mut *c)
        .await
        .context("converted row violates destination schema")?;
    }
    Ok(())
}
async fn digest(store: &impl FileStore, key: &str, size: u64) -> anyhow::Result<[u8; 32]> {
    digest_optional(store, key, size)
        .await?
        .context("file object is missing")
}
async fn digest_optional(
    store: &impl FileStore,
    key: &str,
    expected: u64,
) -> anyhow::Result<Option<[u8; 32]>> {
    let mut stream = match store.read(key).await {
        Ok(s) => s,
        Err(FileStoreError::NotFound) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut hash = openssl::sha::Sha256::new();
    let mut size = 0_u64;
    while let Some(bytes) = stream.try_next().await? {
        size = size
            .checked_add(bytes.len() as u64)
            .context("file size overflow")?;
        require(size <= expected, "file exceeds catalog size".to_owned())?;
        hash.update(&bytes);
    }
    require(
        size == expected,
        "file size differs from catalog".to_owned(),
    )?;
    Ok(Some(hash.finish()))
}
async fn settle_go_period(
    c: &mut PgConnection,
    b: &str,
    unknown: Option<u64>,
) -> anyhow::Result<()> {
    let estimate = unknown.map(i64::try_from).transpose()?;
    if estimate.is_some_and(|n| n <= 0) {
        return Err(InvalidState("--unknown-usage-tokens must be positive".into()).into());
    }
    // The Go terminal journal also retains records removed by Go GC. Do not
    // retroactively bill Rust batches that were unmetered before the downgrade.
    let events: Vec<Value> = sqlx::query_scalar(
        "SELECT data FROM batch_gateway_handoff_go_usage u WHERE NOT EXISTS(SELECT 1 FROM batch_gateway_handoff_rows s WHERE s.table_name=$1 AND s.data->>'id'=u.batch_id)"
    ).bind(b).fetch_all(&mut *c).await?;
    for row in events {
        let status = row.get("status").context("Go usage event lacks status")?;
        let usage = status.get("usage").filter(|v| !v.is_null());
        let charged = if let Some(usage) = usage {
            let usage: batch_gateway_core::batches::contracts::BatchUsage =
                serde_json::from_value(usage.clone())?;
            require(
                usage.input_tokens.checked_add(usage.output_tokens) == Some(usage.total_tokens),
                "inconsistent Go usage total".to_owned(),
            )?;
            i64::try_from(usage.total_tokens)?
        } else if status.get("in_progress_at").is_none_or(Value::is_null) {
            0
        } else {
            estimate.context("Go-period batches lack usage; supply --unknown-usage-tokens for a conservative charge")?
        };
        let state = convert::text(status, "status")?;
        let settled = status
            .get(format!("{state}_at"))
            .and_then(Value::as_i64)
            .context("Go usage event lacks terminal time")?;
        sqlx::query(AssertSqlSafe(format!("INSERT INTO {b}_quota_history (batch_id,tenant_id,reserved_tokens,charged_tokens,settled_at) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (batch_id) DO NOTHING")))
            .bind(convert::text(&row,"id")?).bind(convert::text(&row,"tenant_id")?).bind(estimate.unwrap_or(1)).bind(charged).bind(settled).execute(&mut *c).await?;
    }
    Ok(())
}
const JOURNAL: &str = r#"
CREATE TABLE IF NOT EXISTS batch_gateway_handoff (
 singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK(singleton), active_side TEXT NOT NULL CHECK(active_side IN ('go','rust')),
 files_table TEXT NOT NULL, batches_table TEXT NOT NULL, store_id TEXT NOT NULL, generation BIGINT NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS batch_gateway_handoff_rows (table_name TEXT NOT NULL, data JSONB NOT NULL);
CREATE INDEX IF NOT EXISTS batch_gateway_handoff_rows_ix ON batch_gateway_handoff_rows(table_name,(data->>'id'));
CREATE TABLE IF NOT EXISTS batch_gateway_handoff_go_usage (batch_id TEXT PRIMARY KEY, data JSONB NOT NULL);
CREATE OR REPLACE FUNCTION batch_gateway_handoff_capture_go() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE payload JSONB;
BEGIN
 IF current_setting('batch_gateway.handoff', true) IS DISTINCT FROM 'on'
    AND EXISTS(SELECT 1 FROM batch_gateway_handoff WHERE active_side='go') THEN
  IF TG_OP='DELETE' THEN payload := to_jsonb(OLD); ELSE payload := to_jsonb(NEW); END IF;
  IF payload->'status'->>'status' IN ('completed','failed','expired','cancelled') THEN
   INSERT INTO batch_gateway_handoff_go_usage(batch_id,data) VALUES(payload->>'id',payload)
   ON CONFLICT(batch_id) DO UPDATE SET data=EXCLUDED.data;
  END IF;
 END IF;
 RETURN NULL;
END; $$;
DROP TRIGGER IF EXISTS handoff_usage_capture ON batch_items;
CREATE TRIGGER handoff_usage_capture AFTER INSERT OR UPDATE OR DELETE ON batch_items
 FOR EACH ROW EXECUTE FUNCTION batch_gateway_handoff_capture_go();
CREATE OR REPLACE FUNCTION batch_gateway_handoff_fence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('batch_gateway.handoff', true) IS DISTINCT FROM 'on'
    AND EXISTS(SELECT 1 FROM batch_gateway_handoff WHERE active_side <> TG_ARGV[0]) THEN
  RAISE EXCEPTION 'catalog is inactive after Go/Rust handoff' USING ERRCODE = '55000';
 END IF;
 RETURN NULL;
END; $$;
"#;
