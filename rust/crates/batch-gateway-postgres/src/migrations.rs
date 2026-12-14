//! Numbered schema migrations of one pair of configured tables, the runner
//! that applies them, the adoption of schemas created by builds before
//! migrations, and the version check serving processes run at start.
//!
//! [`MIGRATIONS`] is one ordered list. Every applied migration has a row in
//! [`HISTORY_TABLE`], keyed by the files table, the batches table and the
//! migration number, holding its name, the SHA-256 checksum of its rendered
//! steps, the [`min_compatible`](AppliedMigration::min_compatible) schema
//! number and when it was applied.
//!
//! A binary supports the schema numbers up to [`LATEST_MIGRATION`]. It
//! accepts a database at its own number, and a database at a higher number
//! whose `min_compatible` is at most its own, which holds while every newer
//! migration is [`Compatibility::Compatible`]. A database at a lower number
//! needs [`apply`] first.

mod adopt;
mod history;
#[cfg(test)]
mod lint;

use std::{fmt, time::Duration};

use sqlx::{AssertSqlSafe, Connection as _, PgConnection, Row as _};

use crate::{
    batches::{schema as batch_schema, worker::schema as worker_schema},
    files::schema as file_schema,
    pool::Database,
    schema::{ExpectedTable, SchemaError, TableName, check_server_version, validate_tables},
};

/// The table recording every applied migration of every pair of tables in
/// the current schema.
pub const HISTORY_TABLE: &str = "batch_gateway_migrations";

/// The highest migration number this binary knows.
pub const LATEST_MIGRATION: MigrationNumber = MigrationNumber(6);

/// The advisory lock key of a migration run, with the current schema as the
/// second key.
const MIGRATION_LOCK: &str = "batch-gateway-migrate";

/// Time between attempts to take the migration lock.
const LOCK_RETRY: Duration = Duration::from_millis(250);

/// Attempts to take the migration lock between two log lines.
const LOCK_LOG_EVERY: u32 = 40;

/// The SQLSTATE of a missing relation.
const UNDEFINED_TABLE: &str = "42P01";

/// The files and batches tables a gateway is configured with; every other
/// table derives from them. Migrations apply to the pair.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct SchemaTables {
    /// The files table.
    pub files: TableName,
    /// The batches table.
    pub batches: TableName,
}

/// The number of a migration: the first is 1, each next one is one higher.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct MigrationNumber(i32);

impl MigrationNumber {
    /// The number.
    #[must_use]
    pub const fn get(self) -> i32 {
        self.0
    }
}

impl fmt::Display for MigrationNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:04}", self.0)
    }
}

/// Whether binaries built before a migration keep working after it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Compatibility {
    /// Additive: every binary that works against the schema before the
    /// migration keeps working against the schema after it.
    Compatible,
    /// Binaries built before the migration must not run against the schema
    /// after it.
    Breaking,
}

/// How a migration is applied.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Execution {
    /// Every step and the history row in one transaction.
    Transaction,
    /// Each step on its own, then the history row. Every step is
    /// idempotent, so a failed run is repeated whole.
    Autocommit,
}

/// One step of a migration, rendered for a pair of tables.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Step {
    /// A SQL statement.
    Sql(String),
    /// `CREATE INDEX CONCURRENTLY <index> <definition>`, skipped when a
    /// valid index of that name exists and rebuilt when an invalid one does.
    CreateIndexConcurrently {
        /// The index name.
        index: String,
        /// The definition after the name, from `ON`.
        definition: String,
    },
}

/// A numbered schema migration.
#[derive(Clone, Copy, Debug)]
pub struct Migration {
    /// Its number.
    pub number: MigrationNumber,
    /// Its name, unique among migrations.
    pub name: &'static str,
    /// Whether binaries built before it keep working after it.
    pub compatibility: Compatibility,
    /// How it is applied.
    pub execution: Execution,
    /// Its steps for a pair of tables.
    steps: fn(&SchemaTables) -> Vec<Step>,
}

impl Migration {
    /// The steps for `tables`.
    #[must_use]
    pub fn steps(&self, tables: &SchemaTables) -> Vec<Step> {
        (self.steps)(tables)
    }

    /// The checksum of the steps for `tables`.
    #[must_use]
    pub fn checksum(&self, tables: &SchemaTables) -> Checksum {
        Checksum::of(&self.steps(tables))
    }
}

/// Every migration, in order.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        number: MigrationNumber(1),
        name: "baseline",
        compatibility: Compatibility::Breaking,
        execution: Execution::Transaction,
        steps: baseline,
    },
    Migration {
        number: MigrationNumber(2),
        name: "ledger_dispatch_order_index",
        compatibility: Compatibility::Compatible,
        execution: Execution::Autocommit,
        steps: ledger_dispatch_order_index,
    },
    Migration {
        number: MigrationNumber(3),
        name: "durable_progress_timestamps",
        compatibility: Compatibility::Compatible,
        execution: Execution::Transaction,
        steps: crate::progress::migration,
    },
    Migration {
        number: MigrationNumber(4),
        name: "batch_usage",
        compatibility: Compatibility::Compatible,
        execution: Execution::Transaction,
        steps: batch_usage,
    },
    Migration {
        number: MigrationNumber(5),
        name: "batch_quota",
        compatibility: Compatibility::Compatible,
        execution: Execution::Transaction,
        steps: crate::batches::quota::migration,
    },
    Migration {
        number: MigrationNumber(6),
        name: "batch_quota_history",
        // Older quota readers would omit preserved Go-period charges.
        compatibility: Compatibility::Breaking,
        execution: Execution::Transaction,
        steps: crate::batches::quota::history_migration,
    },
];

/// Usage is nullable so historical rows and older writers remain compatible.
fn batch_usage(tables: &SchemaTables) -> Vec<Step> {
    vec![Step::Sql(format!(
        "ALTER TABLE {} ADD COLUMN usage JSONB",
        tables.batches
    ))]
}

/// Migration 1: the files table, its store binding and usage ledger, the
/// batches table and its worker tables, with every index but the dispatch
/// order index.
fn baseline(tables: &SchemaTables) -> Vec<Step> {
    [
        file_schema::table_ddl(&tables.files),
        file_schema::usage_ddl(&tables.files),
        batch_schema::table_ddl(&tables.batches),
        worker_schema::table_ddl(&tables.batches),
    ]
    .concat()
    .into_iter()
    .map(Step::Sql)
    .collect()
}

/// Migration 2: the ledger index behind the dispatch order, built without
/// blocking writes.
fn ledger_dispatch_order_index(tables: &SchemaTables) -> Vec<Step> {
    let (index, definition) = worker_schema::order_index(&tables.batches);
    vec![Step::CreateIndexConcurrently { index, definition }]
}

/// The SHA-256 checksum of a migration's rendered steps, as lowercase hex.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Checksum(String);

impl Checksum {
    /// The checksum of `steps`.
    fn of(steps: &[Step]) -> Self {
        let mut hasher = openssl::sha::Sha256::new();
        for step in steps {
            match step {
                Step::Sql(sql) => {
                    hasher.update(b"sql\0");
                    hasher.update(sql.as_bytes());
                }
                Step::CreateIndexConcurrently { index, definition } => {
                    hasher.update(b"index\0");
                    hasher.update(index.as_bytes());
                    hasher.update(b"\0");
                    hasher.update(definition.as_bytes());
                }
            }
            hasher.update(b"\0");
        }
        Self(
            hasher
                .finish()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        )
    }

    /// The checksum as lowercase hex.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Checksum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A row of [`HISTORY_TABLE`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AppliedMigration {
    /// The migration number.
    pub number: MigrationNumber,
    /// The migration name.
    pub name: String,
    /// The checksum of its steps when it was applied, as lowercase hex.
    pub checksum: String,
    /// The lowest schema number a binary may support and still run against
    /// the schema as of this migration.
    pub min_compatible: MigrationNumber,
    /// The schema of builds before migrations this row was adopted from,
    /// when the migration was recorded without running.
    pub adopted_from: Option<String>,
    /// When it was applied, as RFC 3339 UTC.
    pub applied_at: String,
}

/// The versions of the tables a build before migrations left behind; `None`
/// is a table group that does not exist.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LegacySchema {
    /// The files table group.
    pub files: Option<i64>,
    /// The batches table.
    pub batches: Option<i64>,
    /// The worker tables.
    pub worker: Option<i64>,
}

impl fmt::Display for LegacySchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let part =
            |version: Option<i64>| version.map_or_else(|| "absent".to_owned(), |v| v.to_string());
        write!(
            f,
            "files {}, batches {}, worker {}",
            part(self.files),
            part(self.batches),
            part(self.worker)
        )
    }
}

/// The migration state of a pair of tables.
#[derive(Clone, Debug)]
pub struct SchemaStatus {
    /// Every applied migration, in order, including any this binary does
    /// not know.
    pub applied: Vec<AppliedMigration>,
    /// The migrations of this binary not applied yet, in order.
    pub pending: Vec<&'static Migration>,
    /// The schema of builds before migrations, when the history is empty
    /// and such tables exist; [`apply`] adopts it.
    pub legacy: Option<LegacySchema>,
}

impl SchemaStatus {
    /// The highest applied migration number.
    #[must_use]
    pub fn database(&self) -> Option<MigrationNumber> {
        self.applied.last().map(|applied| applied.number)
    }

    /// Whether nothing is left to apply or adopt.
    #[must_use]
    pub fn is_current(&self) -> bool {
        self.pending.is_empty() && self.legacy.is_none()
    }
}

/// What [`apply`] did.
#[derive(Clone, Debug)]
pub struct MigrationReport {
    /// The schema of builds before migrations that was adopted, if any.
    pub adopted: Option<LegacySchema>,
    /// The migrations applied by this run, in order.
    pub applied: Vec<&'static Migration>,
    /// The state after the run.
    pub status: SchemaStatus,
}

/// Migrations could not be read, applied or verified.
#[derive(Debug, thiserror::Error)]
pub enum MigrationError {
    /// A statement failed.
    #[error("migration statement failed")]
    Database(#[source] sqlx::Error),
    /// The server is too old, or a table does not match its contract.
    #[error(transparent)]
    Schema(SchemaError),
    /// An applied migration differs from the one this binary has.
    #[error(
        "migration {number} was applied as `{stored_name}` with checksum {stored_checksum}, \
         but this binary has `{name}` with checksum {checksum}"
    )]
    Modified {
        /// The migration number.
        number: MigrationNumber,
        /// The recorded name.
        stored_name: String,
        /// The recorded checksum.
        stored_checksum: String,
        /// This binary's name.
        name: &'static str,
        /// This binary's checksum.
        checksum: Checksum,
    },
    /// The history skips a number.
    #[error("migration history has {found} where {expected} was expected")]
    HistoryGap {
        /// The number expected at this position.
        expected: MigrationNumber,
        /// The number found.
        found: MigrationNumber,
    },
    /// The database has migrations this binary does not know, and one of
    /// them is breaking for it.
    #[error(
        "the database schema is at migration {database} and needs a binary supporting migration \
         {min_compatible} or newer; this binary supports up to {supported}"
    )]
    TooNew {
        /// The highest applied migration.
        database: MigrationNumber,
        /// Its minimum compatible schema number.
        min_compatible: MigrationNumber,
        /// [`LATEST_MIGRATION`].
        supported: MigrationNumber,
    },
    /// A table of builds before migrations carries a version this binary
    /// cannot adopt.
    #[error("table `{table}` holds version {version}, which this binary cannot adopt")]
    LegacyVersion {
        /// The version table.
        table: String,
        /// The stored version.
        version: i64,
    },
    /// The tables exist but match neither the history nor a schema of
    /// builds before migrations.
    #[error("cannot adopt the existing tables: {0}")]
    Unrecognized(String),
    /// A transactional migration has a step that cannot run in a
    /// transaction.
    #[error("migration {0} builds an index concurrently inside a transaction")]
    ConcurrentIndexInTransaction(MigrationNumber),
}

impl From<sqlx::Error> for MigrationError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

impl From<SchemaError> for MigrationError {
    fn from(error: SchemaError) -> Self {
        Self::Schema(error)
    }
}

/// The schema version a serving process found acceptable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SchemaVersion {
    /// The highest applied migration.
    pub database: MigrationNumber,
    /// Its minimum compatible schema number.
    pub min_compatible: MigrationNumber,
}

/// The schema does not suit this binary.
#[derive(Debug, thiserror::Error)]
pub enum SchemaCheckError {
    /// A completed handoff made the Go catalogs authoritative.
    #[error("Rust catalogs are inactive after handoff to Go")]
    HandoffToGo,
    /// No migration is recorded for the tables.
    #[error(
        "no migration is recorded for tables `{files}` and `{batches}`; run `batch-gateway migrate`"
    )]
    NotMigrated {
        /// The files table.
        files: TableName,
        /// The batches table.
        batches: TableName,
    },
    /// The database lacks migrations this binary needs.
    #[error(
        "the database schema is at migration {database} but this binary needs {required}; \
         run `batch-gateway migrate`"
    )]
    Behind {
        /// The highest applied migration.
        database: MigrationNumber,
        /// [`LATEST_MIGRATION`].
        required: MigrationNumber,
    },
    /// The database has a migration this binary cannot run against.
    #[error(
        "the database schema is at migration {database} and needs a binary supporting migration \
         {min_compatible} or newer; this binary supports up to {supported}"
    )]
    TooNew {
        /// The highest applied migration.
        database: MigrationNumber,
        /// Its minimum compatible schema number.
        min_compatible: MigrationNumber,
        /// [`LATEST_MIGRATION`].
        supported: MigrationNumber,
    },
    /// The version could not be read.
    #[error("read the schema version")]
    Database(#[source] sqlx::Error),
}

/// How a database at `database` with `min_compatible` relates to a binary
/// supporting up to `supported`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fit {
    /// The database is at the binary's number.
    Current,
    /// The database is newer, and every newer migration is compatible.
    Ahead,
    /// The database is older.
    Behind,
    /// The database is newer, with a migration breaking for the binary.
    TooNew,
}

/// Compare a database's highest migration and its minimum compatible
/// number with the highest number a binary supports.
fn fit(
    database: MigrationNumber,
    min_compatible: MigrationNumber,
    supported: MigrationNumber,
) -> Fit {
    if database < supported {
        Fit::Behind
    } else if min_compatible > supported {
        Fit::TooNew
    } else if database == supported {
        Fit::Current
    } else {
        Fit::Ahead
    }
}

/// Read the schema version of `tables` in one statement and check that this
/// binary may serve against it.
///
/// # Errors
///
/// Returns [`SchemaCheckError::NotMigrated`] without a recorded migration,
/// [`SchemaCheckError::Behind`] when migrations are pending,
/// [`SchemaCheckError::TooNew`] when the database has a migration breaking
/// for this binary, and [`SchemaCheckError::Database`] when the read fails.
pub async fn check(
    db: &Database,
    tables: &SchemaTables,
) -> Result<SchemaVersion, SchemaCheckError> {
    let journal: bool =
        sqlx::query_scalar("SELECT to_regclass('batch_gateway_handoff') IS NOT NULL")
            .fetch_one(db.pool())
            .await
            .map_err(SchemaCheckError::Database)?;
    if journal {
        let inactive: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM batch_gateway_handoff WHERE active_side = 'go' AND files_table = $1 AND batches_table = $2)")
            .bind(tables.files.as_str()).bind(tables.batches.as_str())
            .fetch_one(db.pool()).await.map_err(SchemaCheckError::Database)?;
        if inactive {
            return Err(SchemaCheckError::HandoffToGo);
        }
    }
    let sql = format!(
        "SELECT number, min_compatible FROM {HISTORY_TABLE} \
         WHERE files_table = '{files}' AND batches_table = '{batches}' \
         ORDER BY number DESC LIMIT 1",
        files = tables.files,
        batches = tables.batches
    );
    let not_migrated = || SchemaCheckError::NotMigrated {
        files: tables.files.clone(),
        batches: tables.batches.clone(),
    };
    let row = match sqlx::raw_sql(AssertSqlSafe(sql))
        .fetch_optional(db.pool())
        .await
    {
        Ok(Some(row)) => row,
        Ok(None) => return Err(not_migrated()),
        Err(error) if is_undefined_table(&error) => return Err(not_migrated()),
        Err(error) => return Err(SchemaCheckError::Database(error)),
    };
    let version = SchemaVersion {
        database: MigrationNumber(row.try_get(0).map_err(SchemaCheckError::Database)?),
        min_compatible: MigrationNumber(row.try_get(1).map_err(SchemaCheckError::Database)?),
    };
    match fit(version.database, version.min_compatible, LATEST_MIGRATION) {
        Fit::Current => Ok(version),
        Fit::Ahead => {
            tracing::debug!(
                database = %version.database,
                supported = %LATEST_MIGRATION,
                "the database schema is newer than this binary and compatible with it"
            );
            Ok(version)
        }
        Fit::Behind => Err(SchemaCheckError::Behind {
            database: version.database,
            required: LATEST_MIGRATION,
        }),
        Fit::TooNew => Err(SchemaCheckError::TooNew {
            database: version.database,
            min_compatible: version.min_compatible,
            supported: LATEST_MIGRATION,
        }),
    }
}

/// Whether `error` reports a missing relation.
fn is_undefined_table(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(database) if database.code().as_deref() == Some(UNDEFINED_TABLE))
}

/// The migration state of `tables`, without changing anything.
///
/// # Errors
///
/// Returns [`MigrationError`] when the state cannot be read, an applied
/// migration differs from this binary's, the history has a gap, the
/// database is too new for this binary, or existing tables cannot be
/// adopted.
pub async fn status(db: &Database, tables: &SchemaTables) -> Result<SchemaStatus, MigrationError> {
    let mut connection = db.pool().acquire().await?;
    read_status(&mut connection, tables).await
}

/// [`status`], then, when nothing is pending, a check of every table against
/// its contract.
///
/// # Errors
///
/// Returns what [`status`] returns, and [`MigrationError::Schema`] when a
/// table does not match its contract.
pub async fn verify(db: &Database, tables: &SchemaTables) -> Result<SchemaStatus, MigrationError> {
    let mut connection = db.pool().acquire().await?;
    let status = read_status(&mut connection, tables).await?;
    if status.is_current() {
        validate_tables(&mut connection, &contracts(tables)).await?;
    }
    Ok(status)
}

/// Apply every pending migration of `tables` under the migration lock,
/// after adopting tables of builds before migrations, then check every
/// table against its contract. Concurrent runs apply each migration once.
///
/// # Errors
///
/// Returns [`MigrationError`] for an unsupported server, a failed
/// statement, an applied migration that differs from this binary's, a
/// database too new for this binary, tables that cannot be adopted, or a
/// table that does not match its contract after the run.
pub async fn apply(
    db: &Database,
    tables: &SchemaTables,
) -> Result<MigrationReport, MigrationError> {
    let mut connection = db.pool().acquire().await?.detach();
    let report = apply_locked(&mut connection, tables).await;
    if let Err(error) = connection.close().await {
        tracing::warn!(error = %error, "closing the migration connection failed");
    }
    report
}

/// [`apply`] on a connection of its own, which holds the migration lock
/// until it closes.
async fn apply_locked(
    connection: &mut PgConnection,
    tables: &SchemaTables,
) -> Result<MigrationReport, MigrationError> {
    let (version, _, _, _): (String, String, String, String) = sqlx::query_as(
        "SELECT current_setting('server_version_num'), \
         set_config('client_min_messages', 'warning', false), \
         set_config('lock_timeout', '0', false), set_config('statement_timeout', '0', false)",
    )
    .fetch_one(&mut *connection)
    .await?;
    check_server_version(&version)?;
    lock(connection).await?;
    history::create(connection).await?;
    let mut status = read_status(connection, tables).await?;
    let adopted = if status.legacy.is_some() {
        let adopted = adopt::adopt(connection, tables).await?;
        status = read_status(connection, tables).await?;
        adopted
    } else {
        sqlx::raw_sql(AssertSqlSafe(adopt::retire(tables)))
            .execute(&mut *connection)
            .await?;
        None
    };
    let mut applied = Vec::new();
    let mut previous_min_compatible = status.applied.last().map(|row| row.min_compatible);
    for migration in status.pending.clone() {
        previous_min_compatible =
            Some(run(connection, tables, migration, previous_min_compatible).await?);
        applied.push(migration);
    }
    if !applied.is_empty() {
        status = read_status(connection, tables).await?;
    }
    validate_tables(connection, &contracts(tables)).await?;
    Ok(MigrationReport {
        adopted,
        applied,
        status,
    })
}

/// Take the migration lock of the current schema, polling so a waiting run
/// never holds a snapshot that a concurrent index build waits for.
async fn lock(connection: &mut PgConnection) -> Result<(), MigrationError> {
    let mut attempts = 0_u32;
    loop {
        let locked: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_lock(hashtext($1), hashtext(current_schema()))",
        )
        .bind(MIGRATION_LOCK)
        .fetch_one(&mut *connection)
        .await?;
        if locked {
            return Ok(());
        }
        attempts += 1;
        if attempts % LOCK_LOG_EVERY == 1 {
            tracing::info!("waiting for another migration run to finish");
        }
        tokio::time::sleep(LOCK_RETRY).await;
    }
}

/// Read the history of `tables`, check it against [`MIGRATIONS`], and look
/// for tables of builds before migrations when it is empty.
async fn read_status(
    connection: &mut PgConnection,
    tables: &SchemaTables,
) -> Result<SchemaStatus, MigrationError> {
    let applied = history::read(connection, tables).await?;
    check_history(&applied, tables)?;
    let legacy = if applied.is_empty() {
        adopt::detect(connection, tables).await?
    } else {
        None
    };
    let applied_count = applied.len();
    Ok(SchemaStatus {
        pending: MIGRATIONS.iter().skip(applied_count).collect(),
        applied,
        legacy,
    })
}

/// Check that the history numbers run from 1 without gaps, that every
/// migration this binary knows was applied with its name and checksum, and
/// that migrations it does not know are compatible with it.
fn check_history(
    applied: &[AppliedMigration],
    tables: &SchemaTables,
) -> Result<(), MigrationError> {
    for (position, row) in (1..).zip(applied) {
        let expected = MigrationNumber(position);
        if row.number != expected {
            return Err(MigrationError::HistoryGap {
                expected,
                found: row.number,
            });
        }
        if let Some(migration) = MIGRATIONS
            .iter()
            .find(|migration| migration.number == expected)
        {
            let checksum = migration.checksum(tables);
            if row.name != migration.name || row.checksum != checksum.as_str() {
                return Err(MigrationError::Modified {
                    number: expected,
                    stored_name: row.name.clone(),
                    stored_checksum: row.checksum.clone(),
                    name: migration.name,
                    checksum,
                });
            }
        }
    }
    match applied.last() {
        Some(last) if fit(last.number, last.min_compatible, LATEST_MIGRATION) == Fit::TooNew => {
            Err(MigrationError::TooNew {
                database: last.number,
                min_compatible: last.min_compatible,
                supported: LATEST_MIGRATION,
            })
        }
        _ => Ok(()),
    }
}

/// Apply `migration` and record it after `previous_min_compatible`, returning
/// the new `min_compatible` number.
async fn run(
    connection: &mut PgConnection,
    tables: &SchemaTables,
    migration: &'static Migration,
    previous_min_compatible: Option<MigrationNumber>,
) -> Result<MigrationNumber, MigrationError> {
    let min_compatible = match (migration.compatibility, previous_min_compatible) {
        (Compatibility::Compatible, Some(previous)) => previous,
        _ => migration.number,
    };
    let steps = migration.steps(tables);
    let checksum = Checksum::of(&steps);
    match migration.execution {
        Execution::Transaction => {
            let mut statements = vec!["SET LOCAL lock_timeout = '30s'".to_owned()];
            for step in steps {
                match step {
                    Step::Sql(sql) => statements.push(sql),
                    Step::CreateIndexConcurrently { .. } => {
                        return Err(MigrationError::ConcurrentIndexInTransaction(
                            migration.number,
                        ));
                    }
                }
            }
            let mut transaction = connection.begin().await?;
            sqlx::raw_sql(AssertSqlSafe(statements.join(";\n")))
                .execute(&mut *transaction)
                .await?;
            history::record(
                &mut transaction,
                tables,
                migration,
                &checksum,
                min_compatible,
                None,
            )
            .await?;
            transaction.commit().await?;
        }
        Execution::Autocommit => {
            for step in steps {
                match step {
                    Step::Sql(sql) => {
                        sqlx::raw_sql(AssertSqlSafe(sql))
                            .execute(&mut *connection)
                            .await?;
                    }
                    Step::CreateIndexConcurrently { index, definition } => {
                        create_index_concurrently(connection, &index, &definition).await?;
                    }
                }
            }
            history::record(
                connection,
                tables,
                migration,
                &checksum,
                min_compatible,
                None,
            )
            .await?;
        }
    }
    tracing::info!(number = %migration.number, name = migration.name, "applied migration");
    Ok(min_compatible)
}

/// Build `index` without blocking writes: skip a valid index of that name,
/// and drop an invalid one a failed build left behind first.
async fn create_index_concurrently(
    connection: &mut PgConnection,
    index: &str,
    definition: &str,
) -> Result<(), MigrationError> {
    let valid: Option<bool> =
        sqlx::query_scalar("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass($1)")
            .bind(index)
            .fetch_optional(&mut *connection)
            .await?;
    match valid {
        Some(true) => return Ok(()),
        Some(false) => {
            sqlx::raw_sql(AssertSqlSafe(format!("DROP INDEX CONCURRENTLY {index}")))
                .execute(&mut *connection)
                .await?;
        }
        None => {}
    }
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE INDEX CONCURRENTLY {index} {definition}"
    )))
    .execute(&mut *connection)
    .await?;
    Ok(())
}

/// Contracts established by the baseline, before subsequent migrations.
fn baseline_contracts(tables: &SchemaTables) -> Vec<(String, ExpectedTable)> {
    [
        file_schema::contracts(&tables.files),
        batch_schema::contracts(&tables.batches),
        worker_schema::contracts(&tables.batches),
    ]
    .concat()
}

/// The contracts of every table after all known migrations.
fn contracts(tables: &SchemaTables) -> Vec<(String, ExpectedTable)> {
    [
        baseline_contracts(tables),
        crate::batches::quota::contracts(tables),
        vec![
            (
                tables.batches.as_str().to_owned(),
                ExpectedTable {
                    columns: &["last_progress_at", "usage"],
                    primary_key: &["id"],
                    unique_indexes: &[],
                },
            ),
            (
                tables.files.as_str().to_owned(),
                ExpectedTable {
                    columns: &["cleanup_since"],
                    primary_key: &["id"],
                    unique_indexes: &[&["storage_key"]],
                },
            ),
        ],
    ]
    .concat()
}

#[cfg(test)]
mod tests {
    use crate::{
        batches::schema::batches_table,
        files::schema::files_table,
        migrations::{
            AppliedMigration, Checksum, Compatibility, Execution, Fit, LATEST_MIGRATION,
            LegacySchema, MIGRATIONS, MigrationError, MigrationNumber, SchemaTables, Step,
            check_history, fit,
        },
    };

    fn tables(files: &str, batches: &str) -> SchemaTables {
        SchemaTables {
            files: files_table(files).unwrap(),
            batches: batches_table(batches).unwrap(),
        }
    }

    fn row(number: i32, min_compatible: i32, tables: &SchemaTables) -> AppliedMigration {
        let known = MIGRATIONS
            .iter()
            .find(|migration| migration.number == MigrationNumber(number));
        AppliedMigration {
            number: MigrationNumber(number),
            name: known.map_or_else(|| format!("future_{number}"), |m| m.name.to_owned()),
            checksum: known.map_or_else(
                || "0".repeat(64),
                |m| m.checksum(tables).as_str().to_owned(),
            ),
            min_compatible: MigrationNumber(min_compatible),
            adopted_from: None,
            applied_at: "2026-12-09T00:00:00Z".to_owned(),
        }
    }

    #[test]
    fn migrations_are_numbered_from_one_without_gaps() {
        for (position, migration) in (1..).zip(MIGRATIONS) {
            assert_eq!(
                migration.number,
                MigrationNumber(position),
                "{}",
                migration.name
            );
        }
        assert_eq!(MIGRATIONS.last().unwrap().number, LATEST_MIGRATION);
        let mut names: Vec<&str> = MIGRATIONS.iter().map(|migration| migration.name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), MIGRATIONS.len(), "names are unique");
        assert_eq!(
            MIGRATIONS[0].compatibility,
            Compatibility::Breaking,
            "no binary predates the baseline"
        );
    }

    #[test]
    fn concurrent_index_builds_are_only_in_autocommit_migrations() {
        let tables = tables("f", "b");
        for migration in MIGRATIONS {
            for step in migration.steps(&tables) {
                match step {
                    Step::CreateIndexConcurrently { .. } => assert_eq!(
                        migration.execution,
                        Execution::Autocommit,
                        "{}",
                        migration.name
                    ),
                    Step::Sql(sql) => assert!(
                        !sql.to_ascii_uppercase().contains("CONCURRENTLY"),
                        "{}: {sql}",
                        migration.name
                    ),
                }
            }
        }
    }

    #[test]
    fn checksums_cover_every_step_and_the_table_names() {
        let a = tables("f", "b");
        let baseline = &MIGRATIONS[0];
        assert_eq!(baseline.checksum(&a), baseline.checksum(&a));
        assert_eq!(baseline.checksum(&a).as_str().len(), 64);
        assert_ne!(baseline.checksum(&a), baseline.checksum(&tables("f", "c")));
        assert_ne!(baseline.checksum(&a), MIGRATIONS[1].checksum(&a));
        let sql = |text: &str| Step::Sql(text.to_owned());
        assert_ne!(
            Checksum::of(&[sql("a"), sql("b")]),
            Checksum::of(&[sql("ab")])
        );
        assert_ne!(
            Checksum::of(&[sql("x")]),
            Checksum::of(&[Step::CreateIndexConcurrently {
                index: "x".to_owned(),
                definition: String::new()
            }])
        );
        assert_eq!(
            Checksum::of(&[]).as_str(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn a_binary_fits_its_own_and_compatible_newer_schemas() {
        let n = MigrationNumber;
        assert_eq!(fit(n(2), n(1), n(2)), Fit::Current);
        assert_eq!(fit(n(1), n(1), n(2)), Fit::Behind);
        assert_eq!(fit(n(3), n(1), n(2)), Fit::Ahead);
        assert_eq!(fit(n(3), n(2), n(2)), Fit::Ahead);
        assert_eq!(fit(n(3), n(3), n(2)), Fit::TooNew);
        assert_eq!(fit(n(5), n(4), n(2)), Fit::TooNew);
    }

    #[test]
    fn the_history_must_match_this_binary() {
        let t = tables("f", "b");
        check_history(&[], &t).unwrap();
        check_history(&[row(1, 1, &t)], &t).unwrap();
        check_history(&[row(1, 1, &t), row(2, 1, &t), row(3, 1, &t)], &t).unwrap();
        assert!(matches!(
            check_history(
                &[
                    row(1, 1, &t),
                    row(2, 1, &t),
                    row(3, 1, &t),
                    row(4, 1, &t),
                    row(5, 1, &t),
                    row(6, 6, &t),
                    row(7, 7, &t)
                ],
                &t
            ),
            Err(MigrationError::TooNew { .. })
        ));
        assert!(matches!(
            check_history(&[row(2, 1, &t)], &t),
            Err(MigrationError::HistoryGap { .. })
        ));
        let mut edited = row(1, 1, &t);
        edited.checksum = "f".repeat(64);
        let error = check_history(&[edited], &t).unwrap_err();
        assert!(
            matches!(error, MigrationError::Modified { .. }),
            "{error:?}"
        );
        assert!(error.to_string().contains("migration 0001"), "{error}");
        let mut renamed = row(1, 1, &t);
        renamed.name = "renamed".to_owned();
        assert!(matches!(
            check_history(&[renamed], &t),
            Err(MigrationError::Modified { .. })
        ));
        assert!(matches!(
            check_history(&[row(1, 1, &tables("f", "other"))], &t),
            Err(MigrationError::Modified { .. })
        ));
    }

    #[test]
    fn legacy_schemas_describe_every_group() {
        let legacy = LegacySchema {
            files: Some(1),
            batches: None,
            worker: Some(2),
        };
        assert_eq!(legacy.to_string(), "files 1, batches absent, worker 2");
        assert_eq!(MigrationNumber(7).to_string(), "0007");
    }
}
