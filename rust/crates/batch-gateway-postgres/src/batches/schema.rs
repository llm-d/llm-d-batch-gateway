//! DDL and table contracts of the batch catalog. One configured table holds
//! every batch row; index names derive from it.
//!
//! Worker ownership columns:
//!
//! * `worker_id`: the worker that owns the batch, or null while unowned.
//! * `epoch`: ownership generation, bumped on every ownership change. A
//!   worker's status writes match both the epoch it claimed with and the
//!   status it expects, since API transitions such as cancellation change
//!   the status without touching the epoch. Zero means never claimed.
//! * `lease_expires_at`: Unix seconds after which the ownership lapses and
//!   another worker may claim the batch; null exactly when `worker_id` is.
//! * `takeovers`: claims made after the previous owner's lease lapsed. A
//!   released batch is not counted.
//!
//! Trace context columns, unsealed and kept after the batch ends:
//!
//! * `traceparent`: the W3C `traceparent` of the creating request, or null.
//! * `tracestate`: its `tracestate`, null when absent; never set without
//!   `traceparent`.

use crate::schema::{ExpectedTable, SchemaError, TableName};

/// Default name of the batches table.
pub const DEFAULT_BATCHES_TABLE: &str = "batch_gateway_batches";

/// The version stamped by builds before migrations in the batches version
/// table when the table had no trace context columns.
pub(crate) const LEGACY_VERSION_WITHOUT_TRACE: i64 = 1;

/// The version stamped by builds before migrations in the batches version
/// table when the table had no takeover counter.
pub(crate) const LEGACY_VERSION_WITHOUT_TAKEOVERS: i64 = 2;

/// The last version stamped by builds before migrations in the batches
/// version table.
pub(crate) const LEGACY_VERSION: i64 = 3;

/// Suffix of the version table of builds before migrations, the longest
/// derived name.
const VERSION_SUFFIX: &str = "_schema_version";

/// Suffix of the per-tenant listing index.
const LIST_INDEX_SUFFIX: &str = "_list_idx";

/// Suffix of the partial index over non-terminal batches by lease expiry and
/// deadline, behind the worker claim.
const CLAIM_INDEX_SUFFIX: &str = "_claim_idx";

/// Suffix of the batches table primary-key constraint.
const PRIMARY_KEY_SUFFIX: &str = "_pkey";

/// Columns the batches table must contain.
const BATCHES_COLUMNS: &[&str] = &[
    "id",
    "tenant_id",
    "owner_issuer",
    "owner_subject",
    "endpoint",
    "input_file_id",
    "completion_window",
    "metadata",
    "output_expires_after",
    "pass_through_headers",
    "status",
    "output_file_id",
    "error_file_id",
    "errors",
    "total_requests",
    "completed_requests",
    "failed_requests",
    "created_at",
    "expires_at",
    "in_progress_at",
    "finalizing_at",
    "completed_at",
    "failed_at",
    "expired_at",
    "cancelling_at",
    "cancelled_at",
    "worker_id",
    "epoch",
    "lease_expires_at",
];

/// The batches table contract: primary key `id`, no other unique index.
const BATCHES_TABLE: ExpectedTable = ExpectedTable {
    columns: BATCHES_COLUMNS,
    primary_key: &["id"],
    unique_indexes: &[],
};

/// The trace context columns, which builds before migrations added to
/// [`BATCHES_TABLE`] at version 2.
const TRACE_COLUMNS: ExpectedTable = ExpectedTable {
    columns: &["traceparent", "tracestate"],
    primary_key: &["id"],
    unique_indexes: &[],
};

/// Suffix of the constraint tying `tracestate` to `traceparent`.
const TRACE_CHECK_SUFFIX: &str = "_trace_chk";

/// The takeover counter, which builds before migrations added to
/// [`BATCHES_TABLE`] at version 3.
const TAKEOVER_COLUMNS: ExpectedTable = ExpectedTable {
    columns: &["takeovers"],
    primary_key: &["id"],
    unique_indexes: &[],
};

/// SQL list of the non-terminal statuses.
pub(crate) const ACTIVE_STATUSES: &str = "'validating', 'in_progress', 'finalizing', 'cancelling'";

/// SQL list of the terminal statuses.
pub(crate) const TERMINAL_STATUSES: &str = "'completed', 'failed', 'expired', 'cancelled'";

/// SQL for the batch clock in whole Unix seconds, truncated: the start of
/// the current statement. Status transitions never stamp a time earlier than
/// the row's previous stamps; see [`stamp`].
pub(crate) const CLOCK: &str = "floor(extract(epoch FROM statement_timestamp()))::bigint";

/// SQL for a transition timestamp: the batch clock, but never earlier than
/// any lifecycle timestamp the row already has, so concurrent transitions
/// whose statements started in a different order than they took the row
/// lock cannot record an inverted history.
pub(crate) fn stamp() -> String {
    format!("GREATEST({CLOCK}, created_at, in_progress_at, finalizing_at, cancelling_at)")
}

/// SQL predicate of a claimable batch: non-terminal, and unowned or with a
/// lapsed lease. It matches the predicate and leading key of the claim
/// index.
pub(crate) fn claimable_predicate() -> String {
    format!("status IN ({ACTIVE_STATUSES}) AND COALESCE(lease_expires_at, 0) < {CLOCK}")
}

/// The claim statement: lease up to `$3` claimable batches, earliest
/// deadline first, to worker `$1` for `$2` seconds, bumping their epoch,
/// and counting a takeover for each whose previous owner's lease lapsed.
/// Batches locked by another transaction are skipped. Returns
/// [`OWNED_COLUMNS`] of every claimed batch.
#[must_use]
pub fn claim_statement(batches: &TableName) -> String {
    let claimable = claimable_predicate();
    format!(
        "WITH picked AS MATERIALIZED ( \
           SELECT id FROM {batches} WHERE {claimable} \
           ORDER BY expires_at, id LIMIT $3 FOR UPDATE SKIP LOCKED) \
         UPDATE {batches} SET takeovers = takeovers + (worker_id IS NOT NULL)::int, \
           worker_id = $1, epoch = epoch + 1, lease_expires_at = {CLOCK} + $2 \
         WHERE id IN (SELECT id FROM picked) AND {claimable} \
         RETURNING {OWNED_COLUMNS}"
    )
}

/// Columns a worker reads for a batch it owns: the client-visible record,
/// the owner, the pass-through headers, the trace context, the epoch, the
/// takeover count and the clock.
pub(crate) const OWNED_COLUMNS: &str = "id, endpoint, input_file_id, completion_window, metadata, \
     output_expires_after, status, output_file_id, error_file_id, errors, total_requests, \
     completed_requests, failed_requests, created_at, expires_at, in_progress_at, finalizing_at, \
     completed_at, failed_at, expired_at, cancelling_at, cancelled_at, usage, tenant_id, owner_issuer, \
     owner_subject, pass_through_headers, traceparent, tracestate, epoch, takeovers, \
     floor(extract(epoch FROM statement_timestamp()))::bigint AS clock";

/// Validate a batches table name, leaving room for every derived name.
///
/// # Errors
///
/// Returns [`SchemaError::InvalidTableName`] for a name that is not a
/// lowercase identifier of at most 48 bytes.
pub fn batches_table(name: &str) -> Result<TableName, SchemaError> {
    TableName::new(name, VERSION_SUFFIX.len())
}

/// The version table builds before migrations kept for a batches table.
pub(crate) fn legacy_version_table(batches: &TableName) -> String {
    batches.derived(VERSION_SUFFIX)
}

/// The DDL creating the batches table and its indexes.
pub(crate) fn table_ddl(batches: &TableName) -> Vec<String> {
    let pkey = batches.derived(PRIMARY_KEY_SUFFIX);
    let trace_check = batches.derived(TRACE_CHECK_SUFFIX);
    let list = batches.derived(LIST_INDEX_SUFFIX);
    let claim = batches.derived(CLAIM_INDEX_SUFFIX);
    vec![
        format!(
            "CREATE TABLE {batches} (\n\
         \x20 id                   TEXT   CONSTRAINT {pkey} PRIMARY KEY,\n\
         \x20 tenant_id            TEXT   NOT NULL,\n\
         \x20 owner_issuer         TEXT   NOT NULL,\n\
         \x20 owner_subject        TEXT   NOT NULL,\n\
         \x20 endpoint             TEXT   NOT NULL,\n\
         \x20 input_file_id        TEXT   NOT NULL,\n\
         \x20 completion_window    TEXT   NOT NULL,\n\
         \x20 metadata             JSONB,\n\
         \x20 output_expires_after BIGINT,\n\
         \x20 pass_through_headers BYTEA,\n\
         \x20 status               TEXT   NOT NULL\n\
         \x20                      CHECK (status IN ('validating','failed','in_progress','finalizing',\n\
         \x20                                        'completed','expired','cancelling','cancelled')),\n\
         \x20 output_file_id       TEXT,\n\
         \x20 error_file_id        TEXT,\n\
         \x20 errors               JSONB  NOT NULL DEFAULT '[]',\n\
         \x20 total_requests       BIGINT NOT NULL DEFAULT 0 CHECK (total_requests >= 0),\n\
         \x20 completed_requests   BIGINT NOT NULL DEFAULT 0 CHECK (completed_requests >= 0),\n\
         \x20 failed_requests      BIGINT NOT NULL DEFAULT 0 CHECK (failed_requests >= 0),\n\
         \x20 created_at           BIGINT NOT NULL,\n\
         \x20 expires_at           BIGINT NOT NULL,\n\
         \x20 in_progress_at       BIGINT,\n\
         \x20 finalizing_at        BIGINT,\n\
         \x20 completed_at         BIGINT,\n\
         \x20 failed_at            BIGINT,\n\
         \x20 expired_at           BIGINT,\n\
         \x20 cancelling_at        BIGINT,\n\
         \x20 cancelled_at         BIGINT,\n\
         \x20 worker_id            TEXT,\n\
         \x20 epoch                BIGINT NOT NULL DEFAULT 0 CHECK (epoch >= 0),\n\
         \x20 lease_expires_at     BIGINT,\n\
         \x20 traceparent          TEXT,\n\
         \x20 tracestate           TEXT,\n\
         \x20 takeovers            BIGINT NOT NULL DEFAULT 0 CHECK (takeovers >= 0),\n\
         \x20 CONSTRAINT {trace_check} CHECK (tracestate IS NULL OR traceparent IS NOT NULL),\n\
         \x20 CHECK ((worker_id IS NULL) = (lease_expires_at IS NULL)),\n\
         \x20 CHECK (expires_at >= created_at),\n\
         \x20 CHECK (completed_requests + failed_requests <= total_requests),\n\
         \x20 CHECK (status <> 'in_progress' OR in_progress_at IS NOT NULL),\n\
         \x20 CHECK (status <> 'finalizing' OR finalizing_at IS NOT NULL),\n\
         \x20 CHECK (status <> 'cancelling' OR cancelling_at IS NOT NULL),\n\
         \x20 CHECK (status <> 'cancelled' OR (cancelling_at IS NOT NULL AND cancelled_at IS NOT NULL)),\n\
         \x20 CHECK (status <> 'completed' OR completed_at IS NOT NULL),\n\
         \x20 CHECK (status <> 'failed' OR failed_at IS NOT NULL),\n\
         \x20 CHECK (status <> 'expired' OR expired_at IS NOT NULL)\n\
         )"
        ),
        format!("CREATE INDEX {list} ON {batches} (tenant_id, created_at, id)"),
        format!(
            "CREATE INDEX {claim} ON {batches} \
             ((COALESCE(lease_expires_at, 0)), expires_at) WHERE status IN ({ACTIVE_STATUSES})"
        ),
    ]
}

/// The statements that add the trace context columns and their constraint
/// to a batches table of builds before migrations at version 1. Existing
/// rows have no trace context.
pub(crate) fn trace_upgrade(batches: &TableName) -> Vec<String> {
    let trace_check = batches.derived(TRACE_CHECK_SUFFIX);
    vec![
        format!("ALTER TABLE {batches} ADD COLUMN traceparent TEXT, ADD COLUMN tracestate TEXT"),
        format!(
            "ALTER TABLE {batches} ADD CONSTRAINT {trace_check} \
             CHECK (tracestate IS NULL OR traceparent IS NOT NULL)"
        ),
    ]
}

/// The statement that adds the takeover counter, zero for existing rows,
/// to a batches table of builds before migrations at version 1 or 2.
pub(crate) fn takeover_upgrade(batches: &TableName) -> String {
    format!(
        "ALTER TABLE {batches} ADD COLUMN takeovers BIGINT NOT NULL DEFAULT 0 \
         CHECK (takeovers >= 0)"
    )
}

/// The contract of the batches table as every build had it.
pub(crate) fn base_contracts(batches: &TableName) -> Vec<(String, ExpectedTable)> {
    vec![(batches.as_str().to_owned(), BATCHES_TABLE)]
}

/// The contracts of the batches table: [`BATCHES_TABLE`] with the trace
/// context columns and the takeover counter.
pub(crate) fn contracts(batches: &TableName) -> Vec<(String, ExpectedTable)> {
    let mut contracts = base_contracts(batches);
    contracts.push((batches.as_str().to_owned(), TRACE_COLUMNS));
    contracts.push((batches.as_str().to_owned(), TAKEOVER_COLUMNS));
    contracts
}

#[cfg(test)]
mod tests {
    use batch_gateway_core::batches::model::BatchStatus;

    use crate::{
        batches::schema::{
            ACTIVE_STATUSES, CLOCK, DEFAULT_BATCHES_TABLE, OWNED_COLUMNS, TERMINAL_STATUSES,
            TRACE_CHECK_SUFFIX, VERSION_SUFFIX, batches_table, legacy_version_table, table_ddl,
            takeover_upgrade, trace_upgrade,
        },
        schema::POSTGRES_MAX_IDENTIFIER_LEN,
    };

    #[test]
    fn table_name_leaves_room_for_derived_names() {
        batches_table(DEFAULT_BATCHES_TABLE).unwrap();
        let longest = batches_table(&"a".repeat(48)).unwrap();
        assert!(legacy_version_table(&longest).len() <= POSTGRES_MAX_IDENTIFIER_LEN);
        assert!(TRACE_CHECK_SUFFIX.len() <= VERSION_SUFFIX.len());
        assert!(longest.derived(TRACE_CHECK_SUFFIX).len() <= POSTGRES_MAX_IDENTIFIER_LEN);
        assert!(batches_table(&"a".repeat(49)).is_err());
        for bad in ["Batches", "bad-name", "", "1batches"] {
            assert!(batches_table(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn ddl_names_every_object_after_the_table() {
        let batches = batches_table("b1").unwrap();
        let ddl = table_ddl(&batches);
        let [table, list, claim] = ddl.as_slice() else {
            panic!("unexpected statement count {}", ddl.len());
        };
        assert!(table.starts_with("CREATE TABLE b1 ("));
        assert!(table.contains("CONSTRAINT b1_pkey PRIMARY KEY"));
        assert!(table.contains("pass_through_headers BYTEA,"));
        assert!(table.contains("traceparent          TEXT,"));
        assert!(table.contains(
            "CONSTRAINT b1_trace_chk CHECK (tracestate IS NULL OR traceparent IS NOT NULL)"
        ));
        assert!(
            table
                .contains("takeovers            BIGINT NOT NULL DEFAULT 0 CHECK (takeovers >= 0),")
        );
        assert_eq!(
            trace_upgrade(&batches),
            [
                "ALTER TABLE b1 ADD COLUMN traceparent TEXT, ADD COLUMN tracestate TEXT",
                "ALTER TABLE b1 ADD CONSTRAINT b1_trace_chk \
                 CHECK (tracestate IS NULL OR traceparent IS NOT NULL)",
            ]
        );
        assert_eq!(
            takeover_upgrade(&batches),
            "ALTER TABLE b1 ADD COLUMN takeovers BIGINT NOT NULL DEFAULT 0 CHECK (takeovers >= 0)"
        );
        assert_eq!(
            list,
            "CREATE INDEX b1_list_idx ON b1 (tenant_id, created_at, id)"
        );
        assert_eq!(
            claim,
            "CREATE INDEX b1_claim_idx ON b1 \
             ((COALESCE(lease_expires_at, 0)), expires_at) \
             WHERE status IN ('validating', 'in_progress', 'finalizing', 'cancelling')"
        );
        assert_eq!(legacy_version_table(&batches), "b1_schema_version");
    }

    #[test]
    fn the_status_check_and_active_set_match_the_domain() {
        let ddl = table_ddl(&batches_table("b").unwrap());
        let table = &ddl[0];
        for status in BatchStatus::ALL {
            assert!(
                table.contains(&format!("'{}'", status.as_str())),
                "{status} is allowed by the CHECK"
            );
            assert_eq!(
                ACTIVE_STATUSES.contains(&format!("'{}'", status.as_str())),
                !status.is_terminal(),
                "{status}"
            );
            assert_eq!(
                TERMINAL_STATUSES.contains(&format!("'{}'", status.as_str())),
                status.is_terminal(),
                "{status}"
            );
        }
    }

    #[test]
    fn owned_columns_read_the_batch_clock() {
        assert!(OWNED_COLUMNS.ends_with(&format!(", {CLOCK} AS clock")));
    }
}
