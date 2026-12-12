//! Postgres implementation of the worker boundaries: [`BatchOwnership`]
//! over the batches table and [`BatchLedger`] over its request ledger.
//!
//! Status writes are single conditional statements fenced on the batch ID,
//! the worker, the epoch and the expected source status. Ledger writes are
//! conditional on line state and token. Statements that write ledger rows
//! lock them in `(batch_id, ordinal)` order before they update any batch
//! row, so ledger writes do not deadlock with each other. A statement that
//! locks a batch row first and then its ledger rows (a cascading delete of
//! the batch) can still deadlock with a ledger write; Postgres aborts one of
//! them with SQLSTATE 40P01, which is classified retryable, and every
//! transaction runs under a five second lock timeout.

mod ledger;
mod ownership;
pub mod schema;

use std::{borrow::Cow, time::Duration};

use async_trait::async_trait;
use batch_gateway_core::{
    batches::{
        ledger::{
            BatchLedger, BatchRequestId, DispatchCursor, DispatchLine, DispatchToken, Enqueued,
            FinishedKind, FinishedLine, LedgerError, LedgerProgress, LedgerSummary, LineResult,
            NewLine, RecordedLine, TokenAssignment,
        },
        model::{BatchId, BatchInfo},
        ownership::{
            BatchLease, BatchOwnership, FinalizeAttempt, LeaseStatus, OwnedBatch, OwnershipError,
            Transition, WorkerId,
        },
    },
    files::catalog::CatalogBackendError,
};
use sqlx::{Postgres, Transaction};

use crate::{
    batches::{
        schema::claim_statement,
        worker::schema::{attempts_table, ledger_table},
    },
    pool::{BEGIN_WORKER, Database},
    schema::TableName,
};

/// Postgres-backed batch ownership and request ledger for one batches
/// table.
#[derive(Clone, Debug)]
pub struct PostgresWorkerCatalog {
    /// Connection pool and error redaction.
    db: Database,
    /// Batches table.
    batches: TableName,
    /// Request ledger table.
    ledger: String,
    /// Finalization attempts table.
    attempts: String,
}

impl PostgresWorkerCatalog {
    /// The catalog of the migrated table `batches` and its worker tables
    /// over `db`.
    #[must_use]
    pub fn new(db: Database, batches: TableName) -> Self {
        Self {
            ledger: ledger_table(&batches),
            attempts: attempts_table(&batches),
            db,
            batches,
        }
    }

    /// The claim statement, for plan inspection. Parameters: `$1` worker,
    /// `$2` lease seconds, `$3` limit.
    #[must_use]
    pub fn claim_statement(&self) -> String {
        claim_statement(&self.batches)
    }

    /// The dispatch scan, for plan inspection. Parameters: `$1` batch, then
    /// the position to start after: `$2` model (empty for none), `$3`
    /// prefix hash and `$4` ordinal (-1 for none), then `$5` limit.
    #[must_use]
    pub fn dispatch_statement(&self) -> String {
        ledger::dispatch_sql(&self.ledger, self.batches.as_str())
    }

    /// The statement that locks the lines results answer, for plan
    /// inspection. Parameters: `$1` request IDs, `$2` tokens.
    #[must_use]
    pub fn result_lock_statement(&self) -> String {
        ledger::lock_results_sql(self.batches.as_str(), &self.ledger)
    }

    /// The finished-line scan, for plan inspection. Parameters: `$1` batch,
    /// `$2` ordinal to start after (-1 for none), `$3` limit.
    #[must_use]
    pub fn finished_statement(&self, kind: FinishedKind) -> String {
        ledger::finished_sql(&self.ledger, kind)
    }

    /// The bulk completion of unfinished lines, for plan inspection.
    /// Parameters: `$1` batch, `$2` code, `$3` message.
    #[must_use]
    pub fn fail_unfinished_statement(&self) -> String {
        ledger::fail_unfinished_sql(self.batches.as_str(), &self.ledger)
    }

    /// The progress count, for plan inspection. Parameter: `$1` batch.
    #[must_use]
    pub fn progress_statement(&self) -> String {
        ledger::progress_sql(&self.ledger, self.batches.as_str())
    }

    /// The stranded-ledger sweep, for plan inspection. Parameter: `$1`
    /// limit.
    #[must_use]
    pub fn stranded_statement(&self) -> String {
        ledger::stranded_sql(self.batches.as_str(), &self.ledger)
    }

    /// A classified backend error for `error`, with connection secrets
    /// removed.
    fn backend_error(&self, error: &sqlx::Error) -> CatalogBackendError {
        self.db.backend_error(error)
    }

    /// Open a transaction with local lock and statement timeouts.
    async fn begin(&self) -> Result<Transaction<'_, Postgres>, CatalogBackendError> {
        self.db.begin(BEGIN_WORKER).await
    }
}

/// `text` as Postgres stores it: TEXT and JSONB cannot hold NUL, so each
/// NUL becomes U+FFFD.
fn storable(text: &str) -> Cow<'_, str> {
    if text.contains('\0') {
        Cow::Owned(text.replace('\0', "\u{fffd}"))
    } else {
        Cow::Borrowed(text)
    }
}

/// Lift a backend failure into the ownership error.
fn owned<T>(result: Result<T, CatalogBackendError>) -> Result<T, OwnershipError> {
    result.map_err(OwnershipError::Backend)
}

/// Lift a backend failure into the ledger error.
fn ledgered<T>(result: Result<T, CatalogBackendError>) -> Result<T, LedgerError> {
    result.map_err(LedgerError::Backend)
}

#[async_trait]
impl BatchOwnership for PostgresWorkerCatalog {
    async fn claim(
        &self,
        worker: &WorkerId,
        ttl: Duration,
        limit: u32,
    ) -> Result<Vec<OwnedBatch>, OwnershipError> {
        owned(ownership::claim(self, worker, ttl, limit).await)
    }

    async fn renew(
        &self,
        lease: &BatchLease,
        ttl: Duration,
    ) -> Result<LeaseStatus, OwnershipError> {
        ownership::renew(self, lease, ttl).await
    }

    async fn release(&self, lease: &BatchLease) -> Result<(), OwnershipError> {
        ownership::release(self, lease).await
    }

    async fn transition(
        &self,
        lease: &BatchLease,
        transition: &Transition,
    ) -> Result<BatchInfo, OwnershipError> {
        ownership::transition(self, lease, transition).await
    }

    async fn begin_finalize_attempt(&self, lease: &BatchLease) -> Result<(), OwnershipError> {
        ownership::begin_attempt(self, lease).await
    }

    async fn end_finalize_attempt(
        &self,
        batch: &BatchId,
        epoch: u64,
    ) -> Result<(), OwnershipError> {
        owned(ownership::end_attempt(self, batch, epoch).await)
    }

    async fn stale_finalize_attempts(
        &self,
        grace: Duration,
        limit: u32,
    ) -> Result<Vec<FinalizeAttempt>, OwnershipError> {
        owned(ownership::stale_attempts(self, grace, limit).await)
    }
}

#[async_trait]
impl BatchLedger for PostgresWorkerCatalog {
    async fn insert_lines(&self, batch: &BatchId, lines: &[NewLine]) -> Result<(), LedgerError> {
        ledgered(ledger::insert_lines(self, batch, lines).await)
    }

    async fn dispatchable(
        &self,
        batch: &BatchId,
        after: Option<&DispatchCursor>,
        limit: u32,
    ) -> Result<Vec<DispatchLine>, LedgerError> {
        ledgered(ledger::dispatchable(self, batch, after, limit).await)
    }

    async fn assign(
        &self,
        batch: &BatchId,
        assignments: &[TokenAssignment],
    ) -> Result<Vec<u64>, LedgerError> {
        ledgered(ledger::assign(self, batch, assignments).await)
    }

    async fn mark_enqueued(&self, batch: &BatchId, lines: &[Enqueued]) -> Result<u64, LedgerError> {
        ledgered(ledger::mark_enqueued(self, batch, lines).await)
    }

    async fn fail_lines(
        &self,
        lease: &BatchLease,
        ordinals: &[u64],
        code: &str,
        message: &str,
    ) -> Result<u64, LedgerError> {
        ledgered(ledger::fail_lines(self, lease, Some(ordinals), code, message).await)
    }

    async fn fail_unfinished(
        &self,
        lease: &BatchLease,
        code: &str,
        message: &str,
    ) -> Result<u64, LedgerError> {
        ledgered(ledger::fail_lines(self, lease, None, code, message).await)
    }

    async fn stopped(
        &self,
        batch: &BatchId,
        after: Option<u64>,
        limit: u32,
    ) -> Result<Vec<(u64, BatchRequestId)>, LedgerError> {
        ledgered(ledger::stopped(self, batch, after, limit).await)
    }

    async fn progress(&self, batch: &BatchId) -> Result<LedgerProgress, LedgerError> {
        ledgered(ledger::progress(self, batch).await)
    }

    async fn summary(&self, batch: &BatchId) -> Result<LedgerSummary, LedgerError> {
        ledgered(ledger::summary(self, batch).await)
    }

    async fn finished(
        &self,
        batch: &BatchId,
        kind: FinishedKind,
        after: Option<u64>,
        limit: u32,
        max_bytes: u64,
    ) -> Result<Vec<FinishedLine>, LedgerError> {
        ledgered(ledger::finished(self, batch, kind, after, limit, max_bytes).await)
    }

    async fn locate(
        &self,
        keys: &[(BatchRequestId, DispatchToken)],
    ) -> Result<Vec<Option<BatchId>>, LedgerError> {
        ledgered(ledger::locate(self, keys).await)
    }

    async fn checkpoint(
        &self,
        results: &[LineResult],
    ) -> Result<Vec<Option<RecordedLine>>, LedgerError> {
        ledgered(ledger::checkpoint(self, results).await)
    }

    async fn delete_lines(&self, batch: &BatchId) -> Result<u64, LedgerError> {
        ledgered(ledger::delete_lines(self, batch).await)
    }

    async fn stranded(&self, limit: u32) -> Result<Vec<BatchId>, LedgerError> {
        ledgered(ledger::stranded(self, limit).await)
    }
}
