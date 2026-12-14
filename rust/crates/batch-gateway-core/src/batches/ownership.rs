//! The [`BatchOwnership`] contract: how batch workers claim batches, hold
//! them under a lease, move them through their lifecycle and record
//! finalization attempts. Timestamps are Unix seconds from the catalog
//! clock.

use std::{fmt, time::Duration};

use async_trait::async_trait;

use crate::{
    batches::model::{BatchErrorEntry, BatchId, BatchInfo, BatchStatus, RequestCounts},
    files::{catalog::CatalogBackendError, model::FileId},
    ids::{RandomError, RandomSource, random_token},
    owner::StateOwner,
    sealing::SealedBytes,
    trace_context::TraceContext,
};

/// Prefix of every worker identifier.
const WORKER_ID_PREFIX: &str = "worker_";

/// Identifier of one worker process, drawn at random when it starts.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct WorkerId(String);

impl WorkerId {
    /// Draw a fresh identifier from `random`.
    ///
    /// # Errors
    ///
    /// Returns [`RandomError`] when the generator cannot supply bytes.
    pub fn generate(random: &dyn RandomSource) -> Result<Self, RandomError> {
        Ok(Self(format!("{WORKER_ID_PREFIX}{}", random_token(random)?)))
    }

    /// The identifier as stored.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for WorkerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Proof of ownership of one batch: the owning worker and the epoch its
/// claim set. Every status write of the owner is fenced on both, and on the
/// status it expects.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchLease {
    /// The owned batch.
    pub batch: BatchId,
    /// The owning worker.
    pub worker: WorkerId,
    /// Ownership generation set by the claim.
    pub epoch: u64,
}

/// A batch a worker has just claimed, with the private data it needs.
#[derive(Debug)]
pub struct OwnedBatch {
    /// The batch record.
    pub info: BatchInfo,
    /// The creating owner; output files are created for it.
    pub owner: StateOwner,
    /// Sealed headers to forward on every dispatched request; `None` once
    /// cleared.
    pub sealed_headers: Option<SealedBytes>,
    /// Trace context stored at creation, the parent of the batch's
    /// processing; `None` when there is none or it no longer parses.
    pub trace_context: Option<TraceContext>,
    /// The lease the claim granted.
    pub lease: BatchLease,
    /// Claims of the batch made after the previous owner's lease lapsed,
    /// this one included; a released batch is not counted.
    pub takeovers: u64,
    /// Catalog clock when the claim was made.
    pub clock: i64,
}

/// What lease renewal reports about an owned batch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LeaseStatus {
    /// Current status; API cancellation moves an owned batch to
    /// `cancelling`.
    pub status: BatchStatus,
    /// Catalog clock at the renewal.
    pub clock: i64,
}

/// Files and final counts recorded with a terminal transition.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BatchResults {
    /// File of the lines that produced a response, if any.
    pub output_file_id: Option<FileId>,
    /// File of the lines that ended with an error, if any.
    pub error_file_id: Option<FileId>,
    /// Final request counts.
    pub counts: RequestCounts,
    /// Complete usage aggregate, committed atomically with files and counts.
    pub usage: Option<crate::batches::contracts::BatchUsage>,
}

/// A lifecycle step a batch owner takes. Each names the one status it
/// starts from; the catalog applies it only from that status.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Transition {
    /// `validating` to `in_progress`, with the number of requests.
    Start {
        /// Lines of the validated input file.
        total: u64,
    },
    /// `validating` to `failed`, with the validation errors. Releases the
    /// batch.
    Fail {
        /// Errors in the order found.
        errors: Vec<BatchErrorEntry>,
    },
    /// `validating` to `expired` when the deadline passed before the batch
    /// started. Releases the batch.
    ExpireUnstarted,
    /// `in_progress` to `finalizing`.
    Finalize,
    /// `finalizing` to `completed` or `expired`. Releases the batch.
    Finish {
        /// `completed` or `expired`.
        status: TerminalStatus,
        /// Files and counts.
        results: BatchResults,
    },
    /// `cancelling` to `cancelled`. Releases the batch.
    Cancel {
        /// Files and counts; empty for a batch cancelled before it started.
        results: BatchResults,
    },
    /// `in_progress`, `finalizing` or `cancelling` to `failed` when
    /// processing cannot continue. Releases the batch.
    Abort {
        /// The status the batch is in.
        from: BatchStatus,
        /// Why processing stopped.
        errors: Vec<BatchErrorEntry>,
        /// Files and counts written before stopping; `None` keeps the
        /// recorded counts and sets no file.
        results: Option<BatchResults>,
    },
}

/// Terminal status reached from `finalizing`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TerminalStatus {
    /// Every request ran before the deadline.
    Completed,
    /// The deadline passed first.
    Expired,
}

impl Transition {
    /// The status the transition starts from.
    #[must_use]
    pub const fn from(&self) -> BatchStatus {
        match self {
            Self::Start { .. } | Self::Fail { .. } | Self::ExpireUnstarted => {
                BatchStatus::Validating
            }
            Self::Finalize => BatchStatus::InProgress,
            Self::Finish { .. } => BatchStatus::Finalizing,
            Self::Cancel { .. } => BatchStatus::Cancelling,
            Self::Abort { from, .. } => *from,
        }
    }

    /// The status the transition ends in.
    #[must_use]
    pub const fn to(&self) -> BatchStatus {
        match self {
            Self::Start { .. } => BatchStatus::InProgress,
            Self::Fail { .. } | Self::Abort { .. } => BatchStatus::Failed,
            Self::ExpireUnstarted
            | Self::Finish {
                status: TerminalStatus::Expired,
                ..
            } => BatchStatus::Expired,
            Self::Finalize => BatchStatus::Finalizing,
            Self::Finish {
                status: TerminalStatus::Completed,
                ..
            } => BatchStatus::Completed,
            Self::Cancel { .. } => BatchStatus::Cancelled,
        }
    }
}

/// A finalization attempt left behind on a terminal batch: the output files
/// it wrote may be unreferenced.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FinalizeAttempt {
    /// The batch.
    pub batch: BatchId,
    /// Epoch of the owner that made the attempt.
    pub epoch: u64,
    /// Catalog clock when the attempt started.
    pub started_at: i64,
    /// The batch owner, whose tenant holds the files.
    pub owner: StateOwner,
    /// The output file the batch references.
    pub output_file_id: Option<FileId>,
    /// The error file the batch references.
    pub error_file_id: Option<FileId>,
}

/// Failures at the ownership boundary.
#[derive(Debug, thiserror::Error)]
pub enum OwnershipError {
    /// Another worker owns the batch now, or it was released.
    #[error("batch ownership lost")]
    Lost,
    /// The batch is no longer in the status the write expected.
    #[error("batch status changed to `{status}`")]
    StatusChanged {
        /// The current status.
        status: BatchStatus,
    },
    /// The transition is not in the batch transition table.
    #[error("illegal batch transition from `{from}` to `{to}`")]
    IllegalTransition {
        /// Source status.
        from: BatchStatus,
        /// Target status.
        to: BatchStatus,
    },
    /// The metadata backend failed.
    #[error("batch ownership backend failed")]
    Backend(#[source] CatalogBackendError),
}

/// Batch ownership for workers, across tenants.
///
/// A worker claims non-terminal batches that are unowned or whose lease
/// lapsed, earliest deadline first, and renews its lease well within its
/// TTL. Every claim and release bumps the batch epoch. Every status write of
/// the owner is a single conditional statement matching the batch ID, the
/// worker, the epoch and the expected source status; when it changes no row
/// the catalog reports whether ownership was lost or the status moved.
#[async_trait]
pub trait BatchOwnership: Send + Sync {
    /// Claim up to `limit` claimable batches for `worker` with a lease of
    /// `ttl`, skipping batches locked by concurrent claims. A claimed batch
    /// whose stored record cannot be read is moved to `failed` in the same
    /// transaction and not returned.
    ///
    /// # Errors
    ///
    /// Returns [`OwnershipError::Backend`] on persistence failure.
    async fn claim(
        &self,
        worker: &WorkerId,
        ttl: Duration,
        limit: u32,
    ) -> Result<Vec<OwnedBatch>, OwnershipError>;

    /// Extend the lease to `ttl` from now and report the batch status.
    ///
    /// # Errors
    ///
    /// Returns [`OwnershipError::Lost`] when the lease no longer matches, or
    /// [`OwnershipError::Backend`].
    async fn renew(&self, lease: &BatchLease, ttl: Duration)
    -> Result<LeaseStatus, OwnershipError>;

    /// Give the batch up so another worker can claim it at once.
    ///
    /// # Errors
    ///
    /// Returns [`OwnershipError::Lost`] when the lease no longer matches, or
    /// [`OwnershipError::Backend`].
    async fn release(&self, lease: &BatchLease) -> Result<(), OwnershipError>;

    /// Apply `transition` and return the batch as left by it.
    ///
    /// # Errors
    ///
    /// Returns [`OwnershipError::IllegalTransition`] for a step outside the
    /// transition table, [`OwnershipError::Lost`],
    /// [`OwnershipError::StatusChanged`] when the batch left the source
    /// status, or [`OwnershipError::Backend`].
    async fn transition(
        &self,
        lease: &BatchLease,
        transition: &Transition,
    ) -> Result<BatchInfo, OwnershipError>;

    /// Record that the owner is about to write output files, while the batch
    /// is `finalizing` or `cancelling`. Repeating it for the same lease is a
    /// no-op.
    ///
    /// # Errors
    ///
    /// Returns [`OwnershipError::Lost`], [`OwnershipError::StatusChanged`]
    /// for another status, or [`OwnershipError::Backend`].
    async fn begin_finalize_attempt(&self, lease: &BatchLease) -> Result<(), OwnershipError>;

    /// Forget a finalization attempt whose files are accounted for.
    ///
    /// # Errors
    ///
    /// Returns [`OwnershipError::Backend`] on persistence failure.
    async fn end_finalize_attempt(&self, batch: &BatchId, epoch: u64)
    -> Result<(), OwnershipError>;

    /// Up to `limit` finalization attempts of terminal batches that started
    /// more than `grace` ago.
    ///
    /// # Errors
    ///
    /// Returns [`OwnershipError::Backend`] on persistence failure.
    async fn stale_finalize_attempts(
        &self,
        grace: Duration,
        limit: u32,
    ) -> Result<Vec<FinalizeAttempt>, OwnershipError>;
}

#[cfg(test)]
mod tests {
    use crate::{
        batches::{
            model::BatchStatus,
            ownership::{BatchResults, TerminalStatus, Transition, WorkerId},
        },
        ids::OpensslRandom,
    };

    #[test]
    fn worker_ids_are_prefixed_and_fresh() {
        let id = WorkerId::generate(&OpensslRandom).unwrap();
        assert!(id.as_str().starts_with("worker_"));
        assert_eq!(id.as_str().len(), 39);
        assert_eq!(id.to_string(), id.as_str());
        assert_ne!(WorkerId::generate(&OpensslRandom).unwrap(), id);
    }

    #[test]
    fn every_transition_is_in_the_table() {
        let results = BatchResults::default();
        let transitions = [
            (
                Transition::Start { total: 1 },
                BatchStatus::Validating,
                BatchStatus::InProgress,
            ),
            (
                Transition::Fail { errors: Vec::new() },
                BatchStatus::Validating,
                BatchStatus::Failed,
            ),
            (
                Transition::ExpireUnstarted,
                BatchStatus::Validating,
                BatchStatus::Expired,
            ),
            (
                Transition::Finalize,
                BatchStatus::InProgress,
                BatchStatus::Finalizing,
            ),
            (
                Transition::Finish {
                    status: TerminalStatus::Completed,
                    results: results.clone(),
                },
                BatchStatus::Finalizing,
                BatchStatus::Completed,
            ),
            (
                Transition::Finish {
                    status: TerminalStatus::Expired,
                    results: results.clone(),
                },
                BatchStatus::Finalizing,
                BatchStatus::Expired,
            ),
            (
                Transition::Cancel {
                    results: results.clone(),
                },
                BatchStatus::Cancelling,
                BatchStatus::Cancelled,
            ),
        ];
        let aborts = [
            BatchStatus::InProgress,
            BatchStatus::Finalizing,
            BatchStatus::Cancelling,
        ]
        .map(|from| {
            (
                Transition::Abort {
                    from,
                    errors: Vec::new(),
                    results: Some(results.clone()),
                },
                from,
                BatchStatus::Failed,
            )
        });
        for (transition, from, to) in transitions.into_iter().chain(aborts) {
            assert_eq!((transition.from(), transition.to()), (from, to));
            assert!(from.can_transition_to(to), "{from} -> {to}");
        }
        let terminal = Transition::Abort {
            from: BatchStatus::Completed,
            errors: Vec::new(),
            results: None,
        };
        assert!(!terminal.from().can_transition_to(terminal.to()));
    }
}
