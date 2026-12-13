//! The `gc` role: periodic garbage collection sweeps.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use batch_gateway_core::files::service::{FileReaper, FileServiceError};
use batch_gateway_worker::gc::{GcError, WorkerGc};
use tokio::time::MissedTickBehavior;

use crate::{metrics::Metrics, shutdown::Shutdown};

/// One garbage collection sweep, run once per pass.
#[async_trait]
pub trait Sweep: Send + Sync {
    /// Stable name, used as the `sweep` metric label.
    fn name(&self) -> &'static str;

    /// Run one pass. Returns `(outcome, count)` pairs of the items handled.
    ///
    /// # Errors
    ///
    /// Returns [`SweepError`] when the pass could not run; the next pass
    /// retries.
    async fn sweep(&self) -> Result<Vec<(&'static str, u64)>, SweepError>;
}

/// A sweep pass failed.
#[derive(Debug, thiserror::Error)]
pub enum SweepError {
    /// The file reaper failed.
    #[error("file reaper pass failed")]
    Files(#[source] FileServiceError),
    /// A worker sweep failed.
    #[error("worker sweep pass failed")]
    Worker(#[source] GcError),
}

/// Expired, deleted, failed and abandoned files, reaped by `R`.
pub struct FileSweep<R>(pub R);

#[async_trait]
impl<R: FileReaper> Sweep for FileSweep<R> {
    fn name(&self) -> &'static str {
        "files"
    }

    async fn sweep(&self) -> Result<Vec<(&'static str, u64)>, SweepError> {
        let report = self.0.reap_once().await.map_err(SweepError::Files)?;
        Ok(vec![
            ("staging_removed", report.staging_removed),
            ("expired", u64::from(report.expired)),
            ("abandoned", u64::from(report.abandoned)),
            ("claimed", u64::from(report.claimed)),
            ("purged", u64::from(report.purged)),
            ("superseded", u64::from(report.superseded)),
            ("deferred", u64::from(report.deferred)),
        ])
    }
}

/// Spilled bodies and ledger lines of terminal batches that a crashed or
/// superseded worker left behind.
pub struct StrandedLedgerSweep {
    /// The worker sweeps.
    pub gc: Arc<WorkerGc>,
    /// Batches handled per pass.
    pub limit: u32,
}

#[async_trait]
impl Sweep for StrandedLedgerSweep {
    fn name(&self) -> &'static str {
        "stranded_ledgers"
    }

    async fn sweep(&self) -> Result<Vec<(&'static str, u64)>, SweepError> {
        let swept = self
            .gc
            .sweep_stranded_ledgers(self.limit)
            .await
            .map_err(SweepError::Worker)?;
        Ok(vec![("swept", swept)])
    }
}

/// Output and error files of interrupted finalizations that no batch
/// references.
pub struct OrphanedOutputSweep {
    /// The worker sweeps.
    pub gc: Arc<WorkerGc>,
    /// Finalization attempts handled per pass.
    pub limit: u32,
}

#[async_trait]
impl Sweep for OrphanedOutputSweep {
    fn name(&self) -> &'static str {
        "orphaned_outputs"
    }

    async fn sweep(&self) -> Result<Vec<(&'static str, u64)>, SweepError> {
        let sweep = self
            .gc
            .sweep_orphaned_outputs(self.limit)
            .await
            .map_err(SweepError::Worker)?;
        Ok(vec![
            ("attempts", sweep.attempts),
            ("deleted", sweep.deleted),
        ])
    }
}

/// The registered sweeps and the interval between passes.
pub struct Gc {
    /// Sweeps run in registration order each pass.
    sweeps: Vec<Box<dyn Sweep>>,
    /// Time between the starts of two passes.
    interval: Duration,
    /// Pass and item counters.
    metrics: Metrics,
}

impl Gc {
    /// A collector without sweeps running every `interval`.
    #[must_use]
    pub fn new(interval: Duration, metrics: Metrics) -> Self {
        Self {
            sweeps: Vec::new(),
            interval,
            metrics,
        }
    }

    /// Add a sweep to every pass.
    pub fn register(&mut self, sweep: Box<dyn Sweep>) {
        self.metrics.gc_registered(sweep.name());
        self.sweeps.push(sweep);
    }

    /// Run a pass now and then every interval until `shutdown`; a pass in
    /// progress at shutdown is abandoned.
    pub async fn run(self, mut shutdown: Shutdown) {
        let mut ticks = tokio::time::interval(self.interval);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = shutdown.signalled() => break,
                _ = ticks.tick() => {}
            }
            tokio::select! {
                () = shutdown.signalled() => break,
                () = self.pass() => {}
            }
        }
        tracing::info!("gc role stopped");
    }

    /// Run every sweep once.
    async fn pass(&self) {
        for sweep in &self.sweeps {
            match sweep.sweep().await {
                Ok(items) => {
                    tracing::debug!(sweep = sweep.name(), ?items, "sweep pass finished");
                    self.metrics.gc_succeeded(sweep.name(), &items);
                }
                Err(error) => {
                    tracing::warn!(sweep = sweep.name(), error = %error, "sweep pass failed");
                    self.metrics.gc_failed(sweep.name());
                }
            }
        }
    }
}
