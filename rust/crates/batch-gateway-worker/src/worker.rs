//! The [`Worker`]: claims batches, processes each under a lease with bounded
//! concurrency, and runs the result collectors.

use std::{future::Future, sync::Arc};

use batch_gateway_core::{
    batches::{
        headers::HeaderAllowlist,
        ledger::BatchLedger,
        ownership::{BatchOwnership, WorkerId},
        signals::{BatchSignals, SignalSource},
    },
    files::service::FileService,
    ids::{OpensslRandom, RandomError},
    sealing::sealer::EnvelopeSealer,
};
use object_store::ObjectStore;
use tokio::{sync::watch, task::JoinSet, time::Instant};
use tracing::Instrument as _;

use crate::{
    batch, collector,
    config::{ConfigError, Settings, ValidatedWorker},
    metrics::{Counter, Executions, Listener, WorkerMetrics},
    routing::Router,
    spill::SpillStore,
    trace,
    transport::{TransportError, Transports},
};

/// Where the files store keeps every tenant's objects in S3.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FilesBucket {
    /// The bucket.
    pub bucket: String,
    /// Key prefix of every object, without a trailing `/`.
    pub prefix: Option<String>,
}

/// What a worker is built on. The worker owns every part.
pub struct WorkerDeps {
    /// Batch ownership.
    pub ownership: Box<dyn BatchOwnership>,
    /// The request ledger.
    pub ledger: Box<dyn BatchLedger>,
    /// Files, for input and output files.
    pub files: Box<dyn FileService>,
    /// Opens pass-through headers.
    pub sealer: EnvelopeSealer,
    /// Headers forwarded on dispatch; every other opened header is dropped.
    pub pass_through_headers: HeaderAllowlist,
    /// The object store behind the byte store of `files`, where the worker
    /// keeps spilled response bodies and the copy of each batch's input
    /// file under `results.spill_prefix`. The copy is made by a server-side
    /// copy within this store, so it must be the same store.
    pub spill_store: Arc<dyn ObjectStore>,
    /// The S3 bucket of the files store, where media references must stay in
    /// the batch tenant's folder; `None` when the store is not S3.
    pub files_bucket: Option<FilesBucket>,
    /// Where the worker records its metrics.
    pub metrics: WorkerMetrics,
    /// Hints that wake the claim loop and running batches before their
    /// poll intervals; without a sender the worker only polls.
    pub signals: BatchSignals,
    /// What sends `signals`; the worker reports whether it is connected and
    /// closes it on shutdown.
    pub signal_source: Option<Box<dyn SignalSource>>,
}

/// A worker failed to start.
#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    /// The configuration is unusable.
    #[error("invalid worker configuration")]
    Config(#[from] ConfigError),
    /// A producer could not be opened.
    #[error("could not open the llm-d-async transport")]
    Transport(#[from] TransportError),
    /// The worker ID could not be drawn.
    #[error("could not generate worker identifier")]
    Id(#[from] RandomError),
}

/// Shared state of a running worker.
pub(crate) struct Context {
    #[cfg(feature = "failpoints")]
    pub(crate) failpoints: batch_gateway_core::failpoints::Failpoints,
    /// This worker.
    pub(crate) worker: WorkerId,
    /// Batch ownership.
    pub(crate) ownership: Box<dyn BatchOwnership>,
    /// The request ledger.
    pub(crate) ledger: Box<dyn BatchLedger>,
    /// Files.
    pub(crate) files: Box<dyn FileService>,
    /// Opens pass-through headers.
    pub(crate) sealer: EnvelopeSealer,
    /// Headers forwarded on dispatch.
    pub(crate) pass_through_headers: HeaderAllowlist,
    /// Spilled bodies.
    pub(crate) spill: SpillStore,
    /// The S3 bucket of the files store.
    pub(crate) files_bucket: Option<FilesBucket>,
    /// Source of worker IDs, dispatch tokens and spill keys.
    pub(crate) random: OpensslRandom,
    /// Producers.
    pub(crate) transports: Transports,
    /// Model routing.
    pub(crate) router: Router,
    /// Timing and limits.
    pub(crate) settings: Settings,
    /// Metrics.
    pub(crate) metrics: WorkerMetrics,
    /// Hints of created and cancelled batches.
    pub(crate) signals: BatchSignals,
}

/// A batch worker.
pub struct Worker {
    /// Shared state.
    context: Context,
    /// What sends the hints, closed on shutdown.
    signal_source: Option<Box<dyn SignalSource>>,
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("worker", &self.context.worker)
            .finish_non_exhaustive()
    }
}

impl Worker {
    /// Draw a worker ID and open the producers of the validated `worker`.
    ///
    /// # Errors
    ///
    /// Returns [`WorkerError`] for an invalid spill prefix, an unreachable
    /// transport or a failed random source.
    pub async fn start(worker: &ValidatedWorker, deps: WorkerDeps) -> Result<Self, WorkerError> {
        let config = worker.config();
        let settings = worker.settings().clone();
        let router = Router::new(&config.routing, settings.fairness_id_from_tenant);
        let spill = SpillStore::new(deps.spill_store, &config.results.spill_prefix)?;
        let transports = Transports::open(&config.transport, router.queues()).await?;
        let random = OpensslRandom;
        let worker = WorkerId::generate(&random)?;
        tracing::info!(worker_id = %worker, queues = router.queues().len(), "batch worker started");
        deps.metrics
            .set_capacity(settings.max_concurrent_batches.get());
        Ok(Self {
            context: Context {
                #[cfg(feature = "failpoints")]
                failpoints: batch_gateway_core::failpoints::Failpoints::default(),
                worker,
                ownership: deps.ownership,
                ledger: deps.ledger,
                files: deps.files,
                sealer: deps.sealer,
                pass_through_headers: deps.pass_through_headers,
                spill,
                files_bucket: deps.files_bucket,
                random,
                transports,
                router,
                settings,
                metrics: deps.metrics,
                signals: deps.signals,
            },
            signal_source: deps.signal_source,
        })
    }

    /// Attach instance-scoped fault gates before starting the worker loop.
    #[cfg(feature = "failpoints")]
    #[must_use]
    pub fn with_failpoints(
        mut self,
        failpoints: batch_gateway_core::failpoints::Failpoints,
    ) -> Self {
        self.context.failpoints = failpoints;
        self
    }

    /// This worker's identifier.
    #[must_use]
    pub fn id(&self) -> &WorkerId {
        &self.context.worker
    }

    /// Process batches until `shutdown` resolves, then release every owned
    /// batch, stop the collectors and close the producers.
    pub async fn run(self, shutdown: impl Future<Output = ()> + Send) {
        let Self {
            context,
            signal_source,
        } = self;
        let context = Arc::new(context);
        let span = tracing::info_span!("batch_worker", worker_id = %context.worker);
        async move {
            let (stop, stopped) = watch::channel(false);
            let (executions, timer) = context.metrics.execution_timer();
            let mut timers = JoinSet::new();
            timers.spawn(timer);
            let listeners = [
                (
                    Listener::Batches,
                    signal_source.as_ref().map(|source| source.connected()),
                ),
                (
                    Listener::Results,
                    context.transports.result_listener_connected(),
                ),
            ];
            for (listener, connected) in listeners {
                if let Some(connected) = connected {
                    timers.spawn(report_listener(
                        context.metrics.clone(),
                        listener,
                        connected,
                        stopped.clone(),
                    ));
                }
            }
            let mut collectors = JoinSet::new();
            for index in 0..context.settings.collectors {
                collectors.spawn(
                    collector::run(Arc::clone(&context), executions.clone(), stopped.clone())
                        .instrument(tracing::info_span!("collector", index)),
                );
            }
            let mut batches = JoinSet::new();
            let mut next_claim = Instant::now();
            let mut created = context.signals.subscribe_created();
            let max = context.settings.max_concurrent_batches.get();
            tokio::pin!(shutdown);
            loop {
                let room = max.saturating_sub(batches.len());
                tokio::select! {
                    () = &mut shutdown => break,
                    Some(joined) = batches.join_next(), if !batches.is_empty() => {
                        if let Err(error) = joined {
                            tracing::error!(error = %error, "batch task failed");
                        }
                        context.metrics.set_active(batches.len());
                    }
                    () = tokio::time::sleep_until(next_claim), if room > 0 => {
                        next_claim = Instant::now() + context.settings.claim_interval;
                        created.mark_seen();
                        claim(&context, room, &mut batches, &executions, &stopped).await;
                        context.metrics.set_active(batches.len());
                    }
                    () = created.wait(), if room > 0 => next_claim = Instant::now(),
                }
            }
            stop.send_replace(true);
            while let Some(joined) = batches.join_next().await {
                if let Err(error) = joined {
                    tracing::error!(error = %error, "batch task failed");
                }
            }
            context.metrics.set_active(0);
            while let Some(joined) = collectors.join_next().await {
                if let Err(error) = joined {
                    tracing::error!(error = %error, "collector task failed");
                }
            }
            drop(executions);
            while let Some(joined) = timers.join_next().await {
                if let Err(error) = joined {
                    tracing::error!(error = %error, "execution timer task failed");
                }
            }
            context.transports.close().await;
            if let Some(source) = &signal_source {
                source.close().await;
            }
            tracing::info!("batch worker stopped");
        }
        .instrument(span)
        .await;
    }
}

/// Keep the gauge of `listener` in step with `connected` until `stopped`
/// turns true.
async fn report_listener(
    metrics: WorkerMetrics,
    listener: Listener,
    mut connected: watch::Receiver<bool>,
    mut stopped: watch::Receiver<bool>,
) {
    loop {
        metrics.set_listener_connected(listener, *connected.borrow_and_update());
        tokio::select! {
            changed = connected.changed() => if changed.is_err() {
                metrics.set_listener_connected(listener, false);
                return;
            },
            _ = stopped.wait_for(|stop| *stop) => return,
        }
    }
}

/// Claim up to `room` batches and start a task for each.
async fn claim(
    context: &Arc<Context>,
    room: usize,
    batches: &mut JoinSet<()>,
    executions: &Executions,
    stopped: &watch::Receiver<bool>,
) {
    let limit = u32::try_from(room).unwrap_or(u32::MAX);
    let cancels = context.signals.subscribe_cancelled();
    let claimed = match context
        .ownership
        .claim(&context.worker, context.settings.lease_ttl, limit)
        .await
    {
        Ok(claimed) => claimed,
        Err(error) => {
            tracing::warn!(error = %error, "claiming batches failed");
            return;
        }
    };
    context.metrics.add(
        Counter::BatchesClaimed,
        u64::try_from(claimed.len()).unwrap_or(u64::MAX),
    );
    for owned in claimed {
        // Failpoint worker/after-claim: pause this claimed batch until
        // its lease expires and another worker takes over, then resume it.
        // Lease-bound writes and finalization from the captured epoch must
        // be rejected. Collectors can still checkpoint valid request tokens
        // independently of batch ownership; those writes are token-fenced.
        #[cfg(feature = "failpoints")]
        if context.failpoints.hit("worker/after-claim").await.is_err() {
            continue;
        }
        context.metrics.queue_wait(owned.info.timestamps.created_at);
        let span = trace::batch_span(&owned, &context.worker);
        batches.spawn(
            batch::run(
                Arc::clone(context),
                owned,
                executions.clone(),
                cancels.clone(),
                stopped.clone(),
            )
            .instrument(span),
        );
    }
}
