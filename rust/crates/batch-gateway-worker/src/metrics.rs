//! Worker metrics, registered in a registry the process passes in.
//!
//! The families without a `batch_gateway_` prefix carry the names, labels,
//! label values and buckets of the batch processor the gateway replaces, so
//! dashboards and alerts built on them keep working; `rust/docs/metrics.md`
//! maps every family.

use std::{
    collections::HashMap,
    future::Future,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use batch_gateway_core::batches::{ledger::BatchRequestId, model::BatchId};
use prometheus::{
    CounterVec, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec,
    Opts, Registry, core::Collector,
};
use tokio::sync::mpsc;

/// Buckets of the job processing and per-request execution durations:
/// 0.1 s doubling 15 times.
const PROCESS_TIME_BUCKETS: (f64, f64, usize) = (0.1, 2.0, 15);

/// Buckets of the queue wait: 0.1 s doubling 10 times.
const QUEUE_TIME_BUCKETS: (f64, f64, usize) = (0.1, 2.0, 10);

/// Buckets of the end-to-end latency: 1 s tripling 12 times.
const E2E_LATENCY_BUCKETS: (f64, f64, usize) = (1.0, 3.0, 12);

/// The `result` label of `jobs_processed_total`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobResult {
    /// Completed, or cancelled by the user.
    Success,
    /// Failed.
    Failed,
    /// Not processed by this worker.
    Skipped,
    /// Handed back for another owner.
    ReEnqueued,
    /// Expired.
    Expired,
    /// Ownership passed to another worker mid-processing.
    LostOwnership,
}

impl JobResult {
    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
            Self::ReEnqueued => "re_enqueued",
            Self::Expired => "expired",
            Self::LostOwnership => "lost_ownership",
        }
    }
}

/// The `reason` label of `jobs_processed_total`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobReason {
    /// Nothing beyond the result.
    None,
    /// Processing failed.
    SystemError,
    /// The worker was shutting down.
    GuardShutdown,
    /// The batch status is not one this worker can process.
    NotRunnableState,
    /// The deadline passed before the batch started.
    ExpiredDequeue,
    /// The deadline passed while the batch ran.
    ExpiredExecution,
}

impl JobReason {
    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::SystemError => "system_error",
            Self::GuardShutdown => "guard_shutdown",
            Self::NotRunnableState => "not_runnable_state",
            Self::ExpiredDequeue => "expired_dequeue",
            Self::ExpiredExecution => "expired_execution",
        }
    }
}

/// The `status` label of `batch_job_e2e_latency_seconds`: a terminal status.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TerminalLabel {
    /// `completed`.
    Completed,
    /// `cancelled`.
    Cancelled,
    /// `expired`.
    Expired,
    /// `failed`.
    Failed,
}

impl TerminalLabel {
    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Expired => "expired",
            Self::Failed => "failed",
        }
    }
}

/// The `phase` label of `batch_cancellation_total`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CancelPhase {
    /// Cancelled before any line ran.
    Queued,
    /// Cancelled while lines ran.
    InProgress,
}

impl CancelPhase {
    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::InProgress => "in_progress",
        }
    }
}

/// The `size_bucket` label of a batch with `total` lines.
#[must_use]
pub const fn size_bucket(total: u64) -> &'static str {
    match total {
        0..100 => "100",
        100..1_000 => "1000",
        1_000..10_000 => "10000",
        10_000..30_000 => "30000",
        _ => "large",
    }
}

/// Seconds from the Unix time `since` to now, zero for a time in the
/// future.
#[must_use]
pub fn seconds_since(since: i64) -> f64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_secs_f64());
    (now - since as f64).max(0.0)
}

/// Token counts of one response's `usage` object.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct TokenUsage {
    /// `usage.prompt_tokens`, zero when absent.
    pub prompt: f64,
    /// `usage.completion_tokens`, zero when absent.
    pub generation: f64,
}

impl TokenUsage {
    /// The usage reported by a response body: `None` when the body has no
    /// `usage` object, the object has neither count as a number, or either
    /// count is negative.
    #[must_use]
    pub fn of(body: &[u8]) -> Option<Self> {
        #[derive(Default)]
        struct RawUsage {
            prompt: Option<f64>,
            generation: Option<f64>,
        }

        struct UsageVisitor;

        impl<'de> serde::de::Visitor<'de> for UsageVisitor {
            type Value = Option<RawUsage>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a usage object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut raw = RawUsage::default();
                while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    match key.as_ref() {
                        "prompt_tokens" => {
                            raw.prompt = map.next_value::<OptNumber>()?.0;
                        }
                        "completion_tokens" => {
                            raw.generation = map.next_value::<OptNumber>()?.0;
                        }
                        _ => {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(Some(raw))
            }

            fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
        }

        struct OptNumber(Option<f64>);

        impl<'de> serde::Deserialize<'de> for OptNumber {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                struct NumVisitor;
                impl<'de> serde::de::Visitor<'de> for NumVisitor {
                    type Value = OptNumber;
                    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                        f.write_str("any JSON value")
                    }
                    fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<OptNumber, E> {
                        Ok(OptNumber(Some(v)))
                    }
                    #[allow(clippy::cast_precision_loss)]
                    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<OptNumber, E> {
                        Ok(OptNumber(Some(v as f64)))
                    }
                    #[allow(clippy::cast_precision_loss)]
                    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<OptNumber, E> {
                        Ok(OptNumber(Some(v as f64)))
                    }
                    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<OptNumber, E> {
                        Ok(OptNumber(None))
                    }
                    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<OptNumber, E> {
                        Ok(OptNumber(None))
                    }
                    fn visit_unit<E: serde::de::Error>(self) -> Result<OptNumber, E> {
                        Ok(OptNumber(None))
                    }
                    fn visit_seq<A: serde::de::SeqAccess<'de>>(
                        self,
                        mut seq: A,
                    ) -> Result<OptNumber, A::Error> {
                        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                        Ok(OptNumber(None))
                    }
                    fn visit_map<A: serde::de::MapAccess<'de>>(
                        self,
                        mut map: A,
                    ) -> Result<OptNumber, A::Error> {
                        while map
                            .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                            .is_some()
                        {}
                        Ok(OptNumber(None))
                    }
                }
                d.deserialize_any(NumVisitor)
            }
        }

        struct UsageField(Option<RawUsage>);

        impl<'de> serde::Deserialize<'de> for UsageField {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                d.deserialize_any(UsageVisitor).map(Self)
            }
        }

        #[derive(serde::Deserialize)]
        struct Envelope {
            usage: Option<UsageField>,
        }

        let raw = serde_json::from_slice::<Envelope>(body).ok()?.usage?.0?;
        if raw.prompt.is_none() && raw.generation.is_none() {
            return None;
        }
        let usage = Self {
            prompt: raw.prompt.unwrap_or_default(),
            generation: raw.generation.unwrap_or_default(),
        };
        (usage.prompt >= 0.0 && usage.generation >= 0.0).then_some(usage)
    }
}

/// A counter of the worker's own families.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Counter {
    /// `batch_gateway_worker_batches_claimed_total`.
    BatchesClaimed,
    /// `batch_gateway_worker_lines_ingested_total`.
    LinesIngested,
    /// `batch_gateway_worker_requests_enqueued_total`.
    RequestsEnqueued,
    /// `batch_gateway_worker_submits_unknown_total`.
    SubmitsUnknown,
    /// `batch_gateway_worker_submits_rejected_total`.
    SubmitsRejected,
    /// `batch_gateway_worker_lines_failed_unrouted_total`.
    LinesFailedUnrouted,
    /// `batch_gateway_worker_results_received_total`.
    ResultsReceived,
    /// `batch_gateway_worker_results_recorded_total`.
    ResultsRecorded,
    /// `batch_gateway_worker_results_discarded_total`.
    ResultsDiscarded,
    /// `batch_gateway_worker_results_unparsable_total`.
    ResultsUnparsable,
    /// `batch_gateway_worker_bodies_spilled_total`.
    BodiesSpilled,
    /// `batch_gateway_worker_output_files_created_total`.
    OutputFilesCreated,
    /// `batch_gateway_worker_pass_through_headers_dropped_total`.
    PassThroughHeadersDropped,
    /// Requests started by the direct HTTP backend.
    DirectRequests,
}

/// Name and help of each [`Counter`], in declaration order.
const COUNTERS: [(&str, &str); 14] = [
    (
        "batch_gateway_worker_batches_claimed_total",
        "Batches claimed by the worker.",
    ),
    (
        "batch_gateway_worker_lines_ingested_total",
        "Input lines recorded in the ledger.",
    ),
    (
        "batch_gateway_worker_requests_enqueued_total",
        "Requests the llm-d-async transport confirmed.",
    ),
    (
        "batch_gateway_worker_submits_unknown_total",
        "Submissions with an unknown outcome, retried with the same token.",
    ),
    (
        "batch_gateway_worker_submits_rejected_total",
        "Submissions the llm-d-async transport rejected.",
    ),
    (
        "batch_gateway_worker_lines_failed_unrouted_total",
        "Lines failed because their model has no route.",
    ),
    (
        "batch_gateway_worker_results_received_total",
        "Results leased from the result route.",
    ),
    (
        "batch_gateway_worker_results_recorded_total",
        "Results recorded in the ledger.",
    ),
    (
        "batch_gateway_worker_results_discarded_total",
        "Results acknowledged without being recorded.",
    ),
    (
        "batch_gateway_worker_results_unparsable_total",
        "Results that did not parse.",
    ),
    (
        "batch_gateway_worker_bodies_spilled_total",
        "Response bodies written to the byte store.",
    ),
    (
        "batch_gateway_worker_output_files_created_total",
        "Output and error files created.",
    ),
    (
        "batch_gateway_worker_pass_through_headers_dropped_total",
        "Opened pass-through headers dropped before dispatch.",
    ),
    (
        "batch_gateway_worker_direct_requests_total",
        "Direct HTTP requests started, excluding internal retries.",
    ),
];

/// When a request this worker dispatched was submitted, and its model.
#[derive(Debug)]
struct Submission {
    /// Submission instant.
    at: Instant,
    /// The `model` label.
    model: String,
}

/// Submissions of requests this worker dispatched, by batch.
type Dispatched = HashMap<BatchId, HashMap<BatchRequestId, Submission>>;

/// The metrics of one worker. Clones share the same series.
#[derive(Clone, Debug)]
pub struct WorkerMetrics {
    /// Direct-dispatch AIMD metrics, using Go's family and label names.
    aimd_limit: IntGaugeVec,
    aimd_decreases: IntCounterVec,
    aimd_increases: IntCounterVec,
    /// `jobs_processed_total{result,reason}`.
    jobs_processed: IntCounterVec,
    /// `job_processing_duration_seconds{size_bucket}`.
    job_processing: HistogramVec,
    /// `job_queue_wait_duration_seconds`.
    queue_wait: HistogramVec,
    /// `batch_job_e2e_latency_seconds{status}`.
    e2e_latency: HistogramVec,
    /// `batch_cancellation_total{phase}`.
    cancellations: IntCounterVec,
    /// `total_workers`.
    total_workers: IntGauge,
    /// `active_workers`.
    active_workers: IntGauge,
    /// `batch_gateway_worker_listener_connected{listener}`.
    listeners: IntGaugeVec,
    /// `request_errors_by_model_total{model}`.
    request_errors: IntCounterVec,
    /// `model_request_execution_duration_seconds{model}`.
    execution: HistogramVec,
    /// `batch_request_prompt_tokens_total{model}`.
    prompt_tokens: CounterVec,
    /// `batch_request_generation_tokens_total{model}`.
    generation_tokens: CounterVec,
    /// The worker's own counters, in [`Counter`] declaration order.
    counters: Vec<IntCounter>,
}

/// A Postgres `LISTEN` session of the worker.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Listener {
    /// Batch creation and cancellation notifications.
    Batches,
    /// llm-d-async result notifications.
    Results,
}

impl Listener {
    /// The `listener` label value.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Batches => "batches",
            Self::Results => "results",
        }
    }
}

/// Histogram options with exponential buckets.
fn histogram(
    name: &str,
    help: &str,
    (start, factor, count): (f64, f64, usize),
) -> prometheus::Result<HistogramOpts> {
    Ok(HistogramOpts::new(name, help)
        .buckets(prometheus::exponential_buckets(start, factor, count)?))
}

impl WorkerMetrics {
    /// Create every worker family and register it in `registry`.
    ///
    /// # Errors
    ///
    /// Returns the [`prometheus::Error`] of a family that is invalid or
    /// already registered.
    pub fn new(registry: &Registry) -> prometheus::Result<Self> {
        let jobs_processed = IntCounterVec::new(
            Opts::new("jobs_processed_total", "Total number of jobs processed"),
            &["result", "reason"],
        )?;
        let job_processing = HistogramVec::new(
            histogram(
                "job_processing_duration_seconds",
                "Duration of job processing in seconds",
                PROCESS_TIME_BUCKETS,
            )?,
            &["size_bucket"],
        )?;
        let queue_wait = HistogramVec::new(
            histogram(
                "job_queue_wait_duration_seconds",
                "Time from batch creation until a worker claimed it",
                QUEUE_TIME_BUCKETS,
            )?,
            &[],
        )?;
        let e2e_latency = HistogramVec::new(
            histogram(
                "batch_job_e2e_latency_seconds",
                "End-to-end job latency from submission to terminal state (completed, cancelled, expired, failed)",
                E2E_LATENCY_BUCKETS,
            )?,
            &["status"],
        )?;
        let cancellations = IntCounterVec::new(
            Opts::new(
                "batch_cancellation_total",
                "Total number of batch job cancellations",
            ),
            &["phase"],
        )?;
        let total_workers = IntGauge::new(
            "total_workers",
            "Batches the worker processes at the same time at most",
        )?;
        let active_workers = IntGauge::new("active_workers", "Batches being processed")?;
        let listeners = IntGaugeVec::new(
            Opts::new(
                "batch_gateway_worker_listener_connected",
                "1 while a Postgres LISTEN session delivers notifications, 0 while the worker only polls",
            ),
            &["listener"],
        )?;
        let request_errors = IntCounterVec::new(
            Opts::new(
                "request_errors_by_model_total",
                "Total number of request errors by model",
            ),
            &["model"],
        )?;
        let execution = HistogramVec::new(
            histogram(
                "model_request_execution_duration_seconds",
                "Time from submitting a request until its result arrived, by model",
                PROCESS_TIME_BUCKETS,
            )?,
            &["model"],
        )?;
        let prompt_tokens = CounterVec::new(
            Opts::new(
                "batch_request_prompt_tokens_total",
                "Total prompt tokens consumed by batch inference requests. Only counted when the inference response includes usage data.",
            ),
            &["model"],
        )?;
        let generation_tokens = CounterVec::new(
            Opts::new(
                "batch_request_generation_tokens_total",
                "Total generation tokens produced by batch inference requests. Only counted when the inference response includes usage data.",
            ),
            &["model"],
        )?;
        let aimd_limit = IntGaugeVec::new(
            Opts::new(
                "batch_processor_aimd_concurrency_limit",
                "Current direct endpoint concurrency limit.",
            ),
            &["endpoint"],
        )?;
        let aimd_decreases = IntCounterVec::new(
            Opts::new(
                "batch_processor_aimd_decreases_total",
                "Direct endpoint overload signals.",
            ),
            &["endpoint", "signal"],
        )?;
        let aimd_increases = IntCounterVec::new(
            Opts::new(
                "batch_processor_aimd_increases_total",
                "Direct endpoint additive increases.",
            ),
            &["endpoint"],
        )?;
        let counters = COUNTERS
            .iter()
            .map(|(name, help)| IntCounter::new(*name, *help))
            .collect::<prometheus::Result<Vec<_>>>()?;
        let mut collectors: Vec<Box<dyn Collector>> = vec![
            Box::new(aimd_limit.clone()),
            Box::new(aimd_decreases.clone()),
            Box::new(aimd_increases.clone()),
            Box::new(jobs_processed.clone()),
            Box::new(job_processing.clone()),
            Box::new(queue_wait.clone()),
            Box::new(e2e_latency.clone()),
            Box::new(cancellations.clone()),
            Box::new(total_workers.clone()),
            Box::new(active_workers.clone()),
            Box::new(listeners.clone()),
            Box::new(request_errors.clone()),
            Box::new(execution.clone()),
            Box::new(prompt_tokens.clone()),
            Box::new(generation_tokens.clone()),
        ];
        collectors.extend(
            counters
                .iter()
                .map(|counter| Box::new(counter.clone()) as Box<dyn Collector>),
        );
        for collector in collectors {
            registry.register(collector)?;
        }
        Ok(Self {
            aimd_limit,
            aimd_decreases,
            aimd_increases,
            jobs_processed,
            job_processing,
            queue_wait,
            e2e_latency,
            cancellations,
            total_workers,
            active_workers,
            listeners,
            request_errors,
            execution,
            prompt_tokens,
            generation_tokens,
            counters,
        })
    }

    /// Record one direct endpoint controller update; aliases bound cardinality.
    pub(crate) fn aimd(&self, endpoint: &str, old: usize, new: usize, decrease: Option<&str>) {
        self.aimd_limit
            .with_label_values(&[endpoint])
            .set(i64::try_from(new).unwrap_or(i64::MAX));
        if let Some(reason) = decrease {
            self.aimd_decreases
                .with_label_values(&[endpoint, reason])
                .inc();
        }
        if new > old {
            self.aimd_increases.with_label_values(&[endpoint]).inc();
        }
    }

    /// Add `n` to `counter`.
    pub(crate) fn add(&self, counter: Counter, n: u64) {
        if let Some(counter) = self.counters.get(counter as usize) {
            counter.inc_by(n);
        }
    }

    /// Count a batch this worker stopped processing.
    pub(crate) fn job_processed(&self, result: JobResult, reason: JobReason) {
        self.jobs_processed
            .with_label_values(&[result.as_str(), reason.as_str()])
            .inc();
    }

    /// Record the processing time of a batch of `total` lines.
    pub(crate) fn job_processing(&self, elapsed: Duration, total: u64) {
        self.job_processing
            .with_label_values(&[size_bucket(total)])
            .observe(elapsed.as_secs_f64());
    }

    /// Record the wait of a batch created at the Unix time `created_at`.
    pub(crate) fn queue_wait(&self, created_at: i64) {
        self.queue_wait
            .with_label_values::<&str>(&[])
            .observe(seconds_since(created_at));
    }

    /// Record a batch created at the Unix time `created_at` reaching
    /// `status`.
    pub(crate) fn terminal(&self, status: TerminalLabel, created_at: i64) {
        self.e2e_latency
            .with_label_values(&[status.as_str()])
            .observe(seconds_since(created_at));
    }

    /// Count a cancellation.
    pub(crate) fn cancelled(&self, phase: CancelPhase) {
        self.cancellations
            .with_label_values(&[phase.as_str()])
            .inc();
    }

    /// Record how many batches the worker may process at once.
    pub(crate) fn set_capacity(&self, capacity: usize) {
        self.total_workers
            .set(i64::try_from(capacity).unwrap_or(i64::MAX));
    }

    /// Record whether `listener` has a live session.
    pub(crate) fn set_listener_connected(&self, listener: Listener, connected: bool) {
        self.listeners
            .with_label_values(&[listener.as_str()])
            .set(i64::from(connected));
    }

    /// Record the number of batches being processed.
    pub(crate) fn set_active(&self, active: usize) {
        self.active_workers
            .set(i64::try_from(active).unwrap_or(i64::MAX));
    }

    /// Count `n` failed requests of `model`.
    pub(crate) fn request_errors(&self, model: Option<&str>, n: u64) {
        self.request_errors
            .with_label_values(&[model.unwrap_or_default()])
            .inc_by(n);
    }

    /// Add the token counts of one response of `model`.
    pub(crate) fn tokens(&self, model: Option<&str>, usage: TokenUsage) {
        let model = [model.unwrap_or_default()];
        self.prompt_tokens
            .with_label_values(&model)
            .inc_by(usage.prompt);
        self.generation_tokens
            .with_label_values(&model)
            .inc_by(usage.generation);
    }

    /// A handle that times the execution of submitted requests, and the
    /// future that records the times until every clone of the handle is
    /// dropped.
    pub(crate) fn execution_timer(&self) -> (Executions, impl Future<Output = ()> + use<>) {
        let (sender, mut events) = mpsc::unbounded_channel();
        let mut times = ExecutionTimes::new(self.execution.clone());
        let timer = async move {
            while let Some(event) = events.recv().await {
                times.record(event);
            }
        };
        (Executions(sender), timer)
    }
}

/// A change to the submissions [`ExecutionTimes`] tracks.
#[derive(Debug)]
enum Execution {
    /// A request was submitted.
    Submitted {
        /// Its batch.
        batch: BatchId,
        /// The request.
        request: BatchRequestId,
        /// The `model` label.
        model: Option<String>,
        /// Submission instant.
        at: Instant,
    },
    /// A result of a request arrived.
    Answered {
        /// Its batch.
        batch: BatchId,
        /// The request.
        request: BatchRequestId,
        /// Arrival instant.
        at: Instant,
    },
    /// The run of a batch ended.
    RunEnded {
        /// The batch.
        batch: BatchId,
        /// End instant.
        at: Instant,
    },
}

/// Reports submissions and results to the task owning [`ExecutionTimes`].
/// Clones report to the same task.
#[derive(Clone, Debug)]
pub(crate) struct Executions(mpsc::UnboundedSender<Execution>);

impl Executions {
    /// Remember that `request` of `batch`, naming `model`, was submitted at
    /// `at`.
    pub(crate) fn submitted(
        &self,
        batch: &BatchId,
        request: BatchRequestId,
        model: Option<String>,
        at: Instant,
    ) {
        self.send(Execution::Submitted {
            batch: batch.clone(),
            request,
            model,
            at,
        });
    }

    /// A result of `request` of `batch` arrived at `at`.
    pub(crate) fn answered(&self, batch: &BatchId, request: &BatchRequestId, at: Instant) {
        self.send(Execution::Answered {
            batch: batch.clone(),
            request: request.clone(),
            at,
        });
    }

    /// The run of `batch` ended at `at`.
    pub(crate) fn run_ended(&self, batch: &BatchId, at: Instant) {
        self.send(Execution::RunEnded {
            batch: batch.clone(),
            at,
        });
    }

    /// Hand `event` to the timer.
    fn send(&self, event: Execution) {
        if self.0.send(event).is_err() {
            tracing::debug!("execution timer stopped");
        }
    }
}

/// Submission instants of the requests this worker dispatched, observed
/// into `model_request_execution_duration_seconds` exactly once each.
#[derive(Debug)]
struct ExecutionTimes {
    /// `model_request_execution_duration_seconds{model}`.
    execution: HistogramVec,
    /// Submissions without a result yet.
    dispatched: Dispatched,
}

impl ExecutionTimes {
    /// No submissions, observed into `execution`.
    fn new(execution: HistogramVec) -> Self {
        Self {
            execution,
            dispatched: Dispatched::new(),
        }
    }

    /// Apply `event`.
    fn record(&mut self, event: Execution) {
        match event {
            Execution::Submitted {
                batch,
                request,
                model,
                at,
            } => self.submitted(batch, request, model, at),
            Execution::Answered { batch, request, at } => self.answered(&batch, &request, at),
            Execution::RunEnded { batch, at } => self.run_ended(&batch, at),
        }
    }

    /// Remember that `request` of `batch`, naming `model`, was submitted at
    /// `at`.
    fn submitted(
        &mut self,
        batch: BatchId,
        request: BatchRequestId,
        model: Option<String>,
        at: Instant,
    ) {
        self.dispatched.entry(batch).or_default().insert(
            request,
            Submission {
                at,
                model: model.unwrap_or_default(),
            },
        );
    }

    /// A result of `request` of `batch` arrived at `at`: record its
    /// execution time when this worker submitted it and has not yet.
    fn answered(&mut self, batch: &BatchId, request: &BatchRequestId, at: Instant) {
        let submitted = self
            .dispatched
            .get_mut(batch)
            .and_then(|requests| requests.remove(request));
        if let Some(submitted) = submitted {
            self.observe(&submitted, at);
        }
    }

    /// The run of `batch` ended at `at`: record the execution time of every
    /// submission still without a result as cut off at `at`, so each
    /// submission is observed exactly once.
    fn run_ended(&mut self, batch: &BatchId, at: Instant) {
        let outstanding = self.dispatched.remove(batch);
        for submitted in outstanding.into_iter().flat_map(HashMap::into_values) {
            self.observe(&submitted, at);
        }
    }

    /// Observe the time from `submitted` to `at`.
    fn observe(&self, submitted: &Submission, at: Instant) {
        self.execution
            .with_label_values(&[submitted.model.as_str()])
            .observe(at.saturating_duration_since(submitted.at).as_secs_f64());
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use batch_gateway_core::batches::{ledger::BatchRequestId, model::BatchId};
    use prometheus::{Encoder as _, Registry, TextEncoder};

    use crate::metrics::{
        CancelPhase, Counter, ExecutionTimes, JobReason, JobResult, TerminalLabel, TokenUsage,
        WorkerMetrics, size_bucket,
    };

    fn exposition(registry: &Registry) -> String {
        let mut buffer = Vec::new();
        TextEncoder::new()
            .encode(&registry.gather(), &mut buffer)
            .unwrap();
        String::from_utf8(buffer).unwrap()
    }

    #[test]
    fn size_buckets_follow_line_count_thresholds() {
        for (total, bucket) in [
            (0, "100"),
            (99, "100"),
            (100, "1000"),
            (999, "1000"),
            (1_000, "10000"),
            (9_999, "10000"),
            (10_000, "30000"),
            (29_999, "30000"),
            (30_000, "large"),
            (u64::MAX, "large"),
        ] {
            assert_eq!(size_bucket(total), bucket, "{total}");
        }
    }

    #[test]
    fn token_usage_follows_the_usage_object() {
        let usage = |body: &str| TokenUsage::of(body.as_bytes());
        assert_eq!(
            usage(
                r#"{"id":"x","usage":{"prompt_tokens":12,"completion_tokens":7,"total_tokens":19}}"#
            ),
            Some(TokenUsage {
                prompt: 12.0,
                generation: 7.0
            })
        );
        assert_eq!(
            usage(r#"{"usage":{"prompt_tokens":3}}"#),
            Some(TokenUsage {
                prompt: 3.0,
                generation: 0.0
            })
        );
        assert_eq!(
            usage(r#"{"usage":{"prompt_tokens":"3","completion_tokens":2.5}}"#),
            Some(TokenUsage {
                prompt: 0.0,
                generation: 2.5
            })
        );
        for body in [
            r#"{"id":"x"}"#,
            r#"{"usage":null}"#,
            r#"{"usage":{"total_tokens":4}}"#,
            r#"{"usage":{"prompt_tokens":-1,"completion_tokens":2}}"#,
            r#"{"usage":{"prompt_tokens":1,"completion_tokens":-2}}"#,
            r#"{"usage":3}"#,
            "not json",
            "[]",
        ] {
            assert_eq!(usage(body), None, "{body}");
        }
    }

    #[test]
    fn families_carry_the_processor_names_labels_and_buckets() {
        let registry = Registry::new();
        let metrics = WorkerMetrics::new(&registry).unwrap();
        let text = exposition(&registry);
        for line in [
            "# TYPE total_workers gauge",
            "total_workers 0",
            "# TYPE active_workers gauge",
            "active_workers 0",
            "batch_gateway_worker_batches_claimed_total 0",
            "batch_gateway_worker_pass_through_headers_dropped_total 0",
        ] {
            assert!(text.contains(line), "{line}\n{text}");
        }
        assert!(!text.contains("jobs_processed_total"), "{text}");
        assert!(!text.contains("job_queue_wait_duration_seconds"), "{text}");

        metrics.set_capacity(4);
        metrics.set_active(2);
        metrics.job_processed(JobResult::Success, JobReason::None);
        metrics.job_processed(JobResult::Expired, JobReason::ExpiredDequeue);
        metrics.job_processed(JobResult::Expired, JobReason::ExpiredDequeue);
        metrics.job_processing(Duration::from_millis(150), 120);
        metrics.queue_wait(0);
        metrics.terminal(TerminalLabel::Cancelled, 0);
        metrics.cancelled(CancelPhase::InProgress);
        metrics.cancelled(CancelPhase::Queued);
        metrics.request_errors(Some("m1"), 2);
        metrics.request_errors(None, 1);
        metrics.tokens(
            Some("m1"),
            TokenUsage {
                prompt: 10.0,
                generation: 2.5,
            },
        );
        metrics.add(Counter::ResultsRecorded, 5);
        metrics.add(Counter::PassThroughHeadersDropped, 1);
        let text = exposition(&registry);
        for line in [
            "total_workers 4",
            "active_workers 2",
            "jobs_processed_total{reason=\"none\",result=\"success\"} 1",
            "jobs_processed_total{reason=\"expired_dequeue\",result=\"expired\"} 2",
            "job_processing_duration_seconds_bucket{size_bucket=\"1000\",le=\"0.1\"} 0",
            "job_processing_duration_seconds_bucket{size_bucket=\"1000\",le=\"0.2\"} 1",
            "job_processing_duration_seconds_bucket{size_bucket=\"1000\",le=\"1638.4\"} 1",
            "job_processing_duration_seconds_count{size_bucket=\"1000\"} 1",
            "job_queue_wait_duration_seconds_bucket{le=\"51.2\"} 0",
            "job_queue_wait_duration_seconds_bucket{le=\"+Inf\"} 1",
            "batch_job_e2e_latency_seconds_bucket{status=\"cancelled\",le=\"177147\"} 0",
            "batch_job_e2e_latency_seconds_count{status=\"cancelled\"} 1",
            "batch_cancellation_total{phase=\"in_progress\"} 1",
            "batch_cancellation_total{phase=\"queued\"} 1",
            "request_errors_by_model_total{model=\"m1\"} 2",
            "request_errors_by_model_total{model=\"\"} 1",
            "batch_request_prompt_tokens_total{model=\"m1\"} 10",
            "batch_request_generation_tokens_total{model=\"m1\"} 2.5",
            "batch_gateway_worker_results_recorded_total 5",
            "batch_gateway_worker_pass_through_headers_dropped_total 1",
        ] {
            assert!(text.contains(line), "{line}\n{text}");
        }
        assert_eq!(
            text.matches("job_processing_duration_seconds_bucket{size_bucket=\"1000\"")
                .count(),
            16
        );
        assert_eq!(
            text.matches("job_queue_wait_duration_seconds_bucket")
                .count(),
            11
        );
        assert_eq!(
            text.matches("batch_job_e2e_latency_seconds_bucket{status=\"cancelled\"")
                .count(),
            13
        );
        assert!(WorkerMetrics::new(&registry).is_err());
    }

    #[test]
    fn every_submission_is_timed_exactly_once() {
        let registry = Registry::new();
        let metrics = WorkerMetrics::new(&registry).unwrap();
        let mut times = ExecutionTimes::new(metrics.execution.clone());
        let batch: BatchId = "batch_0123456789abcdef0123456789abcdef".parse().unwrap();
        let request = BatchRequestId::derive(&batch, "c1");
        let other = BatchRequestId::derive(&batch, "c2");
        let unsubmitted = BatchRequestId::derive(&batch, "c3");
        let submitted = Instant::now();
        times.submitted(
            batch.clone(),
            request.clone(),
            Some("m1".to_owned()),
            submitted,
        );
        let answered = submitted + Duration::from_millis(300);
        times.answered(&batch, &unsubmitted, answered);
        times.answered(&batch, &request, answered);
        times.answered(&batch, &request, answered);
        let text = exposition(&registry);
        assert!(
            text.contains("model_request_execution_duration_seconds_count{model=\"m1\"} 1"),
            "{text}"
        );
        assert!(
            text.contains(
                "model_request_execution_duration_seconds_bucket{model=\"m1\",le=\"0.2\"} 0"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "model_request_execution_duration_seconds_bucket{model=\"m1\",le=\"0.4\"} 1"
            ),
            "{text}"
        );

        times.submitted(batch.clone(), other.clone(), None, submitted);
        times.run_ended(&batch, submitted + Duration::from_secs(2));
        times.answered(&batch, &other, answered);
        times.run_ended(&batch, submitted + Duration::from_secs(3));
        let text = exposition(&registry);
        assert!(
            text.contains("model_request_execution_duration_seconds_count{model=\"m1\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("model_request_execution_duration_seconds_count{model=\"\"} 1"),
            "a request without a result is cut off when the run ends, once: {text}"
        );
        assert!(
            text.contains(
                "model_request_execution_duration_seconds_bucket{model=\"\",le=\"1.6\"} 0"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "model_request_execution_duration_seconds_bucket{model=\"\",le=\"3.2\"} 1"
            ),
            "{text}"
        );
    }

    #[tokio::test]
    async fn the_timer_records_reports_from_every_handle_until_they_are_dropped() {
        let registry = Registry::new();
        let metrics = WorkerMetrics::new(&registry).unwrap();
        let (executions, timer) = metrics.execution_timer();
        let timer = tokio::spawn(timer);
        let collector = executions.clone();
        let batch: BatchId = "batch_0123456789abcdef0123456789abcdef".parse().unwrap();
        let answered = BatchRequestId::derive(&batch, "c1");
        let cut_off = BatchRequestId::derive(&batch, "c2");
        let submitted = Instant::now();
        executions.submitted(&batch, answered.clone(), Some("m1".to_owned()), submitted);
        executions.submitted(&batch, cut_off.clone(), Some("m1".to_owned()), submitted);
        collector.answered(&batch, &answered, submitted + Duration::from_millis(300));
        executions.run_ended(&batch, submitted + Duration::from_secs(2));
        collector.answered(&batch, &cut_off, submitted + Duration::from_secs(3));
        drop(executions);
        assert!(!timer.is_finished(), "a handle is still alive");
        drop(collector);
        tokio::time::timeout(Duration::from_secs(5), timer)
            .await
            .unwrap()
            .unwrap();
        let text = exposition(&registry);
        for line in [
            "model_request_execution_duration_seconds_count{model=\"m1\"} 2",
            "model_request_execution_duration_seconds_bucket{model=\"m1\",le=\"0.2\"} 0",
            "model_request_execution_duration_seconds_bucket{model=\"m1\",le=\"0.4\"} 1",
            "model_request_execution_duration_seconds_bucket{model=\"m1\",le=\"1.6\"} 1",
            "model_request_execution_duration_seconds_bucket{model=\"m1\",le=\"3.2\"} 2",
        ] {
            assert!(text.contains(line), "{line}\n{text}");
        }
    }
}
