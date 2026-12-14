//! Processing of one owned batch, from its claimed status to a terminal
//! status, under a lease renewed alongside the work.
//!
//! ```text
//!  validating ──ingest ok──▶ in_progress ──all lines done──▶ finalizing ──files──▶ completed
//!      │ │                     │   │                                      └──────▶ expired
//!      │ └─invalid──▶ failed   │   └─deadline: cancel, fail rest, ─▶ finalizing
//!      └─deadline──▶ expired   └─api cancel──▶ cancelling ──cancel, fail rest, files──▶ cancelled
//! ```
//!
//! Every step is restartable: a new owner resumes from the recorded status
//! and ledger. A step that fails on a transient error is retried with
//! exponential backoff; a permanent error, or transient errors that last
//! longer than the retry budget, fail the batch:
//!
//! ```text
//!  validating ─────────────────────────────────────────────────────▶ failed
//!  in_progress ──stop lines (batch_failed)──▶ finalizing ──files?──▶ failed
//!  finalizing, cancelling ──stop lines, files if they can be written──▶ failed
//! ```

use std::{sync::Arc, time::Duration};

use batch_gateway_core::{
    batches::{
        headers::{HeaderAllowlist, OpenHeadersError, PassThroughHeaders},
        ledger::{BATCH_CANCELLED, BATCH_EXPIRED, BATCH_FAILED, LedgerError},
        model::{BatchErrorEntry, BatchInfo, BatchStatus},
        ownership::{
            BatchLease, BatchResults, LeaseStatus, OwnedBatch, OwnershipError, TerminalStatus,
            Transition,
        },
        signals::CancelWaiter,
    },
    files::{catalog::BackendFailure, model::FileId, service::FileServiceError},
    ids::RandomError,
    owner::StateOwner,
    sealing::{SealError, SealedBytes},
    trace_context::TraceContext,
};
use llm_d_async_producer::{
    producer::ProducerError,
    wire::{InvalidRequest, InvalidRequestToken, RequestId},
};
use tokio::{sync::watch, time::Instant};

use crate::{
    codes,
    dispatch::{self, DispatchState},
    finalize, ingest,
    metrics::{
        CancelPhase, Counter, Executions, JobReason, JobResult, TerminalLabel, WorkerMetrics,
    },
    output::OutputLineError,
    spill::SpillError,
    worker::Context,
};

/// A step failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StepError {
    /// A status write did not apply.
    #[error("batch ownership")]
    Ownership(#[from] OwnershipError),
    /// The ledger failed.
    #[error("batch ledger")]
    Ledger(#[from] LedgerError),
    /// The Files service failed.
    #[error("files")]
    Files(#[from] FileServiceError),
    /// The spill store failed.
    #[error("spill store")]
    Spill(#[from] SpillError),
    /// The transport failed.
    #[error("llm-d-async producer")]
    Producer(#[from] ProducerError),
    /// Randomness was unavailable.
    #[error("random source")]
    Random(#[from] RandomError),
    /// An output line could not be written.
    #[error("output line")]
    Output(#[from] OutputLineError),
    /// A ledger request ID is not a wire request ID.
    #[error("request id")]
    RequestId(#[source] InvalidRequest),
    /// A ledger token is not a wire token.
    #[error("request token")]
    Token(#[source] InvalidRequestToken),
    /// Opening the pass-through headers failed transiently.
    #[error("pass-through headers")]
    Sealing(#[source] SealError),
}

impl StepError {
    /// Whether repeating the step would fail the same way.
    pub(crate) fn permanent(&self) -> bool {
        let backend = |failure: BackendFailure| failure == BackendFailure::NonRetryable;
        match self {
            Self::Ownership(OwnershipError::Backend(error))
            | Self::Ledger(LedgerError::Backend(error)) => backend(error.failure),
            Self::Ownership(_) | Self::Random(_) | Self::Sealing(_) => false,
            Self::Files(error) => matches!(
                error,
                FileServiceError::InvalidField(_)
                    | FileServiceError::UploadTooLarge
                    | FileServiceError::QuotaExceeded
            ),
            Self::Spill(error) => matches!(error, SpillError::ForeignKey),
            Self::Producer(error) => matches!(
                error,
                ProducerError::InvalidRequest { .. }
                    | ProducerError::Encode(_)
                    | ProducerError::MissingSequencePlaceholder
                    | ProducerError::ForeignLease
            ),
            Self::Output(_) | Self::RequestId(_) | Self::Token(_) => true,
        }
    }
}

/// `error` and its sources, for logs.
pub(crate) fn chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

/// How processing of a batch ended.
#[derive(Debug, Eq, PartialEq)]
enum Ended {
    /// The batch reached a terminal status.
    Terminal,
    /// Another worker owns the batch, or it was released.
    Lost,
    /// The worker is shutting down.
    Stopped,
    /// The batch cannot be processed by this worker.
    Abandoned,
}

/// The pass-through headers of a batch, opened at most once.
#[derive(Debug)]
enum Headers {
    /// Not opened yet.
    Sealed(Option<SealedBytes>),
    /// Opened.
    Open(PassThroughHeaders),
    /// Could not be opened.
    Unavailable,
}

/// An owned batch being processed, borrowing what its task owns.
pub(crate) struct BatchRun<'a> {
    /// Shared worker state.
    pub(crate) context: &'a Context,
    /// Times the execution of submitted requests.
    pub(crate) executions: &'a Executions,
    /// The lease.
    pub(crate) lease: BatchLease,
    /// The batch as last written by this owner.
    pub(crate) info: BatchInfo,
    /// The batch owner.
    pub(crate) owner: StateOwner,
    /// Pass-through headers.
    headers: Headers,
    /// Trace context stored at creation, sent on dispatch when spans are
    /// not exported.
    pub(crate) trace_context: Option<TraceContext>,
    /// Status and clock reported by the latest lease renewal.
    pub(crate) observed: watch::Receiver<LeaseStatus>,
    /// Output and error files created under this lease.
    pub(crate) created_files: Vec<FileId>,
    /// This owner moved the batch to its terminal status.
    terminated: bool,
    /// A terminal status write is in flight: losing the lease now is the
    /// write's own release, so the lease keeper waits for it.
    finishing: watch::Sender<bool>,
    /// Dispatch state kept between passes.
    pub(crate) dispatch: DispatchState,
    /// Processing failed for good: the errors the batch fails with.
    aborting: Option<Vec<BatchErrorEntry>>,
}

/// Retry timing of a failing step.
#[derive(Debug, Default)]
struct Retry {
    /// When the current run of failures started.
    since: Option<Instant>,
    /// Pause before the next attempt.
    backoff: Duration,
}

impl Retry {
    /// Record a failure; returns the pause before the next attempt, or
    /// `None` once failures have lasted `budget`.
    fn failed(&mut self, first: Duration, max: Duration, budget: Duration) -> Option<Duration> {
        let since = *self.since.get_or_insert_with(Instant::now);
        if since.elapsed() >= budget {
            return None;
        }
        self.backoff = if self.backoff.is_zero() {
            first
        } else {
            self.backoff.saturating_mul(2).min(max)
        };
        Some(self.backoff)
    }

    /// Record a success.
    fn succeeded(&mut self) {
        *self = Self::default();
    }
}

/// Process `owned` until it is terminal, ownership is lost, or `stopped`
/// turns true, then clean up or release it. Submissions and the end of the
/// run are reported to `executions`. A hint on `cancels` naming the batch
/// renews the lease at once, so a cancellation is seen without waiting for
/// the next renewal.
pub(crate) async fn run(
    context: Arc<Context>,
    owned: OwnedBatch,
    executions: Executions,
    cancels: CancelWaiter,
    mut stopped: watch::Receiver<bool>,
) {
    let (renewed, observed) = watch::channel(LeaseStatus {
        status: owned.info.status,
        clock: owned.clock,
    });
    let lease = owned.lease.clone();
    let (finishing_tx, finishing_rx) = watch::channel(false);
    let mut batch = BatchRun {
        context: &context,
        executions: &executions,
        lease: owned.lease,
        info: owned.info,
        owner: owned.owner,
        headers: Headers::Sealed(owned.sealed_headers),
        trace_context: owned.trace_context,
        observed,
        created_files: Vec::new(),
        terminated: false,
        finishing: finishing_tx,
        dispatch: DispatchState::default(),
        aborting: (owned.takeovers > codes::MAX_TAKEOVERS).then(|| {
            vec![BatchErrorEntry {
                code: codes::PROCESSING_FAILED.to_owned(),
                message: codes::TAKEOVERS_EXHAUSTED_MESSAGE.to_owned(),
                param: None,
                line: None,
            }]
        }),
    };
    let started = Instant::now();
    tracing::info!(status = %batch.info.status, takeovers = owned.takeovers, "batch claimed");
    if batch.aborting.is_some() {
        tracing::warn!("batch taken over too often, failing it");
    }
    let ended = tokio::select! {
        biased;
        () = async {
            if stopped.wait_for(|stop| *stop).await.is_err() {
                std::future::pending::<()>().await;
            }
        } => Ended::Stopped,
        ended = batch.drive() => ended,
        () = keep_lease(&context, &lease, renewed, cancels, finishing_rx) => Ended::Lost,
    };
    let metrics = &context.metrics;
    let ran = batch.info.timestamps.in_progress_at.is_some();
    let timed = match ended {
        Ended::Terminal => batch.terminated,
        Ended::Lost | Ended::Stopped => true,
        Ended::Abandoned => false,
    };
    if ran && timed {
        metrics.job_processing(started.elapsed(), batch.info.request_counts.total);
    }
    match ended {
        Ended::Terminal => {
            if !batch.terminated {
                metrics.job_processed(JobResult::Skipped, JobReason::NotRunnableState);
            }
            tracing::info!(status = %batch.info.status, "batch done");
            batch.clean_up().await;
        }
        Ended::Lost => {
            metrics.job_processed(JobResult::LostOwnership, JobReason::None);
            tracing::warn!("batch ownership lost");
        }
        Ended::Stopped | Ended::Abandoned => {
            if ended == Ended::Stopped {
                metrics.job_processed(JobResult::ReEnqueued, JobReason::GuardShutdown);
            } else {
                metrics.job_processed(JobResult::Skipped, JobReason::NotRunnableState);
            }
            match context.ownership.release(&lease).await {
                Ok(()) => tracing::info!("batch released"),
                Err(error) => tracing::warn!(error = %chain(&error), "releasing batch failed"),
            }
        }
    }
    executions.run_ended(&lease.batch, std::time::Instant::now());
}

/// Renew `lease` until ownership is lost, publishing every renewal. While
/// `finishing` is set the loss is not reported, since the terminal write in
/// flight releases the lease itself and must complete for clean-up to run.
async fn keep_lease(
    context: &Context,
    lease: &BatchLease,
    renewed: watch::Sender<LeaseStatus>,
    cancels: CancelWaiter,
    mut finishing: watch::Receiver<bool>,
) {
    lose_lease(context, lease, renewed, cancels).await;
    let _ = finishing.wait_for(|is_finishing| !*is_finishing).await;
}

/// Renew `lease` until ownership is lost, publishing every renewal, every
/// renewal interval and at each cancellation hint naming the batch.
async fn lose_lease(
    context: &Context,
    lease: &BatchLease,
    renewed: watch::Sender<LeaseStatus>,
    mut cancels: CancelWaiter,
) {
    let mut last_renewal = tokio::time::Instant::now();
    loop {
        tokio::select! {
            () = tokio::time::sleep(context.settings.renew_interval) => {}
            () = cancels.wait_for(&lease.batch) => {}
        }
        match context
            .ownership
            .renew(lease, context.settings.lease_ttl)
            .await
        {
            Ok(status) => {
                last_renewal = tokio::time::Instant::now();
                renewed.send_replace(status);
            }
            Err(OwnershipError::Lost) => return,
            Err(error) => {
                tracing::warn!(error = %chain(&error), "lease renewal failed");
                if last_renewal.elapsed() >= context.settings.lease_ttl {
                    return;
                }
            }
        }
    }
}

impl BatchRun<'_> {
    /// Run steps until the batch is terminal or cannot continue. Transient
    /// failures are retried with backoff for up to the retry budget; a
    /// permanent failure, or the budget running out, fails the batch.
    async fn drive(&mut self) -> Ended {
        let settings = self.context.settings.clone();
        let mut retry = Retry::default();
        loop {
            let step = match (self.info.status, self.aborting.is_some()) {
                (
                    BatchStatus::Completed
                    | BatchStatus::Failed
                    | BatchStatus::Expired
                    | BatchStatus::Cancelled,
                    _,
                ) => return Ended::Terminal,
                (_, true) => self.abort().await,
                (BatchStatus::Validating, false) => self.validate().await,
                (BatchStatus::InProgress, false) => self.progress().await,
                (BatchStatus::Finalizing, false) => self.finalize().await,
                (BatchStatus::Cancelling, false) => self.cancel().await,
            };
            match step {
                Ok(()) => retry.succeeded(),
                Err(StepError::Ownership(OwnershipError::StatusChanged { status })) => {
                    tracing::info!(status = %status, "batch status changed");
                    self.info.status = status;
                }
                Err(StepError::Ownership(OwnershipError::Lost)) => return Ended::Lost,
                Err(StepError::Ownership(error @ OwnershipError::IllegalTransition { .. })) => {
                    tracing::error!(error = %error, "batch cannot be processed");
                    return Ended::Abandoned;
                }
                Err(error) if self.aborting.is_some() => {
                    let pause = retry
                        .failed(
                            settings.retry_backoff,
                            settings.max_retry_backoff,
                            Duration::MAX,
                        )
                        .unwrap_or(settings.max_retry_backoff);
                    tracing::warn!(error = %chain(&error), "failing the batch failed, retrying");
                    tokio::time::sleep(pause).await;
                }
                Err(error) => {
                    let pause = if error.permanent() {
                        None
                    } else {
                        retry.failed(
                            settings.retry_backoff,
                            settings.max_retry_backoff,
                            settings.step_retry_budget,
                        )
                    };
                    match pause {
                        Some(pause) => {
                            tracing::warn!(error = %chain(&error), backoff_ms = pause.as_millis(), "batch step failed, retrying");
                            tokio::time::sleep(pause).await;
                        }
                        None => {
                            tracing::error!(error = %chain(&error), permanent = error.permanent(), "batch step failed for good, failing the batch");
                            retry.succeeded();
                            self.aborting = Some(vec![BatchErrorEntry {
                                code: codes::PROCESSING_FAILED.to_owned(),
                                message: codes::PROCESSING_FAILED_MESSAGE.to_owned(),
                                param: None,
                                line: None,
                            }]);
                        }
                    }
                }
            }
        }
    }

    /// Fail the batch after processing failed for good: stop its lines,
    /// write the files when they can be written, and move it to `failed`.
    async fn abort(&mut self) -> Result<(), StepError> {
        let errors = self.aborting.clone().unwrap_or_default();
        let from = self.info.status;
        match from {
            BatchStatus::Validating => self.transition(Transition::Fail { errors }).await,
            BatchStatus::InProgress => {
                self.stop_unfinished(BATCH_FAILED, codes::BATCH_FAILED_MESSAGE)
                    .await?;
                self.transition(Transition::Finalize).await
            }
            BatchStatus::Finalizing | BatchStatus::Cancelling => {
                let started = self.info.timestamps.in_progress_at.is_some();
                if started && from == BatchStatus::Cancelling {
                    self.stop_unfinished(BATCH_FAILED, codes::BATCH_FAILED_MESSAGE)
                        .await?;
                }
                let results = if started {
                    match finalize::write(self).await {
                        Ok((results, _)) => Some(results),
                        Err(error @ StepError::Ownership(_)) => return Err(error),
                        Err(error) => {
                            tracing::warn!(error = %chain(&error), "output files could not be written");
                            None
                        }
                    }
                } else {
                    None
                };
                self.transition(Transition::Abort {
                    from,
                    errors,
                    results,
                })
                .await
            }
            BatchStatus::Completed
            | BatchStatus::Failed
            | BatchStatus::Expired
            | BatchStatus::Cancelled => Ok(()),
        }
    }

    /// The batch ID.
    pub(crate) fn id(&self) -> &batch_gateway_core::batches::model::BatchId {
        &self.lease.batch
    }

    /// Whether the catalog clock passed the batch deadline.
    pub(crate) fn expired(&self) -> bool {
        self.observed.borrow().clock >= self.info.timestamps.expires_at
    }

    /// Whether the latest renewal saw an API cancellation.
    pub(crate) fn cancel_requested(&self) -> bool {
        self.info.status != BatchStatus::Cancelling
            && self.observed.borrow().status == BatchStatus::Cancelling
    }

    /// Whether dispatch must stop for a cancellation or the deadline.
    pub(crate) fn interrupted(&self) -> bool {
        self.cancel_requested() || self.expired()
    }

    /// The allowed pass-through headers, opening them on first use; `None`
    /// when they cannot be opened.
    ///
    /// A transient crypto backend failure is returned for the step to be
    /// retried, and the headers stay sealed until then.
    pub(crate) fn headers(&mut self) -> Result<Option<&PassThroughHeaders>, StepError> {
        if let Headers::Sealed(sealed) = &self.headers {
            let context = self.context;
            self.headers = match sealed {
                Some(sealed) => opened(
                    PassThroughHeaders::open(
                        &context.sealer,
                        self.owner.tenant_id(),
                        &self.lease.batch,
                        sealed,
                    ),
                    &context.pass_through_headers,
                    &context.metrics,
                )?,
                None => {
                    tracing::error!("pass-through headers are missing");
                    Headers::Unavailable
                }
            };
        }
        Ok(match &self.headers {
            Headers::Open(headers) => Some(headers),
            Headers::Sealed(_) | Headers::Unavailable => None,
        })
    }

    /// Apply `transition`, recording the batch it leaves.
    async fn transition(&mut self, transition: Transition) -> Result<(), StepError> {
        let terminal = matches!(
            transition.to(),
            BatchStatus::Completed
                | BatchStatus::Failed
                | BatchStatus::Expired
                | BatchStatus::Cancelled
        );
        self.finishing.send_replace(terminal);
        let written = self
            .context
            .ownership
            .transition(&self.lease, &transition)
            .await;
        if written.is_err() {
            self.finishing.send_replace(false);
        }
        self.info = written?;
        if let Some(label) = self.terminal_label() {
            self.terminated = true;
            self.record_terminal(label);
        }
        tracing::info!(status = %self.info.status, "batch status written");
        Ok(())
    }

    /// The terminal status of the batch as a metric label, `None` while it
    /// is not terminal.
    const fn terminal_label(&self) -> Option<TerminalLabel> {
        match self.info.status {
            BatchStatus::Completed => Some(TerminalLabel::Completed),
            BatchStatus::Failed => Some(TerminalLabel::Failed),
            BatchStatus::Expired => Some(TerminalLabel::Expired),
            BatchStatus::Cancelled => Some(TerminalLabel::Cancelled),
            BatchStatus::Validating
            | BatchStatus::InProgress
            | BatchStatus::Finalizing
            | BatchStatus::Cancelling => None,
        }
    }

    /// Record the terminal status this owner wrote.
    fn record_terminal(&self, label: TerminalLabel) {
        let metrics = &self.context.metrics;
        let started = self.info.timestamps.in_progress_at.is_some();
        let (result, reason) = match label {
            TerminalLabel::Completed => (JobResult::Success, JobReason::None),
            TerminalLabel::Cancelled => {
                metrics.cancelled(if started {
                    CancelPhase::InProgress
                } else {
                    CancelPhase::Queued
                });
                (JobResult::Success, JobReason::None)
            }
            TerminalLabel::Failed => (JobResult::Failed, JobReason::SystemError),
            TerminalLabel::Expired if started => (JobResult::Expired, JobReason::ExpiredExecution),
            TerminalLabel::Expired => (JobResult::Expired, JobReason::ExpiredDequeue),
        };
        metrics.job_processed(result, reason);
        metrics.terminal(label, self.info.timestamps.created_at);
    }

    /// `validating`: expire, or ingest and start or fail.
    async fn validate(&mut self) -> Result<(), StepError> {
        if self.cancel_requested() {
            self.info.status = BatchStatus::Cancelling;
            return Ok(());
        }
        if self.expired() {
            return self.transition(Transition::ExpireUnstarted).await;
        }
        if self.headers()?.is_none() {
            let errors = vec![BatchErrorEntry {
                code: codes::HEADERS_UNAVAILABLE.to_owned(),
                message: codes::HEADERS_UNAVAILABLE_MESSAGE.to_owned(),
                param: None,
                line: None,
            }];
            return self.transition(Transition::Fail { errors }).await;
        }
        match ingest::ingest(self).await? {
            ingest::Ingested::Valid { total } => self.transition(Transition::Start { total }).await,
            ingest::Ingested::Invalid(errors) => self.transition(Transition::Fail { errors }).await,
        }
    }

    /// `in_progress`: dispatch, wait for results, then finalize; on the
    /// deadline, stop the remaining lines first.
    async fn progress(&mut self) -> Result<(), StepError> {
        if self.cancel_requested() {
            self.info.status = BatchStatus::Cancelling;
            return Ok(());
        }
        let ledger = &self.context.ledger;
        if self.expired() {
            self.stop_unfinished(BATCH_EXPIRED, codes::BATCH_EXPIRED_MESSAGE)
                .await?;
            tracing::info!("batch deadline passed");
            return self.transition(Transition::Finalize).await;
        }
        let mut progress = ledger.progress(self.id()).await?;
        if progress.undispatched() > 0 && progress.status == Some(BatchStatus::InProgress) {
            dispatch::pass(self).await?;
            progress = ledger.progress(self.id()).await?;
        }
        if progress.status == Some(BatchStatus::Cancelling) {
            self.info.status = BatchStatus::Cancelling;
            return Ok(());
        }
        if progress.unfinished() == 0 {
            return self.transition(Transition::Finalize).await;
        }
        tokio::select! {
            () = tokio::time::sleep(self.context.settings.poll_interval) => {}
            _ = self.observed.changed() => {}
        }
        Ok(())
    }

    /// `finalizing`: write the files and finish as `completed`, or as
    /// `expired` when a line was stopped by the deadline.
    async fn finalize(&mut self) -> Result<(), StepError> {
        let (results, summary) = finalize::write(self).await?;
        let status = if summary.expired > 0 {
            TerminalStatus::Expired
        } else {
            TerminalStatus::Completed
        };
        self.transition(Transition::Finish { status, results })
            .await
    }

    /// `cancelling`: stop the remaining lines, write the files and finish
    /// as `cancelled`; a batch that never started has no files.
    async fn cancel(&mut self) -> Result<(), StepError> {
        if self.info.timestamps.in_progress_at.is_none() {
            return self
                .transition(Transition::Cancel {
                    results: BatchResults::default(),
                })
                .await;
        }
        self.stop_unfinished(BATCH_CANCELLED, codes::BATCH_CANCELLED_MESSAGE)
            .await?;
        tracing::info!("batch cancelled");
        let (results, _) = finalize::write(self).await?;
        self.transition(Transition::Cancel { results }).await
    }

    /// Finish every unfinished line with `code`, then cancel at the
    /// transport every stopped line that holds a token, so their late
    /// results find the lines done. The cancellations are derived from the
    /// ledger after the lines are marked, so a step repeated after a crash
    /// between the two repeats them.
    async fn stop_unfinished(&mut self, code: &str, message: &str) -> Result<(), StepError> {
        let ledger = &self.context.ledger;
        let failed = ledger.fail_unfinished(&self.lease, code, message).await?;
        self.dispatch = DispatchState::default();
        let mut cancelled = 0_usize;
        let mut after = None;
        loop {
            let page = ledger
                .stopped(self.id(), after, self.context.settings.chunk_size)
                .await?;
            let Some((last, _)) = page.last() else {
                break;
            };
            after = Some(*last);
            let ids: Vec<RequestId> = page
                .iter()
                .filter_map(|(_, id)| RequestId::new(id.as_str()).ok())
                .collect();
            if let Some(producer) = self.context.transports.results() {
                producer.cancel(&ids).await?;
            }
            cancelled = cancelled.saturating_add(ids.len());
        }
        tracing::info!(failed, cancelled, code, "unfinished lines stopped");
        Ok(())
    }

    /// After a terminal status: delete the spilled bodies and the ledger,
    /// and, when this owner wrote the terminal status, any file it created
    /// that the batch does not reference, then forget its finalization
    /// attempt. Left-overs are swept by the gc role.
    async fn clean_up(&self) {
        let context = self.context;
        if let Err(error) = context.spill.delete_batch(self.id()).await {
            tracing::warn!(error = %chain(&error), "deleting spilled bodies failed");
            return;
        }
        if let Err(error) = context.ledger.delete_lines(self.id()).await {
            tracing::warn!(error = %chain(&error), "deleting ledger lines failed");
            return;
        }
        if !self.terminated {
            return;
        }
        let referenced = [&self.info.output_file_id, &self.info.error_file_id];
        for file in &self.created_files {
            if referenced.iter().any(|id| id.as_ref() == Some(file)) {
                continue;
            }
            match context.files.delete(&self.owner, file).await {
                Ok(()) | Err(FileServiceError::NotFound) => {}
                Err(error) => {
                    tracing::warn!(file_id = %file, error = %chain(&error), "deleting unreferenced output failed");
                    return;
                }
            }
        }
        if let Err(error) = context
            .ownership
            .end_finalize_attempt(self.id(), self.lease.epoch)
            .await
        {
            tracing::warn!(error = %chain(&error), "forgetting finalization attempt failed");
        }
    }
}

/// The headers of an opening `result`: those on `allowlist`, counting and
/// logging by name the ones dropped. A transient failure is an error to
/// retry; any other failure leaves the headers unavailable.
fn opened(
    result: Result<PassThroughHeaders, OpenHeadersError>,
    allowlist: &HeaderAllowlist,
    metrics: &WorkerMetrics,
) -> Result<Headers, StepError> {
    match result {
        Ok(mut headers) => {
            let dropped = allowlist.retain_allowed(&mut headers);
            if !dropped.is_empty() {
                metrics.add(
                    Counter::PassThroughHeadersDropped,
                    u64::try_from(dropped.len()).unwrap_or(u64::MAX),
                );
                tracing::warn!(
                    dropped = ?dropped,
                    "dropped opened pass-through headers that are not allowed"
                );
            }
            Ok(Headers::Open(headers))
        }
        Err(OpenHeadersError::Sealing(error)) if error.is_transient() => {
            Err(StepError::Sealing(error))
        }
        Err(error) => {
            tracing::error!(error = %chain(&error), "pass-through headers could not be opened");
            Ok(Headers::Unavailable)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io,
        path::PathBuf,
        sync::{Arc, Mutex},
    };

    use batch_gateway_core::{
        batches::{
            headers::{HeaderAllowlist, InvalidHeader, OpenHeadersError, PassThroughHeaders},
            model::BatchId,
        },
        sealing::{SealError, SealingSettings, sealer::EnvelopeSealer},
    };
    use openssl::{
        ec::{EcGroup, EcKey},
        nid::Nid,
        pkey::PKey,
    };

    use crate::{
        batch::{Headers, StepError, chain, opened},
        metrics::WorkerMetrics,
    };

    fn dropped(registry: &prometheus::Registry) -> f64 {
        registry
            .gather()
            .iter()
            .find(|family| {
                family.name() == "batch_gateway_worker_pass_through_headers_dropped_total"
            })
            .map(|family| family.get_metric()[0].get_counter().get_value())
            .unwrap()
    }

    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);

    impl Logs {
        fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
            let logs = Self::default();
            let writer = logs.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            (logs, tracing::subscriber::set_default(subscriber))
        }

        fn text(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
        }
    }

    impl io::Write for Logs {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct KeyFiles(Vec<PathBuf>);

    impl Drop for KeyFiles {
        fn drop(&mut self) {
            for path in &self.0 {
                let _ = std::fs::remove_file(path);
            }
        }
    }

    fn kem_sealer(id: &str, key_field: &str, path: &PathBuf) -> EnvelopeSealer {
        let settings: SealingSettings = serde_json::from_value(serde_json::json!({
            "scheme": "kem",
            "kem": {"active_key": id, "keys": [{"id": id, "algorithm": "ecdh-p384", key_field: path}]},
        }))
        .unwrap();
        settings.build().unwrap()
    }

    /// An API sealer holding only the public key and a worker sealer
    /// holding the private key.
    fn kem_pair() -> (EnvelopeSealer, EnvelopeSealer, KeyFiles) {
        let key = PKey::from_ec_key(
            EcKey::generate(&EcGroup::from_curve_name(Nid::SECP384R1).unwrap()).unwrap(),
        )
        .unwrap();
        let mut name = [0u8; 8];
        openssl::rand::rand_bytes(&mut name).unwrap();
        let stem = std::env::temp_dir().join(format!(
            "worker-kem-{}",
            name.iter().map(|b| format!("{b:02x}")).collect::<String>()
        ));
        let public = stem.with_extension("pub.pem");
        let private = stem.with_extension("key.pem");
        std::fs::write(&public, key.public_key_to_pem().unwrap()).unwrap();
        std::fs::write(&private, key.private_key_to_pem_pkcs8().unwrap()).unwrap();
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let files = KeyFiles(vec![public.clone(), private.clone()]);
        (
            kem_sealer("w1", "public_key_file", &public),
            kem_sealer("w1", "private_key_file", &private),
            files,
        )
    }

    #[test]
    fn forged_kem_envelopes_forward_only_allowed_headers() {
        let (public_only, worker, _files) = kem_pair();
        let batch: BatchId = "batch_0123456789abcdef0123456789abcdef".parse().unwrap();
        let mut forged = PassThroughHeaders::default();
        for (name, value) in [
            ("Authorization", "Bearer kept-VALUE"),
            ("X-Forged", "forged-VALUE"),
            ("Host", "attacker-VALUE"),
            ("Transfer-Encoding", "chunked-VALUE"),
            ("Proxy-Authorization", "proxy-VALUE"),
            ("Content-Length", "0"),
        ] {
            forged.insert(name, value).unwrap();
        }
        let sealed = forged.seal(&public_only, "t1", &batch).unwrap();
        let allowlist =
            HeaderAllowlist::new(["Authorization", "Host", "Proxy-Authorization"]).unwrap();
        let registry = prometheus::Registry::new();
        let metrics = WorkerMetrics::new(&registry).unwrap();

        let (logs, _guard) = Logs::capture();
        let headers = opened(
            PassThroughHeaders::open(&worker, "t1", &batch, &sealed),
            &allowlist,
            &metrics,
        )
        .unwrap();
        let Headers::Open(headers) = headers else {
            panic!("{headers:?}");
        };
        let forwarded: Vec<(&str, &str)> = headers
            .iter()
            .map(|(name, value)| (name, value.expose()))
            .collect();
        assert_eq!(forwarded, [("authorization", "Bearer kept-VALUE")]);
        assert_eq!(dropped(&registry), 5.0);
        let text = logs.text();
        let warning = text
            .lines()
            .find(|line| line.contains("not allowed"))
            .unwrap_or_else(|| panic!("{text}"));
        assert!(warning.contains("WARN"), "{warning}");
        for name in [
            "content-length",
            "host",
            "proxy-authorization",
            "transfer-encoding",
            "x-forged",
        ] {
            assert!(warning.contains(name), "{name}: {warning}");
        }
        assert!(!text.contains("VALUE"), "{text}");

        let (logs, _guard) = Logs::capture();
        let mut clean = PassThroughHeaders::default();
        clean.insert("authorization", "Bearer x").unwrap();
        let sealed = clean.seal(&public_only, "t1", &batch).unwrap();
        let headers = opened(
            PassThroughHeaders::open(&worker, "t1", &batch, &sealed),
            &allowlist,
            &metrics,
        )
        .unwrap();
        assert!(matches!(headers, Headers::Open(open) if open == clean));
        assert_eq!(dropped(&registry), 5.0);
        assert!(logs.text().is_empty(), "{}", logs.text());
    }

    #[test]
    fn backend_failures_retry_and_other_failures_fail_closed() {
        let registry = prometheus::Registry::new();
        let metrics = WorkerMetrics::new(&registry).unwrap();
        let allowlist = HeaderAllowlist::default();
        let transient = opened(
            Err(OpenHeadersError::Sealing(SealError::Backend(
                openssl::error::ErrorStack::get(),
            ))),
            &allowlist,
            &metrics,
        );
        assert!(
            matches!(transient, Err(StepError::Sealing(SealError::Backend(_)))),
            "{transient:?}"
        );
        for error in [
            OpenHeadersError::Sealing(SealError::UnknownKeyId {
                key_id: "k-next".to_owned(),
            }),
            OpenHeadersError::Sealing(SealError::AuthenticationFailed),
            OpenHeadersError::Sealing(SealError::PlaintextNotPermitted),
            OpenHeadersError::Decoding(InvalidHeader::Encoding),
        ] {
            let outcome = opened(Err(error), &allowlist, &metrics);
            assert!(matches!(outcome, Ok(Headers::Unavailable)), "{outcome:?}");
        }
        assert_eq!(dropped(&registry), 0.0);
    }

    #[test]
    fn chains_include_every_source() {
        let error = StepError::Files(
            batch_gateway_core::files::service::FileServiceError::Content(std::io::Error::other(
                "disk",
            )),
        );
        assert_eq!(chain(&error), "files: file content stream failed: disk");
    }
}
