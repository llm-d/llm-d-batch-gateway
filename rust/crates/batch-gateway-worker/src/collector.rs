//! Result collection: lease results from the shared result route, record
//! them in the ledger in one transaction per receive, and acknowledge every
//! delivery once that transaction committed.
//!
//! A checkpoint the ledger refuses as non-retryable is split: each result
//! is recorded on its own, and a result the ledger still refuses is
//! recorded as `invalid_response` instead, so one bad result cannot hold
//! back the others or come back forever.

use std::{collections::HashMap, sync::Arc, time::Instant};

use batch_gateway_core::{
    batches::{
        ledger::{
            BatchRequestId, DispatchToken, LedgerError, LineOutcome, LineResult, RecordedLine,
            ResponseBody,
        },
        model::BatchId,
    },
    files::catalog::BackendFailure,
};
use futures::stream::{self, StreamExt as _};
use llm_d_async_producer::producer::{Delivery, Producer, ProducerError};
use tokio::sync::watch;

use crate::{
    batch::{StepError, chain},
    metrics::{Counter, Executions, TokenUsage},
    results::{INVALID_RESPONSE, outcome},
    worker::Context,
};

/// When the results of one receive arrived, and where the execution times
/// of the requests they answer are reported.
#[derive(Clone, Copy)]
struct Arrival<'a> {
    /// Arrival instant.
    at: Instant,
    /// Times the execution of answered requests.
    executions: &'a Executions,
}

/// Receive and record results until `stopped` turns true, reporting the
/// requests they answer to `executions`.
pub(crate) async fn run(
    context: Arc<Context>,
    executions: Executions,
    mut stopped: watch::Receiver<bool>,
) {
    let Some(producer) = context.transports.results() else {
        return;
    };
    loop {
        let received = tokio::select! {
            biased;
            _ = stopped.wait_for(|stop| *stop) => return,
            received = producer.receive(context.settings.receive_batch, context.settings.receive_wait) => received,
        };
        if let Some(error) = &received.error {
            tracing::warn!(error = %chain(error), "receiving results failed");
        }
        if received.deliveries.is_empty() {
            if received.error.is_some() {
                tokio::select! {
                    biased;
                    _ = stopped.wait_for(|stop| *stop) => return,
                    () = tokio::time::sleep(context.settings.retry_backoff) => {}
                }
            }
            continue;
        }
        let deliveries = received.deliveries;
        let arrival = Arrival {
            at: Instant::now(),
            executions: &executions,
        };
        context.metrics.add(
            Counter::ResultsReceived,
            u64::try_from(deliveries.len()).unwrap_or(u64::MAX),
        );
        let recorded = tokio::select! {
            recorded = record(&context, &deliveries, arrival) => recorded,
            never = renew_leases(&context, producer, &deliveries) => match never {},
        };
        match recorded {
            Ok(acks) => {
                let acked: Vec<&Delivery> = deliveries
                    .iter()
                    .zip(acks)
                    .filter_map(|(delivery, ack)| ack.then_some(delivery))
                    .collect();
                // Failpoint worker/after-checkpoint: stop before ack
                // with durable results already recorded. Let delivery leases
                // expire, then redeliver; counts must not advance twice and
                // referenced spill objects must survive duplicate handling.
                #[cfg(feature = "failpoints")]
                if !acked.is_empty()
                    && context
                        .failpoints
                        .hit("worker/after-checkpoint")
                        .await
                        .is_err()
                {
                    continue;
                }
                acknowledge(producer, &acked).await;
            }
            Err(error) => {
                tracing::warn!(error = %chain(&error), deliveries = deliveries.len(), "recording results failed, leaving them for redelivery");
                tokio::select! {
                    biased;
                    _ = stopped.wait_for(|stop| *stop) => return,
                    () = tokio::time::sleep(context.settings.retry_backoff) => {}
                }
            }
        }
    }
}

/// Keep the leases of `deliveries` alive while they are being recorded.
async fn renew_leases(
    context: &Context,
    producer: &dyn Producer,
    deliveries: &[Delivery],
) -> std::convert::Infallible {
    let interval = context.settings.result_lease / 3;
    loop {
        tokio::time::sleep(interval).await;
        stream::iter(deliveries)
            .for_each_concurrent(IO_CONCURRENCY, |delivery| async move {
                if let Err(error) = producer.renew(&delivery.lease).await {
                    tracing::warn!(error = %chain(&error), "renewing a result lease failed");
                }
            })
            .await;
    }
}

/// Metadata paired with each [`LineResult`] in a receive batch.
struct ParsedMeta {
    /// Index of the delivery.
    delivery: usize,
    /// Spill key written for its body.
    spilled: Option<String>,
    /// Token usage of a 2xx response.
    usage: Option<TokenUsage>,
}

impl ParsedMeta {
    /// Metadata for `result` from `delivery`, extracting token usage from 2xx inline bodies.
    fn new(delivery: usize, result: &LineResult) -> Self {
        let usage = match &result.outcome {
            LineOutcome::Response {
                body: ResponseBody::Inline(body),
                ..
            } if result.outcome.is_completed() => TokenUsage::of(body),
            LineOutcome::Response { .. } | LineOutcome::Error { .. } => None,
        };
        Self {
            delivery,
            spilled: None,
            usage,
        }
    }
}

/// Most lease renewals, spill puts and deletes, and acknowledgements in
/// flight at once.
const IO_CONCURRENCY: usize = 16;

/// Message of a line whose result did not parse.
const UNPARSABLE_MESSAGE: &str = "the inference result could not be parsed";

/// Message of a line whose result the ledger refused.
const UNRECORDABLE_MESSAGE: &str = "the inference result could not be recorded";

/// Whether `error` would fail the same way on every attempt.
fn deterministic(error: &LedgerError) -> bool {
    match error {
        LedgerError::Backend(error) => error.failure == BackendFailure::NonRetryable,
    }
}

/// Map deliveries to ledger results, spill large bodies and record them.
/// Returns, per delivery, whether to acknowledge it. Spilled bodies that
/// were not recorded are deleted.
///
/// # Errors
///
/// A retryable failure; the commit outcome may be unknown. Nothing is
/// acknowledged and spilled bodies remain available until batch cleanup.
async fn record(
    context: &Context,
    deliveries: &[Delivery],
    arrival: Arrival<'_>,
) -> Result<Vec<bool>, StepError> {
    let mut acks = vec![true; deliveries.len()];
    let mut results = Vec::with_capacity(deliveries.len());
    let mut meta = Vec::with_capacity(deliveries.len());
    for (index, delivery) in deliveries.iter().enumerate() {
        match &delivery.result {
            Err(unparsable) => {
                context.metrics.add(Counter::ResultsUnparsable, 1);
                let request_id = unparsable
                    .id
                    .as_ref()
                    .and_then(|id| id.as_str().parse::<BatchRequestId>().ok());
                let token = unparsable
                    .request_token
                    .as_ref()
                    .and_then(|token| token.as_str().parse::<DispatchToken>().ok());
                tracing::warn!(
                    request_id = unparsable.id.as_ref().map(|id| id.as_str()),
                    request_token = unparsable.request_token.as_ref().map(|token| token.as_str()),
                    error = %chain(unparsable),
                    "unparsable result"
                );
                if let (Some(request_id), Some(token)) = (request_id, token) {
                    let result = LineResult {
                        request_id,
                        token,
                        outcome: LineOutcome::Error {
                            code: INVALID_RESPONSE.to_owned(),
                            message: UNPARSABLE_MESSAGE.to_owned(),
                        },
                    };
                    meta.push(ParsedMeta::new(index, &result));
                    results.push(result);
                }
            }
            Ok(message) => {
                let request_id = message.id.as_str().parse::<BatchRequestId>().ok();
                let token = message
                    .request_token
                    .as_ref()
                    .and_then(|token| token.as_str().parse::<DispatchToken>().ok());
                let (Some(request_id), Some(token)) = (request_id, token) else {
                    context.metrics.add(Counter::ResultsDiscarded, 1);
                    tracing::warn!(
                        request_id = message.id.as_str(),
                        "discarding result of an unknown request"
                    );
                    continue;
                };
                let result = LineResult {
                    outcome: outcome(message, &request_id),
                    request_id,
                    token,
                };
                meta.push(ParsedMeta::new(index, &result));
                results.push(result);
            }
        }
    }
    spill(context, &mut results, &mut meta).await?;
    match context.ledger.checkpoint(&results).await {
        Ok(recorded) => {
            settle(context, &results, &meta, &recorded, arrival).await;
            Ok(acks)
        }
        Err(error) if deterministic(&error) => {
            tracing::warn!(error = %chain(&error), results = results.len(), "checkpoint refused, recording results one by one");
            let alone = results.len() == 1;
            for (result, one_meta) in results.into_iter().zip(meta) {
                let index = one_meta.delivery;
                let acked = if alone {
                    record_substitute(context, result, one_meta, &error, arrival).await
                } else {
                    record_one(context, result, one_meta, arrival).await
                };
                if !acked && let Some(ack) = acks.get_mut(index) {
                    *ack = false;
                }
            }
            Ok(acks)
        }
        // A failed COMMIT reply does not imply rollback. Deleting these
        // objects could destroy bodies already referenced by durable rows.
        // Batch cleanup also collects unreferenced objects under its prefix.
        Err(error) => Err(error.into()),
    }
}

/// Count the outcome of a checkpoint, record the per-model metrics of the
/// results it recorded, which arrived at `arrival`, and delete the
/// spilled bodies of results it did not record.
async fn settle(
    context: &Context,
    results: &[LineResult],
    meta: &[ParsedMeta],
    recorded: &[Option<RecordedLine>],
    arrival: Arrival<'_>,
) {
    let metrics = &context.metrics;
    let mut kept = 0_u64;
    let mut orphaned = Vec::new();
    for ((result, one_meta), recorded) in results.iter().zip(meta).zip(recorded) {
        if let Some(line) = recorded {
            kept = kept.saturating_add(1);
            let model = line.model.as_deref();
            arrival
                .executions
                .answered(&line.batch, &result.request_id, arrival.at);
            if !result.outcome.is_completed() {
                metrics.request_errors(model, 1);
            } else if let Some(usage) = one_meta.usage {
                metrics.tokens(model, usage);
            }
        } else {
            orphaned.extend(one_meta.spilled.as_deref());
            tracing::debug!(request_id = %result.request_id, request_token = %result.token, "discarding duplicate or stale result");
        }
    }
    discard_spills(context, orphaned.into_iter()).await;
    context.metrics.add(Counter::ResultsRecorded, kept);
    context.metrics.add(
        Counter::ResultsDiscarded,
        u64::try_from(results.len())
            .unwrap_or(u64::MAX)
            .saturating_sub(kept),
    );
}

/// Record one result on its own. Returns whether to acknowledge it.
async fn record_one(
    context: &Context,
    result: LineResult,
    meta: ParsedMeta,
    arrival: Arrival<'_>,
) -> bool {
    match context
        .ledger
        .checkpoint(std::slice::from_ref(&result))
        .await
    {
        Ok(recorded) => {
            settle(
                context,
                std::slice::from_ref(&result),
                std::slice::from_ref(&meta),
                &recorded,
                arrival,
            )
            .await;
            true
        }
        Err(error) if deterministic(&error) => {
            record_substitute(context, result, meta, &error, arrival).await
        }
        Err(error) => {
            tracing::warn!(request_id = %result.request_id, error = %chain(&error), "recording a result failed, leaving it for redelivery");
            // The result may have committed despite the error. Leave its
            // body for finalization or batch cleanup.
            false
        }
    }
}

/// Record `result`, which the ledger refused with `refusal`, as an
/// `invalid_response` error. Returns whether to acknowledge it.
async fn record_substitute(
    context: &Context,
    result: LineResult,
    meta: ParsedMeta,
    refusal: &LedgerError,
    arrival: Arrival<'_>,
) -> bool {
    tracing::warn!(request_id = %result.request_id, error = %chain(refusal), "result refused by the ledger, recording it as invalid_response");
    discard_spills(context, meta.spilled.as_deref().into_iter()).await;
    let substitute = LineResult {
        outcome: LineOutcome::Error {
            code: INVALID_RESPONSE.to_owned(),
            message: UNRECORDABLE_MESSAGE.to_owned(),
        },
        ..result
    };
    let substitute_meta = ParsedMeta::new(meta.delivery, &substitute);
    match context
        .ledger
        .checkpoint(std::slice::from_ref(&substitute))
        .await
    {
        Ok(recorded) => {
            settle(
                context,
                std::slice::from_ref(&substitute),
                std::slice::from_ref(&substitute_meta),
                &recorded,
                arrival,
            )
            .await;
            true
        }
        Err(error) => {
            tracing::error!(request_id = %substitute.request_id, error = %chain(&error), "recording a substitute result failed, leaving it for redelivery");
            false
        }
    }
}

/// Move bodies above the spill threshold to the byte store. Results of
/// lines that no open batch is waiting for are left inline; the checkpoint
/// discards them.
async fn spill(
    context: &Context,
    results: &mut [LineResult],
    meta: &mut [ParsedMeta],
) -> Result<(), StepError> {
    let large: Vec<usize> = results
        .iter()
        .enumerate()
        .filter(|(_, result)| {
            matches!(&result.outcome, LineOutcome::Response { body: ResponseBody::Inline(body), .. } if body.len() > context.settings.spill_threshold)
        })
        .map(|(index, _)| index)
        .collect();
    if large.is_empty() {
        return Ok(());
    }
    let keys: Vec<(BatchRequestId, DispatchToken)> = large
        .iter()
        .filter_map(|index| results.get(*index))
        .map(|result| (result.request_id.clone(), result.token.clone()))
        .collect();
    let batches: Vec<Option<BatchId>> = context.ledger.locate(&keys).await?;
    let located: HashMap<usize, BatchId> = large
        .into_iter()
        .zip(batches)
        .filter_map(|(index, batch)| batch.map(|batch| (index, batch)))
        .collect();
    let jobs: Vec<_> = located
        .into_iter()
        .filter_map(|(index, batch)| {
            let result = results.get(index)?;
            let LineOutcome::Response {
                body: ResponseBody::Inline(bytes),
                ..
            } = &result.outcome
            else {
                return None;
            };
            Some((index, batch, result.request_id.clone(), bytes.clone()))
        })
        .collect();
    let outcomes: Vec<(usize, Result<String, _>)> = stream::iter(jobs)
        .map(|(index, batch, request_id, bytes)| async move {
            let put = context
                .spill
                .put(&batch, &request_id, bytes, &context.random)
                .await;
            (index, put)
        })
        .buffer_unordered(IO_CONCURRENCY)
        .collect()
        .await;
    let mut first_error = None;
    for (index, outcome) in outcomes {
        match outcome {
            Ok(key) => {
                context.metrics.add(Counter::BodiesSpilled, 1);
                if let Some(LineOutcome::Response { body, .. }) =
                    results.get_mut(index).map(|r| &mut r.outcome)
                {
                    *body = ResponseBody::Spilled(key.clone());
                }
                if let Some(one_meta) = meta.get_mut(index) {
                    one_meta.spilled = Some(key);
                }
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    if let Some(error) = first_error {
        discard_spills(context, meta.iter().filter_map(|m| m.spilled.as_deref())).await;
        return Err(error.into());
    }
    Ok(())
}

/// Delete spilled bodies that were not recorded.
async fn discard_spills<'a>(context: &Context, keys: impl Iterator<Item = &'a str>) {
    stream::iter(keys)
        .for_each_concurrent(IO_CONCURRENCY, |key| async move {
            if let Err(error) = context.spill.delete(key).await {
                tracing::warn!(error = %chain(&error), "deleting an unrecorded spilled body failed");
            }
        })
        .await;
}

/// Acknowledge `deliveries`.
async fn acknowledge(producer: &dyn Producer, deliveries: &[&Delivery]) {
    stream::iter(deliveries)
        .for_each_concurrent(IO_CONCURRENCY, |delivery| async move {
            match producer.ack(&delivery.lease).await {
                Ok(()) => {}
                Err(ProducerError::OwnershipLost) => {
                    tracing::warn!(
                        "result lease lapsed before acknowledgement, it will be delivered again"
                    );
                }
                Err(error) => {
                    tracing::warn!(error = %chain(&error), "acknowledging a result failed");
                }
            }
        })
        .await;
}

/// Checkpoint direct HTTP results through the same spill, validation and metrics path.
/// Keep the caller's inline responses until commit is confirmed, so a database outage
/// retries persistence instead of repeating inference in this worker incarnation.
pub(crate) async fn record_direct(
    context: &Context,
    pending: &mut Vec<LineResult>,
    executions: &Executions,
) -> Result<(), StepError> {
    let mut results = pending.clone();
    let mut meta: Vec<_> = results
        .iter()
        .enumerate()
        .map(|(i, r)| ParsedMeta::new(i, r))
        .collect();
    let arrival = Arrival {
        at: Instant::now(),
        executions,
    };
    spill(context, &mut results, &mut meta).await?;
    match context.ledger.checkpoint(&results).await {
        Ok(recorded) => settle(context, &results, &meta, &recorded, arrival).await,
        Err(error) if deterministic(&error) => {
            for (result, meta) in results.into_iter().zip(meta) {
                if !record_substitute(context, result, meta, &error, arrival).await {
                    return Err(error.into());
                }
            }
        }
        Err(error) => return Err(error.into()),
    }
    pending.clear();
    Ok(())
}
