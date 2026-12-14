//! Output files: the ledger's finished lines, in input order, as an output
//! file of responses and an error file of errors.
//!
//! The owner records a finalization attempt before creating files, so files
//! of an attempt whose batch ended up referencing others can be found and
//! deleted by the gc role. It checks its lease again after each file is
//! created and deletes the file itself when it lost the batch meanwhile,
//! so an owner that stalled past its lease does not leave a file behind
//! after the gc role already examined its attempt.
//!
//! A response whose spilled body is gone is written as an `invalid_response`
//! error line and counted as failed.

use std::{
    io,
    sync::atomic::{AtomicU64, Ordering},
};

use batch_gateway_core::{
    batches::{
        ledger::{
            BatchLedger, FinishedKind, FinishedLine, LedgerSummary, LineOutcome, ResponseBody,
        },
        model::{BatchId, RequestCounts},
        ownership::BatchResults,
    },
    files::{
        contracts::FilePurpose,
        model::{FileExpiration, FileId},
        service::NewFileContent,
    },
};
use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _, stream::BoxStream};

use crate::{
    batch::{BatchRun, StepError, chain},
    codes::RESPONSE_BODY_LOST_MESSAGE,
    metrics::Counter,
    output::write_line,
    results::INVALID_RESPONSE,
    spill::{SpillError, SpillStore},
    usage::UsageTotals,
};

/// Spilled bodies fetched at a time while writing a file. Together with the
/// output page byte budget, it bounds the memory of one file write to about
/// one page of inline bodies plus this many spilled bodies.
pub(crate) const SPILL_FETCH_CONCURRENCY: usize = 8;

/// Stats belong to one write attempt. A takeover reconstructs them from the
/// ledger instead of adding to values left by the interrupted owner.
#[derive(Default)]
struct FinalizationStats {
    lost: AtomicU64,
    // Spilled bodies are fetched concurrently. This short lock protects only
    // aggregation, never storage I/O, and Tokio's mutex cannot be poisoned.
    usage: tokio::sync::Mutex<UsageTotals>,
}

/// Name of the output file of `batch`.
pub(crate) fn output_filename(batch: &BatchId) -> String {
    format!("batch_output_{batch}.jsonl")
}

/// Name of the error file of `batch`.
pub(crate) fn error_filename(batch: &BatchId) -> String {
    format!("batch_error_{batch}.jsonl")
}

/// Record the attempt, then create the output and error files of a batch
/// whose lines are all done. A file with no lines is not created.
pub(crate) async fn write(
    run: &mut BatchRun<'_>,
) -> Result<(BatchResults, LedgerSummary), StepError> {
    let context = run.context;
    context.ownership.begin_finalize_attempt(&run.lease).await?;
    let summary = context.ledger.summary(run.id()).await?;
    let stats = FinalizationStats::default();
    let output_file_id = if summary.responses > 0 {
        Some(create(run, FinishedKind::Responses, &stats).await?)
    } else {
        None
    };
    let error_file_id = if summary.errors > 0 {
        Some(create(run, FinishedKind::Errors, &stats).await?)
    } else {
        None
    };
    let lost = stats.lost.into_inner().min(summary.completed);
    let results = BatchResults {
        output_file_id,
        error_file_id,
        usage: stats.usage.into_inner().finish(),
        counts: RequestCounts {
            total: summary.total,
            completed: summary.completed.saturating_sub(lost),
            failed: summary.failed().saturating_add(lost),
        },
    };
    Ok((results, summary))
}

/// Create the file of `kind` for the batch owner, counting into `stats` the
/// completed responses whose body is gone. The finalization attempt is
/// checked after the file is created; a file created by an owner that lost
/// the batch meanwhile is deleted again.
async fn create(
    run: &mut BatchRun<'_>,
    kind: FinishedKind,
    stats: &FinalizationStats,
) -> Result<FileId, StepError> {
    let context = run.context;
    let filename = match kind {
        FinishedKind::Responses => output_filename(run.id()),
        FinishedKind::Errors => error_filename(run.id()),
    };
    let content = lines(
        context.ledger.as_ref(),
        &context.spill,
        run.id(),
        kind,
        (context.settings.page_size, context.settings.page_bytes),
        stats,
    );
    let file = context
        .files
        .create_file(
            &run.owner,
            NewFileContent {
                filename,
                purpose: FilePurpose::BatchOutput,
                expires_after: run
                    .info
                    .output_expires_after
                    .map(FileExpiration::as_duration)
                    .or(context.settings.output_expiration),
                size: None,
            },
            content,
        )
        .await?;
    context.metrics.add(Counter::OutputFilesCreated, 1);
    tracing::info!(file_id = %file.id, bytes = file.bytes, kind = ?kind, "output file created");
    if let Err(error) = context.ownership.begin_finalize_attempt(&run.lease).await {
        tracing::warn!(file_id = %file.id, error = %chain(&error), "batch lost while writing, deleting the file");
        if let Err(delete) = context.files.delete(&run.owner, &file.id).await {
            tracing::warn!(file_id = %file.id, error = %chain(&delete), "deleting the file failed");
            run.created_files.push(file.id);
        }
        return Err(error.into());
    }
    run.created_files.push(file.id.clone());
    Ok(file.id)
}

/// The finished lines of `kind` as file content, one chunk per line. Pages
/// of up to `page.0` lines and about `page.1` inline bytes are read one at
/// a time; spilled bodies are fetched [`SPILL_FETCH_CONCURRENCY`] at a time.
fn lines<'a>(
    ledger: &'a dyn BatchLedger,
    spill: &'a SpillStore,
    batch: &'a BatchId,
    kind: FinishedKind,
    page: (u32, u64),
    stats: &'a FinalizationStats,
) -> BoxStream<'a, Result<Bytes, io::Error>> {
    let (page_size, page_bytes) = page;
    futures::stream::try_unfold(Some(None), move |cursor: Option<Option<u64>>| async move {
        let Some(after) = cursor else {
            return Ok::<_, io::Error>(None);
        };
        let page = ledger
            .finished(batch, kind, after, page_size, page_bytes)
            .await
            .map_err(io::Error::other)?;
        let next = page.last().map(|line| Some(line.ordinal));
        Ok(Some((
            futures::stream::iter(page.into_iter().map(Ok::<_, io::Error>)),
            next,
        )))
    })
    .try_flatten()
    .map_ok(move |line| render(spill, line, stats))
    .try_buffered(SPILL_FETCH_CONCURRENCY)
    .boxed()
}

/// `line` as one output line, fetching its spilled body. A body that is
/// gone makes it an `invalid_response` error line, counted in `lost` when
/// the response had completed.
async fn render(
    spill: &SpillStore,
    mut line: FinishedLine,
    stats: &FinalizationStats,
) -> Result<Bytes, io::Error> {
    let spilled = match &line.outcome {
        LineOutcome::Response {
            body: ResponseBody::Spilled(key),
            status_code,
            ..
        } => match spill.get(key).await {
            Ok(body) => Some(body),
            Err(
                SpillError::Store(object_store::Error::NotFound { .. }) | SpillError::ForeignKey,
            ) => {
                tracing::error!(request_id = %line.request_id, "spilled response body is missing");
                if (200..300).contains(status_code) {
                    stats.lost.fetch_add(1, Ordering::AcqRel);
                    stats.usage.lock().await.invalidate();
                }
                line.outcome = LineOutcome::Error {
                    code: INVALID_RESPONSE.to_owned(),
                    message: RESPONSE_BODY_LOST_MESSAGE.to_owned(),
                };
                None
            }
            Err(error) => return Err(io::Error::other(error)),
        },
        LineOutcome::Response { .. } | LineOutcome::Error { .. } => None,
    };
    if let LineOutcome::Response {
        status_code, body, ..
    } = &line.outcome
        && (200..300).contains(status_code)
    {
        let bytes = match body {
            ResponseBody::Inline(bytes) => Some(bytes.as_ref()),
            ResponseBody::Spilled(_) => spilled.as_deref(),
        };
        if let Some(bytes) = bytes {
            stats.usage.lock().await.record(bytes);
        }
    }
    let mut out = Vec::new();
    write_line(&mut out, &line, spilled.as_deref()).map_err(io::Error::other)?;
    Ok(Bytes::from(out))
}
