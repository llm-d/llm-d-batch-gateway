//! Ingest: copy a batch's input file beside its spilled bodies, so the run
//! does not depend on the file after it starts, then validate every line of
//! the copy and record the lines in the ledger with their place in it.

use std::{collections::HashSet, time::SystemTime};

use batch_gateway_core::{
    batches::{
        ledger::{BatchRequestId, LineSpan, NewLine},
        model::BatchErrorEntry,
    },
    files::service::FileServiceError,
};
use llm_d_async_producer::wire::UnixSeconds;

use crate::{
    batch::{BatchRun, StepError},
    codes,
    input::{InputLines, LineContent, LineErrorCode, ValidLine, body, validate},
    media::MediaRules,
    metrics::Counter,
};

/// What the input file holds.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Ingested {
    /// Every line is valid and recorded.
    Valid {
        /// Request lines.
        total: u64,
    },
    /// The batch fails with these errors, in input order.
    Invalid(Vec<BatchErrorEntry>),
}

/// A batch error at input line `line`.
fn entry(code: &str, message: String, param: Option<&str>, line: Option<u64>) -> BatchErrorEntry {
    BatchErrorEntry {
        code: code.to_owned(),
        message,
        param: param.map(str::to_owned),
        line,
    }
}

/// Check the media `bytes`, a line [`validate`] accepted as `valid`,
/// references.
fn check_media(
    run: &BatchRun<'_>,
    rules: &MediaRules<'_>,
    bytes: &[u8],
    valid: &ValidLine,
) -> Result<(), (LineErrorCode, String)> {
    let body = body(bytes).ok_or_else(|| {
        (
            LineErrorCode::InvalidBody,
            "body must be a JSON object".to_owned(),
        )
    })?;
    let routed = run.context.router.route(valid.model.as_deref()).is_some();
    let UnixSeconds(now) = UnixSeconds::from_system_time(SystemTime::now());
    rules
        .check(&body, routed, now)
        .map_err(|error| (LineErrorCode::InvalidMedia, error.to_string()))
}

/// Copy the input file, then validate the copy and record its lines. Both
/// are idempotent, so an interrupted ingest is simply repeated; a repeat
/// after the file was deleted uses the copy already made.
pub(crate) async fn ingest(run: &BatchRun<'_>) -> Result<Ingested, StepError> {
    let context = &run.context;
    let limits = &context.settings.ingest;
    let copied = context
        .files
        .copy_content(
            &run.owner,
            &run.info.input_file_id,
            &context.spill.input_key(run.id()),
        )
        .await;
    match copied {
        Ok(_) => {}
        Err(FileServiceError::NotFound) if context.spill.has_input(run.id()).await? => {}
        Err(FileServiceError::NotFound) => {
            return Ok(Ingested::Invalid(vec![entry(
                codes::INPUT_FILE_UNAVAILABLE,
                codes::INPUT_FILE_UNAVAILABLE_MESSAGE.to_owned(),
                Some("input_file_id"),
                None,
            )]));
        }
        Err(error) => return Err(error.into()),
    }
    let content = context.spill.read_input(run.id()).await?;
    let mut lines = InputLines::new(content, limits.max_line_bytes);
    let media = MediaRules::new(
        &run.info.endpoint,
        run.owner.tenant_id(),
        context.files_bucket.as_ref(),
        &context.settings.gcs_signed_url_hosts,
    );
    let mut seen = HashSet::new();
    let mut errors = Vec::new();
    let mut pending = Vec::new();
    let mut total = 0_u64;
    while let Some(line) = lines.next().await? {
        if line.ordinal >= limits.max_lines {
            errors.push(entry(
                codes::TOO_MANY_LINES,
                format!(
                    "the input file has more than {} request lines",
                    limits.max_lines
                ),
                None,
                Some(line.number),
            ));
            break;
        }
        total = total.saturating_add(1);
        let length = match &line.content {
            LineContent::Bytes(bytes) => u64::try_from(bytes.len()).unwrap_or(u64::MAX),
            LineContent::TooLarge => 0,
        };
        let checked = match &line.content {
            LineContent::Bytes(bytes) => validate(bytes, &run.info.endpoint)
                .map_err(|error| (error.code, error.message))
                .and_then(|valid| {
                    if let Some(rules) = &media {
                        check_media(run, rules, bytes, &valid)?;
                    }
                    Ok(valid)
                }),
            LineContent::TooLarge => Err((
                LineErrorCode::LineTooLarge,
                format!("the line is longer than {} bytes", limits.max_line_bytes),
            )),
        };
        let checked = checked.and_then(|valid| {
            let request_id = BatchRequestId::derive(run.id(), &valid.custom_id);
            if seen.insert(request_id.clone()) {
                Ok((valid, request_id))
            } else {
                Err((
                    LineErrorCode::DuplicateCustomId,
                    format!(
                        "custom_id `{}` appears on an earlier line",
                        codes::excerpt(&valid.custom_id)
                    ),
                ))
            }
        });
        match checked {
            Ok((valid, request_id)) if errors.is_empty() => pending.push(NewLine {
                ordinal: line.ordinal,
                custom_id: valid.custom_id,
                request_id,
                model: valid.model,
                prefix_hash: valid.prefix_hash,
                span: LineSpan {
                    offset: line.offset,
                    length,
                },
            }),
            Ok(_) => {}
            Err((code, message)) => {
                errors.push(entry(
                    code.as_str(),
                    message,
                    code.param(),
                    Some(line.number),
                ));
                pending.clear();
                if errors.len() >= limits.max_recorded_errors {
                    break;
                }
            }
        }
        if pending.len() >= limits.insert_chunk {
            record(run, &mut pending).await?;
        }
    }
    if !errors.is_empty() {
        return Ok(Ingested::Invalid(errors));
    }
    if total == 0 {
        return Ok(Ingested::Invalid(vec![entry(
            codes::EMPTY_FILE,
            "the input file has no request lines".to_owned(),
            Some("input_file_id"),
            None,
        )]));
    }
    record(run, &mut pending).await?;
    Ok(Ingested::Valid { total })
}

/// Record and clear `pending`.
async fn record(run: &BatchRun<'_>, pending: &mut Vec<NewLine>) -> Result<(), StepError> {
    if pending.is_empty() {
        return Ok(());
    }
    run.context.ledger.insert_lines(run.id(), pending).await?;
    run.context.metrics.add(
        Counter::LinesIngested,
        u64::try_from(pending.len()).unwrap_or(u64::MAX),
    );
    pending.clear();
    Ok(())
}
