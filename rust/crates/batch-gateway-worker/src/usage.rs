//! Recomputed from canonical successful ledger responses on every finalization
//! attempt. Missing/invalid usage or overflow makes the aggregate unknown; it
//! never prevents publishing the response itself.

use batch_gateway_core::batches::contracts::{
    BatchInputTokensDetails, BatchOutputTokensDetails, BatchUsage,
};
use serde::Deserialize;

#[derive(Default)]
pub(crate) struct UsageTotals {
    value: Option<BatchUsage>,
    incomplete: bool,
}

impl UsageTotals {
    pub(crate) fn invalidate(&mut self) {
        self.incomplete = true;
    }

    pub(crate) fn record(&mut self, body: &[u8]) {
        if self.incomplete {
            return;
        }
        let Some(one) = parse(body) else {
            self.invalidate();
            return;
        };
        self.value = match self.value {
            None => Some(one),
            Some(total) => add(total, one),
        };
        if self.value.is_none() {
            self.invalidate();
        }
    }

    pub(crate) fn finish(self) -> Option<BatchUsage> {
        if self.incomplete { None } else { self.value }
    }
}

#[derive(Deserialize)]
struct Envelope {
    usage: RawUsage,
}

#[derive(Deserialize)]
struct InputDetails {
    #[serde(default)]
    cached_tokens: u64,
}

#[derive(Deserialize)]
struct OutputDetails {
    #[serde(default)]
    reasoning_tokens: u64,
}

#[derive(Deserialize)]
struct RawUsage {
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    input_tokens_details: Option<InputDetails>,
    output_tokens_details: Option<OutputDetails>,
    prompt_tokens: Option<u64>,
    completion_tokens: Option<u64>,
    prompt_tokens_details: Option<InputDetails>,
    completion_tokens_details: Option<OutputDetails>,
    total_tokens: Option<u64>,
}

fn parse(body: &[u8]) -> Option<BatchUsage> {
    let raw = serde_json::from_slice::<Envelope>(body).ok()?.usage;
    let (input, output, cached, reasoning) = match (raw.input_tokens, raw.prompt_tokens) {
        (Some(input), None) => (
            input,
            raw.output_tokens?,
            raw.input_tokens_details.map_or(0, |d| d.cached_tokens),
            raw.output_tokens_details.map_or(0, |d| d.reasoning_tokens),
        ),
        (None, Some(input)) => (
            input,
            // Embeddings report prompt_tokens == total_tokens and no output count.
            raw.completion_tokens
                .or_else(|| (raw.total_tokens == Some(input)).then_some(0))?,
            raw.prompt_tokens_details.map_or(0, |d| d.cached_tokens),
            raw.completion_tokens_details
                .map_or(0, |d| d.reasoning_tokens),
        ),
        _ => return None,
    };
    let total = input.checked_add(output)?;
    if raw.total_tokens.is_some_and(|reported| reported != total)
        || cached > input
        || reasoning > output
    {
        return None;
    }
    Some(BatchUsage {
        input_tokens: input,
        input_tokens_details: BatchInputTokensDetails {
            cached_tokens: cached,
        },
        output_tokens: output,
        output_tokens_details: BatchOutputTokensDetails {
            reasoning_tokens: reasoning,
        },
        total_tokens: total,
    })
}

fn add(a: BatchUsage, b: BatchUsage) -> Option<BatchUsage> {
    Some(BatchUsage {
        input_tokens: a.input_tokens.checked_add(b.input_tokens)?,
        input_tokens_details: BatchInputTokensDetails {
            cached_tokens: a
                .input_tokens_details
                .cached_tokens
                .checked_add(b.input_tokens_details.cached_tokens)?,
        },
        output_tokens: a.output_tokens.checked_add(b.output_tokens)?,
        output_tokens_details: BatchOutputTokensDetails {
            reasoning_tokens: a
                .output_tokens_details
                .reasoning_tokens
                .checked_add(b.output_tokens_details.reasoning_tokens)?,
        },
        total_tokens: a.total_tokens.checked_add(b.total_tokens)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_formats_and_invalid_values() {
        for (body, expected) in [
            (
                r#"{"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,"prompt_tokens_details":{"cached_tokens":3},"completion_tokens_details":{"reasoning_tokens":2}}}"#,
                Some((10, 5, 3, 2)),
            ),
            (
                r#"{"usage":{"input_tokens":10,"output_tokens":5,"input_tokens_details":{"cached_tokens":3},"output_tokens_details":{"reasoning_tokens":2}}}"#,
                Some((10, 5, 3, 2)),
            ),
            (
                r#"{"usage":{"prompt_tokens":10,"total_tokens":10}}"#,
                Some((10, 0, 0, 0)),
            ),
            (
                r#"{"usage":{"input_tokens":0,"output_tokens":0}}"#,
                Some((0, 0, 0, 0)),
            ),
            (r#"{}"#, None),
            (r#"{"usage":null}"#, None),
            (r#"{"usage":{"prompt_tokens":10}}"#, None),
            (
                r#"{"usage":{"input_tokens":10,"output_tokens":5,"total_tokens":10}}"#,
                None,
            ),
            (r#"{"usage":{"input_tokens":-1,"output_tokens":5}}"#, None),
            (r#"{"usage":{"input_tokens":1.5,"output_tokens":5}}"#, None),
            (r#"{"usage":{"input_tokens":"1","output_tokens":5}}"#, None),
            (
                r#"{"usage":{"input_tokens":1,"output_tokens":5,"input_tokens_details":{"cached_tokens":2}}}"#,
                None,
            ),
            (
                r#"{"usage":{"input_tokens":1,"output_tokens":5,"output_tokens_details":{"reasoning_tokens":6}}}"#,
                None,
            ),
            (
                r#"{"usage":{"input_tokens":18446744073709551615,"output_tokens":1}}"#,
                None,
            ),
            (
                r#"{"usage":{"input_tokens":1,"prompt_tokens":1,"output_tokens":2}}"#,
                None,
            ),
        ] {
            let actual = parse(body.as_bytes()).map(|u| {
                (
                    u.input_tokens,
                    u.output_tokens,
                    u.input_tokens_details.cached_tokens,
                    u.output_tokens_details.reasoning_tokens,
                )
            });
            assert_eq!(actual, expected, "{body}");
        }
    }

    #[test]
    fn incomplete_and_overflowing_aggregates_are_omitted() {
        let valid = br#"{"usage":{"input_tokens":10,"output_tokens":5}}"#;
        let mut totals = UsageTotals::default();
        totals.record(valid);
        totals.record(valid);
        assert_eq!(totals.finish().unwrap().total_tokens, 30);
        assert!(UsageTotals::default().finish().is_none());
        for bodies in [
            vec![valid.as_slice(), b"{}".as_slice(), valid.as_slice()],
            vec![
                br#"{"usage":{"input_tokens":18446744073709551615,"output_tokens":0}}"#.as_slice(),
                valid.as_slice(),
            ],
        ] {
            let mut totals = UsageTotals::default();
            for body in bodies {
                totals.record(body);
            }
            assert!(totals.finish().is_none());
        }
    }
}
