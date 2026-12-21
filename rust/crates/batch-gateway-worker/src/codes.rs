//! Stable error codes the worker writes into batch errors and error files.

use std::borrow::Cow;

/// Most characters of client or upstream text quoted in one error message.
pub(crate) const MAX_QUOTED_CHARS: usize = 256;

/// `text` for quoting in an error message: at most [`MAX_QUOTED_CHARS`]
/// characters, with `...` appended when it was cut.
pub(crate) fn excerpt(text: &str) -> Cow<'_, str> {
    match text.char_indices().nth(MAX_QUOTED_CHARS) {
        Some((cut, _)) => Cow::Owned(format!("{}...", text.get(..cut).unwrap_or_default())),
        None => Cow::Borrowed(text),
    }
}

/// The input file is missing, deleted, expired or unreadable.
pub(crate) const INPUT_FILE_UNAVAILABLE: &str = "input_file_unavailable";

/// The input file has no request line.
pub(crate) const EMPTY_FILE: &str = "empty_file";

/// The input file has more request lines than allowed.
pub(crate) const TOO_MANY_LINES: &str = "too_many_lines";

/// The batch's pass-through headers could not be opened.
pub(crate) const HEADERS_UNAVAILABLE: &str = "pass_through_headers_unavailable";

/// The line's model has no route.
pub(crate) const MODEL_NOT_FOUND: &str = "model_not_found";

/// The line's request can no longer be sent as written.
pub(crate) const INVALID_REQUEST: &str = "invalid_request_error";

/// The transport refused the line's request on every attempt.
pub(crate) const DISPATCH_FAILED: &str = "dispatch_failed";

/// Processing of the batch failed for good.
pub(crate) const PROCESSING_FAILED: &str = "processing_failed";

/// Most takeovers a batch survives: the claim after this many lapsed
/// leases fails it instead of running it.
pub(crate) const MAX_TAKEOVERS: u64 = 3;

/// Message of a batch failed after more than [`MAX_TAKEOVERS`] takeovers.
pub(crate) const TAKEOVERS_EXHAUSTED_MESSAGE: &str = "recovery attempts exhausted after 3";

/// Message of a batch failed with [`PROCESSING_FAILED`].
pub(crate) const PROCESSING_FAILED_MESSAGE: &str =
    "the batch could not be processed; requests that finished are in the output and error files";

/// Message of lines failed with `batch_failed`.
pub(crate) const BATCH_FAILED_MESSAGE: &str =
    "This request was not executed because processing of the batch failed.";

/// Message of a line whose spilled response body is missing.
pub(crate) const RESPONSE_BODY_LOST_MESSAGE: &str = "the inference response body was lost";

/// Message of lines failed with [`INPUT_FILE_UNAVAILABLE`].
pub(crate) const INPUT_FILE_UNAVAILABLE_MESSAGE: &str =
    "the input file is missing, deleted or expired";

/// Message of lines failed with [`HEADERS_UNAVAILABLE`].
pub(crate) const HEADERS_UNAVAILABLE_MESSAGE: &str =
    "the pass-through headers of the batch could not be opened";

/// Message of lines failed with [`DISPATCH_FAILED`].
pub(crate) const DISPATCH_FAILED_MESSAGE: &str = "the request could not be enqueued for inference";

/// Message of lines failed with `batch_expired`.
pub(crate) const BATCH_EXPIRED_MESSAGE: &str =
    "This request could not be executed before the completion window expired.";

/// Message of lines failed with `batch_cancelled`.
pub(crate) const BATCH_CANCELLED_MESSAGE: &str =
    "This request was not executed because the batch was cancelled.";

#[cfg(test)]
mod tests {
    use crate::codes::{MAX_QUOTED_CHARS, MAX_TAKEOVERS, TAKEOVERS_EXHAUSTED_MESSAGE, excerpt};

    #[test]
    fn the_takeover_message_names_the_cap() {
        assert_eq!(
            TAKEOVERS_EXHAUSTED_MESSAGE,
            format!("recovery attempts exhausted after {MAX_TAKEOVERS}")
        );
    }

    #[test]
    fn excerpts_cut_long_text_on_a_character_boundary() {
        assert_eq!(excerpt("short"), "short");
        let exact = "\u{e9}".repeat(MAX_QUOTED_CHARS);
        assert_eq!(excerpt(&exact), exact);
        let long = "\u{e9}".repeat(MAX_QUOTED_CHARS + 1);
        assert_eq!(
            excerpt(&long),
            format!("{}...", "\u{e9}".repeat(MAX_QUOTED_CHARS))
        );
        assert_eq!(excerpt(&"x".repeat(8 << 20)).len(), MAX_QUOTED_CHARS + 3);
    }
}
