//! The [`BatchLedger`] contract: one durable row per input line of a batch,
//! from ingest through dispatch to its recorded outcome.
//!
//! ```text
//!  pending ──assign token──▶ assigned ──submit confirmed──▶ enqueued
//!     │                        │  ▲ new token before a resubmission │
//!     │                        └──┘                                 │
//!     └──────────── fail_lines / fail_unfinished ─────▶ done ◀──────┘ checkpoint
//! ```
//!
//! A line becomes `done` once, the first time a result or an owner decision
//! lands: later results for it are ignored.
//!
//! Text the ledger stores (identifiers, models, codes, messages) is stored
//! with NUL replaced by U+FFFD, so no text value can fail a write.

use std::{fmt, str::FromStr};

use async_trait::async_trait;
use bytes::Bytes;

use crate::{
    batches::{
        model::{BatchId, BatchStatus},
        ownership::BatchLease,
    },
    files::catalog::CatalogBackendError,
    ids::{RandomError, RandomSource, is_token, random_token},
};

/// Prefix of every per-line request identifier.
const REQUEST_ID_PREFIX: &str = "batch_req_";

/// Error code of a line not run before its batch expired.
pub const BATCH_EXPIRED: &str = "batch_expired";

/// Error code of a line not run because its batch was cancelled.
pub const BATCH_CANCELLED: &str = "batch_cancelled";

/// Error code of a line not run because processing of its batch failed.
pub const BATCH_FAILED: &str = "batch_failed";

/// Identifier of one line of a batch: `batch_req_` followed by 32 lowercase
/// hex characters, derived from the batch ID and the line's `custom_id`, so
/// ingesting the same file again yields the same identifiers.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BatchRequestId(String);

impl BatchRequestId {
    /// The identifier of `custom_id` in `batch`: the first 16 bytes of
    /// SHA-256 over the batch ID, a zero byte and the `custom_id`.
    #[must_use]
    pub fn derive(batch: &BatchId, custom_id: &str) -> Self {
        let mut hasher = openssl::sha::Sha256::new();
        hasher.update(batch.as_str().as_bytes());
        hasher.update(&[0]);
        hasher.update(custom_id.as_bytes());
        let digest = hasher.finish();
        let mut id = String::with_capacity(REQUEST_ID_PREFIX.len() + 32);
        id.push_str(REQUEST_ID_PREFIX);
        if let Some(prefix) = digest.get(..16) {
            crate::ids::push_hex(&mut id, prefix);
        }
        Self(id)
    }

    /// The identifier as written in output files and on the dispatch wire.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for BatchRequestId {
    type Err = InvalidLedgerValue;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.strip_prefix(REQUEST_ID_PREFIX) {
            Some(token) if is_token(token) => Ok(Self(value.to_owned())),
            _ => Err(InvalidLedgerValue::RequestId),
        }
    }
}

impl fmt::Display for BatchRequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Generation token of one dispatch of a line: 32 lowercase hex characters.
/// Results carry it back; only a result with the line's current token is
/// recorded.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DispatchToken(String);

impl DispatchToken {
    /// Draw a fresh token.
    ///
    /// # Errors
    ///
    /// Returns [`RandomError`] when the generator cannot supply bytes.
    pub fn generate(random: &dyn RandomSource) -> Result<Self, RandomError> {
        Ok(Self(random_token(random)?))
    }

    /// The token as stored and sent.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for DispatchToken {
    type Err = InvalidLedgerValue;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if is_token(value) {
            Ok(Self(value.to_owned()))
        } else {
            Err(InvalidLedgerValue::Token)
        }
    }
}

impl fmt::Display for DispatchToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A string is not a well-formed ledger value.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum InvalidLedgerValue {
    /// Not `batch_req_` followed by 32 lowercase hex characters.
    #[error("malformed batch request identifier")]
    RequestId,
    /// Not 32 lowercase hex characters.
    #[error("malformed dispatch token")]
    Token,
}

/// FNV-32a hash of a line's system prompt, grouping lines that share a
/// prompt so they are dispatched together. Lines without a system prompt
/// hold [`PrefixHash::NONE`], which sorts after every hash.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PrefixHash(u32);

impl PrefixHash {
    /// The hash of a line without a system prompt.
    pub const NONE: Self = Self(u32::MAX);

    /// The FNV-32a hash of `text`.
    #[must_use]
    pub fn of(text: &str) -> Self {
        const OFFSET_BASIS: u32 = 0x811c_9dc5;
        const PRIME: u32 = 0x0100_0193;
        Self(text.bytes().fold(OFFSET_BASIS, |hash, byte| {
            (hash ^ u32::from(byte)).wrapping_mul(PRIME)
        }))
    }

    /// The hash value.
    #[must_use]
    pub const fn value(self) -> u32 {
        self.0
    }
}

impl From<u32> for PrefixHash {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

/// Where a request line sits in the batch's input: the byte offset of its
/// first byte and its length, without the line terminator.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LineSpan {
    /// Offset of the first byte.
    pub offset: u64,
    /// Bytes in the line.
    pub length: u64,
}

impl LineSpan {
    /// The offset just past the line.
    #[must_use]
    pub const fn end(&self) -> u64 {
        self.offset.saturating_add(self.length)
    }
}

/// One validated input line to record at ingest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NewLine {
    /// Zero-based position among the input file's request lines.
    pub ordinal: u64,
    /// The client's identifier of the line.
    pub custom_id: String,
    /// Derived request identifier.
    pub request_id: BatchRequestId,
    /// `body.model` of the line, when it is a string.
    pub model: Option<String>,
    /// Hash of the line's system prompt.
    pub prefix_hash: PrefixHash,
    /// Where the line sits in the batch's input copy.
    pub span: LineSpan,
}

/// The dispatch order position of a line: model, then prefix hash, then
/// ordinal. Lines without a model sort first.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct DispatchCursor {
    /// `body.model` of the line.
    pub model: Option<String>,
    /// Hash of its system prompt.
    pub prefix_hash: PrefixHash,
    /// Its ordinal.
    pub ordinal: u64,
}

/// A line that still has to be submitted: `pending`, or `assigned` and
/// awaiting a confirmed submission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DispatchLine {
    /// Position in the input file.
    pub ordinal: u64,
    /// Request identifier.
    pub request_id: BatchRequestId,
    /// `body.model` of the line.
    pub model: Option<String>,
    /// Hash of the line's system prompt.
    pub prefix_hash: PrefixHash,
    /// Where the line sits in the batch's input copy; `None` for a line
    /// recorded before spans were.
    pub span: Option<LineSpan>,
    /// The assigned token; `None` while `pending`.
    pub token: Option<DispatchToken>,
    /// Tokens assigned so far.
    pub attempts: u32,
}

impl DispatchLine {
    /// The line's position in dispatch order.
    #[must_use]
    pub fn cursor(&self) -> DispatchCursor {
        DispatchCursor {
            model: self.model.clone(),
            prefix_hash: self.prefix_hash,
            ordinal: self.ordinal,
        }
    }
}

/// A token to give a `pending` line, or a replacement for an `assigned`
/// line's token, persisted before the line is submitted under it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TokenAssignment {
    /// Line position.
    pub ordinal: u64,
    /// The token the line must hold now; `None` for a `pending` line.
    pub current: Option<DispatchToken>,
    /// The token to persist.
    pub next: DispatchToken,
}

/// A submitted line the transport confirmed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Enqueued {
    /// Line position.
    pub ordinal: u64,
    /// The token that was submitted.
    pub token: DispatchToken,
}

/// Where a response body is kept.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ResponseBody {
    /// A JSON value stored in the ledger row.
    Inline(Bytes),
    /// A JSON value stored in the byte store under this key.
    Spilled(String),
}

/// How a line ended.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LineOutcome {
    /// An HTTP response with a JSON body.
    Response {
        /// HTTP status code.
        status_code: u16,
        /// Upstream request ID, or the line's request ID.
        request_id: String,
        /// The body.
        body: ResponseBody,
    },
    /// No usable response.
    Error {
        /// Stable error code.
        code: String,
        /// Human-readable description.
        message: String,
    },
}

impl LineOutcome {
    /// Whether the line counts as completed: a response with a 2xx status.
    /// Every other outcome counts as failed.
    #[must_use]
    pub fn is_completed(&self) -> bool {
        matches!(self, Self::Response { status_code, .. } if (200..300).contains(status_code))
    }
}

/// A result received for a dispatched line.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LineResult {
    /// Request identifier the result answers.
    pub request_id: BatchRequestId,
    /// Token of the dispatch it answers.
    pub token: DispatchToken,
    /// What to record.
    pub outcome: LineOutcome,
}

/// The line a recorded result landed on.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordedLine {
    /// Batch of the line.
    pub batch: BatchId,
    /// `body.model` of the line.
    pub model: Option<String>,
}

/// A `done` line read back for the output and error files.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FinishedLine {
    /// Position in the input file.
    pub ordinal: u64,
    /// Request identifier.
    pub request_id: BatchRequestId,
    /// The client's identifier.
    pub custom_id: String,
    /// The recorded outcome.
    pub outcome: LineOutcome,
}

/// Which `done` lines to read back.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FinishedKind {
    /// Lines that ended with a response.
    Responses,
    /// Lines that ended with an error.
    Errors,
}

/// Lines per state that is not `done`, and the batch status they were
/// counted under.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LedgerProgress {
    /// Not yet given a token.
    pub pending: u64,
    /// Given a token, submission unconfirmed.
    pub assigned: u64,
    /// Submission confirmed, no result yet.
    pub enqueued: u64,
    /// The batch status read with the counts; `None` when the batch does
    /// not exist.
    pub status: Option<BatchStatus>,
}

impl LedgerProgress {
    /// Lines still to submit.
    #[must_use]
    pub const fn undispatched(&self) -> u64 {
        self.pending.saturating_add(self.assigned)
    }

    /// Lines without an outcome.
    #[must_use]
    pub const fn unfinished(&self) -> u64 {
        self.undispatched().saturating_add(self.enqueued)
    }
}

/// Totals over the `done` lines of a batch.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LedgerSummary {
    /// Lines in the ledger.
    pub total: u64,
    /// `done` lines with a response.
    pub responses: u64,
    /// `done` lines with an error.
    pub errors: u64,
    /// Responses with a 2xx status.
    pub completed: u64,
    /// Errors with code [`BATCH_EXPIRED`].
    pub expired: u64,
}

impl LedgerSummary {
    /// `done` lines that did not complete.
    #[must_use]
    pub const fn failed(&self) -> u64 {
        self.responses
            .saturating_add(self.errors)
            .saturating_sub(self.completed)
    }
}

/// Failures at the ledger boundary.
#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    /// The metadata backend failed.
    #[error("batch ledger backend failed")]
    Backend(#[source] CatalogBackendError),
}

/// Per-line request state of batches, across tenants.
///
/// Owner writes are conditional on the line state and token, so a stale
/// owner cannot undo a newer owner's progress. Lines change only while
/// their batch is `in_progress` or `cancelling`, except at ingest and
/// cleanup. A line moves to `done` once; the counters of its batch move
/// with it, aggregated per transaction. Statements that write several lines
/// lock them in ordinal order.
#[async_trait]
pub trait BatchLedger: Send + Sync {
    /// Record ingested lines as `pending` while the batch is `validating`.
    /// Lines already recorded at the same ordinal are left as they are; on a
    /// batch in another status nothing is recorded.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn insert_lines(&self, batch: &BatchId, lines: &[NewLine]) -> Result<(), LedgerError>;

    /// Up to `limit` `pending` and `assigned` lines after `after`, in
    /// dispatch order: by model, then prefix hash, then ordinal, so lines
    /// sharing a system prompt are submitted together. None unless the
    /// batch is `in_progress`, so dispatch stops at the first chunk read
    /// after a cancellation or another status change.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn dispatchable(
        &self,
        batch: &BatchId,
        after: Option<&DispatchCursor>,
        limit: u32,
    ) -> Result<Vec<DispatchLine>, LedgerError>;

    /// Persist tokens in one transaction: a `pending` line becomes
    /// `assigned`; an `assigned` line holding `current` gets `next` and its
    /// attempt count grows. Returns the ordinals that took their token.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn assign(
        &self,
        batch: &BatchId,
        assignments: &[TokenAssignment],
    ) -> Result<Vec<u64>, LedgerError>;

    /// Move `assigned` lines still holding the submitted token to
    /// `enqueued`. Returns the number moved.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn mark_enqueued(&self, batch: &BatchId, lines: &[Enqueued]) -> Result<u64, LedgerError>;

    /// Finish the given lines that are not `done` with an error. Returns the
    /// number finished. A stale lease changes no lines.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn fail_lines(
        &self,
        lease: &BatchLease,
        ordinals: &[u64],
        code: &str,
        message: &str,
    ) -> Result<u64, LedgerError>;

    /// Finish every line that is not `done` with an error, in one transaction.
    /// Returns the number finished. A stale lease changes no lines.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn fail_unfinished(
        &self,
        lease: &BatchLease,
        code: &str,
        message: &str,
    ) -> Result<u64, LedgerError>;

    /// Up to `limit` request identifiers of `done` lines that hold a token
    /// and were finished with [`BATCH_CANCELLED`], [`BATCH_EXPIRED`] or
    /// [`BATCH_FAILED`], after
    /// ordinal `after`, in ordinal order, with their ordinals: the lines
    /// whose requests may still be queued at the transport.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn stopped(
        &self,
        batch: &BatchId,
        after: Option<u64>,
        limit: u32,
    ) -> Result<Vec<(u64, BatchRequestId)>, LedgerError>;

    /// Lines per state that is not `done`, with the batch status read in
    /// the same statement, so an owner polling progress sees a status change
    /// such as an API cancellation without a query of its own.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn progress(&self, batch: &BatchId) -> Result<LedgerProgress, LedgerError>;

    /// Totals over the batch's lines.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn summary(&self, batch: &BatchId) -> Result<LedgerSummary, LedgerError>;

    /// Up to `limit` `done` lines of `kind` after ordinal `after`, in ordinal
    /// order, stopping after the line whose inline body brings the page past
    /// `max_bytes`. A page is empty only when no such line is left.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn finished(
        &self,
        batch: &BatchId,
        kind: FinishedKind,
        after: Option<u64>,
        limit: u32,
        max_bytes: u64,
    ) -> Result<Vec<FinishedLine>, LedgerError>;

    /// The batch of each `(request id, token)` whose line is not `done` and
    /// whose batch accepts results, in input order.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn locate(
        &self,
        keys: &[(BatchRequestId, DispatchToken)],
    ) -> Result<Vec<Option<BatchId>>, LedgerError>;

    /// Record results in one transaction. A result lands only on a line
    /// that holds its token, is `assigned` or `enqueued`, and belongs to an
    /// `in_progress` or `cancelling` batch; the first result for a line in
    /// input order wins. Each batch's counters grow once per call. Returns,
    /// per result, the line it was recorded on, or `None` when it was not
    /// recorded.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure. A lost commit
    /// reply can leave the outcome unknown: the results may already be durable.
    /// Callers must retain referenced bodies until reconciliation or batch GC.
    async fn checkpoint(
        &self,
        results: &[LineResult],
    ) -> Result<Vec<Option<RecordedLine>>, LedgerError>;

    /// Delete every line of the batch. Returns the number deleted.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn delete_lines(&self, batch: &BatchId) -> Result<u64, LedgerError>;

    /// Up to `limit` terminal batches that still have lines.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError::Backend`] on persistence failure.
    async fn stranded(&self, limit: u32) -> Result<Vec<BatchId>, LedgerError>;
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use crate::{
        batches::{
            ledger::{
                BatchRequestId, DispatchCursor, DispatchToken, InvalidLedgerValue, LedgerProgress,
                LedgerSummary, LineOutcome, LineSpan, PrefixHash, ResponseBody,
            },
            model::BatchId,
        },
        ids::OpensslRandom,
    };

    fn batch(n: u8) -> BatchId {
        format!("batch_{n:032x}").parse().unwrap()
    }

    #[test]
    fn prefix_hashes_are_fnv_32a() {
        assert_eq!(PrefixHash::of("").value(), 0x811c_9dc5);
        assert_eq!(PrefixHash::of("a").value(), 0xe40c_292c);
        assert_eq!(PrefixHash::of("foobar").value(), 0xbf9c_f968);
        assert_eq!(PrefixHash::NONE.value(), u32::MAX);
        assert!(PrefixHash::of("You are a helpful assistant.") < PrefixHash::NONE);
        assert_eq!(PrefixHash::from(7).value(), 7);
    }

    #[test]
    fn dispatch_order_is_model_then_hash_then_ordinal() {
        let cursor = |model: Option<&str>, hash: u32, ordinal: u64| DispatchCursor {
            model: model.map(str::to_owned),
            prefix_hash: PrefixHash::from(hash),
            ordinal,
        };
        let mut cursors = vec![
            cursor(Some("b"), 1, 0),
            cursor(Some("a"), 9, 1),
            cursor(Some("a"), 2, 5),
            cursor(None, 3, 7),
            cursor(Some("a"), 2, 3),
        ];
        cursors.sort();
        assert_eq!(
            cursors,
            vec![
                cursor(None, 3, 7),
                cursor(Some("a"), 2, 3),
                cursor(Some("a"), 2, 5),
                cursor(Some("a"), 9, 1),
                cursor(Some("b"), 1, 0),
            ]
        );
        let span = LineSpan {
            offset: 10,
            length: 5,
        };
        assert_eq!(span.end(), 15);
    }

    #[test]
    fn request_ids_are_deterministic_and_distinct() {
        let id = BatchRequestId::derive(&batch(1), "line-1");
        assert_eq!(id, BatchRequestId::derive(&batch(1), "line-1"));
        assert_eq!(id.as_str().len(), 42);
        assert_eq!(id.as_str().parse::<BatchRequestId>().unwrap(), id);
        assert_ne!(id, BatchRequestId::derive(&batch(2), "line-1"));
        assert_ne!(id, BatchRequestId::derive(&batch(1), "line-2"));
        assert_ne!(
            BatchRequestId::derive(&batch(1), ""),
            BatchRequestId::derive(&batch(1), "\0")
        );
    }

    #[test]
    fn request_ids_match_an_independent_sha256() {
        let id = BatchRequestId::derive(&batch(1), "a");
        let mut input = batch(1).as_str().as_bytes().to_vec();
        input.push(0);
        input.push(b'a');
        let digest = openssl::hash::hash(openssl::hash::MessageDigest::sha256(), &input).unwrap();
        let hex: String = digest[..16].iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(id.as_str(), format!("batch_req_{hex}"));
    }

    #[test]
    fn malformed_values_are_rejected() {
        for bad in [
            "",
            "batch_req_",
            "batch_req_0123456789ABCDEF0123456789abcdef",
            "batch_0123456789abcdef0123456789abcdef",
            "batch_req_0123456789abcdef0123456789abcdef0",
        ] {
            assert_eq!(
                bad.parse::<BatchRequestId>(),
                Err(InvalidLedgerValue::RequestId),
                "{bad}"
            );
        }
        let token = DispatchToken::generate(&OpensslRandom).unwrap();
        assert_eq!(token.as_str().parse::<DispatchToken>().unwrap(), token);
        assert_ne!(DispatchToken::generate(&OpensslRandom).unwrap(), token);
        for bad in ["", "abc", "0123456789ABCDEF0123456789abcdef"] {
            assert_eq!(bad.parse::<DispatchToken>(), Err(InvalidLedgerValue::Token));
        }
    }

    #[test]
    fn only_2xx_responses_complete() {
        let response = |status_code| LineOutcome::Response {
            status_code,
            request_id: "r".to_owned(),
            body: ResponseBody::Inline(Bytes::from_static(b"{}")),
        };
        for (status, completed) in [
            (200, true),
            (204, true),
            (299, true),
            (300, false),
            (199, false),
            (400, false),
            (500, false),
        ] {
            assert_eq!(response(status).is_completed(), completed, "{status}");
        }
        let error = LineOutcome::Error {
            code: "x".to_owned(),
            message: String::new(),
        };
        assert!(!error.is_completed());
    }

    #[test]
    fn progress_and_summary_arithmetic() {
        let progress = LedgerProgress {
            pending: 1,
            assigned: 2,
            enqueued: 3,
            status: None,
        };
        assert_eq!(progress.undispatched(), 3);
        assert_eq!(progress.unfinished(), 6);
        let summary = LedgerSummary {
            total: 10,
            responses: 6,
            errors: 4,
            completed: 5,
            expired: 1,
        };
        assert_eq!(summary.failed(), 5);
    }
}
