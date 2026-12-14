//! Transport-neutral types shared by the Batch service and its catalog.

use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::{
    batches::{
        completion_window::CompletionWindow,
        contracts::{BatchUsage, DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT, MIN_LIST_LIMIT},
        endpoint::Endpoint,
        metadata::Metadata,
    },
    files::model::{FileExpiration, FileId},
    ids::{RandomError, RandomSource, is_go_uuid, is_token, random_token},
    pagination::Page,
};

/// Prefix of every public batch identifier.
const BATCH_ID_PREFIX: &str = "batch_";

/// Public batch identifier: `batch_` followed by a native token or preserved Go UUID.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct BatchId(String);

impl BatchId {
    /// Draw a fresh identifier from `random`.
    ///
    /// # Errors
    ///
    /// Returns [`RandomError`] when the generator cannot supply bytes.
    pub fn generate(random: &dyn RandomSource) -> Result<Self, RandomError> {
        Ok(Self(format!("{BATCH_ID_PREFIX}{}", random_token(random)?)))
    }

    /// The identifier as its wire string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for BatchId {
    type Err = InvalidBatchId;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.strip_prefix(BATCH_ID_PREFIX) {
            Some(token) if is_token(token) || is_go_uuid(token) => Ok(Self(value.to_owned())),
            _ => Err(InvalidBatchId),
        }
    }
}

impl TryFrom<String> for BatchId {
    type Error = InvalidBatchId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.strip_prefix(BATCH_ID_PREFIX) {
            Some(token) if is_token(token) || is_go_uuid(token) => Ok(Self(value)),
            _ => Err(InvalidBatchId),
        }
    }
}

impl From<BatchId> for String {
    fn from(id: BatchId) -> Self {
        id.0
    }
}

impl fmt::Display for BatchId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A string is not a well-formed batch identifier.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("malformed batch identifier")]
pub struct InvalidBatchId;

/// Lifecycle state of a batch. [`Self::successors`] is the transition table.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BatchStatus {
    /// The input file is being validated before the batch can begin.
    Validating,
    /// The input file failed validation or the batch could not run.
    Failed,
    /// The batch is being run.
    InProgress,
    /// The batch has finished running and its results are being prepared.
    Finalizing,
    /// The batch has finished and its results are ready.
    Completed,
    /// The batch was not completed within its completion window.
    Expired,
    /// Cancellation was requested and is in progress.
    Cancelling,
    /// The batch was cancelled.
    Cancelled,
}

impl BatchStatus {
    /// Every status, in the order of the pinned specification.
    pub const ALL: [Self; 8] = [
        Self::Validating,
        Self::Failed,
        Self::InProgress,
        Self::Finalizing,
        Self::Completed,
        Self::Expired,
        Self::Cancelling,
        Self::Cancelled,
    ];

    /// Wire value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Validating => "validating",
            Self::Failed => "failed",
            Self::InProgress => "in_progress",
            Self::Finalizing => "finalizing",
            Self::Completed => "completed",
            Self::Expired => "expired",
            Self::Cancelling => "cancelling",
            Self::Cancelled => "cancelled",
        }
    }

    /// Whether no further transition is possible.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Expired | Self::Cancelled
        )
    }

    /// The statuses this status may move to.
    ///
    /// ```text
    /// validating   in_progress, failed, expired, cancelling, cancelled
    /// in_progress  finalizing, failed, expired, cancelling
    /// finalizing   completed, failed, expired
    /// cancelling   cancelled, failed
    /// completed, failed, expired, cancelled: none
    /// ```
    #[must_use]
    pub const fn successors(self) -> &'static [Self] {
        match self {
            Self::Validating => &[
                Self::InProgress,
                Self::Failed,
                Self::Expired,
                Self::Cancelling,
                Self::Cancelled,
            ],
            Self::InProgress => &[
                Self::Finalizing,
                Self::Failed,
                Self::Expired,
                Self::Cancelling,
            ],
            Self::Finalizing => &[Self::Completed, Self::Failed, Self::Expired],
            Self::Cancelling => &[Self::Cancelled, Self::Failed],
            Self::Completed | Self::Failed | Self::Expired | Self::Cancelled => &[],
        }
    }

    /// Whether a batch in this status may move to `next`.
    #[must_use]
    pub fn can_transition_to(self, next: Self) -> bool {
        self.successors().contains(&next)
    }
}

impl FromStr for BatchStatus {
    type Err = InvalidBatchStatus;

    /// Parse a wire value. Matching is exact and case-sensitive.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|status| status.as_str() == value)
            .ok_or(InvalidBatchStatus)
    }
}

impl fmt::Display for BatchStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A string is not a batch status.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unknown batch status")]
pub struct InvalidBatchStatus;

/// Request counts of a batch.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RequestCounts {
    /// Requests in the batch.
    pub total: u64,
    /// Requests that completed successfully.
    pub completed: u64,
    /// Requests that failed.
    pub failed: u64,
}

/// Lifecycle timestamps of a batch, in seconds since the Unix epoch, all
/// assigned by the catalog clock.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BatchTimestamps {
    /// When the batch was created.
    pub created_at: i64,
    /// Deadline of the batch: `created_at` plus its completion window.
    pub expires_at: i64,
    /// When the batch started running.
    pub in_progress_at: Option<i64>,
    /// When the batch started finalizing.
    pub finalizing_at: Option<i64>,
    /// When the batch completed.
    pub completed_at: Option<i64>,
    /// When the batch failed.
    pub failed_at: Option<i64>,
    /// When the batch expired.
    pub expired_at: Option<i64>,
    /// When cancellation was requested.
    pub cancelling_at: Option<i64>,
    /// When the batch was cancelled.
    pub cancelled_at: Option<i64>,
}

/// One batch-level error, such as an input file validation failure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchErrorEntry {
    /// Error code identifying the error type.
    pub code: String,
    /// Human-readable description.
    pub message: String,
    /// Parameter that caused the error, if any.
    pub param: Option<String>,
    /// Line of the input file where the error occurred, if any.
    pub line: Option<u64>,
}

/// A batch as recorded by the catalog.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchInfo {
    /// Public batch identifier.
    pub id: BatchId,
    /// Endpoint every request of the batch targets.
    pub endpoint: Endpoint,
    /// File holding the batch requests.
    pub input_file_id: FileId,
    /// Requested completion window.
    pub completion_window: CompletionWindow,
    /// Lifecycle state.
    pub status: BatchStatus,
    /// File holding successful results, once written.
    pub output_file_id: Option<FileId>,
    /// File holding failed results, once written.
    pub error_file_id: Option<FileId>,
    /// Batch-level errors, in the order they were recorded.
    pub errors: Vec<BatchErrorEntry>,
    /// Request counts.
    pub request_counts: RequestCounts,
    /// Usage of successful published responses, when every such response reported it.
    pub usage: Option<BatchUsage>,
    /// Lifecycle timestamps.
    pub timestamps: BatchTimestamps,
    /// Client metadata; `None` when the client sent none or `null`.
    pub metadata: Option<Metadata>,
    /// Expiration of the output and error files, measured from their
    /// creation; `None` uses the Files default.
    pub output_expires_after: Option<FileExpiration>,
}

/// A batch list page size within `1..=100`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BatchListLimit(u32);

impl BatchListLimit {
    /// The page size used when none is requested.
    pub const DEFAULT: Self = Self(DEFAULT_LIST_LIMIT);

    /// Validate a page size.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidBatchListLimit`] outside `1..=100`.
    pub fn new(limit: u32) -> Result<Self, InvalidBatchListLimit> {
        if (MIN_LIST_LIMIT..=MAX_LIST_LIMIT).contains(&limit) {
            Ok(Self(limit))
        } else {
            Err(InvalidBatchListLimit)
        }
    }

    /// The page size.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// A page size is outside `1..=100`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("limit must be between 1 and 100")]
pub struct InvalidBatchListLimit;

/// List options for a tenant's batches, newest first by `(created_at, id)`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchListQuery {
    /// Page size.
    pub limit: BatchListLimit,
    /// Batch after which the page begins, resolved within the tenant.
    pub after: Option<BatchId>,
}

/// One page of batches.
pub type BatchPage = Page<BatchInfo>;

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use crate::{
        batches::model::{
            BatchId, BatchListLimit, BatchStatus, InvalidBatchId, InvalidBatchListLimit,
            InvalidBatchStatus,
        },
        ids::OpensslRandom,
    };

    #[test]
    fn list_limits_are_bounded() {
        for limit in [1, 20, 100] {
            assert_eq!(BatchListLimit::new(limit).unwrap().get(), limit);
        }
        for limit in [0, 101, u32::MAX] {
            assert_eq!(BatchListLimit::new(limit), Err(InvalidBatchListLimit));
        }
        assert_eq!(BatchListLimit::DEFAULT.get(), 20);
    }

    #[test]
    fn generated_batch_ids_parse_back() {
        let id = BatchId::generate(&OpensslRandom).unwrap();
        assert!(id.as_str().starts_with("batch_"));
        assert_eq!(id.as_str().len(), 38);
        assert_eq!(id.as_str().parse::<BatchId>().unwrap(), id);
        assert_ne!(BatchId::generate(&OpensslRandom).unwrap(), id);
        assert_eq!(id.to_string(), id.as_str());
        assert_eq!(String::from(id.clone()), id.as_str());
    }

    #[test]
    fn malformed_batch_ids_are_rejected() {
        for bad in [
            "",
            "batch_",
            "batch-0123456789abcdef0123456789abcdef",
            "batch_0123456789ABCDEF0123456789abcdef",
            "batch_0123456789abcdef0123456789abcde",
            "batch_0123456789abcdef0123456789abcdef0",
            "file-0123456789abcdef0123456789abcdef",
            "batch_abc123",
            "Batch_0123456789abcdef0123456789abcdef",
        ] {
            assert_eq!(bad.parse::<BatchId>(), Err(InvalidBatchId), "{bad}");
        }
    }

    #[test]
    fn batch_ids_serialize_as_strings_and_validate_on_deserialize() {
        let id: BatchId = "batch_0123456789abcdef0123456789abcdef".parse().unwrap();
        let value = serde_json::to_value(&id).unwrap();
        assert_eq!(value, "batch_0123456789abcdef0123456789abcdef");
        assert_eq!(serde_json::from_value::<BatchId>(value).unwrap(), id);
        assert!(serde_json::from_value::<BatchId>(serde_json::json!("batch_abc123")).is_err());
    }

    #[test]
    fn statuses_round_trip_their_wire_values() {
        let wire = [
            "validating",
            "failed",
            "in_progress",
            "finalizing",
            "completed",
            "expired",
            "cancelling",
            "cancelled",
        ];
        for (status, value) in BatchStatus::ALL.into_iter().zip(wire) {
            assert_eq!(status.as_str(), value);
            assert_eq!(status.to_string(), value);
            assert_eq!(value.parse::<BatchStatus>(), Ok(status));
            assert_eq!(serde_json::to_value(status).unwrap(), value);
            assert_eq!(
                serde_json::from_value::<BatchStatus>(serde_json::json!(value)).unwrap(),
                status
            );
        }
        for bad in ["", "Validating", "in-progress", "done"] {
            assert_eq!(bad.parse::<BatchStatus>(), Err(InvalidBatchStatus), "{bad}");
        }
    }

    #[test]
    fn terminal_statuses() {
        let terminal: HashSet<BatchStatus> = BatchStatus::ALL
            .into_iter()
            .filter(|status| status.is_terminal())
            .collect();
        assert_eq!(
            terminal,
            HashSet::from([
                BatchStatus::Completed,
                BatchStatus::Failed,
                BatchStatus::Expired,
                BatchStatus::Cancelled
            ])
        );
    }

    #[test]
    fn transition_table_is_exact() {
        use BatchStatus::{
            Cancelled, Cancelling, Completed, Expired, Failed, Finalizing, InProgress, Validating,
        };
        let allowed = [
            (Validating, InProgress),
            (Validating, Failed),
            (Validating, Expired),
            (Validating, Cancelling),
            (Validating, Cancelled),
            (InProgress, Finalizing),
            (InProgress, Failed),
            (InProgress, Expired),
            (InProgress, Cancelling),
            (Finalizing, Completed),
            (Finalizing, Failed),
            (Finalizing, Expired),
            (Cancelling, Cancelled),
            (Cancelling, Failed),
        ];
        for from in BatchStatus::ALL {
            for to in BatchStatus::ALL {
                assert_eq!(
                    from.can_transition_to(to),
                    allowed.contains(&(from, to)),
                    "{from} -> {to}"
                );
            }
            assert_eq!(
                from.successors().is_empty(),
                from.is_terminal(),
                "only terminal statuses have no successors: {from}"
            );
        }
    }
}
