//! Conversions between the Batch domain model and the wire contract,
//! including the HTTP rendering of service errors.

use crate::{
    batches::{
        catalog::BatchCatalogError,
        contracts::{
            Batch, BatchError, BatchErrors, BatchObjectType, BatchRequestCounts, ListBatchesQuery,
            ListBatchesResponse,
        },
        model::{
            BatchErrorEntry, BatchId, BatchInfo, BatchListLimit, BatchListQuery, BatchPage,
            RequestCounts,
        },
        service::BatchServiceError,
    },
    error::{ErrorResponse, ErrorType, HttpError},
    files::{
        catalog::{BackendFailure, CatalogBackendError},
        contracts::{InvalidField, ListObjectType},
    },
};

impl From<BatchInfo> for Batch {
    fn from(info: BatchInfo) -> Self {
        let errors = (!info.errors.is_empty()).then(|| BatchErrors {
            object: ListObjectType::List,
            data: info.errors.into_iter().map(BatchError::from).collect(),
        });
        let at = info.timestamps;
        Self {
            id: info.id,
            object: BatchObjectType::Batch,
            endpoint: info.endpoint,
            model: None,
            errors,
            input_file_id: info.input_file_id,
            completion_window: info.completion_window,
            status: info.status,
            output_file_id: info.output_file_id,
            error_file_id: info.error_file_id,
            created_at: at.created_at,
            in_progress_at: at.in_progress_at,
            expires_at: Some(at.expires_at),
            finalizing_at: at.finalizing_at,
            completed_at: at.completed_at,
            failed_at: at.failed_at,
            expired_at: at.expired_at,
            cancelling_at: at.cancelling_at,
            cancelled_at: at.cancelled_at,
            request_counts: info.request_counts.into(),
            usage: info.usage,
            metadata: info.metadata.map(|metadata| metadata.into_map()),
        }
    }
}

impl From<BatchErrorEntry> for BatchError {
    fn from(entry: BatchErrorEntry) -> Self {
        Self {
            code: entry.code,
            message: entry.message,
            param: entry.param,
            line: entry.line,
        }
    }
}

impl From<RequestCounts> for BatchRequestCounts {
    fn from(counts: RequestCounts) -> Self {
        Self {
            total: counts.total,
            completed: counts.completed,
            failed: counts.failed,
        }
    }
}

impl From<BatchPage> for ListBatchesResponse {
    fn from(page: BatchPage) -> Self {
        Self::new(
            page.data.into_iter().map(Batch::from).collect(),
            page.has_more,
        )
    }
}

impl TryFrom<ListBatchesQuery> for BatchListQuery {
    type Error = BatchServiceError;

    /// A malformed `after` cursor can name no batch, so it maps to
    /// [`BatchServiceError::CursorNotFound`] like an unknown one.
    fn try_from(query: ListBatchesQuery) -> Result<Self, Self::Error> {
        let limit = BatchListLimit::new(query.effective_limit()).map_err(|error| {
            BatchServiceError::InvalidField(InvalidField::new("limit", error.to_string()))
        })?;
        let after = query
            .after
            .map(|after| after.parse::<BatchId>())
            .transpose()
            .map_err(|_malformed| BatchServiceError::CursorNotFound)?;
        Ok(Self { limit, after })
    }
}

impl BatchServiceError {
    /// The HTTP status and OpenAI error envelope for this failure. `batch_id`
    /// is the requested batch of a retrieve or cancel.
    #[must_use]
    pub fn to_http_error(&self, batch_id: Option<&str>) -> HttpError {
        let (status, message, error_type, param) = match self {
            Self::NotFound => (
                404,
                batch_id.map_or_else(
                    || "No such Batch object.".to_owned(),
                    |id| format!("No such Batch object: {id}"),
                ),
                ErrorType::InvalidRequestError,
                Some("id"),
            ),
            Self::CursorNotFound => (
                404,
                "No such Batch object for the 'after' cursor.".to_owned(),
                ErrorType::InvalidRequestError,
                Some("after"),
            ),
            Self::InvalidField(field) => (
                400,
                field.to_string(),
                ErrorType::InvalidRequestError,
                Some(field.field),
            ),
            Self::InputFileNotFound { input_file_id } => (
                400,
                format!("No such File object: {input_file_id}"),
                ErrorType::InvalidRequestError,
                Some("input_file_id"),
            ),
            Self::InputFileWrongPurpose {
                input_file_id,
                purpose,
            } => (
                400,
                format!(
                    "Input file {input_file_id} has purpose '{}'; a batch input file must have purpose 'batch'.",
                    purpose.as_str()
                ),
                ErrorType::InvalidRequestError,
                Some("input_file_id"),
            ),
            Self::NotCancellable { status } => (
                409,
                format!("Cannot cancel a batch with status '{status}'."),
                ErrorType::InvalidRequestError,
                None,
            ),
            Self::Catalog(BatchCatalogError::QuotaExceeded) => (
                429,
                "Batch token quota exceeded. Retry after outstanding batches finish or the budget window advances.".to_owned(),
                ErrorType::InvalidRequestError,
                None,
            ),
            Self::Catalog(BatchCatalogError::Backend(backend)) if is_transient(backend) => (
                503,
                "The service is temporarily unavailable. Retry the request.".to_owned(),
                ErrorType::ServerError,
                None,
            ),
            Self::IdGeneration(_)
            | Self::HeaderEncoding(_)
            | Self::Sealing(_)
            | Self::InputFile(_)
            | Self::Catalog(_) => (
                500,
                "Internal server error.".to_owned(),
                ErrorType::ServerError,
                None,
            ),
        };
        HttpError {
            status,
            body: ErrorResponse::new(message, error_type, None, param),
        }
    }
}

/// Whether a backend failure is unavailability, a lock timeout or another
/// failure that persisted through the catalog's retries.
fn is_transient(error: &CatalogBackendError) -> bool {
    matches!(
        error.failure,
        BackendFailure::Unavailable | BackendFailure::Retryable
    )
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::{
        batches::{
            catalog::BatchCatalogError,
            contracts::{Batch, ListBatchesQuery, ListBatchesResponse},
            metadata::Metadata,
            model::{
                BatchErrorEntry, BatchId, BatchInfo, BatchListLimit, BatchListQuery, BatchStatus,
                BatchTimestamps, RequestCounts,
            },
            service::BatchServiceError,
        },
        error::ErrorType,
        files::{
            catalog::{BackendFailure, CatalogBackendError},
            contracts::{FilePurpose, InvalidField},
            model::FileExpiration,
            service::FileServiceError,
        },
        ids::RandomError,
        pagination::Page,
    };

    fn id(n: u8) -> BatchId {
        format!("batch_{n:032x}").parse().unwrap()
    }

    fn info(n: u8) -> BatchInfo {
        BatchInfo {
            id: id(n),
            endpoint: "/v1/embeddings".parse().unwrap(),
            input_file_id: format!("file-{n:032x}").parse().unwrap(),
            completion_window: "2h".parse().unwrap(),
            status: BatchStatus::Validating,
            output_file_id: None,
            error_file_id: None,
            errors: Vec::new(),
            request_counts: RequestCounts::default(),
            usage: None,
            timestamps: BatchTimestamps {
                created_at: 100,
                expires_at: 7_300,
                in_progress_at: None,
                finalizing_at: None,
                completed_at: None,
                failed_at: None,
                expired_at: None,
                cancelling_at: None,
                cancelled_at: None,
            },
            metadata: None,
            output_expires_after: Some(FileExpiration::MAX),
        }
    }

    #[test]
    fn a_new_batch_maps_to_the_wire_with_nulls() {
        assert_eq!(
            serde_json::to_value(Batch::from(info(1))).unwrap(),
            json!({
                "id": "batch_00000000000000000000000000000001", "object": "batch",
                "endpoint": "/v1/embeddings", "errors": null,
                "input_file_id": "file-00000000000000000000000000000001",
                "completion_window": "2h", "status": "validating", "output_file_id": null,
                "error_file_id": null, "created_at": 100, "in_progress_at": null,
                "expires_at": 7300, "finalizing_at": null, "completed_at": null,
                "failed_at": null, "expired_at": null, "cancelling_at": null,
                "cancelled_at": null,
                "request_counts": {"total": 0, "completed": 0, "failed": 0},
                "metadata": null
            })
        );
    }

    #[test]
    fn a_finished_batch_maps_every_field() {
        let finished = BatchInfo {
            status: BatchStatus::Failed,
            output_file_id: Some(format!("file-{:032x}", 2).parse().unwrap()),
            error_file_id: Some(format!("file-{:032x}", 3).parse().unwrap()),
            errors: vec![BatchErrorEntry {
                code: "invalid_json".to_owned(),
                message: "bad".to_owned(),
                param: None,
                line: Some(4),
            }],
            request_counts: RequestCounts {
                total: 3,
                completed: 1,
                failed: 2,
            },
            usage: None,
            timestamps: BatchTimestamps {
                created_at: 1,
                expires_at: 2,
                in_progress_at: Some(3),
                finalizing_at: Some(4),
                completed_at: Some(5),
                failed_at: Some(6),
                expired_at: Some(7),
                cancelling_at: Some(8),
                cancelled_at: Some(9),
            },
            metadata: Some(Metadata::default()),
            ..info(1)
        };
        let wire = serde_json::to_value(Batch::from(finished)).unwrap();
        assert_eq!(
            wire["errors"],
            json!({"object": "list", "data": [{"code": "invalid_json", "message": "bad",
                                               "param": null, "line": 4}]})
        );
        assert_eq!(wire["status"], "failed");
        assert_eq!(wire["output_file_id"], format!("file-{:032x}", 2));
        assert_eq!(wire["error_file_id"], format!("file-{:032x}", 3));
        assert_eq!(
            wire["request_counts"],
            json!({"total": 3, "completed": 1, "failed": 2})
        );
        for (field, value) in [
            ("created_at", 1),
            ("expires_at", 2),
            ("in_progress_at", 3),
            ("finalizing_at", 4),
            ("completed_at", 5),
            ("failed_at", 6),
            ("expired_at", 7),
            ("cancelling_at", 8),
            ("cancelled_at", 9),
        ] {
            assert_eq!(wire[field], value, "{field}");
        }
        assert_eq!(
            wire["metadata"],
            json!({}),
            "empty metadata stays an object"
        );
        assert!(wire.get("model").is_none() && wire.get("usage").is_none());
    }

    #[test]
    fn page_maps_to_a_list_with_boundary_ids() {
        let list = ListBatchesResponse::from(Page {
            data: vec![info(2), info(1)],
            has_more: true,
        });
        assert_eq!(list.first_id, Some(id(2)));
        assert_eq!(list.last_id, Some(id(1)));
        assert!(list.has_more);
        let empty = ListBatchesResponse::from(Page {
            data: Vec::new(),
            has_more: false,
        });
        assert_eq!((empty.first_id, empty.last_id), (None, None));
    }

    #[test]
    fn list_query_maps_defaults_and_cursor() {
        assert_eq!(
            BatchListQuery::try_from(ListBatchesQuery::default()).unwrap(),
            BatchListQuery {
                limit: BatchListLimit::DEFAULT,
                after: None
            }
        );
        assert_eq!(
            BatchListQuery::try_from(ListBatchesQuery {
                after: Some(id(3).to_string()),
                limit: Some(5),
            })
            .unwrap(),
            BatchListQuery {
                limit: BatchListLimit::new(5).unwrap(),
                after: Some(id(3))
            }
        );
        for malformed in [
            "not-an-id",
            "batch_abc",
            "file-00000000000000000000000000000001",
        ] {
            assert!(matches!(
                BatchListQuery::try_from(ListBatchesQuery {
                    after: Some(malformed.to_owned()),
                    limit: None,
                }),
                Err(BatchServiceError::CursorNotFound)
            ));
        }
    }

    fn envelope(error: &BatchServiceError, id: Option<&str>) -> (u16, serde_json::Value) {
        let rendered = error.to_http_error(id);
        (
            rendered.status,
            serde_json::to_value(&rendered.body).unwrap(),
        )
    }

    #[test]
    fn service_errors_render_as_openai_envelopes() {
        assert_eq!(
            envelope(&BatchServiceError::NotFound, Some("batch_x")),
            (
                404,
                json!({"error": {"code": null, "message": "No such Batch object: batch_x",
                                 "param": "id", "type": "invalid_request_error"}})
            )
        );
        assert_eq!(
            envelope(&BatchServiceError::NotFound, None).1["error"]["message"],
            "No such Batch object."
        );
        assert_eq!(
            envelope(&BatchServiceError::CursorNotFound, None),
            (
                404,
                json!({"error": {"code": null,
                                 "message": "No such Batch object for the 'after' cursor.",
                                 "param": "after", "type": "invalid_request_error"}})
            )
        );
        assert_eq!(
            envelope(
                &BatchServiceError::InvalidField(InvalidField::new("metadata", "too many")),
                None
            ),
            (
                400,
                json!({"error": {"code": null, "message": "invalid `metadata`: too many",
                                 "param": "metadata", "type": "invalid_request_error"}})
            )
        );
        assert_eq!(
            envelope(
                &BatchServiceError::InputFileNotFound {
                    input_file_id: "file-nope".to_owned()
                },
                None
            ),
            (
                400,
                json!({"error": {"code": null, "message": "No such File object: file-nope",
                                 "param": "input_file_id", "type": "invalid_request_error"}})
            )
        );
        let wrong = BatchServiceError::InputFileWrongPurpose {
            input_file_id: format!("file-{:032x}", 1).parse().unwrap(),
            purpose: FilePurpose::UserData,
        };
        assert_eq!(
            envelope(&wrong, None),
            (
                400,
                json!({"error": {"code": null,
                                 "message": "Input file file-00000000000000000000000000000001 has purpose 'user_data'; a batch input file must have purpose 'batch'.",
                                 "param": "input_file_id", "type": "invalid_request_error"}})
            )
        );
        assert_eq!(
            envelope(
                &BatchServiceError::NotCancellable {
                    status: BatchStatus::Completed
                },
                Some("batch_x")
            ),
            (
                409,
                json!({"error": {"code": null,
                                 "message": "Cannot cancel a batch with status 'completed'.",
                                 "param": null, "type": "invalid_request_error"}})
            )
        );
        for error in [
            BatchServiceError::IdGeneration(RandomError(openssl::error::ErrorStack::get())),
            BatchServiceError::InputFile(FileServiceError::Catalog(
                crate::files::catalog::CatalogError::Conflict,
            )),
            BatchServiceError::Catalog(BatchCatalogError::Conflict),
            BatchServiceError::Catalog(BatchCatalogError::Backend(CatalogBackendError::new(
                BackendFailure::NonRetryable,
                "corrupt",
            ))),
        ] {
            let rendered = error.to_http_error(Some("batch_x"));
            assert_eq!(rendered.status, 500, "{error}");
            assert_eq!(rendered.body.error.error_type, ErrorType::ServerError);
            assert_eq!(rendered.body.error.message, "Internal server error.");
            assert_eq!(rendered.body.error.param, None);
        }
        for failure in [BackendFailure::Unavailable, BackendFailure::Retryable] {
            let error = BatchServiceError::Catalog(BatchCatalogError::Backend(
                CatalogBackendError::new(failure, "lock timeout"),
            ));
            let rendered = error.to_http_error(Some("batch_x"));
            assert_eq!(rendered.status, 503, "{failure:?}");
            assert_eq!(rendered.body.error.error_type, ErrorType::ServerError);
            assert!(!rendered.body.error.message.contains("lock"));
        }
    }

    #[test]
    fn catalog_errors_map_to_service_errors() {
        assert_eq!(
            BatchServiceError::from(BatchCatalogError::QuotaExceeded)
                .to_http_error(None)
                .status,
            429
        );
        assert!(matches!(
            BatchServiceError::from(BatchCatalogError::InvalidCursor),
            BatchServiceError::CursorNotFound
        ));
        assert!(matches!(
            BatchServiceError::from(BatchCatalogError::NotCancellable {
                status: BatchStatus::Finalizing
            }),
            BatchServiceError::NotCancellable {
                status: BatchStatus::Finalizing
            }
        ));
        assert!(matches!(
            BatchServiceError::from(BatchCatalogError::Conflict),
            BatchServiceError::Catalog(BatchCatalogError::Conflict)
        ));
    }
}
