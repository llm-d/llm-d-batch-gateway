//! The [`BatchCatalog`] contract: durable batch records and the API-side
//! lifecycle transitions. Timestamps are Unix seconds assigned by the
//! catalog's clock.

use async_trait::async_trait;

use crate::{
    batches::{
        completion_window::CompletionWindow,
        endpoint::Endpoint,
        metadata::Metadata,
        model::{BatchId, BatchInfo, BatchListQuery, BatchPage, BatchStatus},
    },
    files::{
        catalog::CatalogBackendError,
        model::{FileExpiration, FileId},
    },
    owner::StateOwner,
    sealing::SealedBytes,
    trace_context::TraceContext,
};

/// A validated batch to record in status `validating` with zero counts.
#[derive(Clone, Debug)]
pub struct NewBatch {
    /// New public batch identifier, unique across all tenants, never reused.
    pub id: BatchId,
    /// Trusted creating owner. The full owner is stored for audit.
    pub owner: StateOwner,
    /// Endpoint every request of the batch targets.
    pub endpoint: Endpoint,
    /// Ready input file of the owner's tenant with purpose `batch`.
    pub input_file_id: FileId,
    /// Completion window. The catalog sets
    /// `expires_at = created_at + completion_window`.
    pub completion_window: CompletionWindow,
    /// Client metadata.
    pub metadata: Option<Metadata>,
    /// Expiration of the output and error files.
    pub output_expires_after: Option<FileExpiration>,
    /// Headers to forward on every request dispatched for the batch,
    /// sealed with [`sealing_aad`](crate::batches::headers::sealing_aad) of
    /// the owner's tenant and the batch ID. The catalog stores the bytes
    /// opaquely until the batch ends; they are bound as a statement
    /// parameter, so database parameter logging records the ciphertext.
    pub sealed_headers: SealedBytes,
    /// Trace context of the creating request, stored unsealed as the parent
    /// of the batch's processing; `None` when the request carried none.
    pub trace_context: Option<TraceContext>,
}

/// Failures at the batch catalog boundary.
#[derive(Debug, thiserror::Error)]
pub enum BatchCatalogError {
    /// The ID already exists with different fields.
    #[error("batch state conflict")]
    Conflict,
    /// The gateway cannot reserve this batch's estimated token cost.
    #[error("batch token quota exceeded")]
    QuotaExceeded,
    /// The list cursor names no batch in the tenant scope.
    #[error("invalid batch list cursor")]
    InvalidCursor,
    /// Cancellation was requested for a batch that is finalizing or already
    /// completed, failed or expired.
    #[error("a batch with status `{status}` cannot be cancelled")]
    NotCancellable {
        /// The batch's current status.
        status: BatchStatus,
    },
    /// The metadata backend failed.
    #[error("batch catalog backend failed")]
    Backend(#[source] CatalogBackendError),
}

/// Durable batch records, scoped per tenant.
///
/// Any subject in a tenant can retrieve, list and cancel that tenant's
/// batches; batches of other tenants behave as if they did not exist. Every
/// transition is one atomic conditional statement and every timestamp comes
/// from the catalog clock.
///
/// A batch is *claimed* while a worker owns it. Claiming, lease renewal,
/// progress and finalization belong to the worker; this contract covers the
/// operations of the HTTP API.
#[async_trait]
pub trait BatchCatalog: Send + Sync {
    /// Record a new batch in status `validating` with zero request counts,
    /// `created_at` from the catalog clock and
    /// `expires_at = created_at + completion_window`. Retrying after an
    /// ambiguous commit returns the stored record when every field other
    /// than the sealed headers matches; sealing is randomized, so the stored
    /// ciphertext is kept.
    ///
    /// # Errors
    ///
    /// Returns [`BatchCatalogError::Conflict`] when the ID exists with
    /// different fields, or [`BatchCatalogError::Backend`] on persistence
    /// failure.
    async fn create(&self, batch: &NewBatch) -> Result<BatchInfo, BatchCatalogError>;

    /// Fetch a batch of the owner's tenant. Missing and other tenants'
    /// batches return `None`. Pass-through headers are never read here.
    ///
    /// # Errors
    ///
    /// Returns [`BatchCatalogError::Backend`] on persistence failure.
    async fn get(
        &self,
        owner: &StateOwner,
        id: &BatchId,
    ) -> Result<Option<BatchInfo>, BatchCatalogError>;

    /// List the tenant's batches newest first, ordered by `(created_at, id)`
    /// descending. `after` is resolved among the tenant's batches.
    ///
    /// # Errors
    ///
    /// Returns [`BatchCatalogError::InvalidCursor`] when `after` names no
    /// batch in the tenant, or [`BatchCatalogError::Backend`] on persistence
    /// failure.
    async fn list(
        &self,
        owner: &StateOwner,
        query: &BatchListQuery,
    ) -> Result<BatchPage, BatchCatalogError>;

    /// Request cancellation and return the batch as left by the request:
    ///
    /// * `validating` and never claimed by a worker: `cancelled`, with
    ///   `cancelling_at` and `cancelled_at` both set.
    /// * `validating` and claimed now or before, including a batch a worker
    ///   released at shutdown, or `in_progress`: `cancelling`, with
    ///   `cancelling_at` set; the next worker to own it finishes the
    ///   cancellation.
    /// * `cancelling` or `cancelled`: unchanged.
    ///
    /// Missing and other tenants' batches return `None`.
    ///
    /// # Errors
    ///
    /// Returns [`BatchCatalogError::NotCancellable`] with the current status
    /// for a `finalizing`, `completed`, `failed` or `expired` batch, or
    /// [`BatchCatalogError::Backend`] on persistence failure.
    async fn request_cancel(
        &self,
        owner: &StateOwner,
        id: &BatchId,
    ) -> Result<Option<BatchInfo>, BatchCatalogError>;
}
