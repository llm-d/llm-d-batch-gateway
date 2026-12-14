//! Praxis filters `batch_gateway_files` and `batch_gateway_batches` serving
//! the OpenAI Files and Batch APIs over the batch gateway core services.
//!
//! The filters serve HTTP only. Batches are processed and expired files
//! removed by a `batch-gateway` process running the `worker` and `gc` roles
//! against the same Postgres database and byte store.

mod config;
mod filter;
mod identity;
mod instrumentation;
mod response;
mod services;
mod upload;

use batch_gateway_core::api::routes::ApiFamily;
use praxis_filter::{FilterError, FilterRegistry, HttpFilter};

use crate::{config::FilterSettings, filter::BatchGatewayFilter, services::SharedServices};

/// Registered name of the filter serving `/v1/files`.
pub const FILES_FILTER: &str = "batch_gateway_files";

/// Registered name of the filter serving `/v1/batches`.
pub const BATCHES_FILTER: &str = "batch_gateway_batches";

/// Register [`FILES_FILTER`] and [`BATCHES_FILTER`] into a praxis
/// registry. Filters of this registry configured with equal service
/// settings share one Postgres pool, byte store and set of services.
///
/// Called by the praxis build-time filter discovery for crates carrying
/// the `[package.metadata.praxis-filters]` marker.
///
/// # Panics
///
/// Panics, as every praxis filter registration does, when a name is
/// already registered.
pub fn register_filters(registry: &mut FilterRegistry) {
    let shared = SharedServices::default();
    let files = shared.clone();
    praxis_filter::register_filters!(
        @register registry,
        http FILES_FILTER => |entry: &serde_yaml::Value| build(FILES_FILTER, ApiFamily::Files, entry, &files)
    );
    praxis_filter::register_filters!(
        @register registry,
        http BATCHES_FILTER => |entry: &serde_yaml::Value| build(BATCHES_FILTER, ApiFamily::Batches, entry, &shared)
    );
}

/// The filter registered as `name` serving `family`, from its chain entry.
fn build(
    name: &'static str,
    family: ApiFamily,
    entry: &serde_yaml::Value,
    shared: &SharedServices,
) -> Result<Box<dyn HttpFilter>, FilterError> {
    let settings = FilterSettings::parse(entry, |variable| std::env::var(variable).ok())
        .map_err(|error| config::InvalidConfig::new(name, error))?;
    Ok(Box::new(BatchGatewayFilter::new(
        name, family, settings, shared,
    )))
}
