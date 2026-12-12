//! Spike: Envoy Dynamic Module (`cdylib`) embedding the batch-gateway Files
//! and Batches API directly inside Envoy Proxy (v1.38.9).
//!
//! Non-matching routes (e.g. `/v1/chat/completions`) return `Continue` with
//! zero async overhead so Envoy routes them upstream normally. Matching
//! `/v1/files` and `/v1/batches` requests are dispatched onto a shared
//! background Tokio runtime and answered via `EnvoyHttpFilterScheduler`.

mod config;
mod filter;
mod metrics;
mod services;
mod upload;

use envoy_proxy_dynamic_modules_rust_sdk::{
    EnvoyHttpFilter, EnvoyHttpFilterConfig, HttpFilterConfig, declare_init_functions,
    envoy_log_error,
};

use crate::{config::FilterConfig, filter::BatchGatewayFilterConfig, metrics::EnvoyMetrics};

declare_init_functions!(program_init, new_http_filter_config);

/// One-time module initialization when Envoy loads the shared library.
fn program_init() -> bool {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    true
}

/// Construct the HTTP filter config from Envoy's `filter_config` payload
/// (YAML or JSON).
fn new_http_filter_config<EC: EnvoyHttpFilterConfig, EHF: EnvoyHttpFilter>(
    envoy_filter_config: &mut EC,
    name: &str,
    config_bytes: &[u8],
) -> Option<Box<dyn HttpFilterConfig<EHF>>> {
    let parsed = match FilterConfig::from_slice(config_bytes) {
        Ok(config) => config,
        Err(error) => {
            envoy_log_error!("envoy-batch-filters ({name}): invalid config: {error}");
            return None;
        }
    };
    let metrics = EnvoyMetrics::register(envoy_filter_config);
    match BatchGatewayFilterConfig::new(parsed, metrics) {
        Ok(config) => Some(Box::new(config)),
        Err(error) => {
            envoy_log_error!("envoy-batch-filters ({name}): startup failed: {error}");
            None
        }
    }
}
