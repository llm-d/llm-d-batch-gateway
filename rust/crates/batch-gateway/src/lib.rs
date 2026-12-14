//! The `batch-gateway` binary's library: configuration, the axum adapter of
//! the API role, the observability listener, the gc role, the migrate
//! command, metrics, tracing and process lifecycle.

pub mod app;
pub mod config;
pub mod gc;
pub mod http;
pub mod listener;
pub mod metrics;
pub mod migrate;
pub mod observability;
pub mod progress;
pub mod shutdown;
pub mod telemetry;

/// Offline Go/Rust state handoff.
pub mod transfer;
