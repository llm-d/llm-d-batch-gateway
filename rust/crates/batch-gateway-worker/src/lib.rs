//! Batch worker: ingest, dispatch through llm-d-async, result collection,
//! finalization, cancellation and expiry of batches, and the gc sweeps of
//! what crashed owners leave behind.
//!
//! ```text
//!  claim ─▶ ingest ─▶ dispatch ──▶ llm-d-async ──▶ result route ─▶ collector ─▶ ledger
//!                        ▲                                                       │
//!                        └──── lease renewal, cancel, deadline ◀── finalize ◀────┘
//! ```

mod batch;
mod codes;
mod collector;
pub mod config;
pub mod direct;
mod dispatch;
mod finalize;
pub mod gc;
mod ingest;
mod input;
pub mod metrics;
mod output;
mod results;
pub mod routing;
pub mod spill;
pub mod trace;
pub mod transport;
mod usage;
pub mod worker;
