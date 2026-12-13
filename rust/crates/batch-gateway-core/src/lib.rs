//! Wire contracts, domain models, file and batch services, catalog and byte store traits, and
//! the object store backed byte stores of the batch gateway.

pub mod api;
pub mod batches;
pub mod compat;
pub mod error;
#[cfg(feature = "failpoints")]
pub mod failpoints;
pub mod files;
pub mod ids;
pub mod owner;
pub mod pagination;
pub mod sealing;
pub mod secret;
#[cfg(test)]
mod test_logs;
pub mod trace_context;
