//! Read-only web console for `IceGate`: the Iceberg catalog down to Parquet footers, the WAL
//! queue, the shift status inferred from both, and the services' jobs.

/// Read access to the Iceberg catalog, down to a data file's Parquet footer.
pub mod catalog;
/// CLI for the console binary.
pub mod cli;
/// Configuration for the console binary.
pub mod config;
/// Error type shared by every console read path.
pub mod error;
/// The services' job state: each job's runs, read-only, and the health judged from them.
pub mod jobs;
/// Parquet footer reading and rendering.
pub mod parquet_footer;
/// The pipeline from WAL topic to Iceberg table, read into one status per signal.
pub mod pipeline;
/// Read access to the WAL queue.
pub mod queue;
/// HTTP router, shared state, and the listener.
pub mod server;
/// Shift state and the last shift commit, inferred from the WAL and the snapshots.
pub mod shift;
/// Page shell, panel, value formatting, and pagination shared by every screen.
pub mod web;
