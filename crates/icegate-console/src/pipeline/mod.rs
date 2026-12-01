//! The pipeline from WAL topic to Iceberg table, one reading per signal.

/// Reads each signal's table and WAL into one status.
pub mod read;
/// The pipeline screen.
pub mod web;

pub use read::{PipelineReader, ShiftRecord, SignalReading, SnapshotHead, TableHeads};
