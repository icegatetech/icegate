//! Parquet compaction for IceGate Iceberg tables.

use iceberg::table::Table;

use crate::error::{MaintainError, Result};

// Each module carries its own `//!` documentation; adding an outer `///` here
// would concatenate the two and resolve the inner module's intra-doc links in
// THIS module's scope, breaking every one of them.
pub mod compactor;
pub mod config;
pub mod data;
pub mod manifest;
pub mod metrics;
pub mod tasks;

pub use compactor::{CompactJobSpec, Compactor, CompactorHandle};

/// The id of the snapshot a compaction commit wrote: the current snapshot of the table the commit
/// returned.
///
/// # Errors
///
/// [`MaintainError::Storage`] when that table has no current snapshot. The id is never guessed: a
/// table loaded afterwards could name a later commit's snapshot.
pub(crate) fn read_committed_snapshot_id(committed_table: &Table) -> Result<i64> {
    committed_table.metadata().current_snapshot_id().ok_or_else(|| {
        MaintainError::Storage(format!(
            "the table '{}' a compaction commit returned has no current snapshot",
            committed_table.identifier()
        ))
    })
}
