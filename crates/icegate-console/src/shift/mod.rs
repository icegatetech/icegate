//! Shift status inferred from the WAL and the Iceberg snapshots; the console has no jobmanager
//! API to ask.

/// Finds the snapshots a shift committed and the WAL offsets each one moved.
pub mod commit;
/// Derives the shift state of one topic from its committed offset and pending WAL run.
pub mod state;
/// How a shift state reads on screen.
pub mod view;

pub use commit::{ShiftCommit, ShiftHistory, find_last_shift_commit};
pub use state::{GapKind, PendingRun, ShiftState, derive_shift_state};
