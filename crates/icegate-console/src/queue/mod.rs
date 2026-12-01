//! Read access to the WAL queue.

/// Lists WAL segments and reads their footers.
pub mod read;
/// The queue screens.
pub mod web;

pub use read::{SegmentFooter, WalReader};
