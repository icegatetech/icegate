//! Reading a signal's table and WAL into one status.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures::future::join_all;
use iceberg::Catalog;
use iceberg::spec::{Operation, SnapshotRef, TableMetadata};
use iceberg::table::Table;
use icegate_common::{WAL_SIGNALS, WalSignal, icegate_table_ident, resolve_committed_offset};
use tokio_util::sync::CancellationToken;

use crate::error::ConsoleError;
use crate::queue::WalReader;
use crate::shift::{ShiftHistory, ShiftState, derive_shift_state, find_last_shift_commit};

/// The identifying facts of one snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotHead {
    /// Snapshot id.
    pub snapshot_id: i64,
    /// What kind of commit made the snapshot.
    pub operation: Operation,
    /// When the snapshot was committed.
    pub committed_at: DateTime<Utc>,
}

impl SnapshotHead {
    /// Summarize `snapshot`.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::Catalog`] when the snapshot's timestamp is out of range.
    fn from_snapshot(snapshot: &SnapshotRef) -> Result<Self, ConsoleError> {
        Ok(Self {
            snapshot_id: snapshot.snapshot_id(),
            operation: snapshot.summary().operation.clone(),
            committed_at: snapshot.timestamp()?,
        })
    }
}

/// The two snapshots of a table the overview names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableHeads {
    /// The current snapshot; `None` for a table nothing was committed to.
    pub current: Option<SnapshotHead>,
    /// The newest snapshot a shift committed; `None` when no shift has.
    pub last_shift_commit: Option<SnapshotHead>,
}

impl TableHeads {
    /// Take both snapshots from one `metadata`, so they describe the same table state.
    fn from_metadata(metadata: &TableMetadata) -> Result<Self, ConsoleError> {
        Ok(Self {
            current: metadata.current_snapshot().map(SnapshotHead::from_snapshot).transpose()?,
            last_shift_commit: find_last_shift_commit(metadata.snapshots())
                .map(SnapshotHead::from_snapshot)
                .transpose()?,
        })
    }
}

/// Everything the overview shows for one WAL signal.
///
/// Each part fails on its own: a table that cannot be read leaves the WAL listing out, and the
/// rows of other signals are unaffected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalReading {
    /// The topic and table read.
    pub signal: WalSignal,
    /// The offset the table records as committed, or why it does not resolve.
    ///
    /// `Ok(None)` means nothing was ever shifted; an unresolvable offset is an `Err`, never a
    /// number.
    pub committed_offset: Result<Option<u64>, String>,
    /// Whether the WAL is known to still hold the segment at the committed offset. The shift
    /// moved that segment, so WAL cleanup may have removed it; `false` also when there is no
    /// committed offset or the check failed.
    pub is_committed_segment_held: bool,
    /// How far the table has caught up with the WAL.
    pub shift: ShiftState,
    /// The table's snapshots, or why the table could not be read.
    pub table: Result<TableHeads, String>,
}

/// What a signal's table records of the shift.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShiftRecord {
    /// The offset the table records as committed; `None` when nothing was ever shifted.
    pub committed_offset: Option<u64>,
    /// The shift commits the table still holds and the offsets each one moved.
    pub history: ShiftHistory,
}

/// Reads each signal's table and WAL.
///
/// Read-only, with no cache: every call reads the catalog and the WAL afresh.
#[derive(Clone)]
pub struct PipelineReader {
    catalog: Arc<dyn Catalog>,
    wal: WalReader,
}

impl PipelineReader {
    /// Combine the catalog that holds the tables with the WAL that feeds them.
    #[must_use]
    pub fn new(catalog: Arc<dyn Catalog>, wal: WalReader) -> Self {
        Self { catalog, wal }
    }

    /// Read one signal.
    ///
    /// Never fails as a whole: each failure lands in the part it concerns. When the table cannot
    /// be loaded or its committed offset does not resolve, the WAL is not listed, because the
    /// run to list starts at that offset.
    pub async fn read_signal(&self, signal: WalSignal, cancel: &CancellationToken) -> SignalReading {
        let table = match self.load_signal_table(signal).await {
            Ok(table) => table,
            Err(reason) => {
                return SignalReading {
                    signal,
                    committed_offset: Err(reason.clone()),
                    is_committed_segment_held: false,
                    shift: ShiftState::Error { reason: reason.clone() },
                    table: Err(reason),
                };
            }
        };
        let metadata = table.metadata();
        let heads = TableHeads::from_metadata(metadata).map_err(|error| error.to_string());
        let committed_offset = match resolve_offset(metadata) {
            Ok(committed_offset) => committed_offset,
            Err(reason) => {
                return SignalReading {
                    signal,
                    committed_offset: Err(reason.clone()),
                    is_committed_segment_held: false,
                    shift: ShiftState::Error { reason },
                    table: heads,
                };
            }
        };
        // The pending run starts after the committed segment, so its listing cannot say whether
        // that segment is still there; one `HEAD` beside it does, concurrently.
        let is_committed_segment_held = async {
            match committed_offset {
                Some(offset) => self.wal.is_segment_known_held(signal.topic, offset).await,
                None => false,
            }
        };
        let (pending, is_committed_segment_held) = futures::join!(
            self.wal.list_pending(signal.topic, committed_offset, cancel),
            is_committed_segment_held
        );
        SignalReading {
            signal,
            committed_offset: Ok(committed_offset),
            is_committed_segment_held,
            shift: derive_shift_state(committed_offset, &pending),
            table: heads,
        }
    }

    /// Read what `signal`'s table records of the shift: its committed offset and which commit
    /// moved which offsets. No snapshot heads and no WAL listing.
    ///
    /// For a screen that lists or reads the WAL itself. The table is loaded and the offset
    /// resolved by the same two steps [`Self::read_signal`] takes, so both report the same
    /// offset or the same reason.
    ///
    /// # Errors
    ///
    /// The reason, as text, when the table cannot be loaded or its committed offset does not
    /// resolve; an unresolved offset is never a number.
    pub async fn read_shift_record(&self, signal: WalSignal) -> Result<ShiftRecord, String> {
        let table = self.load_signal_table(signal).await?;
        let metadata = table.metadata();
        Ok(ShiftRecord {
            committed_offset: resolve_offset(metadata)?,
            history: ShiftHistory::from_metadata(metadata),
        })
    }

    /// Load `signal`'s table fresh from the catalog, or say why it cannot be loaded.
    async fn load_signal_table(&self, signal: WalSignal) -> Result<Table, String> {
        self.catalog
            .load_table(&icegate_table_ident(signal.table))
            .await
            .map_err(|error| error.to_string())
    }

    /// Read every WAL signal concurrently, in the order of [`WAL_SIGNALS`].
    pub async fn read_signals(&self, cancel: &CancellationToken) -> Vec<SignalReading> {
        // `join_all` keeps the input order, so the rows come back in list order however the
        // reads interleave.
        join_all(WAL_SIGNALS.iter().map(|signal| self.read_signal(*signal, cancel))).await
    }
}

/// The offset `metadata` records as committed, or why it does not resolve.
fn resolve_offset(metadata: &TableMetadata) -> Result<Option<u64>, String> {
    resolve_committed_offset(metadata).map_err(|error| error.to_string())
}
