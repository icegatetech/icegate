//! The snapshots a shift committed: the last one, and which run of WAL offsets each one moved.

use iceberg::spec::{FormatVersion, Operation, SnapshotRef, TableMetadata};
use icegate_common::{WAL_OFFSET_PROPERTY, next_offset_to_shift};

use crate::catalog::summary::ADDED_DATA_FILES_PROPERTY;

/// Whether `snapshot` is a shift commit: an append that carries a WAL offset and added data.
fn is_shift_commit(snapshot: &SnapshotRef) -> bool {
    let summary = snapshot.summary();
    matches!(summary.operation, Operation::Append)
        && summary.additional_properties.contains_key(WAL_OFFSET_PROPERTY)
        && summary
            .additional_properties
            .get(ADDED_DATA_FILES_PROPERTY)
            .and_then(|count| count.parse::<u64>().ok())
            .is_some_and(|count| count > 0)
}

/// Find the newest shift commit among `snapshots`, by sequence number.
///
/// A shift commit is an `append` whose summary carries [`WAL_OFFSET_PROPERTY`] and whose
/// [`ADDED_DATA_FILES_PROPERTY`] is above zero. Two other snapshots look alike and are skipped:
/// compaction's `replace` snapshot, which propagates the offset
/// (`icegate-maintain`, `compact::manifest::rewrite`), and the schema-only `append` that
/// migrate commits to add columns, which carries the offset but no data files
/// (`icegate-maintain`, `migrate::operations`, marked by `icegate.added-columns`).
#[must_use]
pub fn find_last_shift_commit<'a>(snapshots: impl IntoIterator<Item = &'a SnapshotRef>) -> Option<&'a SnapshotRef> {
    snapshots
        .into_iter()
        .filter(|snapshot| is_shift_commit(snapshot))
        .max_by_key(|snapshot| snapshot.sequence_number())
}

/// One shift commit the table's metadata still holds, with the run of WAL offsets it moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShiftCommit {
    /// The snapshot the commit created.
    pub snapshot_id: i64,
    /// The first offset of the run; `None` when the commit before it is no longer known, so
    /// where the run began cannot be established.
    pub first_offset: Option<u64>,
    /// The offset the commit recorded, the last of its run.
    pub last_offset: u64,
}

/// The shift commits of one table, oldest first, each with the run of offsets it moved.
///
/// A shift run resumes right after the offset the previous commit recorded and commits once,
/// recording the run's last offset, so consecutive commits bound each run exactly. A run's start
/// is therefore known only while the commit before it is known: for a later commit, the parent
/// chain must reach the previous shift commit through snapshots the metadata still holds; for
/// the first, the chain must reach the table's first snapshot. A run whose predecessor is not
/// known that way, or recorded an offset that does not parse, has an unknown start, and no
/// offset is attributed to it below its own.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShiftHistory {
    /// Ascending by sequence number, and so by recorded offset.
    commits: Vec<ShiftCommit>,
}

impl ShiftHistory {
    /// Read the shift commits `metadata` holds.
    #[must_use]
    pub fn from_metadata(metadata: &TableMetadata) -> Self {
        let mut snapshots: Vec<&SnapshotRef> =
            metadata.snapshots().filter(|snapshot| is_shift_commit(snapshot)).collect();
        snapshots.sort_by_key(|snapshot| snapshot.sequence_number());
        let mut commits = Vec::with_capacity(snapshots.len());
        // The shift commit before the one at hand, with the offset it recorded when that parses.
        let mut previous: Option<(&SnapshotRef, Option<u64>)> = None;
        for snapshot in snapshots {
            let recorded = snapshot
                .summary()
                .additional_properties
                .get(WAL_OFFSET_PROPERTY)
                .and_then(|offset| offset.parse::<u64>().ok());
            // `Some(previous)` is the last offset the commit before recorded, `Some(None)` that
            // there was none; `None` that it cannot be known.
            let previous_last_offset = match previous {
                None => is_history_from_first_snapshot(metadata, snapshot).then_some(None),
                Some((previous_snapshot, previous_recorded)) => previous_recorded
                    .filter(|_| is_descendant_of(metadata, snapshot, previous_snapshot))
                    .map(Some),
            };
            if let Some(last_offset) = recorded {
                commits.push(ShiftCommit {
                    snapshot_id: snapshot.snapshot_id(),
                    first_offset: previous_last_offset.map(next_offset_to_shift),
                    last_offset,
                });
            }
            previous = Some((snapshot, recorded));
        }
        Self { commits }
    }

    /// The commit that moved the segment at `offset`, when the table still holds it and its run
    /// is known to include `offset`.
    #[must_use]
    pub fn find_commit_of(&self, offset: u64) -> Option<&ShiftCommit> {
        // Recorded offsets ascend, so the first commit recording `offset` or later is the only
        // one whose run can hold it.
        let index = self.commits.partition_point(|commit| commit.last_offset < offset);
        self.commits
            .get(index)
            .filter(|commit| commit.first_offset.is_some_and(|first| first <= offset))
    }

    /// The commit that created snapshot `snapshot_id`, when it is a shift commit.
    #[must_use]
    pub fn find_commit(&self, snapshot_id: i64) -> Option<&ShiftCommit> {
        self.commits.iter().find(|commit| commit.snapshot_id == snapshot_id)
    }

    /// The oldest commit the table still holds that recorded `offset` as the last of its run,
    /// whether or not where that run began is known.
    #[must_use]
    pub fn find_commit_recording(&self, offset: u64) -> Option<&ShiftCommit> {
        // Recorded offsets ascend, so the first commit recording `offset` or later is the one.
        let index = self.commits.partition_point(|commit| commit.last_offset < offset);
        self.commits.get(index).filter(|commit| commit.last_offset == offset)
    }
}

/// The sequence number of a table's first snapshot from format version 2 on, which sequence
/// numbers were introduced in: the spec's initial `last-sequence-number` plus one.
const FIRST_SEQUENCE_NUMBER: i64 = 1;

/// Whether `ancestor` is on `snapshot`'s parent chain, reached through snapshots `metadata`
/// still holds.
fn is_descendant_of(metadata: &TableMetadata, snapshot: &SnapshotRef, ancestor: &SnapshotRef) -> bool {
    let mut parent = snapshot.parent_snapshot_id();
    while let Some(parent_id) = parent {
        if parent_id == ancestor.snapshot_id() {
            return true;
        }
        match metadata.snapshot_by_id(parent_id) {
            // From format version 2 on, sequence numbers fall along the chain, so below the
            // ancestor's there is nothing left to find; a v1 table numbers every snapshot alike,
            // and its chain is walked to the end.
            Some(next) if next.sequence_number() >= ancestor.sequence_number() => {
                parent = next.parent_snapshot_id();
            }
            _ => return false,
        }
    }
    false
}

/// Whether `snapshot`'s history runs whole back to the table's first snapshot: every ancestor
/// still in `metadata`, and the oldest of them the first the table committed.
///
/// A snapshot with no parent recorded is not proof of that alone: nothing in the metadata tells
/// a table's first snapshot from one whose parent reference was dropped. Only the sequence
/// number does, [`FIRST_SEQUENCE_NUMBER`] on the first snapshot alone, and only from format
/// version 2 on; a v1 table's first run has no known start.
fn is_history_from_first_snapshot(metadata: &TableMetadata, snapshot: &SnapshotRef) -> bool {
    let mut oldest = snapshot;
    while let Some(parent_id) = oldest.parent_snapshot_id() {
        match metadata.snapshot_by_id(parent_id) {
            Some(parent) => oldest = parent,
            None => return false,
        }
    }
    metadata.format_version() >= FormatVersion::V2 && oldest.sequence_number() == FIRST_SEQUENCE_NUMBER
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use iceberg::spec::{PartitionSpec, Schema, Snapshot, SortOrder, Summary, TableMetadataBuilder};

    use super::*;

    fn snapshot(sequence_number: i64, operation: Operation, properties: &[(&str, &str)]) -> SnapshotRef {
        Arc::new(
            Snapshot::builder()
                .with_snapshot_id(sequence_number * 100)
                .with_sequence_number(sequence_number)
                .with_timestamp_ms(0)
                .with_manifest_list(format!("s3://warehouse/snap-{sequence_number}.avro"))
                .with_summary(Summary {
                    operation,
                    additional_properties: properties
                        .iter()
                        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                        .collect::<HashMap<_, _>>(),
                })
                .build(),
        )
    }

    #[test]
    fn find_last_shift_commit_skips_look_alikes() {
        let snapshots = vec![
            snapshot(
                1,
                Operation::Append,
                &[(WAL_OFFSET_PROPERTY, "3"), ("added-data-files", "2")],
            ),
            snapshot(2, Operation::Replace, &[(WAL_OFFSET_PROPERTY, "3")]),
            snapshot(
                3,
                Operation::Append,
                &[(WAL_OFFSET_PROPERTY, "3"), ("icegate.added-columns", "x")],
            ),
            snapshot(4, Operation::Append, &[("added-data-files", "1")]),
        ];

        let found = find_last_shift_commit(&snapshots);

        assert_eq!(found.map(|snapshot| snapshot.sequence_number()), Some(1));
    }

    #[test]
    fn find_last_shift_commit_takes_the_newest() {
        let snapshots = vec![
            snapshot(
                9,
                Operation::Append,
                &[(WAL_OFFSET_PROPERTY, "8"), ("added-data-files", "1")],
            ),
            snapshot(
                5,
                Operation::Append,
                &[(WAL_OFFSET_PROPERTY, "4"), ("added-data-files", "3")],
            ),
        ];

        let found = find_last_shift_commit(&snapshots);

        assert_eq!(found.map(|snapshot| snapshot.sequence_number()), Some(9));
    }

    #[test]
    fn find_last_shift_commit_rejects_zero_and_unparsable_file_counts() {
        let snapshots = vec![
            snapshot(
                1,
                Operation::Append,
                &[(WAL_OFFSET_PROPERTY, "1"), ("added-data-files", "0")],
            ),
            snapshot(
                2,
                Operation::Append,
                &[(WAL_OFFSET_PROPERTY, "2"), ("added-data-files", "many")],
            ),
        ];

        assert!(find_last_shift_commit(&snapshots).is_none());
    }

    /// The snapshot with sequence number `sequence_number`: id `sequence_number * 100`, child of
    /// the snapshot `parent` names by sequence number, an `operation` recording `properties`.
    fn build_snapshot(
        sequence_number: i64,
        parent: Option<i64>,
        operation: Operation,
        properties: &[(&str, &str)],
    ) -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(sequence_number * 100)
            .with_parent_snapshot_id(parent.map(|parent| parent * 100))
            .with_sequence_number(sequence_number)
            .with_timestamp_ms(0)
            .with_manifest_list(format!("s3://warehouse/snap-{sequence_number}.avro"))
            .with_summary(Summary {
                operation,
                additional_properties: properties
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                    .collect::<HashMap<_, _>>(),
            })
            .build()
    }

    /// A shift commit recording `offset`, as [`build_snapshot`] numbers it.
    fn build_shift_commit(sequence_number: i64, parent: Option<i64>, offset: &str) -> Snapshot {
        build_snapshot(
            sequence_number,
            parent,
            Operation::Append,
            &[(WAL_OFFSET_PROPERTY, offset), (ADDED_DATA_FILES_PROPERTY, "1")],
        )
    }

    /// Metadata of a `format_version` table holding `snapshots`, the ones expiry left.
    fn build_metadata(format_version: FormatVersion, snapshots: Vec<Snapshot>) -> TableMetadata {
        snapshots
            .into_iter()
            .fold(
                TableMetadataBuilder::new(
                    Schema::builder().build().expect("schema"),
                    PartitionSpec::unpartition_spec(),
                    SortOrder::unsorted_order(),
                    "s3://warehouse/logs".to_string(),
                    format_version,
                    HashMap::new(),
                )
                .expect("builder"),
                |builder, snapshot| builder.add_snapshot(snapshot).expect("snapshot"),
            )
            .build()
            .expect("metadata")
            .metadata
    }

    /// The first offset of each commit's run, in history order, as `(snapshot id, first offset)`.
    fn list_run_starts(history: &ShiftHistory) -> Vec<(i64, Option<u64>)> {
        history
            .commits
            .iter()
            .map(|commit| (commit.snapshot_id, commit.first_offset))
            .collect()
    }

    #[test]
    fn complete_history_attributes_every_offset_to_its_run() {
        let metadata = build_metadata(
            FormatVersion::V2,
            vec![build_shift_commit(1, None, "4"), build_shift_commit(2, Some(1), "9")],
        );

        let history = ShiftHistory::from_metadata(&metadata);

        let attributed: Vec<_> = (0..=10)
            .map(|offset| history.find_commit_of(offset).map(|commit| commit.snapshot_id))
            .collect();
        let mut expected = vec![Some(100); 5];
        expected.extend([Some(200); 5]);
        expected.push(None);
        assert_eq!(attributed, expected);
        assert_eq!(
            history.find_commit(200),
            Some(&ShiftCommit {
                snapshot_id: 200,
                first_offset: Some(5),
                last_offset: 9,
            })
        );
    }

    #[test]
    fn run_after_a_gone_commit_has_no_known_start() {
        // The first retained commit's parent, sequence 2, is gone, and so is whatever it shifted.
        let metadata = build_metadata(
            FormatVersion::V2,
            vec![build_shift_commit(3, Some(2), "4"), build_shift_commit(4, Some(3), "9")],
        );

        let history = ShiftHistory::from_metadata(&metadata);

        assert_eq!(history.find_commit_of(3), None);
        assert_eq!(list_run_starts(&history), [(300, None), (400, Some(5))]);
        assert_eq!(history.find_commit_of(5).map(|commit| commit.snapshot_id), Some(400));
    }

    #[test]
    fn commit_recording_an_offset_is_found_without_its_run_start() {
        // The first retained commit's parent is gone, so its run start is unknown; the offset it
        // recorded still names it.
        let metadata = build_metadata(
            FormatVersion::V2,
            vec![build_shift_commit(3, Some(2), "4"), build_shift_commit(4, Some(3), "9")],
        );

        let history = ShiftHistory::from_metadata(&metadata);

        let found: Vec<_> = [3, 4, 5, 9, 10]
            .into_iter()
            .map(|offset| history.find_commit_recording(offset).map(|commit| commit.snapshot_id))
            .collect();
        assert_eq!(found, [None, Some(300), None, Some(400), None]);
    }

    #[test]
    fn unparsable_offset_hides_where_the_next_run_starts() {
        let metadata = build_metadata(
            FormatVersion::V2,
            vec![
                build_shift_commit(1, None, "4"),
                build_shift_commit(2, Some(1), "nine"),
                build_shift_commit(3, Some(2), "14"),
            ],
        );

        let history = ShiftHistory::from_metadata(&metadata);

        assert_eq!(history.find_commit(200), None);
        assert_eq!(history.find_commit_of(12), None);
        assert_eq!(history.find_commit_of(2).map(|commit| commit.snapshot_id), Some(100));
    }

    #[test]
    fn run_start_joins_the_previous_commit_only_through_retained_snapshots() {
        let first = || build_shift_commit(1, None, "4");
        let between = || build_shift_commit(2, Some(1), "9");
        let last = || build_shift_commit(3, Some(2), "14");
        // Expiry removed the commit between: the first commit is still held, but its offset is
        // not where the last run began.
        let expired = build_metadata(FormatVersion::V2, vec![first(), last()]);
        let retained = build_metadata(FormatVersion::V2, vec![first(), between(), last()]);

        let gap = ShiftHistory::from_metadata(&expired);
        let whole = ShiftHistory::from_metadata(&retained);

        assert_eq!(list_run_starts(&gap), [(100, Some(0)), (300, None)]);
        assert_eq!(gap.find_commit_of(7), None);
        assert_eq!(
            list_run_starts(&whole),
            [(100, Some(0)), (200, Some(5)), (300, Some(10))]
        );
    }

    #[test]
    fn run_start_joins_the_previous_commit_through_other_retained_snapshots() {
        // A compaction's `replace` between two shift commits is part of the chain, not a gap.
        let metadata = build_metadata(
            FormatVersion::V2,
            vec![
                build_shift_commit(1, None, "4"),
                build_snapshot(2, Some(1), Operation::Replace, &[(WAL_OFFSET_PROPERTY, "4")]),
                build_shift_commit(3, Some(2), "9"),
            ],
        );

        let history = ShiftHistory::from_metadata(&metadata);

        assert_eq!(list_run_starts(&history), [(100, Some(0)), (300, Some(5))]);
    }

    #[test]
    fn parentless_snapshot_starts_the_history_only_as_the_table_s_first() {
        // With no parent recorded, only a v2 table's first sequence number shows that nothing
        // came before the snapshot.
        let cases = [
            (FormatVersion::V2, 1, Some(0)),
            (FormatVersion::V2, 5, None),
            (FormatVersion::V1, 0, None),
        ];

        for (format_version, sequence_number, expected) in cases {
            let metadata = build_metadata(format_version, vec![build_shift_commit(sequence_number, None, "4")]);

            let history = ShiftHistory::from_metadata(&metadata);

            assert_eq!(
                list_run_starts(&history),
                [(sequence_number * 100, expected)],
                "{format_version} at sequence {sequence_number}"
            );
        }
    }

    #[test]
    fn find_last_shift_commit_returns_none_without_snapshots() {
        let snapshots: Vec<SnapshotRef> = Vec::new();

        assert!(find_last_shift_commit(&snapshots).is_none());
    }
}
