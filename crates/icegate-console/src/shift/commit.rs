//! The snapshots a shift committed: the last one, and which run of WAL offsets each one moved.

use iceberg::spec::{Operation, SnapshotRef, TableMetadata};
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
/// is therefore known only while the commit before it is: a commit whose predecessor the table
/// no longer holds, or recorded an offset that does not parse, has an unknown start, and no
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
        let mut commits: Vec<&SnapshotRef> =
            metadata.snapshots().filter(|snapshot| is_shift_commit(snapshot)).collect();
        commits.sort_by_key(|snapshot| snapshot.sequence_number());
        let is_first_run_complete = commits.first().is_some_and(|first| is_lineage_complete(metadata, first));
        Self::from_commits(&commits, is_first_run_complete)
    }

    /// Bound each run of `commits`, given oldest first. `is_first_run_complete` says no snapshot
    /// before the first commit is gone, so no earlier shift commit can have been: its run then
    /// began at the WAL's first offset.
    fn from_commits(commits: &[&SnapshotRef], is_first_run_complete: bool) -> Self {
        // `Some(previous)` is the last offset the commit before recorded, `Some(None)` that there
        // was none; `None` that it cannot be known.
        let mut previous_last_offset: Option<Option<u64>> = is_first_run_complete.then_some(None);
        let commits = commits
            .iter()
            .filter_map(|snapshot| {
                let recorded = snapshot
                    .summary()
                    .additional_properties
                    .get(WAL_OFFSET_PROPERTY)
                    .and_then(|offset| offset.parse::<u64>().ok());
                let first_offset = previous_last_offset.map(next_offset_to_shift);
                previous_last_offset = recorded.map(Some);
                recorded.map(|last_offset| ShiftCommit {
                    snapshot_id: snapshot.snapshot_id(),
                    first_offset,
                    last_offset,
                })
            })
            .collect();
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
}

/// Whether every ancestor of `snapshot` is still in `metadata`, back to the table's first
/// snapshot.
fn is_lineage_complete(metadata: &TableMetadata, snapshot: &SnapshotRef) -> bool {
    let mut parent = snapshot.parent_snapshot_id();
    while let Some(parent_id) = parent {
        match metadata.snapshot_by_id(parent_id) {
            Some(ancestor) => parent = ancestor.parent_snapshot_id(),
            None => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use iceberg::spec::{Snapshot, Summary};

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

    fn shift_commit(sequence_number: i64, offset: &str) -> SnapshotRef {
        snapshot(
            sequence_number,
            Operation::Append,
            &[(WAL_OFFSET_PROPERTY, offset), (ADDED_DATA_FILES_PROPERTY, "1")],
        )
    }

    #[test]
    fn complete_history_attributes_every_offset_to_its_run() {
        let (first, second) = (shift_commit(1, "4"), shift_commit(2, "9"));

        let history = ShiftHistory::from_commits(&[&first, &second], true);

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
        let (first, second) = (shift_commit(1, "4"), shift_commit(2, "9"));

        let history = ShiftHistory::from_commits(&[&first, &second], false);

        assert_eq!(history.find_commit_of(3), None);
        assert_eq!(history.find_commit(100).and_then(|commit| commit.first_offset), None);
        assert_eq!(history.find_commit_of(5).map(|commit| commit.snapshot_id), Some(200));
    }

    #[test]
    fn unparsable_offset_hides_where_the_next_run_starts() {
        let (first, broken, third) = (shift_commit(1, "4"), shift_commit(2, "nine"), shift_commit(3, "14"));

        let history = ShiftHistory::from_commits(&[&first, &broken, &third], true);

        assert_eq!(history.find_commit(200), None);
        assert_eq!(history.find_commit_of(12), None);
        assert_eq!(history.find_commit_of(2).map(|commit| commit.snapshot_id), Some(100));
    }

    #[test]
    fn find_last_shift_commit_returns_none_without_snapshots() {
        let snapshots: Vec<SnapshotRef> = Vec::new();

        assert!(find_last_shift_commit(&snapshots).is_none());
    }
}
