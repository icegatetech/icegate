//! Shift state of one topic: how far the table has caught up with the WAL.

use chrono::{DateTime, Utc};
use icegate_common::next_offset_to_shift;
use icegate_queue::{ListedSegment, QueueError};

/// A contiguous run of WAL segments the shift has not committed yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingRun {
    /// Lowest segment offset in the run.
    pub first_offset: u64,
    /// Highest segment offset in the run.
    pub last_offset: u64,
    /// Number of segments in the run; never zero.
    pub segment_count: usize,
    /// Sum of the segment sizes, saturating at `u64::MAX`.
    pub total_bytes: u64,
    /// Earliest `last_modified` over the run: how long the oldest pending data has waited.
    pub oldest_written_at: DateTime<Utc>,
}

impl PendingRun {
    /// Summarize a run, or `None` when it holds no segments.
    fn from_segments(segments: &[ListedSegment]) -> Option<Self> {
        // Seeded from the first segment so no placeholder timestamp is needed.
        let (first, rest) = segments.split_first()?;
        let seed = Self {
            first_offset: first.id.offset,
            last_offset: first.id.offset,
            segment_count: 1,
            total_bytes: first.size,
            oldest_written_at: first.last_modified,
        };
        Some(rest.iter().fold(seed, |run, segment| Self {
            first_offset: run.first_offset.min(segment.id.offset),
            last_offset: run.last_offset.max(segment.id.offset),
            segment_count: run.segment_count.saturating_add(1),
            total_bytes: run.total_bytes.saturating_add(segment.size),
            oldest_written_at: run.oldest_written_at.min(segment.last_modified),
        }))
    }
}

/// Why the WAL cannot serve the offset the shift needs next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GapKind {
    /// The WAL no longer holds the requested offset; it starts at `lowest_offset`.
    Gone {
        /// Lowest offset the topic still holds.
        lowest_offset: u64,
    },
    /// The WAL lost a segment inside the listed range.
    Missing {
        /// Lowest offset absent from the range.
        missing_offset: u64,
    },
}

/// Where a topic's shift stands relative to its WAL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShiftState {
    /// Nothing was ever shifted and the WAL holds nothing.
    Empty,
    /// Nothing was ever shifted, and the WAL holds segments waiting for the first shift.
    NotStarted {
        /// Segments waiting for the first shift.
        pending: PendingRun,
    },
    /// The table holds everything the WAL has.
    CaughtUp {
        /// Offset of the newest segment the table holds.
        committed_offset: u64,
    },
    /// The WAL holds segments the table does not.
    Behind {
        /// Offset of the newest segment the table holds.
        committed_offset: u64,
        /// Segments waiting to be shifted.
        pending: PendingRun,
    },
    /// The shift cannot proceed because the WAL lost the segment it needs.
    Gap {
        /// Offset the table records as committed; `None` when nothing was shifted.
        committed_offset: Option<u64>,
        /// Offset the shift needs next, derived from `committed_offset`.
        expected_offset: u64,
        /// What the WAL reported instead.
        kind: GapKind,
    },
    /// The WAL listing failed for a reason unrelated to missing segments.
    Error {
        /// Rendered cause, for the page.
        reason: String,
    },
}

impl ShiftState {
    /// Whether the state needs an operator's attention: a `Gap` or an `Error`.
    #[must_use]
    pub const fn is_fault(&self) -> bool {
        matches!(self, Self::Gap { .. } | Self::Error { .. })
    }

    /// The segments waiting to be shifted, present for `NotStarted` and `Behind` only.
    ///
    /// A `Gap` or `Error` carries none: its listing did not succeed, so a run would be a guess.
    #[must_use]
    pub const fn pending_run(&self) -> Option<&PendingRun> {
        match self {
            Self::NotStarted { pending } | Self::Behind { pending, .. } => Some(pending),
            Self::Empty | Self::CaughtUp { .. } | Self::Gap { .. } | Self::Error { .. } => None,
        }
    }
}

/// Derive the shift state of one topic.
///
/// `pending` is the result of listing the WAL run that starts at the offset
/// [`next_offset_to_shift`] gives for `committed_offset`. The listing already verifies the run is
/// continuous, so this does not re-check it.
#[must_use]
pub fn derive_shift_state(
    committed_offset: Option<u64>,
    pending: &Result<Vec<ListedSegment>, QueueError>,
) -> ShiftState {
    let segments = match pending {
        Ok(segments) => segments,
        Err(QueueError::SegmentsGone { lowest_offset, .. }) => {
            return ShiftState::Gap {
                committed_offset,
                expected_offset: next_offset_to_shift(committed_offset),
                kind: GapKind::Gone {
                    lowest_offset: *lowest_offset,
                },
            };
        }
        Err(QueueError::SegmentMissing { missing_offset, .. }) => {
            return ShiftState::Gap {
                committed_offset,
                expected_offset: next_offset_to_shift(committed_offset),
                kind: GapKind::Missing {
                    missing_offset: *missing_offset,
                },
            };
        }
        // Every other failure is shown as-is; the console cannot tell what it means for the shift.
        Err(other) => {
            return ShiftState::Error {
                reason: other.to_string(),
            };
        }
    };
    match (committed_offset, PendingRun::from_segments(segments)) {
        (None, None) => ShiftState::Empty,
        (None, Some(pending)) => ShiftState::NotStarted { pending },
        (Some(committed_offset), None) => ShiftState::CaughtUp { committed_offset },
        (Some(committed_offset), Some(pending)) => ShiftState::Behind {
            committed_offset,
            pending,
        },
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use icegate_queue::SegmentId;

    use super::*;

    fn at(seconds: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(seconds, 0).single().expect("valid timestamp")
    }

    fn segment(offset: u64, size: u64, seconds: i64) -> ListedSegment {
        ListedSegment {
            id: SegmentId {
                topic: "logs".into(),
                offset,
            },
            size,
            last_modified: at(seconds),
        }
    }

    fn run(first_offset: u64, last_offset: u64, segment_count: usize, total_bytes: u64, seconds: i64) -> PendingRun {
        PendingRun {
            first_offset,
            last_offset,
            segment_count,
            total_bytes,
            oldest_written_at: at(seconds),
        }
    }

    #[test]
    fn derive_shift_state_covers_every_state() {
        let cases: Vec<(&str, Option<u64>, Result<Vec<ListedSegment>, QueueError>, ShiftState)> = vec![
            ("never shifted, empty WAL", None, Ok(vec![]), ShiftState::Empty),
            (
                "never shifted, two segments",
                None,
                Ok(vec![segment(0, 10, 200), segment(1, 20, 100)]),
                ShiftState::NotStarted {
                    pending: run(0, 1, 2, 30, 100),
                },
            ),
            (
                "never shifted, WAL starts later",
                None,
                Err(QueueError::SegmentsGone {
                    topic: "logs".into(),
                    requested_offset: 0,
                    lowest_offset: 4,
                }),
                ShiftState::Gap {
                    committed_offset: None,
                    expected_offset: 0,
                    kind: GapKind::Gone { lowest_offset: 4 },
                },
            ),
            (
                "committed, nothing pending",
                Some(7),
                Ok(vec![]),
                ShiftState::CaughtUp { committed_offset: 7 },
            ),
            (
                "committed, one pending",
                Some(7),
                Ok(vec![segment(8, 42, 500)]),
                ShiftState::Behind {
                    committed_offset: 7,
                    pending: run(8, 8, 1, 42, 500),
                },
            ),
            (
                "committed, three pending",
                Some(7),
                Ok(vec![segment(8, 5, 300), segment(9, 6, 100), segment(10, 7, 200)]),
                ShiftState::Behind {
                    committed_offset: 7,
                    pending: run(8, 10, 3, 18, 100),
                },
            ),
            (
                "committed, segment lost in range",
                Some(7),
                Err(QueueError::SegmentMissing {
                    topic: "logs".into(),
                    requested_offset: 8,
                    missing_offset: 9,
                }),
                ShiftState::Gap {
                    committed_offset: Some(7),
                    expected_offset: 8,
                    kind: GapKind::Missing { missing_offset: 9 },
                },
            ),
            (
                "committed, WAL starts later",
                Some(7),
                Err(QueueError::SegmentsGone {
                    topic: "logs".into(),
                    requested_offset: 8,
                    lowest_offset: 12,
                }),
                ShiftState::Gap {
                    committed_offset: Some(7),
                    expected_offset: 8,
                    kind: GapKind::Gone { lowest_offset: 12 },
                },
            ),
            (
                "committed, unrelated listing failure",
                Some(7),
                Err(QueueError::ChannelClosed),
                ShiftState::Error {
                    reason: QueueError::ChannelClosed.to_string(),
                },
            ),
        ];

        for (name, committed_offset, pending, expected) in cases {
            assert_eq!(derive_shift_state(committed_offset, &pending), expected, "{name}");
        }
    }

    #[test]
    fn is_fault_is_true_only_for_gap_and_error() {
        let pending = run(0, 0, 1, 1, 0);
        let gap = ShiftState::Gap {
            committed_offset: None,
            expected_offset: 0,
            kind: GapKind::Gone { lowest_offset: 1 },
        };
        let error = ShiftState::Error { reason: "x".into() };

        assert!(gap.is_fault());
        assert!(error.is_fault());
        assert!(!ShiftState::Empty.is_fault());
        assert!(
            !ShiftState::NotStarted {
                pending: pending.clone()
            }
            .is_fault()
        );
        assert!(!ShiftState::CaughtUp { committed_offset: 1 }.is_fault());
        assert!(
            !ShiftState::Behind {
                committed_offset: 1,
                pending
            }
            .is_fault()
        );
    }
}
