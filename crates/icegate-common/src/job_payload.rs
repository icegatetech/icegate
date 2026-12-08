//! Task payloads and task codes of the shift and compaction jobs.
//!
//! The services write these payloads into the job queue and the console decodes them back, so
//! one definition here keeps both sides on the same wire format.

use serde::{Deserialize, Serialize};

use crate::merge::sort_key::RowGroupBoundaryRange;

/// Task code for the shift plan task.
pub const SHIFT_PLAN_TASK_CODE: &str = "plan";
/// Task code for shifting segments into Iceberg.
pub const SHIFT_TASK_CODE: &str = "shift";
/// Task code for committing shifted data to Iceberg.
pub const SHIFT_COMMIT_TASK_CODE: &str = "commit";
/// Task code for the compaction plan task (enumerate and fan out rewrites).
pub const COMPACT_PLAN_TASK_CODE: &str = "compact_plan";
/// Task code for the compaction rewrite task (merge one group and atomically replace it).
pub const COMPACT_FILES_TASK_CODE: &str = "compact_files";
/// Task code for the manifest-compaction task (repack one manifest group).
pub const COMPACT_MANIFEST_TASK_CODE: &str = "compact_manifest";

/// Planned row group to read from WAL.
#[derive(Debug, Serialize, Deserialize)]
pub struct PlannedRowGroup {
    /// Row group index inside the WAL segment.
    pub row_group_idx: usize,
    /// Compressed row group size in bytes.
    pub row_group_bytes: u64,
    /// Inclusive merge-key boundary range for this row group.
    pub boundary_range: RowGroupBoundaryRange,
}

/// Segment metadata used for shift input. Segments are WAL files.
#[derive(Debug, Serialize, Deserialize)]
pub struct SegmentToRead {
    /// segment offset.
    pub segment_offset: u64,
    /// Planned row groups inside the segment.
    pub row_groups: Vec<PlannedRowGroup>,
}

/// Input for the shift task.
///
/// A payload queued with the `trace_context` key an earlier plan task wrote still decodes: the key
/// is ignored.
#[derive(Debug, Serialize, Deserialize)]
pub struct ShiftInput {
    /// segments to read and shift.
    pub segments: Vec<SegmentToRead>,
}

/// Output of the shift task.
#[derive(Debug, Serialize, Deserialize)]
pub struct ShiftOutput {
    /// Parquet files produced by the shift task.
    pub parquet_files: Vec<String>,
    /// W3C trace context from shift span
    #[serde(default)]
    pub trace_context: Option<String>,
}

/// Input for the commit task.
#[derive(Debug, Serialize, Deserialize)]
pub struct CommitInput {
    /// Highest segments offset to commit in snapshot summary.
    pub last_offset: u64,
    /// W3C trace context from parent plan span
    #[serde(default)]
    pub trace_context: Option<String>,
}

/// A serialized plan to rewrite message: one rewrite group to execute.
///
/// Produced by the planner for one partition and persisted in the job queue, so it must
/// round-trip through serde. The [`input_file_paths`](Self::input_file_paths) are listed in
/// sorted order (position = index), matching the order the rewrite executor assigns to the
/// merger.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RewriteInput {
    /// Table name within the `icegate` namespace (e.g. `logs`, `spans`).
    pub table: String,
    /// Stable `(tenant_id, day)` partition key the rewrite group belongs to.
    pub partition_key: String,
    /// Input data-file paths, in sorted order (position = index).
    pub input_file_paths: Vec<String>,
    /// W3C traceparent of the PLAN span that fanned this rewrite out; the REWRITE
    /// task links its span back to it. `None` when the planner ran with no active
    /// trace context (tracing disabled) or the payload predates the field.
    #[serde(default)]
    pub trace_context: Option<String>,
}

/// Serialized message for one `compact_manifest` task.
///
/// Deliberately minimal: the executor re-derives the repack group from the
/// table's live manifest list at run time, so the payload carries only the
/// table name and never a stale manifest selection.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ManifestCompactInput {
    /// Table name within the `icegate` namespace (e.g. `logs`, `spans`).
    pub table: String,
    /// W3C traceparent of the PLAN span that scheduled this repack; the MANIFEST
    /// task links its span back to it. `None` when the planner ran with no active
    /// trace context (tracing disabled) or the payload predates the field.
    #[serde(default)]
    pub trace_context: Option<String>,
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use serde::Serialize;

    use super::*;
    use crate::WAL_SIGNALS;
    use crate::merge::sort_key::{RowGroupBoundaryComponent, RowGroupBoundaryKey, RowGroupBoundaryValue};

    fn keys_of<T: Serialize>(value: &T) -> Vec<String> {
        let json = serde_json::to_value(value).expect("payload serializes");
        let keys: BTreeSet<String> = json.as_object().expect("payload is an object").keys().cloned().collect();
        keys.into_iter().collect()
    }

    fn boundary_range() -> RowGroupBoundaryRange {
        let key = RowGroupBoundaryKey::new(vec![RowGroupBoundaryComponent {
            value: Some(RowGroupBoundaryValue::String("t".to_string())),
            descending: false,
            nulls_first: false,
        }]);
        RowGroupBoundaryRange {
            names: Arc::from(vec!["tenant_id".to_string()]),
            min_key: key.clone(),
            max_key: key,
        }
    }

    /// The payloads are stored in the job queue, so a renamed or added key breaks every task
    /// already queued.
    #[test]
    fn payload_field_names_are_unchanged() {
        let row_group = PlannedRowGroup {
            row_group_idx: 0,
            row_group_bytes: 1,
            boundary_range: boundary_range(),
        };
        assert_eq!(
            keys_of(&row_group),
            ["boundary_range", "row_group_bytes", "row_group_idx"]
        );

        let segment = SegmentToRead {
            segment_offset: 1,
            row_groups: vec![],
        };
        assert_eq!(keys_of(&segment), ["row_groups", "segment_offset"]);

        let shift_input = ShiftInput { segments: vec![] };
        assert_eq!(keys_of(&shift_input), ["segments"]);

        let shift_output = ShiftOutput {
            parquet_files: vec![],
            trace_context: None,
        };
        assert_eq!(keys_of(&shift_output), ["parquet_files", "trace_context"]);

        let commit_input = CommitInput {
            last_offset: 1,
            trace_context: None,
        };
        assert_eq!(keys_of(&commit_input), ["last_offset", "trace_context"]);

        let rewrite_input = RewriteInput {
            table: "logs".to_string(),
            partition_key: "p".to_string(),
            input_file_paths: vec![],
            trace_context: None,
        };
        assert_eq!(
            keys_of(&rewrite_input),
            ["input_file_paths", "partition_key", "table", "trace_context"]
        );

        let manifest_input = ManifestCompactInput {
            table: "logs".to_string(),
            trace_context: None,
        };
        assert_eq!(keys_of(&manifest_input), ["table", "trace_context"]);
    }

    /// A shift input queued while the plan still wrote a `trace_context` must still decode, and a
    /// new one carries no such key.
    #[test]
    fn shift_input_without_trace_context_keeps_its_fields() {
        let queued: ShiftInput = serde_json::from_str(
            r#"{"segments":[],"trace_context":"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}"#,
        )
        .expect("a shift input queued with a trace context");

        assert!(queued.segments.is_empty());
        assert_eq!(keys_of(&ShiftInput { segments: vec![] }), ["segments"]);
    }

    /// A payload queued before `trace_context` existed must still decode.
    #[test]
    fn payloads_without_trace_context_decode() {
        let commit: CommitInput = serde_json::from_str(r#"{"last_offset":3}"#).expect("legacy commit input");
        assert_eq!(commit.trace_context, None);
    }

    #[test]
    fn shift_job_codes_follow_the_signals() {
        for signal in WAL_SIGNALS {
            assert_eq!(signal.shift_job, format!("shift_{}", signal.topic));
        }
    }
}
