//! What a task worked on, decoded from its stored payloads, and the link to its trace.
//!
//! Both functions take plain values and return plain values: no I/O and no markup, so the pages
//! decide how the result is shown.

use icegate_common::job_payload::{
    COMPACT_FILES_TASK_CODE, COMPACT_MANIFEST_TASK_CODE, CommitInput, ManifestCompactInput, RewriteInput,
    SHIFT_COMMIT_TASK_CODE, SHIFT_TASK_CODE, ShiftInput, ShiftOutput,
};
use jobmanager::TaskCode;

/// Length of a W3C trace id in lowercase hex characters.
const TRACE_ID_HEX_LEN: usize = 32;
/// The placeholder in a trace link template that stands for the trace id.
const TRACE_ID_PLACEHOLDER: &str = "{trace_id}";

/// What one task worked on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskWork {
    /// A shift task: the WAL segments it read and the parquet files it wrote.
    ShiftSegments {
        /// Offsets of the input segments, ascending, each once.
        offsets: Vec<u64>,
        /// Parquet files of the output; empty until the task has produced an output.
        files: Vec<String>,
    },
    /// A commit task.
    Commit {
        /// Highest segment offset the commit records in the snapshot summary.
        last_offset: u64,
    },
    /// A compaction rewrite task.
    CompactFiles {
        /// Table the group belongs to.
        table: String,
        /// `(tenant_id, day)` partition the group belongs to.
        partition_key: String,
        /// Data files the task merges, in payload order.
        files: Vec<String>,
    },
    /// A manifest repack task.
    CompactManifest {
        /// Table whose manifests are repacked.
        table: String,
    },
    /// Nothing to show: the task stored no input and no output, as a plan task does, or its code
    /// is one [`describe_task_work`] does not know and it stored no input, whatever its output.
    Nothing,
    /// A payload that did not decode, shown as text and marked `raw` by the page.
    Raw(String),
}

/// Describes what a task worked on from its stored input and output.
///
/// Never fails: bytes that are not the payload the task's code promises become
/// [`TaskWork::Raw`] as lossy UTF-8 text. A non-empty payload is not always shown: `Raw` holds
/// one payload and leaves the other out, and of the decoded results only a shift task's reads the
/// output.
///
/// - An empty input and an empty output give [`TaskWork::Nothing`] for every code.
/// - For a known code, an empty input with a non-empty output shows the output as `Raw`, and an
///   input that does not decode shows the input as `Raw`; the output beside it is not shown.
/// - A shift task whose input decoded shows its segments, with the files of its output; a
///   non-empty output that does not decode is shown as `Raw` instead, and the segments are not.
/// - A commit or compaction task whose input decoded shows what the input names; the output is
///   not looked at.
/// - For a code this function does not know, a non-empty input is shown as `Raw` and an empty one
///   gives `Nothing`; the output is not looked at.
#[must_use]
pub fn describe_task_work(code: &TaskCode, input: &[u8], output: &[u8]) -> TaskWork {
    if input.is_empty() && output.is_empty() {
        return TaskWork::Nothing;
    }
    match code.as_str() {
        SHIFT_TASK_CODE => describe_shift_work(input, output),
        SHIFT_COMMIT_TASK_CODE => decode_or_raw(input, output, |payload: CommitInput| TaskWork::Commit {
            last_offset: payload.last_offset,
        }),
        COMPACT_FILES_TASK_CODE => decode_or_raw(input, output, |payload: RewriteInput| TaskWork::CompactFiles {
            table: payload.table,
            partition_key: payload.partition_key,
            files: payload.input_file_paths,
        }),
        COMPACT_MANIFEST_TASK_CODE => decode_or_raw(input, output, |payload: ManifestCompactInput| {
            TaskWork::CompactManifest { table: payload.table }
        }),
        _ => describe_unknown_work(input),
    }
}

/// Shift work needs both payloads: the segments come from the input, the files from the output.
fn describe_shift_work(input: &[u8], output: &[u8]) -> TaskWork {
    if input.is_empty() {
        return TaskWork::Raw(to_text(output));
    }
    let Ok(shift_input) = serde_json::from_slice::<ShiftInput>(input) else {
        return TaskWork::Raw(to_text(input));
    };
    let files = if output.is_empty() {
        Vec::new()
    } else {
        match serde_json::from_slice::<ShiftOutput>(output) {
            Ok(shift_output) => shift_output.parquet_files,
            Err(_) => return TaskWork::Raw(to_text(output)),
        }
    };
    let mut offsets: Vec<u64> = shift_input.segments.iter().map(|segment| segment.segment_offset).collect();
    // A plan names its segments in the order it gathered them; ascending, a page reads them as
    // runs of consecutive offsets.
    offsets.sort_unstable();
    offsets.dedup();
    TaskWork::ShiftSegments { offsets, files }
}

/// A code the console has no decoder for: its input is all there is to show.
fn describe_unknown_work(input: &[u8]) -> TaskWork {
    if input.is_empty() {
        TaskWork::Nothing
    } else {
        TaskWork::Raw(to_text(input))
    }
}

/// Decodes `input` as `P` and maps it, or shows the input as [`TaskWork::Raw`]; an empty input
/// shows the output instead, which the caller has checked is not empty.
fn decode_or_raw<P: serde::de::DeserializeOwned>(
    input: &[u8],
    output: &[u8],
    describe: impl FnOnce(P) -> TaskWork,
) -> TaskWork {
    if input.is_empty() {
        return TaskWork::Raw(to_text(output));
    }
    serde_json::from_slice::<P>(input).map_or_else(|_| TaskWork::Raw(to_text(input)), describe)
}

/// Lossy UTF-8 so any bytes render.
fn to_text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// Builds the link to a task's trace by filling every `{trace_id}` of `template`.
///
/// Returns `None` unless `trace_id` is a valid W3C trace id: 32 lowercase hex characters, not
/// all zeros. A malformed id is not put into a URL. Pass only the task's own execution trace id,
/// never the `trace_context` of its payload.
#[must_use]
pub fn build_trace_link(template: &str, trace_id: &str) -> Option<String> {
    let is_valid = trace_id.len() == TRACE_ID_HEX_LEN
        && trace_id.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        && trace_id.bytes().any(|byte| byte != b'0');
    is_valid.then(|| template.replace(TRACE_ID_PLACEHOLDER, trace_id))
}

#[cfg(test)]
// The `{trace_id}` placeholder in a template is literal data, not a format argument.
#[allow(clippy::literal_string_with_formatting_args)]
mod tests {
    use super::*;

    const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

    fn describe(code: &str, input: &[u8], output: &[u8]) -> TaskWork {
        describe_task_work(&TaskCode::new(code), input, output)
    }

    #[test]
    fn shift_task_lists_its_offsets_and_files() {
        let input = br#"{"segments":[{"segment_offset":7,"row_groups":[]},{"segment_offset":9,"row_groups":[]}]}"#;
        let output = br#"{"parquet_files":["a.parquet","b.parquet"]}"#;
        assert_eq!(
            describe("shift", input, output),
            TaskWork::ShiftSegments {
                offsets: vec![7, 9],
                files: vec!["a.parquet".to_string(), "b.parquet".to_string()],
            }
        );
        // A task that has not produced its output yet still shows its segments.
        assert_eq!(
            describe("shift", input, b""),
            TaskWork::ShiftSegments {
                offsets: vec![7, 9],
                files: vec![],
            }
        );
    }

    #[test]
    fn shift_task_lists_each_offset_once_ascending() {
        // A plan names segments in whatever order it gathered them; the page reads them as runs.
        let input = br#"{"segments":[{"segment_offset":9,"row_groups":[]},{"segment_offset":7,"row_groups":[]},{"segment_offset":8,"row_groups":[]},{"segment_offset":7,"row_groups":[]}]}"#;

        assert_eq!(
            describe("shift", input, b""),
            TaskWork::ShiftSegments {
                offsets: vec![7, 8, 9],
                files: vec![],
            }
        );
    }

    #[test]
    fn commit_task_names_its_last_offset() {
        assert_eq!(
            describe("commit", br#"{"last_offset":42}"#, b""),
            TaskWork::Commit { last_offset: 42 }
        );
    }

    #[test]
    fn compact_files_task_lists_its_inputs() {
        let input = br#"{"table":"logs","partition_key":"t|2026-01-01","input_file_paths":["x","y"]}"#;
        assert_eq!(
            describe("compact_files", input, b""),
            TaskWork::CompactFiles {
                table: "logs".to_string(),
                partition_key: "t|2026-01-01".to_string(),
                files: vec!["x".to_string(), "y".to_string()],
            }
        );
        assert_eq!(
            describe("compact_manifest", br#"{"table":"spans"}"#, b""),
            TaskWork::CompactManifest {
                table: "spans".to_string()
            }
        );
    }

    #[test]
    fn undecodable_payload_is_shown_raw() {
        assert_eq!(
            describe("shift", b"\xff\x00", b""),
            TaskWork::Raw("\u{fffd}\0".to_string())
        );
        assert_eq!(
            describe("shift", br#"{"x":1}"#, b""),
            TaskWork::Raw(r#"{"x":1}"#.to_string())
        );
        assert_eq!(
            describe("commit", b"not json", b""),
            TaskWork::Raw("not json".to_string())
        );
        // The input decoded, so the output is what is shown when it does not.
        let input = br#"{"segments":[]}"#;
        assert_eq!(
            describe("shift", input, br#"{"y":2}"#),
            TaskWork::Raw(r#"{"y":2}"#.to_string())
        );
        // A non-empty output is never hidden by an empty input of a known code.
        assert_eq!(describe("commit", b"", b"x"), TaskWork::Raw("x".to_string()));
        assert_eq!(describe("shift", b"", b"{}"), TaskWork::Raw("{}".to_string()));
        // A code the console does not know shows its input as it is.
        assert_eq!(describe("other", b"abc", b""), TaskWork::Raw("abc".to_string()));
    }

    #[test]
    fn plan_task_worked_on_nothing() {
        assert_eq!(describe("plan", b"", b""), TaskWork::Nothing);
        assert_eq!(describe("compact_plan", b"", b""), TaskWork::Nothing);
        assert_eq!(describe("shift", b"", b""), TaskWork::Nothing);
        assert_eq!(describe("other", b"", b""), TaskWork::Nothing);
    }

    #[test]
    fn trace_link_fills_the_template() {
        assert_eq!(
            build_trace_link("https://g/explore?t={trace_id}", TRACE_ID),
            Some(format!("https://g/explore?t={TRACE_ID}"))
        );
        assert_eq!(
            build_trace_link("https://g/{trace_id}/x?t={trace_id}", TRACE_ID),
            Some(format!("https://g/{TRACE_ID}/x?t={TRACE_ID}"))
        );
    }

    #[test]
    fn malformed_trace_id_gets_no_link() {
        for trace_id in [
            "xyz",
            "",
            &TRACE_ID[..31],
            &format!("{TRACE_ID}0"),
            &TRACE_ID.to_uppercase(),
            "00000000000000000000000000000000",
            "4bf92f3577b34da6a3ce929d0e0e473g",
        ] {
            assert_eq!(
                build_trace_link("https://g/explore?t={trace_id}", trace_id),
                None,
                "{trace_id:?}"
            );
        }
    }
}
