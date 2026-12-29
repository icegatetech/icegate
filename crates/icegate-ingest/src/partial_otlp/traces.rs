//! Helpers for composing OTLP traces partial-success responses.
//!
//! Transform-time drops (invalid `trace_id` / `span_id`) make up
//! `rejected_spans`. The HTTP and gRPC handlers
//! share these so the two protocols stay in lockstep; the WAL-write
//! orchestration that consumes them lives in [`crate::wal`].

use crate::error::IngestError;
use crate::infra::metrics::OtlpRequestRecorder;

/// Message reported when spans are dropped at transform time because their
/// `trace_id` or `span_id` failed validation.
pub const INVALID_TRACE_MSG: &str = "invalid trace_id or span_id";

/// Noun used in traces partial-success error messages.
const COUNT_NOUN: &str = "spans";

/// Narrow a `usize` drop count to `i64` for OTLP partial-success reporting.
///
/// Returns `Ok(None)` when `drops == 0` so callers can skip emitting a
/// `partial_success` payload entirely. Returns `Err` only on the
/// mathematically-unreachable i64 overflow path (a 64-bit platform with
/// more than `i64::MAX` dropped spans), surfacing the cause to the caller.
pub fn rejected_spans_from_drops(drops: usize) -> Result<Option<i64>, IngestError> {
    super::rejected_from_drops(drops, COUNT_NOUN)
}

/// Finish request metrics with status "partial" when there are transform-time
/// drops, otherwise with status "ok".
///
/// Shared by the HTTP and gRPC trace handlers: both report partial success
/// on any drop count > 0 so Grafana panels for `status="partial"` reflect
/// every path where some spans failed validation.
pub fn finish_metrics_with_drops(request_metrics: &OtlpRequestRecorder, drops: usize) {
    super::finish_with_drops(request_metrics, drops);
}

/// Partial-success payload from transform-time drops alone: `Some((rejected,
/// message))` when `drops > 0`, otherwise `None`.
pub(crate) fn partial_from_drops(drops: usize) -> Result<Option<(i64, String)>, IngestError> {
    Ok(rejected_spans_from_drops(drops)?.map(|rejected| (rejected, INVALID_TRACE_MSG.to_string())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejected_spans_from_drops_zero_returns_none() {
        assert_eq!(rejected_spans_from_drops(0).expect("ok"), None);
    }

    #[test]
    fn rejected_spans_from_drops_small_value_passes_through() {
        assert_eq!(rejected_spans_from_drops(5).expect("ok"), Some(5));
    }
}
