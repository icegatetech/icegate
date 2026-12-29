//! Signal-agnostic helpers for composing OTLP partial-success responses.
//!
//! Transform-time drops (strict-conformance rejections) are the only source of
//! the per-signal `rejected_*` count: a failed WAL write is a retryable error,
//! never a partial success, which the OTLP protocol forbids a client to retry. The per-signal
//! submodules ([`metrics`], [`traces`]) wrap these primitives with their own
//! message constants and nouns so the HTTP and gRPC handlers stay in lockstep
//! across signals. The WAL-write orchestration that consumes these helpers lives
//! in [`crate::wal`].

pub(crate) mod metrics;
pub(crate) mod traces;

use crate::error::IngestError;
use crate::infra::metrics::OtlpRequestRecorder;

/// Narrow a `usize` drop count to `i64` for OTLP partial-success reporting.
///
/// Returns `Ok(None)` when `drops == 0` so callers can skip emitting a
/// `partial_success` payload entirely. Returns `Err` only on the
/// mathematically-unreachable i64 overflow path; `count_noun` names the
/// rejected unit (e.g. `"spans"`, `"data points"`) in that error message.
pub fn rejected_from_drops(drops: usize, count_noun: &str) -> Result<Option<i64>, IngestError> {
    if drops == 0 {
        return Ok(None);
    }
    i64::try_from(drops)
        .map(Some)
        .map_err(|_| IngestError::Validation(format!("Rejected {count_noun} count exceeds i64")))
}

/// Finish request metrics with status "partial" when there are transform-time
/// drops, otherwise with status "ok".
pub fn finish_with_drops(request_metrics: &OtlpRequestRecorder, drops: usize) {
    if drops > 0 {
        request_metrics.finish_partial();
    } else {
        request_metrics.finish_ok();
    }
}
