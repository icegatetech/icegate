//! The trace each task execution of a pool runs in.
//!
//! A pool's start hook records the trace id the `tracing-opentelemetry` layer gave the
//! `execute_task` span; without that layer the span carries no trace context and the hook records
//! nothing. The exporter installed here collects those spans for
//! `icegate_common::testing::verify_task_execution_traces`.

use std::sync::OnceLock;

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use tracing_subscriber::layer::SubscriberExt as _;

/// The tracer behind the global layer, kept for the binary's whole life with its exporter.
struct ExecutionTracing {
    _tracer_provider: SdkTracerProvider,
    span_exporter: InMemorySpanExporter,
}

static EXECUTION_TRACING: OnceLock<ExecutionTracing> = OnceLock::new();

/// Installs, once for the whole test binary, a `tracing-opentelemetry` layer over an SDK tracer
/// with an in-memory exporter as the global subscriber, and answers that exporter.
///
/// Global rather than the test thread's default: a pool runs its executions on the runtime's
/// worker threads, which a thread default does not reach. Every case of the binary then runs with
/// the layer, which only records spans.
pub fn install_execution_tracing() -> &'static InMemorySpanExporter {
    let tracing = EXECUTION_TRACING.get_or_init(|| {
        let span_exporter = InMemorySpanExporter::default();
        let tracer_provider = SdkTracerProvider::builder().with_simple_exporter(span_exporter.clone()).build();
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry()
                .with(tracing_opentelemetry::layer().with_tracer(tracer_provider.tracer("icegate_maintain_test"))),
        )
        .expect("no other case sets a global subscriber");
        ExecutionTracing {
            _tracer_provider: tracer_provider,
            span_exporter,
        }
    });
    &tracing.span_exporter
}
