//! The check that each task of a pool recorded the trace of its execution.
//!
//! The recorded id is checked against the spans the tracer exported rather than against the start
//! hook's own code, so the exporter is the independent oracle.

use std::collections::{HashMap, HashSet};

use jobmanager::TaskRun;
use opentelemetry_sdk::{error::OTelSdkError, trace::InMemorySpanExporter};
use uuid::Uuid;

use crate::job_baggage::TRACE_ID_KEY;

/// Name of the span the jobmanager runs each task execution in; pinned by the callers of
/// [`verify_task_execution_traces`].
const EXECUTION_SPAN_NAME: &str = "execute_task";

/// Attribute of an execution span naming the id of the task it executed; pinned like
/// [`EXECUTION_SPAN_NAME`].
const TASK_ID_ATTRIBUTE: &str = "task_id";

/// The trace ids of the exported execution spans, by the id of the task each span executed: a
/// task executed more than once has a trace per execution.
type ExecutionTraces = HashMap<Uuid, HashSet<String>>;

/// Why a pool's tasks fail [`verify_task_execution_traces`].
#[derive(Debug, thiserror::Error)]
pub enum ExecutionTraceError {
    /// The exporter could not hand over the spans it collected.
    #[error("the exporter holds the closed spans: {0}")]
    SpansUnreadable(#[source] OTelSdkError),
    /// The task stores no trace id in its baggage.
    #[error("task {task_code} records no trace id")]
    TraceIdMissing {
        /// Code of the task.
        task_code: String,
    },
    /// The task stores a trace id that no exported execution span of that task carries, though
    /// one of another task may.
    #[error("task {task_code} records {trace_id}, which no execution span of it carries")]
    TraceIdNotExported {
        /// Code of the task.
        task_code: String,
        /// The trace id the task stores.
        trace_id: String,
    },
}

/// Checks that each of `tasks` records under [`TRACE_ID_KEY`] the trace id of an execution span
/// `span_exporter` exported for that same task, so a trace id recorded on the wrong task fails.
///
/// Read once the pool is shut down: a span is exported when it closes, which is when its
/// execution ends. That, the name of the span the jobmanager runs each task execution in, and the
/// attribute naming the task it executed are pinned by the callers:
/// `every_gc_task_records_its_execution_trace` (`icegate-maintain/tests/gc_sweep_it.rs`) fails
/// if any of them stops holding.
///
/// # Errors
///
/// Returns [`ExecutionTraceError`] naming the first task whose recorded trace id is missing
/// or carried by no exported execution span of that task.
pub fn verify_task_execution_traces<'run>(
    span_exporter: &InMemorySpanExporter,
    tasks: impl IntoIterator<Item = &'run TaskRun>,
) -> Result<(), ExecutionTraceError> {
    let execution_traces = collect_execution_traces(span_exporter)?;
    for task in tasks {
        let task_baggage = task.baggage();
        let trace_id = task_baggage
            .get(TRACE_ID_KEY)
            .ok_or_else(|| ExecutionTraceError::TraceIdMissing {
                task_code: task.code().as_str().to_owned(),
            })?;
        verify_task_trace(&execution_traces, task.id(), task.code().as_str(), trace_id)?;
    }
    Ok(())
}

/// The trace ids of the execution spans `span_exporter` exported, by task. A span naming no task,
/// or one that is not a task id, vouches for no task and is left out.
fn collect_execution_traces(span_exporter: &InMemorySpanExporter) -> Result<ExecutionTraces, ExecutionTraceError> {
    let mut execution_traces = ExecutionTraces::new();
    for span in span_exporter
        .get_finished_spans()
        .map_err(ExecutionTraceError::SpansUnreadable)?
        .iter()
        .filter(|span| span.name == EXECUTION_SPAN_NAME)
    {
        let Some(task_id) = span
            .attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == TASK_ID_ATTRIBUTE)
            .and_then(|attribute| Uuid::parse_str(&attribute.value.as_str()).ok())
        else {
            continue;
        };
        execution_traces
            .entry(task_id)
            .or_default()
            .insert(format!("{:032x}", span.span_context.trace_id()));
    }
    Ok(execution_traces)
}

/// Checks that `trace_id`, recorded by the task `task_code` with id `task_id`, is the trace of one
/// of that task's own executions in `execution_traces`.
///
/// # Errors
///
/// [`ExecutionTraceError::TraceIdNotExported`] when it is not, including when it is the trace of
/// another task's execution.
fn verify_task_trace(
    execution_traces: &ExecutionTraces,
    task_id: Uuid,
    task_code: &str,
    trace_id: &str,
) -> Result<(), ExecutionTraceError> {
    let is_own_trace = execution_traces
        .get(&task_id)
        .is_some_and(|trace_ids| trace_ids.contains(trace_id));
    if is_own_trace {
        return Ok(());
    }
    Err(ExecutionTraceError::TraceIdNotExported {
        task_code: task_code.to_owned(),
        trace_id: trace_id.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing_subscriber::layer::SubscriberExt as _;
    use uuid::Uuid;

    use super::{ExecutionTraceError, collect_execution_traces, verify_task_trace};

    #[test]
    fn task_passes_only_with_the_trace_of_its_own_execution() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder().with_simple_exporter(exporter.clone()).build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("execution_trace_test")));
        let first_task = Uuid::parse_str("0192f3a4-7b1c-7d2e-9a10-5c3b8e4f6a21").expect("a task id");
        let second_task = Uuid::parse_str("0192f3a4-7b1c-7d2e-9a10-5c3b8e4f6a22").expect("a task id");
        // Each span is a root of its own trace, named and attributed as the jobmanager names an
        // execution, and is exported as it closes.
        tracing::subscriber::with_default(subscriber, || {
            for task_id in [first_task, second_task] {
                drop(tracing::info_span!("execute_task", task_id = %task_id));
            }
        });
        let execution_traces = collect_execution_traces(&exporter).expect("the exporter holds the closed spans");
        let find_trace = |task_id: Uuid| {
            let trace_ids = &execution_traces[&task_id];
            assert_eq!(trace_ids.len(), 1, "one execution of {task_id}");
            trace_ids.iter().next().expect("one trace").clone()
        };
        let first_trace = find_trace(first_task);
        let second_trace = find_trace(second_task);

        let own = verify_task_trace(&execution_traces, first_task, "first", &first_trace);
        let exchanged = [
            verify_task_trace(&execution_traces, first_task, "first", &second_trace),
            verify_task_trace(&execution_traces, second_task, "second", &first_trace),
        ];

        assert_ne!(first_trace, second_trace);
        assert!(own.is_ok(), "{own:?}");
        for outcome in exchanged {
            assert!(
                matches!(outcome, Err(ExecutionTraceError::TraceIdNotExported { .. })),
                "{outcome:?}"
            );
        }
    }
}
