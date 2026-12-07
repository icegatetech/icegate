//! The check that each task of a pool recorded the trace of its execution.
//!
//! The recorded id is checked against the spans the tracer exported rather than against the start
//! hook's own code, so the exporter is the independent oracle.

use std::collections::HashSet;

use jobmanager::TaskRun;
use opentelemetry_sdk::{error::OTelSdkError, trace::InMemorySpanExporter};

use crate::job_baggage::TRACE_ID_KEY;

/// Name of the span the jobmanager runs each task execution in; pinned by the callers of
/// [`verify_task_execution_traces`].
const EXECUTION_SPAN_NAME: &str = "execute_task";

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
    /// The task stores a trace id that no exported task execution span carries.
    #[error("task {task_code} records {trace_id}, which no execution span carries")]
    TraceIdNotExported {
        /// Code of the task.
        task_code: String,
        /// The trace id the task stores.
        trace_id: String,
    },
}

/// Checks that each of `tasks` records under [`TRACE_ID_KEY`] the trace id of a task
/// execution span `span_exporter` exported.
///
/// Read once the pool is shut down: a span is exported when it closes, which is when its
/// execution ends. That, and the name of the span the jobmanager runs each task execution in,
/// are pinned by the callers: `every_gc_task_records_its_execution_trace`
/// (`icegate-maintain/tests/gc_sweep_it.rs`) fails if either stops holding.
///
/// # Errors
///
/// Returns [`ExecutionTraceError`] naming the first task whose recorded trace id is missing
/// or carried by no exported execution span.
pub fn verify_task_execution_traces<'run>(
    span_exporter: &InMemorySpanExporter,
    tasks: impl IntoIterator<Item = &'run TaskRun>,
) -> Result<(), ExecutionTraceError> {
    let execution_trace_ids: HashSet<String> = span_exporter
        .get_finished_spans()
        .map_err(ExecutionTraceError::SpansUnreadable)?
        .iter()
        .filter(|span| span.name == EXECUTION_SPAN_NAME)
        .map(|span| format!("{:032x}", span.span_context.trace_id()))
        .collect();
    for task in tasks {
        let task_baggage = task.baggage();
        let trace_id = task_baggage
            .get(TRACE_ID_KEY)
            .ok_or_else(|| ExecutionTraceError::TraceIdMissing {
                task_code: task.code().as_str().to_owned(),
            })?;
        if !execution_trace_ids.contains(trace_id) {
            return Err(ExecutionTraceError::TraceIdNotExported {
                task_code: task.code().as_str().to_owned(),
                trace_id: trace_id.clone(),
            });
        }
    }
    Ok(())
}
