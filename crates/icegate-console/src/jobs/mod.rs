//! The services' job state, read-only: each job's runs and the health judged from them.

/// How healthy a job is, judged from its newest run and the spacing of its runs.
pub mod health;
/// What a task worked on, decoded from its stored payloads, and its trace link.
pub mod payload;
/// Reads each configured service's job listings and runs from its own store.
pub mod read;
/// The jobs screens and what they read.
pub mod web;

pub use health::{JobHealth, QUIET_AFTER_GAPS, find_culprit, judge_health, measure_cadence, measure_execution};
pub use payload::{TaskWork, build_trace_link, describe_task_work};
pub use read::{JobHistory, JobSummary, JobsReader, RunDetail, RunLocation, ServiceJobs};
