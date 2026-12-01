//! The services' job state, read-only: each job's runs and the health judged from them.

/// How healthy a job is, judged from its newest run and the spacing of its runs.
pub mod health;

pub use health::{JobHealth, QUIET_AFTER_GAPS, find_culprit, judge_health, measure_cadence};
