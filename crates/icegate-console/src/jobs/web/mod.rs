//! The jobs screens: every service's jobs, one job's runs, and one run's tasks.
//!
//! What every screen of the section shares lives here: the section itself, its URLs, the page
//! shell, and how a job's health and a task's state, error and trace read.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use icegate_common::job_baggage::TRACE_ID_KEY;
use jobmanager::{IterationListing, JobCode, JobRun, SkipCause, TaskCondition, TaskRun, Uuid};
use maud::{Markup, html};

use super::{JobHealth, JobsReader, build_trace_link, judge_health};
use crate::config::JobsConfig;
use crate::error::ConsoleError;
use crate::server::AppState;
use crate::web::format::{
    ABSENT_VALUE, OptionalValue, encode_path_segment, render_long_value, render_shortened, render_time_and_age,
};
use crate::web::severity::{Severity, render_severity_badge};
use crate::web::shell::{Area, PageSpec};

mod job;
mod overview;
mod run;

pub use job::{NewestRunQuery, RunResolverQuery, show_job, show_newest_run, show_run_resolver};
pub use overview::show_jobs;
pub use run::show_run;

/// Path of the jobs overview, and of its Refresh.
const JOBS_PATH: &str = Area::Jobs.href();

/// What the jobs screens call the task to read first of a run ([`super::find_culprit`]): a
/// column head of the overview and a field of the job page.
const CULPRIT_LABEL: &str = "Failing or slowest task";

/// Head of the column of a task's last error, and that cell's label on a phone.
const LAST_ERROR_COLUMN: &str = "Last error";

/// Head of the column of a task's trace link, and that cell's label on a phone.
const TRACE_COLUMN: &str = "Trace";

/// Longest worker, task or trace id a page shows whole: such an id is 32 or 36 characters, and
/// its head and tail tell the ids of one run apart. A shortened id has a button that copies it
/// whole.
const ID_MAX_CHARS: usize = 13;

/// What the jobs screens read and link to. The console shows a Jobs section only when it has one.
///
/// `Clone` copies pointers, as [`crate::server::AppState`] requires of its fields.
#[derive(Debug, Clone)]
pub struct JobsSection {
    /// Reads every configured service's job state.
    pub reader: JobsReader,
    /// Link to a trace, `{trace_id}` standing for its id; `None` links no trace.
    pub trace_link_template: Option<Arc<str>>,
    /// Whether a service keeps ingest's shift jobs (`JobsConfig::shift_service`): the pipeline
    /// links each signal's shift job only then, as the link could otherwise find no run.
    pub has_shift_service: bool,
}

impl JobsSection {
    /// The section `config` describes, its stores reached as [`JobsReader::connect`] reaches them.
    ///
    /// # Errors
    ///
    /// The errors of [`JobsReader::connect`].
    pub async fn connect(config: &JobsConfig) -> Result<Self, ConsoleError> {
        Ok(Self {
            reader: JobsReader::connect(config).await?,
            trace_link_template: config.trace_link_template.as_deref().map(Arc::from),
            has_shift_service: config.shift_service.is_some(),
        })
    }
}

/// The jobs section of `state`.
///
/// # Errors
///
/// [`ConsoleError::NotFound`] when the configuration has no `jobs` block: such a console serves
/// no jobs screen, as its sidebar leads to none.
fn find_section(state: &AppState) -> Result<&JobsSection, ConsoleError> {
    state.jobs.as_ref().ok_or_else(|| ConsoleError::NotFound {
        what: "jobs section".to_string(),
    })
}

/// How long the job-state reads of one screen may take: half of `state`'s request timeout.
///
/// Below the request timeout, so a store that stops answering fails only its own service's rows,
/// or a one-service screen with its own error, before the request timeout answers for the whole
/// page; the other half is left to the reads that follow - the run page's link checks - and to
/// rendering.
fn measure_read_budget(state: &AppState) -> Duration {
    state.request_timeout / 2
}

/// The page shell every jobs screen shares.
const fn build_page(state: &AppState, title: String) -> PageSpec {
    PageSpec {
        title,
        area: Some(Area::Jobs),
        sidebar_areas: state.list_sidebar_areas(),
    }
}

/// The URL of the page of job `code` of the service labelled `service`, each encoded as one path
/// segment, since a label may hold a space.
fn build_job_url(service: &str, code: &JobCode) -> String {
    format!(
        "{JOBS_PATH}/{}/{}",
        encode_path_segment(service),
        encode_path_segment(code.as_str())
    )
}

/// The URL of the page of run `iter_num` of job `code` of the service labelled `service`.
fn build_run_url(service: &str, code: &JobCode, iter_num: u64) -> String {
    format!("{}/runs/{iter_num}", build_job_url(service, code))
}

/// The URL that leads to the newest run of the job `code`, in whichever service keeps it
/// ([`show_newest_run`]): for a page that knows a job's code but not its service.
pub(crate) fn build_newest_run_url(code: &str) -> String {
    format!("{JOBS_PATH}/newest-run?job={}", encode_path_segment(code))
}

/// The URL that leads to task `task_id` of run `iter_num` of the job `code`, in whichever service
/// keeps the job ([`show_run_resolver`]): for a page that knows a task but not its service, such as
/// a snapshot's, which names the task that wrote it in its summary properties.
pub(crate) fn build_run_resolver_url(code: &str, iter_num: u64, task_id: Uuid) -> String {
    format!(
        "{JOBS_PATH}/run?job={}&iteration={iter_num}&task={task_id}",
        encode_path_segment(code)
    )
}

/// The fragment id of a task's row on its run's page.
fn build_task_anchor(task_id: Uuid) -> String {
    format!("task-{task_id}")
}

/// Formats a run's number the way every jobs screen writes it, e.g. `#252`.
pub(crate) fn format_run_number(iter_num: u64) -> String {
    format!("#{iter_num}")
}

/// Renders a worker or task id, shortened to [`ID_MAX_CHARS`] with a button that copies it
/// whole; `what` names it in the button's label.
pub(crate) fn render_id(id: Uuid, what: &str) -> Markup {
    html! {
        span class="font-mono" { (render_shortened(&id.to_string(), ID_MAX_CHARS, None, what)) }
    }
}

/// Judges the health of the job whose newest run is `run` and whose kept runs `iterations` lists,
/// newest first, at `now` ([`judge_health`]).
fn judge_run_health(run: &JobRun, iterations: &[IterationListing], now: DateTime<Utc>) -> JobHealth {
    let conditions: Vec<TaskCondition> = run.tasks().filter_map(|task| run.condition(task.id(), now)).collect();
    let written: Vec<DateTime<Utc>> = iterations.iter().filter_map(IterationListing::last_modified).collect();
    judge_health(run.status(), &conditions, &written, now)
}

/// The badge text naming `health`.
const fn label_health(health: JobHealth) -> &'static str {
    match health {
        JobHealth::Ok => "ok",
        JobHealth::Retrying => "retrying",
        JobHealth::Stuck => "stuck",
        JobHealth::Failed => "failed",
        JobHealth::Quiet { .. } => "quiet",
    }
}

/// How much `health` asks of an operator. A quiet job waits rather than faults: the console is
/// not told which jobs should run, and a job switched off writes no runs either.
const fn judge_health_severity(health: JobHealth) -> Severity {
    match health {
        JobHealth::Ok => Severity::Settled,
        JobHealth::Retrying | JobHealth::Quiet { .. } => Severity::Waiting,
        JobHealth::Stuck | JobHealth::Failed => Severity::Fault,
    }
}

/// Renders `health` as its badge and, for a quiet job, since when nothing was heard of it.
fn render_health(health: JobHealth, now: DateTime<Utc>) -> Markup {
    html! {
        (render_severity_badge(judge_health_severity(health), label_health(health)))
        @if let JobHealth::Quiet { since } = health {
            div class="text-sm text-muted-foreground" { "since " (render_time_and_age(since, now)) }
        }
    }
}

/// The badge text naming `condition`; the attempts left of a retry are the attempt column's.
const fn label_condition(condition: TaskCondition) -> &'static str {
    match condition {
        TaskCondition::Waiting => "waiting",
        TaskCondition::Running => "running",
        TaskCondition::DeadlineExpired => "deadline expired",
        TaskCondition::PastLifetime => "past lifetime",
        TaskCondition::RetryPending { .. } => "retry pending",
        TaskCondition::FailedForGood => "failed",
        TaskCondition::Skipped(SkipCause::ExecutorDecision) => "skipped",
        TaskCondition::Skipped(SkipCause::FailedDependency) => "skipped: dependency failed",
        TaskCondition::Skipped(SkipCause::SkippedDependency) => "skipped: dependency skipped",
        TaskCondition::Unreachable(SkipCause::ExecutorDecision) => "unreachable",
        TaskCondition::Unreachable(SkipCause::FailedDependency) => "unreachable: dependency failed",
        TaskCondition::Unreachable(SkipCause::SkippedDependency) => "unreachable: dependency skipped",
        TaskCondition::Completed => "completed",
    }
}

/// How much `condition` asks of an operator, by the health it makes of its job: a task stuck or
/// refused for good is a fault, one to be started again waits. A task skipped, or to be skipped,
/// for a failed dependency is settled: the fault is the dependency's.
const fn judge_condition_severity(condition: TaskCondition) -> Severity {
    match condition {
        TaskCondition::DeadlineExpired | TaskCondition::PastLifetime | TaskCondition::FailedForGood => Severity::Fault,
        TaskCondition::RetryPending { .. } => Severity::Waiting,
        TaskCondition::Waiting
        | TaskCondition::Running
        | TaskCondition::Unreachable(_)
        | TaskCondition::Skipped(_)
        | TaskCondition::Completed => Severity::Settled,
    }
}

/// Renders `condition` as its badge.
fn render_condition_badge(condition: TaskCondition) -> Markup {
    render_severity_badge(judge_condition_severity(condition), label_condition(condition))
}

/// Renders `task`, the task of `run` to read first ([`super::find_culprit`]): its code, linking to
/// its row of the run page at `run_url`, its condition at `now` and its attempts.
fn render_culprit(run_url: &str, run: &JobRun, task: &TaskRun, now: DateTime<Utc>) -> Markup {
    html! {
        a class="font-mono" href={ (run_url) "#" (build_task_anchor(task.id())) } { (task.code()) }
        div class="text-sm text-muted-foreground" {
            (OptionalValue(run.condition(task.id(), now).map(label_condition)))
            ", attempt " (task.attempt()) "/" (task.max_attempts())
        }
    }
}

/// Renders why `task` was last refused or skipped, shortened as [`render_long_value`] shortens, with the
/// whole reason on hover and a button that copies it; a dash when it never was.
fn render_last_error(task: &TaskRun) -> Markup {
    let reason = task.resolution_reason();
    html! {
        @if reason.is_empty() {
            (ABSENT_VALUE)
        } @else {
            (render_long_value(reason))
        }
    }
}

/// Renders the link to the trace of `task`'s latest execution: `template` filled with the trace
/// id its baggage holds under [`TRACE_ID_KEY`]. A dash without a template, without a recorded id,
/// or with an id that is not a trace id; the payload's own trace context is never linked.
fn render_trace_link(template: Option<&str>, task: &TaskRun) -> Markup {
    // The baggage is assembled on every call, so it is read only when there is a link to fill.
    let link = template.and_then(|template| {
        task.baggage()
            .get(TRACE_ID_KEY)
            .and_then(|trace_id| build_trace_link(template, trace_id))
    });
    html! {
        @if let Some(link) = link {
            a href=(link) { "trace" }
        } @else {
            (ABSENT_VALUE)
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn health_badges_keep_red_for_faults() {
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 12, 0, 0).single().expect("valid instant");
        let since = now - chrono::TimeDelta::minutes(12);
        let cases = [
            (JobHealth::Ok, "secondary", "ok"),
            (JobHealth::Retrying, "primary", "retrying"),
            (JobHealth::Stuck, "destructive", "stuck"),
            (JobHealth::Failed, "destructive", "failed"),
            (JobHealth::Quiet { since }, "primary", "quiet"),
        ];

        for (health, variant, label) in cases {
            let rendered = render_health(health, now).into_string();

            assert!(
                rendered.starts_with(&format!(
                    r#"<span class="badge" data-variant="{variant}">{label}</span>"#
                )),
                "{health:?}: {rendered}"
            );
        }
        let quiet = render_health(JobHealth::Quiet { since }, now).into_string();
        assert!(quiet.contains("since "), "{quiet}");
        assert!(quiet.contains("12 min 0 s ago"), "{quiet}");
    }

    #[test]
    fn condition_badges_are_red_only_for_a_task_stuck_or_refused_for_good() {
        let cases = [
            (TaskCondition::Waiting, "secondary"),
            (TaskCondition::Running, "secondary"),
            (TaskCondition::DeadlineExpired, "destructive"),
            (TaskCondition::PastLifetime, "destructive"),
            (TaskCondition::RetryPending { attempts_left: 2 }, "primary"),
            (TaskCondition::FailedForGood, "destructive"),
            (TaskCondition::Unreachable(SkipCause::FailedDependency), "secondary"),
            (TaskCondition::Skipped(SkipCause::FailedDependency), "secondary"),
            (TaskCondition::Completed, "secondary"),
        ];

        for (condition, variant) in cases {
            let rendered = render_condition_badge(condition).into_string();

            assert!(
                rendered.starts_with(&format!(r#"<span class="badge" data-variant="{variant}">"#)),
                "{condition:?}: {rendered}"
            );
        }
    }

    #[test]
    fn job_and_run_urls_keep_a_label_with_a_space_in_one_segment() {
        let code = JobCode::new("clean_wal_logs");

        assert_eq!(
            build_job_url("WAL cleanup", &code),
            "/jobs/WAL%20cleanup/clean_wal_logs"
        );
        assert_eq!(
            build_run_url("WAL cleanup", &code, 12),
            "/jobs/WAL%20cleanup/clean_wal_logs/runs/12"
        );
        assert_eq!(build_newest_run_url("shift_logs"), "/jobs/newest-run?job=shift_logs");
        let task_id = Uuid::parse_str("0192f3a4-7b1c-7d2e-9a10-5c3b8e4f6a21").expect("a UUID");
        assert_eq!(
            build_run_resolver_url("shift_logs", 12, task_id),
            "/jobs/run?job=shift_logs&iteration=12&task=0192f3a4-7b1c-7d2e-9a10-5c3b8e4f6a21"
        );
    }
}
