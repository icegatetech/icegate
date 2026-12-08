//! The jobs overview (`/jobs`): every service's jobs, one row each, with the health of its newest
//! run.

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, Utc};
use maud::{Markup, html};

use super::{
    CULPRIT_LABEL, JOBS_PATH, LAST_ERROR_COLUMN, TRACE_COLUMN, build_job_url, build_page, build_run_url, find_section,
    format_run_number, judge_run_health, measure_read_budget, render_culprit, render_health, render_last_error,
    render_trace_link,
};
use crate::jobs::{JobSummary, ServiceJobs, find_culprit};
use crate::server::AppState;
use crate::web::format::{ABSENT_VALUE, format_age, render_cell_label};
use crate::web::panel::{PanelSpec, render_alert, render_panel};
use crate::web::shell::{respond, respond_error};

/// Head of the overview's first column, and that cell's label on a phone.
const JOB_COLUMN: &str = "Job";

/// Head of the overview's second column, and that cell's label on a phone.
const LATEST_RUN_COLUMN: &str = "Latest run";

/// Head of the overview's third column, and that cell's label on a phone.
const STATUS_COLUMN: &str = "Status";

/// Head of the overview's fourth column, and that cell's label on a phone.
const HEALTH_COLUMN: &str = "Health";

/// How many columns the overview has; a service's heading and a row that failed span them all.
const COLUMN_COUNT: usize = 7;

/// How many columns follow a job's name and latest run; a run no longer kept or not read spans
/// them.
const RUN_COLUMN_COUNT: usize = COLUMN_COUNT - 2;

/// Answer `GET /jobs`: every configured service, in configuration order, with each job its store
/// keeps state of and the health of the job's newest run, read afresh.
///
/// A service whose store cannot be reached or listed shows its failure in its own group, and a
/// job whose newest run cannot be read in its own row; the others are unaffected, and each
/// failure is logged here, where it is shown.
pub async fn show_jobs(State(state): State<AppState>, headers: HeaderMap) -> Response {
    // One clock reading per request: every age, verdict and the "read at" stamp agree.
    let now = Utc::now();
    let spec = PanelSpec {
        title: "Jobs".to_string(),
        read_at: now,
        refresh_url: Some(JOBS_PATH.to_string()),
        ancestors: Vec::new(),
    };
    let page = build_page(&state, spec.title.clone());
    let section = match find_section(&state) {
        Ok(section) => section,
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };
    let services = section.reader.read_overview(measure_read_budget(&state), &state.shutdown).await;
    log_read_failures(&services);
    let body = render_services(&services, section.trace_link_template.as_deref(), now);
    respond(&headers, StatusCode::OK, &page, render_panel(&spec, body))
}

/// Logs every failure the overview shows in place of a service's jobs or a job's newest run, as
/// `respond_error` logs a failed panel: the page answers 200, so nothing else would.
fn log_read_failures(services: &[ServiceJobs]) {
    for service in services {
        match &service.jobs {
            Err(error) => tracing::warn!(service = %service.label, %error, "Job state store not listed"),
            Ok(jobs) => {
                for job in jobs {
                    if let Err(error) = &job.newest {
                        tracing::warn!(
                            service = %service.label,
                            job = %job.listing.code(),
                            %error,
                            "Newest job run not read"
                        );
                    }
                }
            }
        }
    }
}

/// Renders one table of every service's jobs, each service a group headed by its label.
///
/// Below `sm` each job is a block of stacked cells (`data-stack-rows` in `assets/app.css`) and
/// every cell opens with its column's label.
fn render_services(services: &[ServiceJobs], trace_link_template: Option<&str>, now: DateTime<Utc>) -> Markup {
    html! {
        div class="table-container" data-stack-rows {
            table class="table" {
                thead {
                    tr {
                        th { (JOB_COLUMN) }
                        th { (LATEST_RUN_COLUMN) }
                        th { (STATUS_COLUMN) }
                        th { (HEALTH_COLUMN) }
                        th { (CULPRIT_LABEL) }
                        th { (LAST_ERROR_COLUMN) }
                        th { (TRACE_COLUMN) }
                    }
                }
                @for service in services {
                    tbody {
                        tr { th colspan=(COLUMN_COUNT) scope="rowgroup" { (service.label) } }
                        @match &service.jobs {
                            Err(error) => {
                                tr { td colspan=(COLUMN_COUNT) class="whitespace-normal" { (render_alert(error)) } }
                            }
                            Ok(jobs) if jobs.is_empty() => {
                                tr {
                                    td colspan=(COLUMN_COUNT) class="text-muted-foreground" {
                                        "no job has state in this service's store"
                                    }
                                }
                            }
                            Ok(jobs) => {
                                @for job in jobs {
                                    (render_job_row(&service.label, job, trace_link_template, now))
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Renders one job of the service labelled `service`: its newest run's number and age, and, when
/// that run was read, its status, health, the task to read first, that task's last error and
/// its trace.
///
/// The run links to its page only when it was read or failed to read: a run deleted between the
/// listing and the read is gone, so it is not linked.
fn render_job_row(service: &str, job: &JobSummary, trace_link_template: Option<&str>, now: DateTime<Utc>) -> Markup {
    let code = job.listing.code();
    let newest_iteration = job.listing.newest();
    let run_url = build_run_url(service, code, newest_iteration.iter_num());
    html! {
        tr {
            td class="align-top" {
                (render_cell_label(JOB_COLUMN))
                a class="font-mono" href=(build_job_url(service, code)) { (code) }
            }
            td class="align-top" {
                (render_cell_label(LATEST_RUN_COLUMN))
                @if matches!(job.newest, Ok(None)) {
                    (format_run_number(newest_iteration.iter_num()))
                } @else {
                    a href=(run_url) { (format_run_number(newest_iteration.iter_num())) }
                }
                @if let Some(written) = newest_iteration.last_modified() {
                    div class="text-sm text-muted-foreground" { (format_age(written, now)) " ago" }
                }
            }
            @match &job.newest {
                Ok(Some(run)) => {
                    @let culprit = find_culprit(run, now);
                    td class="align-top" {
                        (render_cell_label(STATUS_COLUMN))
                        (run.status())
                    }
                    td class="align-top" {
                        (render_cell_label(HEALTH_COLUMN))
                        (render_health(judge_run_health(run, job.listing.iterations(), now), now))
                    }
                    td class="align-top" {
                        (render_cell_label(CULPRIT_LABEL))
                        @if let Some(task) = culprit {
                            (render_culprit(&run_url, run, task, now))
                        } @else {
                            (ABSENT_VALUE)
                        }
                    }
                    td class="align-top whitespace-normal" {
                        (render_cell_label(LAST_ERROR_COLUMN))
                        @if let Some(task) = culprit { (render_last_error(task)) } @else { (ABSENT_VALUE) }
                    }
                    td class="align-top" {
                        (render_cell_label(TRACE_COLUMN))
                        @if let Some(task) = culprit {
                            (render_trace_link(trace_link_template, task))
                        } @else {
                            (ABSENT_VALUE)
                        }
                    }
                }
                Ok(None) => {
                    td colspan=(RUN_COLUMN_COUNT) class="align-top whitespace-normal text-muted-foreground" {
                        "no longer kept: the run was removed after the listing named it"
                    }
                }
                Err(error) => {
                    td colspan=(RUN_COLUMN_COUNT) class="align-top whitespace-normal" { (render_alert(error)) }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    /// The moment every case renders at.
    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 1, 12, 0, 0)
            .single()
            .expect("a valid fixed instant")
    }

    #[test]
    fn task_column_is_named_as_the_job_page_names_the_task() {
        let rendered = render_services(&[], None, now()).into_string();

        assert!(rendered.contains("<th>Failing or slowest task</th>"), "{rendered}");
    }

    #[test]
    fn service_whose_store_keeps_no_job_says_so_in_its_group() {
        let services = [ServiceJobs {
            label: "GC".to_string(),
            jobs: Ok(Vec::new()),
        }];

        let rendered = render_services(&services, None, now()).into_string();

        assert!(
            rendered.contains(&format!(
                r#"<tbody><tr><th colspan="{COLUMN_COUNT}" scope="rowgroup">GC</th></tr><tr><td colspan="{COLUMN_COUNT}" class="text-muted-foreground">no job has state in this service's store</td></tr></tbody>"#
            )),
            "{rendered}"
        );
        assert!(!rendered.contains(r#"role="alert""#), "{rendered}");
    }
}
