//! One job's page (`/jobs/{service}/{job}`), and the way to a job's newest run from a page that
//! knows only its code (`/jobs/newest-run`), and to a task of a given run (`/jobs/run`).

use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use chrono::{DateTime, Utc};
use jobmanager::{IterationListing, JobCode, Uuid};
use maud::{Markup, html};
use serde::Deserialize;

use super::{
    CULPRIT_LABEL, build_job_url, build_page, build_run_url, build_task_anchor, find_section, format_run_number,
    judge_run_health, measure_read_budget, render_culprit, render_health, render_last_error, render_trace_link,
};
use crate::error::ConsoleError;
use crate::jobs::{JobHistory, find_culprit};
use crate::server::AppState;
use crate::web::format::{OptionalValue, format_bytes, format_count, format_timestamp, render_time_and_age};
use crate::web::pagination::{PageQuery, build_page_url, paginate, render_pager};
use crate::web::panel::{FIELD_LIST_CLASS, PanelSpec, SECTION_HEADING_CLASS, render_empty, render_panel};
use crate::web::shell::{Area, respond, respond_error};

/// Answer `GET /jobs/{service}/{job}?page=N`: the job's newest run summarized, then every run its
/// store keeps, newest first, paginated, from one listing and one read.
///
/// A service or job the configuration and the store do not know answers 404, a store that
/// cannot be read 502.
pub async fn show_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((service, job)): Path<(String, String)>,
    Query(query): Query<PageQuery>,
) -> Response {
    // One clock reading per request: every age, verdict and the "read at" stamp agree.
    let now = Utc::now();
    let code = JobCode::new(job);
    let job_url = build_job_url(&service, &code);
    let mut spec = PanelSpec {
        title: format!("Job {code} of {service}"),
        read_at: now,
        refresh_url: Some(job_url.clone()),
        ancestors: vec![Area::Jobs.to_ancestor()],
    };
    let page = build_page(&state, spec.title.clone());
    let job_read = async {
        let section = find_section(&state)?;
        let history = section
            .reader
            .read_job(&service, &code, measure_read_budget(&state), &state.shutdown)
            .await?;
        Ok((section, history))
    };
    let (section, history) = match job_read.await {
        Ok(read) => read,
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };

    let (pager, range) = paginate(history.iterations.len(), query.page);
    // A refresh must stay on the page being read, or it would jump back to the first page.
    if pager.number > 1 {
        spec.refresh_url = Some(build_page_url(&job_url, pager.number));
    }
    let body = html! {
        dl class=(FIELD_LIST_CLASS) {
            dt { "Service" }
            dd { (service) }
        }
        h2 class=(SECTION_HEADING_CLASS) { "Newest run" }
        (render_newest_run(&service, &history, section.trace_link_template.as_deref(), now))
        h2 class=(SECTION_HEADING_CLASS) { "Runs" }
        (render_runs(&service, &code, &history.iterations[range], now))
        (render_pager(&pager, &job_url))
    };
    respond(&headers, StatusCode::OK, &page, render_panel(&spec, body))
}

/// Renders the newest run of `history`, a job of the service labelled `service`: its status,
/// its health judged against the spacing of every run listed, when it started and ended, and the
/// task to read first with its last error and trace.
fn render_newest_run(
    service: &str,
    history: &JobHistory,
    trace_link_template: Option<&str>,
    now: DateTime<Utc>,
) -> Markup {
    let Some(run) = &history.newest else {
        return render_empty("The newest run is no longer kept: it was removed after the listing named it.");
    };
    let run_url = build_run_url(service, &history.code, run.iter_num());
    let culprit = find_culprit(run, now);
    html! {
        dl class=(FIELD_LIST_CLASS) {
            dt { "Run" }
            dd { a href=(run_url) { (format_run_number(run.iter_num())) } }
            dt { "Status" }
            dd { (run.status()) }
            dt { "Health" }
            dd { (render_health(judge_run_health(run, &history.iterations, now), now)) }
            dt { "Started" }
            dd { (render_time_and_age(run.started_at(), now)) }
            dt { "Completed" }
            dd { (OptionalValue(run.completed_at().map(format_timestamp))) }
            dt { "Task count" }
            dd { (format_count(run.tasks().count() as u64)) }
            @if let Some(task) = culprit {
                dt { (CULPRIT_LABEL) }
                dd { (render_culprit(&run_url, run, task, now)) }
                dt { "Last error" }
                dd { (render_last_error(task)) }
                dt { "Trace" }
                dd { (render_trace_link(trace_link_template, task)) }
            }
        }
    }
}

/// Renders `iterations` of job `code` of the service labelled `service`, in the order given, each
/// linking to its run's page, with what the listing said of its object; no run is read.
fn render_runs(service: &str, code: &JobCode, iterations: &[IterationListing], now: DateTime<Utc>) -> Markup {
    html! {
        div class="table-container" {
            table class="table" {
                thead { tr { th { "Run" } th { "Written" } th { "Size" } } }
                tbody {
                    @for iteration in iterations {
                        tr {
                            td {
                                a href=(build_run_url(service, code, iteration.iter_num())) {
                                    (format_run_number(iteration.iter_num()))
                                }
                            }
                            td {
                                (OptionalValue(iteration.last_modified().map(|written| render_time_and_age(written, now))))
                            }
                            td { (OptionalValue(iteration.size().map(format_bytes))) }
                        }
                    }
                }
            }
        }
    }
}

/// The query of `/jobs/newest-run`.
#[derive(Debug, Deserialize)]
pub struct NewestRunQuery {
    /// Code of the job whose newest run is wanted.
    job: String,
}

/// Answer `GET /jobs/newest-run?job={code}`: a redirect (303) to the page of the newest run of the
/// job `code`, in the first configured service whose store keeps it.
///
/// For a page that knows a job's code but not the service running it, such as the pipeline,
/// which links each signal's shift job this way and so reads no job state itself. One listing of
/// the job per service, made when the link is followed. A job no store keeps answers 404, with
/// the failure of a store that could not be read instead when there was one.
pub async fn show_newest_run(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<NewestRunQuery>,
) -> Response {
    let code = JobCode::new(query.job);
    let spec = PanelSpec {
        title: format!("Newest run of {code}"),
        read_at: Utc::now(),
        refresh_url: None,
        ancestors: vec![Area::Jobs.to_ancestor()],
    };
    let page = build_page(&state, spec.title.clone());
    let newest_run_lookup = async {
        let section = find_section(&state)?;
        let location = section
            .reader
            .find_newest_run(&code, measure_read_budget(&state), &state.shutdown)
            .await?;
        Ok(build_run_url(location.service, &code, location.iter_num))
    };
    match newest_run_lookup.await {
        Ok(run_url) => Redirect::to(&run_url).into_response(),
        Err(error) => respond_error(&headers, &page, &spec, &error),
    }
}

/// The query of `/jobs/run`.
#[derive(Debug, Deserialize)]
pub struct RunResolverQuery {
    /// Code of the job that ran the task.
    job: String,
    /// Number of the run the task belongs to.
    iteration: u64,
    /// Id of the task.
    task: Uuid,
}

/// Answer `GET /jobs/run?job={code}&iteration={n}&task={id}`: a redirect (303) to the row of task
/// `id` on the page of run `n` of the job `code`.
///
/// The service is the one whose store keeps the job; when several stores keep a job of that code,
/// the one whose run `n` holds the task ([`JobsReader::find_task_service`]). The resolver serves a
/// page that knows a task but not its service, so that page reads no job state: a snapshot names
/// the task that wrote it in its summary properties. The redirect goes to the run asked for, not
/// the newest, so a run the store no longer keeps is answered by its run page, and so is a task
/// the run does not hold when one store keeps the job, since its run is not read here. A missing
/// or unparseable parameter answers 400. A job no store keeps answers 404, and so does a task when
/// several stores keep the job and each keeps run `n` without it, with the failure of a store that
/// could not be read instead when there was one.
///
/// [`JobsReader::find_task_service`]: crate::jobs::JobsReader::find_task_service
pub async fn show_run_resolver(
    State(state): State<AppState>,
    headers: HeaderMap,
    query: Result<Query<RunResolverQuery>, QueryRejection>,
) -> Response {
    let spec = PanelSpec {
        title: "Task of a run".to_string(),
        read_at: Utc::now(),
        refresh_url: None,
        ancestors: vec![Area::Jobs.to_ancestor()],
    };
    let page = build_page(&state, spec.title.clone());
    let run_lookup = async {
        let Query(query) = query.map_err(|rejection| ConsoleError::BadRequest {
            reason: rejection.body_text(),
        })?;
        let code = JobCode::new(query.job);
        let section = find_section(&state)?;
        let service = section
            .reader
            .find_task_service(
                &code,
                query.iteration,
                query.task,
                measure_read_budget(&state),
                &state.shutdown,
            )
            .await?;
        Ok(format!(
            "{}#{}",
            build_run_url(service, &code, query.iteration),
            build_task_anchor(query.task)
        ))
    };
    match run_lookup.await {
        Ok(task_url) => Redirect::to(&task_url).into_response(),
        Err(error) => respond_error(&headers, &page, &spec, &error),
    }
}
