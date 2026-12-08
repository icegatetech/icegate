//! One run's page (`/jobs/{service}/{job}/runs/{iteration}`): the run's own fields, its tasks in
//! the order they first started with what each worked on, and each task's payloads.

use std::collections::HashMap;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, TimeDelta, Utc};
use icegate_common::{WAL_SIGNALS, WalSignal, icegate_table_ident};
use jobmanager::{JobCode, JobRun, TaskCode, TaskRun, Uuid};
use maud::{Markup, html};

use super::{
    ID_MAX_CHARS, LAST_ERROR_COLUMN, TRACE_COLUMN, build_job_url, build_page, build_run_url, build_task_anchor,
    find_section, format_run_number, measure_read_budget, render_condition_badge, render_id, render_last_error,
    render_trace_link,
};
use crate::catalog::web::{build_table_url, render_snapshot_link};
use crate::jobs::{RunDetail, TaskWork, describe_task_work, measure_execution};
use crate::queue::read::WAL_LINK_CHECK_TIMEOUT;
use crate::queue::web::{build_segment_url, build_topic_url};
use crate::server::AppState;
use crate::shift::ShiftHistory;
use crate::web::format::{
    OptionalValue, format_count, format_duration, format_offset, format_timestamp, render_cell_label, render_file_name,
    render_long_value, render_raw_badge, render_time_and_age, truncate_middle,
};
use crate::web::panel::{
    Ancestor, FIELD_LIST_CLASS, PanelSpec, SECTION_HEADING_CLASS, render_empty, render_empty_with_link, render_panel,
};
use crate::web::shell::{Area, respond, respond_error};

/// The fragment id of the run page's task table, where every task row sits.
const TASKS_ANCHOR: &str = "tasks";

/// Head of the task table's first column, and that cell's label on a phone.
const TASK_COLUMN: &str = "Task";

/// Head of the column of each task's condition and attempts, and that cell's label on a phone.
const CONDITION_COLUMN: &str = "Condition";

/// Head of the column of what each task worked on, and that cell's label on a phone.
const WORK_COLUMN: &str = "Worked on";

/// Head of the column of each task's lease holder and times, and that cell's label on a phone.
const EXECUTION_COLUMN: &str = "Execution";

/// The class of the labelled values one task cell lists, each label beside its value: a column
/// per value would widen the table past a laptop's panel.
const CELL_FIELDS_CLASS: &str = "grid grid-cols-[max-content_auto] gap-x-2 text-xs";

/// Answer `GET /jobs/{service}/{job}/runs/{iteration}`: the run's own fields, then its tasks,
/// from one listing of the job and one read of the run.
///
/// A run the store no longer keeps answers 404 with a link to the newest run, since a stale link
/// is no failure; a run newer than the newest, or a service or job that is not known, answers 404
/// as a failure, and a store that cannot be read 502.
pub async fn show_run(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((service, job, iteration)): Path<(String, String, u64)>,
) -> Response {
    // One clock reading per request: every verdict, duration and the "read at" stamp agree.
    let now = Utc::now();
    let code = JobCode::new(job);
    let job_url = build_job_url(&service, &code);
    let mut spec = PanelSpec {
        title: format!("Run {} of {code}", format_run_number(iteration)),
        read_at: now,
        refresh_url: Some(build_run_url(&service, &code, iteration)),
        ancestors: vec![
            Area::Jobs.to_ancestor(),
            Ancestor {
                label: code.to_string(),
                href: job_url.clone(),
            },
        ],
    };
    let page = build_page(&state, spec.title.clone());
    let run_read = async {
        let section = find_section(&state)?;
        let detail = section
            .reader
            .read_run(&service, &code, iteration, measure_read_budget(&state), &state.shutdown)
            .await?;
        Ok((section, detail))
    };
    let (section, run) = match run_read.await {
        Ok((section, RunDetail::Kept(run))) => (section, run),
        Ok((_, RunDetail::NoLongerKept { newest_iter })) => {
            // Cleanup does not bring a run back, so there is nothing for a Refresh to read.
            spec.refresh_url = None;
            let message = format!(
                "Run {} is no longer kept: the job's cleanup removed it.",
                format_run_number(iteration)
            );
            let body = newest_iter.map_or_else(
                || render_empty(&format!("{message} The store keeps no other run of the job.")),
                |newest_iter| {
                    render_empty_with_link(
                        &message,
                        &build_run_url(&service, &code, newest_iter),
                        &format!("Open the newest run, {}", format_run_number(newest_iter)),
                    )
                },
            );
            return respond(&headers, StatusCode::NOT_FOUND, &page, render_panel(&spec, body));
        }
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };

    let tasks = order_by_first_start(&run);
    let works: Vec<TaskWork> = tasks
        .iter()
        .map(|task| describe_task_work(task.code(), task.input(), task.output()))
        .collect();
    let links = read_work_links(&state, &code, &works).await;
    let body = html! {
        (render_run_fields(&service, &code, &job_url, &run, now))
        h2 id=(TASKS_ANCHOR) class=(SECTION_HEADING_CLASS) { "Tasks" }
        (render_tasks(&run, &tasks, &works, &links, section.trace_link_template.as_deref(), now))
        h2 class=(SECTION_HEADING_CLASS) { "Payloads" }
        (render_payloads(&tasks))
    };
    respond(&headers, StatusCode::OK, &page, render_panel(&spec, body))
}

/// When `task` first started, `None` before its first start.
///
/// A task's maximum lifetime runs from its first start, and later starts leave its end where the
/// first put it, so the first start is that end less the lifetime: the stored state keeps no
/// other record of it, and the current start moves with every retry and takeover.
fn find_first_start(task: &TaskRun) -> Option<DateTime<Utc>> {
    task.lifetime_deadline_at()
        .map(|lifetime_deadline_at| lifetime_deadline_at - task.max_lifetime())
}

/// `run`'s tasks in the order they first started, tasks never started last.
///
/// The stored state records no order of its tasks, nor which task created which, but a task
/// starts before the work it creates and a dependent after what it waits for, so a plan comes
/// before its shifts and the shifts before their commit.
fn order_by_first_start(run: &JobRun) -> Vec<&TaskRun> {
    let mut tasks: Vec<&TaskRun> = run.tasks().iter().collect();
    // `sort_by_key` is stable: tasks first started at one instant, and tasks never started, keep
    // the order the run holds them in. `false` sorts before `true`, so started tasks come first.
    tasks.sort_by_key(|task| {
        let first_start = find_first_start(task);
        (first_start.is_none(), first_start)
    });
    tasks
}

/// What the work of a run's tasks links to, read beside the run.
#[derive(Debug, Default)]
struct WorkLinks {
    /// The WAL signal the job shifts; `None` for a job that is no signal's shift job.
    signal: Option<WalSignal>,
    /// The offsets at or above the lowest one the work names that the WAL still holds, ascending.
    held_offsets: Vec<u64>,
    /// The shift commits the signal's table holds; `None` when no task committed, or the table
    /// could not be read in time.
    history: Option<ShiftHistory>,
}

impl WorkLinks {
    /// The topic `offset` links to a segment of, when the WAL still holds that segment.
    fn find_held_topic(&self, offset: u64) -> Option<&'static str> {
        self.signal
            .filter(|_| self.held_offsets.binary_search(&offset).is_ok())
            .map(|signal| signal.topic)
    }

    /// The URL of the signal's table and the snapshot that recorded `offset` as the last of a
    /// shift commit, when the table still holds that snapshot.
    fn find_commit_snapshot(&self, offset: u64) -> Option<(String, i64)> {
        let signal = self.signal?;
        let commit = self.history.as_ref()?.find_commit_recording(offset)?;
        Some((build_table_url(&icegate_table_ident(signal.table)), commit.snapshot_id))
    }
}

/// The WAL offsets `work` names: the segments a shift read, or the offset a commit recorded.
fn list_work_offsets(work: &TaskWork) -> &[u64] {
    match work {
        TaskWork::ShiftSegments { offsets, .. } => offsets,
        TaskWork::Commit { last_offset } => std::slice::from_ref(last_offset),
        TaskWork::CompactFiles { .. } | TaskWork::CompactManifest { .. } | TaskWork::Nothing | TaskWork::Raw(_) => &[],
    }
}

/// Read what `works` link to when job `code` is a WAL signal's shift job: which of the offsets
/// they name the WAL still holds, and, when a task committed, the shift commits of the signal's
/// table.
///
/// One listing of the signal's topic from the lowest offset named, and one load of the table,
/// concurrently. Each only decides what is linked, so each is bounded by
/// [`WAL_LINK_CHECK_TIMEOUT`]: one that fails or runs out leaves the offsets or the commit
/// unlinked rather than failing or holding the page.
async fn read_work_links(state: &AppState, code: &JobCode, works: &[TaskWork]) -> WorkLinks {
    let Some(signal) = WAL_SIGNALS.iter().find(|signal| signal.shift_job == code.as_str()).copied() else {
        return WorkLinks::default();
    };
    let lowest_offset = works.iter().flat_map(list_work_offsets).min().copied();
    let has_commit = works.iter().any(|work| matches!(work, TaskWork::Commit { .. }));
    let listing = async {
        let Some(lowest_offset) = lowest_offset else {
            return Vec::new();
        };
        let listing = state.wal.list_segments_from(signal.topic, lowest_offset, &state.shutdown);
        tokio::time::timeout(WAL_LINK_CHECK_TIMEOUT, listing)
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default()
    };
    let history = async {
        if !has_commit {
            return None;
        }
        tokio::time::timeout(WAL_LINK_CHECK_TIMEOUT, state.pipeline.read_shift_record(signal))
            .await
            .ok()
            .and_then(Result::ok)
            .map(|record| record.history)
    };
    let (segments, history) = futures::join!(listing, history);
    WorkLinks {
        signal: Some(signal),
        held_offsets: segments.iter().map(|segment| segment.id.offset).collect(),
        history,
    }
}

/// Renders the run's own fields: where it belongs, its status, when it started, began running and
/// ended, and the worker whose write the page shows.
fn render_run_fields(service: &str, code: &JobCode, job_url: &str, run: &JobRun, now: DateTime<Utc>) -> Markup {
    html! {
        dl class=(FIELD_LIST_CLASS) {
            dt { "Service" }
            dd { (service) }
            dt { "Job" }
            dd { a class="font-mono" href=(job_url) { (code) } }
            dt { "Status" }
            dd { (run.status()) }
            dt { "Started" }
            dd { (render_time_and_age(run.started_at(), now)) }
            dt { "Began running" }
            dd { (OptionalValue(run.running_at().map(format_timestamp))) }
            dt { "Completed" }
            dd { (OptionalValue(run.completed_at().map(format_timestamp))) }
            dt { "Written by" }
            dd { (render_id(run.updated_by(), "worker id")) }
            dt { "Task count" }
            dd { (format_count(run.tasks().len() as u64)) }
        }
    }
}

/// Renders `tasks` of `run` in the order given, with `works`, what each worked on, in the same
/// order.
///
/// A column per subject, what a reader comes for first: the task with what it waits for, its
/// condition with its attempts, its work, its last error, its execution - lease holder and times,
/// listed in one cell - and its trace. Below `sm` each task is a block of stacked cells
/// (`data-stack-rows` in `assets/app.css`), every cell opening with its column's label. Each
/// row's id is the anchor other jobs screens link the task by.
fn render_tasks(
    run: &JobRun,
    tasks: &[&TaskRun],
    works: &[TaskWork],
    links: &WorkLinks,
    trace_link_template: Option<&str>,
    now: DateTime<Utc>,
) -> Markup {
    let codes: HashMap<Uuid, &TaskCode> = run.tasks().iter().map(|task| (task.id(), task.code())).collect();
    html! {
        div class="table-container" data-stack-rows {
            table class="table" {
                thead {
                    tr {
                        th { (TASK_COLUMN) }
                        th { (CONDITION_COLUMN) }
                        th { (WORK_COLUMN) }
                        th { (LAST_ERROR_COLUMN) }
                        th { (EXECUTION_COLUMN) }
                        th { (TRACE_COLUMN) }
                    }
                }
                tbody {
                    @for (task, work) in tasks.iter().zip(works) {
                        tr id=(build_task_anchor(task.id())) {
                            td class="align-top" {
                                (render_cell_label(TASK_COLUMN))
                                div { span class="font-mono" { (task.code()) } }
                                div class="text-xs text-muted-foreground" { (render_id(task.id(), "task id")) }
                                @if !task.depends_on().is_empty() {
                                    div class="text-xs text-muted-foreground whitespace-normal" {
                                        "after " (render_dependencies(task, &codes))
                                    }
                                }
                            }
                            td class="align-top" {
                                (render_cell_label(CONDITION_COLUMN))
                                (render_condition_badge(task.condition(now)))
                                div class="text-xs text-muted-foreground" {
                                    "attempt " (task.attempt()) "/" (task.max_attempts())
                                }
                            }
                            // Offsets, file names and errors wrap rather than widen the table.
                            td class="align-top whitespace-normal" {
                                (render_cell_label(WORK_COLUMN))
                                (render_work(work, links))
                            }
                            td class="align-top whitespace-normal" {
                                (render_cell_label(LAST_ERROR_COLUMN))
                                (render_last_error(task))
                            }
                            td class="align-top" {
                                (render_cell_label(EXECUTION_COLUMN))
                                (render_execution(task, now))
                            }
                            td class="align-top" {
                                (render_cell_label(TRACE_COLUMN))
                                (render_trace_link(trace_link_template, task))
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Renders the worker holding `task`'s lease and when its current execution started, completed,
/// how long it took at `now`, and the deadline and lifetime deadline it runs under; a dash for
/// each it has not reached.
fn render_execution(task: &TaskRun, now: DateTime<Utc>) -> Markup {
    html! {
        dl class=(CELL_FIELDS_CLASS) {
            dt class="text-muted-foreground" { "lease holder" }
            dd { (OptionalValue(task.processing_by().map(|worker_id| render_id(worker_id, "worker id")))) }
            dt class="text-muted-foreground" { "started" }
            dd { (OptionalValue(task.started_at().map(format_timestamp))) }
            dt class="text-muted-foreground" { "completed" }
            dd { (OptionalValue(task.completed_at().map(format_timestamp))) }
            dt class="text-muted-foreground" { "duration" }
            dd { (OptionalValue(measure_execution(task, now).map(format_execution))) }
            dt class="text-muted-foreground" { "deadline" }
            dd { (OptionalValue(task.deadline_at().map(format_timestamp))) }
            dt class="text-muted-foreground" { "lifetime deadline" }
            dd { (OptionalValue(task.lifetime_deadline_at().map(format_timestamp))) }
        }
    }
}

/// Formats how long an execution took: in milliseconds under a second, where many tasks end,
/// otherwise as [`format_duration`] does.
fn format_execution(elapsed: TimeDelta) -> String {
    if elapsed < TimeDelta::seconds(1) {
        format!("{} ms", elapsed.num_milliseconds().max(0))
    } else {
        format_duration(elapsed)
    }
}

/// Renders the tasks `task` waits for, each by its code from `codes`, linking to its row.
fn render_dependencies(task: &TaskRun, codes: &HashMap<Uuid, &TaskCode>) -> Markup {
    html! {
        @for (position, dependency_id) in task.depends_on().iter().enumerate() {
            @if position > 0 { ", " }
            @if let Some(code) = codes.get(dependency_id) {
                a class="font-mono" href={ "#" (build_task_anchor(*dependency_id)) } { (code) }
            } @else {
                // A dependency the run does not hold has no row to link to.
                (render_id(*dependency_id, "task id"))
            }
        }
    }
}

/// Renders a WAL offset `work` names, linking to its segment while the WAL holds it.
fn render_offset(offset: u64, links: &WorkLinks) -> Markup {
    html! {
        @if let Some(topic) = links.find_held_topic(offset) {
            a class="font-mono" href=(build_segment_url(topic, offset)) { (format_offset(offset)) }
        } @else {
            span class="font-mono" { (format_offset(offset)) }
        }
    }
}

/// Renders a link to the page of `table`, a table of the `icegate` namespace that a compaction
/// payload names.
fn render_table_link(table: &str) -> Markup {
    html! { a class="font-mono" href=(build_table_url(&icegate_table_ident(table))) { (table) } }
}

/// Renders the files of `paths` by name, one per line, each with its whole path on hover and a
/// copy button.
fn render_file_names(paths: &[String]) -> Markup {
    html! {
        @for path in paths {
            div { (render_file_name(path, "file path")) }
        }
    }
}

/// Renders `offsets`, ascending as [`TaskWork::ShiftSegments`] holds them, as runs of
/// consecutive offsets: `#7–#9, #12`. Only the ends of a run are written, each linking to its
/// segment while the WAL holds it; the offsets between them are in the task's payload.
fn render_offset_runs(offsets: &[u64], links: &WorkLinks) -> Markup {
    // `chunk_by` cuts the slice where two neighbours are not consecutive, so each chunk is one
    // run, never empty; it allocates nothing.
    let offset_runs = offsets.chunk_by(|lower, upper| lower.checked_add(1) == Some(*upper));
    html! {
        @for (position, offset_run) in offset_runs.enumerate() {
            @if position > 0 { ", " }
            @if let (Some(first_offset), Some(last_offset)) = (offset_run.first(), offset_run.last()) {
                (render_offset(*first_offset, links))
                @if last_offset != first_offset {
                    "–" (render_offset(*last_offset, links))
                }
            }
        }
    }
}

/// Formats `count` of the things `noun` names, e.g. `1 segment` or `136 segments`.
fn format_quantity(count: usize, noun: &str) -> String {
    let plural_suffix = if count == 1 { "" } else { "s" };
    format!("{} {noun}{plural_suffix}", format_count(count as u64))
}

/// Renders what a task worked on, as [`describe_task_work`] decoded it.
///
/// A payload that did not decode is shown shortened to the console's long-text length with a
/// button that copies it whole, and marked `raw`, so it is never read as a decoded value.
fn render_work(work: &TaskWork, links: &WorkLinks) -> Markup {
    html! {
        @match work {
            TaskWork::ShiftSegments { offsets, files } => {
                div {
                    (render_offset_runs(offsets, links))
                    @if let Some(signal) = links.signal {
                        " of " a href=(build_topic_url(signal.topic)) { (signal.topic) }
                    }
                }
                div class="text-muted-foreground" { (format_quantity(offsets.len(), "segment")) }
                @if !files.is_empty() {
                    div { "wrote " (format_quantity(files.len(), "file")) }
                    (render_file_names(files))
                }
            }
            TaskWork::Commit { last_offset } => {
                "up to " (render_offset(*last_offset, links))
                @if let Some((table_url, snapshot_id)) = links.find_commit_snapshot(*last_offset) {
                    ", recorded by snapshot " (render_snapshot_link(&table_url, snapshot_id))
                }
            }
            TaskWork::CompactFiles { table, partition_key, files } => {
                div { "table " (render_table_link(table)) }
                div { "partition " (render_long_value(partition_key)) }
                div { (format_quantity(files.len(), "input file")) }
                (render_file_names(files))
            }
            TaskWork::CompactManifest { table } => {
                "manifests of table " (render_table_link(table))
            }
            TaskWork::Nothing => {
                span class="text-muted-foreground" { "nothing" }
            }
            TaskWork::Raw(text) => {
                (render_long_value(text)) (render_raw_badge())
            }
        }
    }
}

/// Renders each task's input and output, in the order given, as a Basecoat accordion of native
/// `<details>` elements, so opening one needs no request.
fn render_payloads(tasks: &[&TaskRun]) -> Markup {
    html! {
        // `data-multiple`: payloads open independently, to compare them side by side.
        section class="accordion" data-multiple {
            @for task in tasks {
                details {
                    summary {
                        span {
                            span class="font-mono" { (task.code()) } " "
                            span class="text-muted-foreground" { (truncate_middle(&task.id().to_string(), ID_MAX_CHARS)) }
                        }
                        // The accordion turns its summary's last `svg` when the item opens.
                        svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor"
                            stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" {
                            path d="m6 9 6 6 6-6" {}
                        }
                    }
                    // One wrapper: the accordion clips every child of an item.
                    div {
                        h3 class="text-sm font-medium" { "Input" }
                        (render_payload(task.input()))
                        h3 class="mt-2 text-sm font-medium" { "Output" }
                        (render_payload(task.output()))
                    }
                }
            }
        }
    }
}

/// Renders one payload: JSON indented for reading, other bytes as text marked `raw`, since the
/// console cannot tell what they hold.
fn render_payload(payload: &[u8]) -> Markup {
    if payload.is_empty() {
        return html! { p class="text-sm text-muted-foreground" { "empty" } };
    }
    let indented_json =
        serde_json::from_slice::<serde_json::Value>(payload).and_then(|value| serde_json::to_string_pretty(&value));
    html! {
        @match indented_json {
            Ok(json) => {
                pre class="text-xs whitespace-pre-wrap wrap-anywhere" { (json) }
            }
            Err(_) => {
                pre class="text-xs whitespace-pre-wrap wrap-anywhere" { (String::from_utf8_lossy(payload)) }
                (render_raw_badge())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_work_is_shortened_copyable_and_marked_raw() {
        // A payload far past what a cell shows: the cell keeps its head and tail, the copy button
        // the whole of it.
        let payload = format!("{{{}}}", "x".repeat(10_000));

        let rendered = render_work(&TaskWork::Raw(payload.clone()), &WorkLinks::default()).into_string();

        let shown = format!("{{{}…{}}}", "x".repeat(23), "x".repeat(22));
        assert!(rendered.contains(&format!(">{shown}</span>")), "{rendered}");
        assert!(rendered.contains(&format!(r#"data-copy="{payload}""#)), "{rendered}");
        assert!(
            rendered.ends_with(r#" <span class="badge" data-variant="outline">raw</span>"#),
            "{rendered}"
        );
    }

    #[test]
    fn compaction_work_links_its_table_and_names_its_files() {
        let path = "s3://warehouse/logs/data/00000-0-input.parquet";
        let files = TaskWork::CompactFiles {
            table: "logs".to_string(),
            partition_key: "acme|2026-12-01".to_string(),
            files: vec![path.to_string()],
        };
        let manifest = TaskWork::CompactManifest {
            table: "spans".to_string(),
        };

        let files = render_work(&files, &WorkLinks::default()).into_string();
        let manifest = render_work(&manifest, &WorkLinks::default()).into_string();
        let nothing = render_work(&TaskWork::Nothing, &WorkLinks::default()).into_string();

        assert!(files.contains(r#"href="/catalog/icegate/logs""#), "{files}");
        assert!(files.contains("acme|2026-12-01"), "{files}");
        assert!(
            files.contains(&format!(r#"title="{path}">00000-0-input.parquet</span>"#)),
            "{files}"
        );
        assert!(files.contains(&format!(r#"data-copy="{path}""#)), "{files}");
        assert!(manifest.contains(r#"href="/catalog/icegate/spans""#), "{manifest}");
        assert!(nothing.contains(">nothing</span>"), "{nothing}");
    }

    /// Links for the logs shift job, the WAL holding `held_offsets`.
    fn build_logs_links(held_offsets: Vec<u64>) -> WorkLinks {
        WorkLinks {
            signal: WAL_SIGNALS.iter().find(|signal| signal.topic == "logs").copied(),
            held_offsets,
            history: None,
        }
    }

    #[test]
    fn shift_work_reads_as_runs_of_consecutive_segments() {
        let work = TaskWork::ShiftSegments {
            offsets: vec![7, 8, 9, 12, 13, 14, 20],
            files: Vec::new(),
        };
        // Held: one end of each run, and 8 and 13 inside runs, which are not shown on their own.
        let links = build_logs_links(vec![7, 8, 13, 14, 20]);

        let rendered = render_work(&work, &links).into_string();

        let render_linked_offset =
            |offset: u64| format!(r#"<a class="font-mono" href="/queue/logs/segments/{offset}">#{offset}</a>"#);
        let render_unlinked_offset = |offset: u64| format!(r#"<span class="font-mono">#{offset}</span>"#);
        let runs = format!(
            "{}–{}, {}–{}, {} of ",
            render_linked_offset(7),
            render_unlinked_offset(9),
            render_unlinked_offset(12),
            render_linked_offset(14),
            render_linked_offset(20)
        );
        assert!(rendered.contains(&runs), "{rendered}");
        assert!(rendered.contains(">7 segments<"), "{rendered}");
        assert!(!rendered.contains("#8<"), "{rendered}");
        assert!(!rendered.contains("#13<"), "{rendered}");
    }

    #[test]
    fn one_segment_reads_as_one_offset() {
        let work = TaskWork::ShiftSegments {
            offsets: vec![5],
            files: Vec::new(),
        };

        let rendered = render_work(&work, &build_logs_links(Vec::new())).into_string();

        assert!(
            rendered.contains(r#"<span class="font-mono">#5</span> of "#),
            "{rendered}"
        );
        assert!(rendered.contains(">1 segment<"), "{rendered}");
    }

    #[test]
    fn files_a_task_wrote_or_merged_are_listed_one_per_line() {
        let paths = vec![
            "s3://warehouse/logs/data/a.parquet".to_string(),
            "s3://warehouse/logs/data/b.parquet".to_string(),
        ];
        let shift = TaskWork::ShiftSegments {
            offsets: vec![1],
            files: paths.clone(),
        };
        let compaction = TaskWork::CompactFiles {
            table: "logs".to_string(),
            partition_key: "acme|2026-12-01".to_string(),
            files: paths,
        };

        for work in [shift, compaction] {
            let rendered = render_work(&work, &WorkLinks::default()).into_string();

            // Each name opens its own line, and no separator sits between two of them.
            assert!(
                rendered.contains(
                    r#"<div><span class="wrap-anywhere" title="s3://warehouse/logs/data/a.parquet">a.parquet</span>"#
                ),
                "{rendered}"
            );
            assert!(
                rendered.contains(
                    r#"<div><span class="wrap-anywhere" title="s3://warehouse/logs/data/b.parquet">b.parquet</span>"#
                ),
                "{rendered}"
            );
            assert!(!rendered.contains("</button>, "), "{rendered}");
            assert!(
                rendered.contains("2 files") || rendered.contains("2 input files"),
                "{rendered}"
            );
        }
    }

    #[test]
    fn payload_reads_as_indented_json_as_marked_raw_text_or_as_empty() {
        let empty_markup = render_payload(b"").into_string();
        // Keys in the order a `serde_json::Value` keeps them, so the case pins the indentation only.
        let json_markup = render_payload(br#"{"files":[1],"table":"logs"}"#).into_string();
        let raw_markup = render_payload(b"not json \xff").into_string();

        assert_eq!(empty_markup, r#"<p class="text-sm text-muted-foreground">empty</p>"#);
        assert_eq!(
            json_markup,
            "<pre class=\"text-xs whitespace-pre-wrap wrap-anywhere\">{\n  &quot;files&quot;: [\n    1\n  ],\n  \
             &quot;table&quot;: &quot;logs&quot;\n}</pre>"
        );
        assert_eq!(
            raw_markup,
            "<pre class=\"text-xs whitespace-pre-wrap wrap-anywhere\">not json \u{fffd}</pre> \
             <span class=\"badge\" data-variant=\"outline\">raw</span>"
        );
    }

    #[test]
    fn offsets_of_a_job_that_shifts_no_topic_are_not_linked() {
        let work = TaskWork::ShiftSegments {
            offsets: vec![7],
            files: Vec::new(),
        };

        let rendered = render_work(&work, &WorkLinks::default()).into_string();

        assert!(rendered.contains(r#"<span class="font-mono">#7</span>"#), "{rendered}");
        assert!(!rendered.contains("href"), "{rendered}");
    }
}
