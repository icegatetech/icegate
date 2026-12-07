//! One run's page (`/jobs/{service}/{job}/runs/{iteration}`): the run's own fields, its tasks in
//! the order they first started with what each worked on and the baggage it carries, and each
//! task's payloads.

use std::collections::{BTreeMap, HashMap, HashSet};

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, TimeDelta, Utc};
use iceberg::table::Table;
use icegate_common::job_baggage::{
    OffsetRange, SNAPSHOT_ID_KEY, TABLE_KEY, TRACE_ID_KEY, WAL_OFFSETS_KEY, WAL_SEGMENTS_KEY, WAL_TOPIC_KEY,
    parse_segment_count, parse_snapshot_id,
};
use icegate_common::{WAL_SIGNALS, icegate_table_ident};
use jobmanager::{JobCode, JobRun, TaskCode, TaskRun, Uuid};
use maud::{Markup, html};

use super::{
    ID_MAX_CHARS, LAST_ERROR_COLUMN, build_job_url, build_page, build_run_url, build_task_anchor, find_section,
    format_run_number, measure_read_budget, render_condition_badge, render_id, render_last_error,
};
use crate::catalog::web::{build_table_url, render_snapshot_reference, render_unlinked_snapshot_id};
use crate::jobs::{RunDetail, TaskWork, build_trace_link, describe_task_work, measure_execution};
use crate::queue::read::LINK_CHECK_TIMEOUT;
use crate::queue::web::{build_segment_url, build_topic_url};
use crate::server::AppState;
use crate::web::format::{
    ABSENT_VALUE, OptionalValue, format_count, format_duration, format_offset, format_timestamp, render_cell_label,
    render_file_name, render_long_value, render_raw_badge, render_shortened, render_time_and_age, truncate_middle,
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

/// Head of the column of the worker holding each task and its times, and that cell's label on a phone.
const EXECUTION_COLUMN: &str = "Execution";

/// Head of the column of each task's baggage, and that cell's label on a phone.
const BAGGAGE_COLUMN: &str = "Baggage";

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
    let rows: Vec<TaskRow<'_>> = tasks.iter().map(|task| TaskRow::from_task(task)).collect();
    let links = read_baggage_links(&state, &rows).await;
    let body = html! {
        (render_run_fields(&service, &code, &job_url, &run, now))
        h2 id=(TASKS_ANCHOR) class=(SECTION_HEADING_CLASS) { "Tasks" }
        (render_tasks(&run, &rows, &links, section.trace_link_template.as_deref(), now))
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
///
/// Tasks first started at one instant, and tasks never started, are ordered by code, then by id:
/// [`JobRun::tasks`] gives the tasks in no fixed order, so the page does not change between two
/// reads of one run.
fn order_by_first_start(run: &JobRun) -> Vec<&TaskRun> {
    let mut tasks: Vec<&TaskRun> = run.tasks().collect();
    // The key ends in the task id, unique within a run, so no two keys are equal and an unstable
    // sort gives one order. `false` sorts before `true`, so started tasks come first.
    tasks.sort_unstable_by_key(|task| {
        let first_start = find_first_start(task);
        (first_start.is_none(), first_start, task.code().as_str(), task.id())
    });
    tasks
}

/// One row of the task table: a task, what its payloads say it worked on, and its baggage.
struct TaskRow<'a> {
    task: &'a TaskRun,
    work: TaskWork,
    baggage: TaskBaggage,
}

impl<'a> TaskRow<'a> {
    fn from_task(task: &'a TaskRun) -> Self {
        Self {
            task,
            work: describe_task_work(task.code(), task.input(), task.output()),
            // `TaskRun::baggage` assembles a new map on every call, so each task's is read once.
            baggage: TaskBaggage::from_entries(task.baggage()),
        }
    }
}

/// A task's baggage as the page shows it: the entries of the `job_baggage` keys it reads, and
/// every other entry as stored.
#[derive(Debug, Default, PartialEq, Eq)]
struct TaskBaggage {
    /// The trace id of the task's latest execution ([`TRACE_ID_KEY`]), as stored.
    trace_id: Option<String>,
    /// The WAL segments the task read or committed.
    wal: Option<WalRange>,
    /// The table the task commits to ([`TABLE_KEY`]), as stored.
    table: Option<String>,
    /// The snapshot the task committed ([`SNAPSHOT_ID_KEY`]).
    snapshot_id: Option<i64>,
    /// Every entry not read into a field above, in key order: a key the page does not know, a
    /// value that does not read, and a WAL offset range or segment count without the entries
    /// it is read with.
    other_entries: BTreeMap<String, String>,
}

impl TaskBaggage {
    /// Sorts `entries`, a task's whole baggage, into the fields; each entry ends in one of them.
    fn from_entries(mut entries: BTreeMap<String, String>) -> Self {
        let trace_id = entries.remove(TRACE_ID_KEY);
        let table = entries.remove(TABLE_KEY);
        let snapshot_id = take_parsed_value(&mut entries, SNAPSHOT_ID_KEY, parse_snapshot_id);
        let offsets = entries
            .get(WAL_OFFSETS_KEY)
            .and_then(|value| OffsetRange::parse_baggage_value(value).ok());
        // A range names segments only with its topic; the count only describes a range.
        let wal = offsets.and_then(|offsets| {
            let topic = entries.remove(WAL_TOPIC_KEY)?;
            entries.remove(WAL_OFFSETS_KEY);
            let segment_count = take_parsed_value(&mut entries, WAL_SEGMENTS_KEY, parse_segment_count);
            Some(WalRange {
                topic,
                offsets,
                segment_count,
            })
        });
        Self {
            trace_id,
            wal,
            table,
            snapshot_id,
            other_entries: entries,
        }
    }

    /// Whether the task carries no baggage at all.
    fn is_empty(&self) -> bool {
        self.trace_id.is_none()
            && self.wal.is_none()
            && self.table.is_none()
            && self.snapshot_id.is_none()
            && self.other_entries.is_empty()
    }
}

/// The WAL segments a task's baggage names.
#[derive(Debug, PartialEq, Eq)]
struct WalRange {
    /// The topic ([`WAL_TOPIC_KEY`]), as stored.
    topic: String,
    /// The offsets from the first segment named to the last ([`WAL_OFFSETS_KEY`]).
    offsets: OffsetRange,
    /// How many segments the task reads within the range ([`WAL_SEGMENTS_KEY`]).
    segment_count: Option<usize>,
}

/// Removes `key` from `entries` and returns its value as `parse` reads it; a value `parse`
/// refuses stays in `entries`.
fn take_parsed_value<T, E>(
    entries: &mut BTreeMap<String, String>,
    key: &str,
    parse: impl FnOnce(&str) -> Result<T, E>,
) -> Option<T> {
    let value = parse(entries.get(key)?).ok()?;
    entries.remove(key);
    Some(value)
}

/// `topic` as a WAL signal names it, when it is one: only such a topic has queue pages, so no
/// other is listed or linked.
fn find_signal_topic(topic: &str) -> Option<&'static str> {
    WAL_SIGNALS
        .iter()
        .map(|signal| signal.topic)
        .find(|signal_topic| *signal_topic == topic)
}

/// What the baggage of a run's tasks links to, read beside the run: a link goes only to a target
/// this read found.
#[derive(Debug, Default)]
struct BaggageLinks<'a> {
    /// For each WAL signal's topic the baggage names, the offsets the WAL holds from the lowest
    /// first offset named, ascending; a topic whose listing failed or ran out is absent.
    held_offsets: HashMap<&'static str, Vec<u64>>,
    /// Each table the baggage names that loaded, by its name; one that failed or ran out is
    /// absent.
    tables: HashMap<&'a str, LinkedTable>,
}

impl BaggageLinks<'_> {
    /// The URL of the segment at `offset` of `topic`, when this read found the WAL holding it.
    fn find_segment_url(&self, topic: &str, offset: u64) -> Option<String> {
        let held_offsets = self.held_offsets.get(topic)?;
        held_offsets
            .binary_search(&offset)
            .is_ok()
            .then(|| build_segment_url(topic, offset))
    }
}

/// A table a task's baggage names, as loaded for the run page.
#[derive(Debug)]
struct LinkedTable {
    /// The table's page.
    url: String,
    /// The table, whose metadata says which snapshots it still holds.
    table: Table,
}

/// Read what the baggage of `rows` links to: one listing of each WAL signal's topic it names,
/// from the lowest first offset named, and one load of each table it names, all concurrently.
///
/// Each only decides what is linked, so each is bounded by [`LINK_CHECK_TIMEOUT`]: one that fails
/// or runs out leaves its segments, or its table and snapshots, unlinked rather than failing or
/// holding the page.
async fn read_baggage_links<'a>(state: &AppState, rows: &'a [TaskRow<'_>]) -> BaggageLinks<'a> {
    let mut lowest_offsets: HashMap<&'static str, u64> = HashMap::new();
    let mut table_names: HashSet<&'a str> = HashSet::new();
    for baggage in rows.iter().map(|row| &row.baggage) {
        if let Some(wal) = &baggage.wal
            && let Some(topic) = find_signal_topic(&wal.topic)
        {
            let first_offset = wal.offsets.first();
            lowest_offsets
                .entry(topic)
                .and_modify(|lowest_offset| *lowest_offset = (*lowest_offset).min(first_offset))
                .or_insert(first_offset);
        }
        if let Some(table_name) = &baggage.table {
            table_names.insert(table_name);
        }
    }
    // Inside each `async` block, `?` ends that block with `None`: a check that fails or runs out
    // adds no entry, and the others go on.
    let listings = lowest_offsets.into_iter().map(|(topic, lowest_offset)| async move {
        let listing = state.wal.list_segments_from(topic, lowest_offset, &state.shutdown);
        let segments = tokio::time::timeout(LINK_CHECK_TIMEOUT, listing).await.ok()?.ok()?;
        let held_offsets: Vec<u64> = segments.iter().map(|segment| segment.id.offset).collect();
        Some((topic, held_offsets))
    });
    let loads = table_names.into_iter().map(|table_name| async move {
        let ident = icegate_table_ident(table_name);
        let table = tokio::time::timeout(LINK_CHECK_TIMEOUT, state.catalog.load_table(&ident))
            .await
            .ok()?
            .ok()?;
        let url = build_table_url(&ident);
        Some((table_name, LinkedTable { url, table }))
    });
    let (topic_offsets, linked_tables) =
        futures::future::join(futures::future::join_all(listings), futures::future::join_all(loads)).await;
    BaggageLinks {
        held_offsets: topic_offsets.into_iter().flatten().collect(),
        tables: linked_tables.into_iter().flatten().collect(),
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
            dd { (format_count(run.tasks().count() as u64)) }
        }
    }
}

/// Renders `rows`, the tasks of `run`, in the order given.
///
/// A column per subject, what a reader comes for first: the task with what it waits for, its
/// condition with its attempts, its work, its last error, its execution - the worker holding it and its times,
/// listed in one cell - and its baggage. Below `sm` each task is a block of stacked cells
/// (`data-stack-rows` in `assets/app.css`), every cell opening with its column's label. Each
/// row's id is the anchor other jobs screens link the task by.
fn render_tasks(
    run: &JobRun,
    rows: &[TaskRow<'_>],
    links: &BaggageLinks<'_>,
    trace_link_template: Option<&str>,
    now: DateTime<Utc>,
) -> Markup {
    let codes: HashMap<Uuid, &TaskCode> = run.tasks().map(|task| (task.id(), task.code())).collect();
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
                        th { (BAGGAGE_COLUMN) }
                    }
                }
                tbody {
                    @for TaskRow { task, work, baggage } in rows {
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
                                (OptionalValue(run.condition(task.id(), now).map(render_condition_badge)))
                                div class="text-xs text-muted-foreground" {
                                    "attempt " (task.attempt()) "/" (task.max_attempts())
                                }
                            }
                            // Offsets, file names, errors and stored values wrap rather than
                            // widen the table.
                            td class="align-top whitespace-normal" {
                                (render_cell_label(WORK_COLUMN))
                                (render_work(work))
                            }
                            td class="align-top whitespace-normal" {
                                (render_cell_label(LAST_ERROR_COLUMN))
                                (render_last_error(task))
                            }
                            td class="align-top" {
                                (render_cell_label(EXECUTION_COLUMN))
                                (render_execution(task, now))
                            }
                            td class="align-top whitespace-normal" {
                                (render_cell_label(BAGGAGE_COLUMN))
                                (render_baggage(baggage, links, trace_link_template))
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Renders the worker holding `task` and when its current execution started, completed,
/// how long it took at `now`, and the deadline and lifetime deadline it runs under; a dash for
/// each it has not reached.
fn render_execution(task: &TaskRun, now: DateTime<Utc>) -> Markup {
    html! {
        dl class=(CELL_FIELDS_CLASS) {
            dt class="text-muted-foreground" { "held by" }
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

/// Renders WAL `offset`, linking to `segment_url` when there is one.
fn render_offset(offset: u64, segment_url: Option<&str>) -> Markup {
    html! {
        @if let Some(segment_url) = segment_url {
            a class="font-mono" href=(segment_url) { (format_offset(offset)) }
        } @else {
            span class="font-mono" { (format_offset(offset)) }
        }
    }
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
/// consecutive offsets: `#7–#9, #12`. Only the ends of a run are written; the offsets between
/// them are in the task's payload.
fn render_offset_runs(offsets: &[u64]) -> Markup {
    // `chunk_by` cuts the slice where two neighbours are not consecutive, so each chunk is one
    // run, never empty; it allocates nothing.
    let offset_runs = offsets.chunk_by(|lower, upper| lower.checked_add(1) == Some(*upper));
    html! {
        @for (position, offset_run) in offset_runs.enumerate() {
            @if position > 0 { ", " }
            @if let (Some(first_offset), Some(last_offset)) = (offset_run.first(), offset_run.last()) {
                (render_offset(*first_offset, None))
                @if last_offset != first_offset {
                    "–" (render_offset(*last_offset, None))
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

/// Renders what a task worked on, as [`describe_task_work`] decoded it, all as text: what the
/// task links to comes from its baggage ([`render_baggage`]).
///
/// A payload that did not decode is shown shortened to the console's long-text length with a
/// button that copies it whole, and marked `raw`, so it is never read as a decoded value.
fn render_work(work: &TaskWork) -> Markup {
    html! {
        @match work {
            TaskWork::ShiftSegments { offsets, files } => {
                div { (render_offset_runs(offsets)) }
                div class="text-muted-foreground" { (format_quantity(offsets.len(), "segment")) }
                @if !files.is_empty() {
                    div { "wrote " (format_quantity(files.len(), "file")) }
                    (render_file_names(files))
                }
            }
            TaskWork::Commit { last_offset } => {
                "up to " (render_offset(*last_offset, None))
            }
            TaskWork::CompactFiles { table, partition_key, files } => {
                div { "table " span class="font-mono" { (table) } }
                div { "partition " (render_long_value(partition_key)) }
                div { (format_quantity(files.len(), "input file")) }
                (render_file_names(files))
            }
            TaskWork::CompactManifest { table } => {
                "manifests of table " span class="font-mono" { (table) }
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

/// Renders a task's `baggage` as a list of labelled entries: the trace, the WAL segments, the
/// table and the snapshot it names, each linking where `links` found its target, then every
/// other entry as stored, labelled by its key. A dash when the task carries no baggage.
fn render_baggage(baggage: &TaskBaggage, links: &BaggageLinks<'_>, trace_link_template: Option<&str>) -> Markup {
    if baggage.is_empty() {
        return html! { (ABSENT_VALUE) };
    }
    let linked_table = baggage.table.as_deref().and_then(|table_name| links.tables.get(table_name));
    html! {
        dl class=(CELL_FIELDS_CLASS) {
            @if let Some(trace_id) = &baggage.trace_id {
                dt class="text-muted-foreground" { "trace" }
                dd { (render_trace_id(trace_id, trace_link_template)) }
            }
            @if let Some(wal) = &baggage.wal {
                dt class="text-muted-foreground" { "WAL" }
                dd { (render_wal_range(wal, links)) }
            }
            @if let Some(table_name) = &baggage.table {
                dt class="text-muted-foreground" { "table" }
                dd {
                    @if let Some(linked_table) = linked_table {
                        a class="font-mono" href=(linked_table.url) { (table_name) }
                    } @else {
                        span class="font-mono" { (table_name) }
                    }
                }
            }
            @if let Some(snapshot_id) = baggage.snapshot_id {
                dt class="text-muted-foreground" { "snapshot" }
                dd {
                    @if let Some(linked_table) = linked_table {
                        (render_snapshot_reference(linked_table.table.metadata(), &linked_table.url, snapshot_id))
                    } @else {
                        // No table was read to say whether it holds the snapshot.
                        (render_unlinked_snapshot_id(snapshot_id))
                    }
                }
            }
            @for (key, value) in &baggage.other_entries {
                dt class="text-muted-foreground" { (render_long_value(key)) }
                dd { (render_long_value(value)) }
            }
        }
    }
}

/// Renders `trace_id`, a task's recorded trace id, shortened as ids are, linking to the trace
/// through `template` when there is one and the id is a trace id ([`build_trace_link`]).
fn render_trace_id(trace_id: &str, template: Option<&str>) -> Markup {
    let link = template.and_then(|template| build_trace_link(template, trace_id));
    html! {
        span class="font-mono" { (render_shortened(trace_id, ID_MAX_CHARS, link.as_deref(), "trace id")) }
    }
}

/// Renders the WAL segments `wal` names: how many, when the baggage counts them, within the range
/// from its first offset to its last, each end linking to its segment where `links` found the
/// WAL holding it, and the topic, linking to its page when it is a WAL signal's.
fn render_wal_range(wal: &WalRange, links: &BaggageLinks<'_>) -> Markup {
    let (first_offset, last_offset) = (wal.offsets.first(), wal.offsets.last());
    let render_end = |offset: u64| render_offset(offset, links.find_segment_url(&wal.topic, offset).as_deref());
    html! {
        @if let Some(segment_count) = wal.segment_count {
            (format_quantity(segment_count, "segment")) " within "
        }
        (render_end(first_offset))
        @if last_offset != first_offset {
            "–" (render_end(last_offset))
        }
        " of "
        @if let Some(topic) = find_signal_topic(&wal.topic) {
            a href=(build_topic_url(topic)) { (topic) }
        } @else {
            (render_long_value(&wal.topic))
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

        let rendered = render_work(&TaskWork::Raw(payload.clone())).into_string();

        let shown = format!("{{{}…{}}}", "x".repeat(23), "x".repeat(22));
        assert!(rendered.contains(&format!(">{shown}</span>")), "{rendered}");
        assert!(rendered.contains(&format!(r#"data-copy="{payload}""#)), "{rendered}");
        assert!(
            rendered.ends_with(r#" <span class="badge" data-variant="outline">raw</span>"#),
            "{rendered}"
        );
    }

    #[test]
    fn compaction_work_names_its_table_and_files_unlinked() {
        let path = "s3://warehouse/logs/data/00000-0-input.parquet";
        let files = TaskWork::CompactFiles {
            table: "logs".to_string(),
            partition_key: "acme|2026-12-01".to_string(),
            files: vec![path.to_string()],
        };
        let manifest = TaskWork::CompactManifest {
            table: "spans".to_string(),
        };

        let files = render_work(&files).into_string();
        let manifest = render_work(&manifest).into_string();
        let nothing = render_work(&TaskWork::Nothing).into_string();

        assert!(
            files.contains(r#"<div>table <span class="font-mono">logs</span></div>"#),
            "{files}"
        );
        assert!(files.contains("acme|2026-12-01"), "{files}");
        assert!(
            files.contains(&format!(r#"title="{path}">00000-0-input.parquet</span>"#)),
            "{files}"
        );
        assert!(files.contains(&format!(r#"data-copy="{path}""#)), "{files}");
        assert!(!files.contains("href"), "{files}");
        assert_eq!(manifest, r#"manifests of table <span class="font-mono">spans</span>"#);
        assert!(nothing.contains(">nothing</span>"), "{nothing}");
    }

    #[test]
    fn shift_work_reads_as_runs_of_consecutive_segments_unlinked() {
        let work = TaskWork::ShiftSegments {
            offsets: vec![7, 8, 9, 12, 13, 14, 20],
            files: Vec::new(),
        };

        let rendered = render_work(&work).into_string();

        let render_unlinked_offset = |offset: u64| format!(r#"<span class="font-mono">#{offset}</span>"#);
        let runs = format!(
            "<div>{}–{}, {}–{}, {}</div>",
            render_unlinked_offset(7),
            render_unlinked_offset(9),
            render_unlinked_offset(12),
            render_unlinked_offset(14),
            render_unlinked_offset(20)
        );
        assert!(rendered.contains(&runs), "{rendered}");
        assert!(rendered.contains(">7 segments<"), "{rendered}");
        assert!(!rendered.contains("#8<"), "{rendered}");
        assert!(!rendered.contains("#13<"), "{rendered}");
        assert!(!rendered.contains("href"), "{rendered}");
    }

    #[test]
    fn one_segment_reads_as_one_offset() {
        let work = TaskWork::ShiftSegments {
            offsets: vec![5],
            files: Vec::new(),
        };

        let rendered = render_work(&work).into_string();

        assert!(
            rendered.contains(r#"<div><span class="font-mono">#5</span></div>"#),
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
            let rendered = render_work(&work).into_string();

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

    /// `entries` as a map of baggage entries, the form a task's baggage is read in.
    fn build_entries(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    /// A task's baggage of `entries`, keyed as stored.
    fn build_baggage(entries: &[(&str, &str)]) -> TaskBaggage {
        TaskBaggage::from_entries(build_entries(entries))
    }

    #[test]
    fn baggage_reads_the_entries_of_its_keys_and_keeps_the_rest_as_stored() {
        let baggage = build_baggage(&[
            ("icegate.trace.id", "4bf92f3577b34da6a3ce929d0e0e4736"),
            ("icegate.wal.topic", "logs"),
            ("icegate.wal.offsets", "120472-120609"),
            ("icegate.wal.segments", "136"),
            ("icegate.table", "logs"),
            ("icegate.snapshot.id", "4242"),
            ("x.custom", "v"),
        ]);

        assert_eq!(
            baggage,
            TaskBaggage {
                trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".to_string()),
                wal: Some(WalRange {
                    topic: "logs".to_string(),
                    offsets: OffsetRange::new(120_472, 120_609).expect("first precedes last"),
                    segment_count: Some(136),
                }),
                table: Some("logs".to_string()),
                snapshot_id: Some(4242),
                other_entries: build_entries(&[("x.custom", "v")]),
            }
        );
    }

    #[test]
    fn baggage_keeps_an_entry_it_cannot_read_as_stored() {
        let cases: [(&[(&str, &str)], &[(&str, &str)]); 7] = [
            // Not a range, or one that ends before it starts: the topic has no range to name.
            (
                &[("icegate.wal.topic", "logs"), ("icegate.wal.offsets", "7-x")],
                &[("icegate.wal.offsets", "7-x"), ("icegate.wal.topic", "logs")],
            ),
            (
                &[("icegate.wal.topic", "logs"), ("icegate.wal.offsets", "9-7")],
                &[("icegate.wal.offsets", "9-7"), ("icegate.wal.topic", "logs")],
            ),
            // A range without its topic names no segments.
            (&[("icegate.wal.offsets", "7-9")], &[("icegate.wal.offsets", "7-9")]),
            // A count without a range counts nothing.
            (&[("icegate.wal.segments", "3")], &[("icegate.wal.segments", "3")]),
            (
                &[("icegate.snapshot.id", "latest")],
                &[("icegate.snapshot.id", "latest")],
            ),
            // A sign the writers never put is not read as one.
            (&[("icegate.snapshot.id", "+4242")], &[("icegate.snapshot.id", "+4242")]),
            (&[("x.custom", "v")], &[("x.custom", "v")]),
        ];

        for (entries, expected_other_entries) in cases {
            let baggage = build_baggage(entries);

            assert_eq!(
                baggage,
                TaskBaggage {
                    other_entries: build_entries(expected_other_entries),
                    ..TaskBaggage::default()
                },
                "{entries:?}"
            );
        }
        for count in ["three", "+3"] {
            let unreadable_count = build_baggage(&[
                ("icegate.wal.topic", "logs"),
                ("icegate.wal.offsets", "7-9"),
                ("icegate.wal.segments", count),
            ]);
            assert_eq!(unreadable_count.wal.and_then(|wal| wal.segment_count), None, "{count}");
            assert_eq!(
                unreadable_count.other_entries,
                build_entries(&[("icegate.wal.segments", count)]),
                "{count}"
            );
        }
    }

    /// Links that found the WAL holding `held_offsets` of the logs topic.
    fn build_logs_links(held_offsets: Vec<u64>) -> BaggageLinks<'static> {
        BaggageLinks {
            held_offsets: HashMap::from([("logs", held_offsets)]),
            tables: HashMap::new(),
        }
    }

    #[test]
    fn wal_range_counts_its_segments_and_links_each_held_end() {
        let one_segment = WalRange {
            topic: "logs".to_string(),
            offsets: OffsetRange::new(7, 7).expect("one offset"),
            segment_count: Some(1),
        };
        let run = WalRange {
            topic: "logs".to_string(),
            offsets: OffsetRange::new(7, 9).expect("first precedes last"),
            segment_count: None,
        };
        let links = build_logs_links(vec![7, 8]);

        let one_segment = render_wal_range(&one_segment, &links).into_string();
        let run = render_wal_range(&run, &links).into_string();

        assert_eq!(
            one_segment,
            r#"1 segment within <a class="font-mono" href="/queue/logs/segments/7">#7</a> of <a href="/queue/logs">logs</a>"#
        );
        assert_eq!(
            run,
            r#"<a class="font-mono" href="/queue/logs/segments/7">#7</a>–<span class="font-mono">#9</span> of <a href="/queue/logs">logs</a>"#
        );
    }

    #[test]
    fn wal_range_of_a_topic_no_signal_reads_is_not_linked() {
        let wal = WalRange {
            topic: "audit".to_string(),
            offsets: OffsetRange::new(7, 7).expect("one offset"),
            segment_count: None,
        };
        let links = BaggageLinks {
            held_offsets: HashMap::from([("logs", vec![7])]),
            tables: HashMap::new(),
        };

        let rendered = render_wal_range(&wal, &links).into_string();

        assert_eq!(
            rendered,
            r#"<span class="font-mono">#7</span> of <span class="wrap-anywhere" title="audit">audit</span>"#
        );
    }

    #[test]
    fn trace_id_links_only_through_a_template_and_only_a_trace_id() {
        let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
        #[allow(
            clippy::literal_string_with_formatting_args,
            reason = "the placeholder is the console's template syntax, not a format argument"
        )]
        let template = "https://grafana.test/explore?trace={trace_id}";

        let linked = render_trace_id(trace_id, Some(template)).into_string();
        let without_template = render_trace_id(trace_id, None).into_string();
        let not_a_trace_id = render_trace_id("not-a-trace", Some(template)).into_string();

        assert!(
            linked.contains(&format!(
                r#"<a href="https://grafana.test/explore?trace={trace_id}"><span class="wrap-anywhere" title="{trace_id}">"#
            )),
            "{linked}"
        );
        assert!(linked.contains(&format!(r#"data-copy="{trace_id}""#)), "{linked}");
        assert!(!without_template.contains("href"), "{without_template}");
        assert!(
            without_template.contains(&format!(r#"title="{trace_id}""#)),
            "{without_template}"
        );
        assert!(!not_a_trace_id.contains("href"), "{not_a_trace_id}");
        assert!(not_a_trace_id.contains(r#"title="not-a-trace""#), "{not_a_trace_id}");
    }

    #[test]
    fn task_without_baggage_reads_as_a_dash() {
        let rendered = render_baggage(&TaskBaggage::default(), &BaggageLinks::default(), None).into_string();

        assert_eq!(rendered, ABSENT_VALUE);
    }

    #[test]
    fn snapshot_without_a_table_read_is_shown_unlinked() {
        // No table named, and a table named that was not read: neither says whether it holds
        // the snapshot, so neither links nor marks it gone.
        let without_table = build_baggage(&[("icegate.snapshot.id", "4242")]);
        let table_not_read = build_baggage(&[("icegate.table", "logs"), ("icegate.snapshot.id", "4242")]);

        for baggage in [without_table, table_not_read] {
            let rendered = render_baggage(&baggage, &BaggageLinks::default(), None).into_string();

            assert!(
                rendered.contains(
                    r#"<dt class="text-muted-foreground">snapshot</dt><dd><span class="font-mono"><span class="wrap-anywhere" title="4242">4242</span></span></dd>"#
                ),
                "{rendered}"
            );
            assert!(!rendered.contains("href"), "{rendered}");
        }
    }
}
