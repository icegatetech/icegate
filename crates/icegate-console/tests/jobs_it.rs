//! The jobs screens at their HTTP boundary, over job state a real jobmanager pool wrote into an
//! S3-compatible store.
//!
//! Every case starts its own store container, so the cases run in parallel without sharing a
//! bucket. The pools are the writers; the console under test only lists and reads.

// Test setup `expect`s on steps that cannot fail in a healthy run.
#![allow(clippy::expect_used)]

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use chrono::{TimeDelta, Utc};
use futures::{StreamExt, TryStreamExt};
use http_body_util::BodyExt;
use icegate_common::job_baggage::{
    SNAPSHOT_ID_KEY, TABLE_KEY, TraceStartBaggage, WAL_OFFSETS_KEY, WAL_SEGMENTS_KEY, WAL_TOPIC_KEY,
};
use icegate_common::job_payload::{CommitInput, SegmentToRead, ShiftInput, ShiftOutput};
use icegate_common::jobs_storage::JobsStorageConfig;
use icegate_common::testing::{S3TestContainer, create_s3_bucket, create_s3_object_store};
use icegate_common::{LOGS_TABLE, icegate_table_ident};
use icegate_console::config::{JobServiceConfig, JobsConfig};
use icegate_console::jobs::find_culprit;
use icegate_console::jobs::web::JobsSection;
use icegate_console::queue::read::LINK_CHECK_TIMEOUT;
use icegate_console::server::{REQUEST_TIMEOUT, build_router};
use jobmanager::{
    Baggage, DependencyTolerance, Error as JobError, JobCode, JobRun, JobStateReader, JobStatus, JobsManager,
    JobsManagerBuilder, JobsManagerHandle, MetricsSink, NoopMetrics, TaskCondition, TaskDefinition, TaskExecutor,
    TaskOutcome, task_fn,
};
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, memory::InMemory};
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

/// Bucket every case's pools keep their job state in.
const JOBS_BUCKET: &str = "jobs";

/// Deadline of a task that completes or refuses at once: far longer than any case runs, so no
/// deadline expires under a case that does not ask for it.
const TASK_TIMEOUT: Duration = Duration::from_secs(30);

/// Deadline of a task a case holds while it reads: its deadline and its lifetime both outlast the
/// moments a case judges the run at, up to [`JUDGED_LATER`].
const HELD_TASK_TIMEOUT: Duration = Duration::from_hours(2);

/// How far past a task's start a case judges a run when it needs one execution to have run
/// longer than any other: within [`HELD_TASK_TIMEOUT`], so the held task is still running.
const JUDGED_LATER: TimeDelta = TimeDelta::hours(1);

/// Longest a case waits for a pool, the cleaner or the router; only a hang reaches it.
const WAIT_LIMIT: Duration = Duration::from_secs(60);

/// The trace link template of the trace case: `{trace_id}` stands for the recorded id.
#[allow(
    clippy::literal_string_with_formatting_args,
    reason = "the placeholder is the console's template syntax, not a format argument"
)]
const TRACE_LINK_TEMPLATE: &str = "https://grafana.test/explore?trace={trace_id}";

/// What a refusing executor fails its task with, which the pages must show.
const REFUSAL: &str = "the merge was refused on purpose";

/// One store container per case, with [`JOBS_BUCKET`] created.
struct JobStore {
    container: S3TestContainer,
}

impl JobStore {
    async fn start() -> Self {
        let container = S3TestContainer::start().await.expect("store container starts");
        create_s3_bucket(container.endpoint(), JOBS_BUCKET)
            .await
            .expect("jobs bucket is created");
        Self { container }
    }

    fn endpoint(&self) -> &str {
        self.container.endpoint()
    }

    /// Job state under `prefix` of [`JOBS_BUCKET`], reached at the store itself.
    fn storage(&self, prefix: &str) -> JobsStorageConfig {
        self.storage_at(self.endpoint(), JOBS_BUCKET, prefix)
    }

    /// Job state under `prefix` of `bucket`, reached at `endpoint`.
    fn storage_at(&self, endpoint: &str, bucket: &str, prefix: &str) -> JobsStorageConfig {
        let mut storage = JobsStorageConfig::with_default_prefix(prefix);
        storage.endpoint = Some(endpoint.to_string());
        storage.bucket = bucket.to_string();
        storage.access_key_id = Some(self.container.username().to_string());
        storage.secret_access_key = Some(self.container.password().to_string());
        storage
    }

    fn object_store(&self) -> Arc<dyn ObjectStore> {
        create_s3_object_store(self.endpoint(), JOBS_BUCKET).expect("object store over the jobs bucket")
    }
}

/// A pool over `storage` with `workers` workers, reporting to `metrics`, running the jobs
/// `describe` adds; started.
async fn start_pool(
    storage: &JobsStorageConfig,
    workers: usize,
    metrics: Arc<dyn MetricsSink>,
    describe: impl FnOnce(JobsManagerBuilder) -> JobsManagerBuilder,
) -> JobsManagerHandle {
    let builder = JobsManager::builder()
        .s3(storage.to_s3_config().expect("storage converts"))
        .no_cache()
        .workers(workers)
        .poll_interval(Duration::from_millis(20))
        .metrics(metrics);
    describe(builder)
        .build()
        .await
        .expect("pool builds")
        .start()
        .expect("pool starts")
}

/// Waits until the pool has run every iteration `job` is limited to.
async fn wait_for_job(pool: &JobsManagerHandle, job: &str) {
    tokio::time::timeout(WAIT_LIMIT, pool.wait_for_job_completion(&JobCode::new(job)))
        .await
        .expect("the job finishes within the wait limit")
        .expect("the pool reports the job's end");
}

/// Runs `job` once over `storage` on one worker: one task that completes at once.
async fn run_completed_job(storage: &JobsStorageConfig, job: &str) {
    let pool = start_pool(storage, 1, Arc::new(NoopMetrics), |builder| {
        builder.job(job, |job| {
            job.add_task(TaskDefinition::new("work", TASK_TIMEOUT), complete_at_once());
            job.max_iterations(1);
        })
    })
    .await;
    wait_for_job(&pool, job).await;
    pool.shutdown().await.expect("pool stops");
}

fn complete_at_once() -> Arc<dyn TaskExecutor> {
    task_fn(|_ctx| async { Ok(TaskOutcome::empty()) })
}

fn refuse_every_time() -> Arc<dyn TaskExecutor> {
    task_fn(|_ctx| async { Err(JobError::Other(REFUSAL.to_string()).into()) })
}

/// Runs `job` once over `storage` on one worker: one task, `work`, whose definition carries
/// `definition_entries` as its baggage and whose execution sets `execution_entries` in its own,
/// as a service's task records what it read before it runs and what it committed after.
async fn run_job_with_baggage(
    storage: &JobsStorageConfig,
    job: &str,
    definition_entries: &[(&str, &str)],
    execution_entries: Vec<(&'static str, String)>,
) {
    let mut definition_baggage = Baggage::new();
    for (key, value) in definition_entries {
        definition_baggage
            .insert(*key, *value)
            .expect("the entry is within the baggage limits");
    }
    let execution_entries = Arc::new(execution_entries);
    let recording = task_fn(move |ctx| {
        let execution_entries = Arc::clone(&execution_entries);
        async move {
            let mut execution_baggage = Baggage::new();
            for (key, value) in execution_entries.iter() {
                execution_baggage
                    .insert(*key, value.as_str())
                    .expect("the entry is within the baggage limits");
            }
            ctx.extend_task_baggage(execution_baggage)?;
            Ok(TaskOutcome::empty())
        }
    });
    let pool = start_pool(storage, 1, Arc::new(NoopMetrics), |builder| {
        builder.job(job, |job| {
            job.add_task(
                TaskDefinition::new("work", TASK_TIMEOUT).with_baggage(definition_baggage),
                recording,
            );
            job.max_iterations(1);
        })
    })
    .await;
    wait_for_job(&pool, job).await;
    pool.shutdown().await.expect("pool stops");
}

/// A task executor that holds its task until the case releases it, ignoring its token: a task
/// that stays running, or runs past its deadline, while the case reads.
struct HeldTask {
    is_started: watch::Sender<bool>,
    release: Notify,
}

impl HeldTask {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            is_started: watch::Sender::new(false),
            release: Notify::new(),
        })
    }

    fn executor(self: &Arc<Self>) -> Arc<dyn TaskExecutor> {
        let held_task = Arc::clone(self);
        task_fn(move |_ctx| {
            let held_task = Arc::clone(&held_task);
            async move {
                held_task.is_started.send_replace(true);
                held_task.release.notified().await;
                Ok(TaskOutcome::empty())
            }
        })
    }

    async fn wait_until_started(&self) {
        let mut receiver = self.is_started.subscribe();
        tokio::time::timeout(WAIT_LIMIT, receiver.wait_for(|is_started| *is_started))
            .await
            .expect("the held task starts within the wait limit")
            .expect("the gate lives");
    }

    fn release(&self) {
        // A permit is stored when the executor is not waiting yet, so a release is never lost.
        self.release.notify_one();
    }
}

/// Pause between two reads of a case waiting for stored state to change.
const POLL_PAUSE: Duration = Duration::from_millis(50);

/// The newest run of `job` under `storage`, read the way the console reads it; `None` before the
/// pool stored one.
async fn read_newest_run(storage: &JobsStorageConfig, job: &str) -> Option<JobRun> {
    let reader = JobStateReader::s3(storage.to_s3_config().expect("storage converts"))
        .await
        .expect("reader reaches the store");
    let cancel = CancellationToken::new();
    let code = JobCode::new(job);
    let iterations = reader.list_iterations(&code, &cancel).await.expect("iterations list");
    let newest_iteration = iterations.first()?;
    reader
        .read_iteration(&code, newest_iteration, &cancel)
        .await
        .expect("the run reads")
}

/// Rewrites the tasks of the one state object `store` keeps under `job_prefix` with `edit_tasks`,
/// so a case can give its run a state no pool writes on demand, such as tasks started at one
/// instant. The cases' pools write JSON, the codec [`JobsStorageConfig::with_default_prefix`]
/// picks.
async fn rewrite_stored_tasks(
    store: &JobStore,
    job_prefix: &str,
    edit_tasks: impl FnOnce(&mut Vec<serde_json::Value>),
) {
    let object_store = store.object_store();
    let keys = list_state_objects(object_store.as_ref(), job_prefix).await;
    let [key] = keys.as_slice() else {
        panic!("one state object under {job_prefix}, got {keys:?}");
    };
    let state_bytes = object_store
        .get(key)
        .await
        .expect("the state object reads")
        .bytes()
        .await
        .expect("the state object's body reads");
    let mut state: serde_json::Value = serde_json::from_slice(&state_bytes).expect("the state object is JSON");
    edit_tasks(state["tasks"].as_array_mut().expect("the state holds its tasks"));
    let rewritten_state = serde_json::to_vec(&state).expect("the state serializes");
    object_store
        .put(key, rewritten_state.into())
        .await
        .expect("the rewritten state is written back");
}

/// The keys of the state objects `object_store` keeps under `job_prefix`.
async fn list_state_objects(object_store: &dyn ObjectStore, job_prefix: &str) -> Vec<StorePath> {
    object_store
        .list(Some(&StorePath::from(job_prefix)))
        .map_ok(|object| object.location)
        .try_collect()
        .await
        .expect("the job's state objects list")
}

/// The one state object `store` keeps under `job_prefix`, captured once the newest run of `job`
/// under `storage` reads as one `is_ready` accepts: its key, and its body as the pool wrote it.
///
/// The body is that of the version the run was read from: the object's version is the same before
/// and after the run is read. A case writes the body back once its pool has stopped, because a
/// shutdown cancels the save of an execution it interrupts, so a retry the pool started after the
/// capture can stay stored as running.
async fn capture_state_object(
    store: &JobStore,
    storage: &JobsStorageConfig,
    job_prefix: &str,
    job: &str,
    is_ready: impl Fn(&JobRun) -> bool + Send + Sync,
) -> (StorePath, PutPayload) {
    let object_store = store.object_store();
    tokio::time::timeout(WAIT_LIMIT, async {
        loop {
            if let [key] = list_state_objects(object_store.as_ref(), job_prefix).await.as_slice() {
                let state = object_store.get(key).await.expect("the state object reads");
                let read_version = state.meta.e_tag.clone().expect("the store names each version of an object");
                let state_body = state.bytes().await.expect("the state object's body reads");
                if let Some(run) = read_newest_run(storage, job).await
                    && is_ready(&run)
                    && object_store.head(key).await.expect("the state object is described").e_tag == Some(read_version)
                {
                    return (key.clone(), PutPayload::from(state_body));
                }
            }
            tokio::time::sleep(POLL_PAUSE).await;
        }
    })
    .await
    .expect("the run reaches the awaited state within the wait limit")
}

/// Waits until the newest run of `job` under `storage` is one `is_ready` accepts, and returns it.
async fn wait_for_run(
    storage: &JobsStorageConfig,
    job: &str,
    is_ready: impl Fn(&JobRun) -> bool + Send + Sync,
) -> JobRun {
    tokio::time::timeout(WAIT_LIMIT, async {
        loop {
            if let Some(run) = read_newest_run(storage, job).await
                && is_ready(&run)
            {
                return run;
            }
            tokio::time::sleep(POLL_PAUSE).await;
        }
    })
    .await
    .expect("the run reaches the awaited state within the wait limit")
}

/// How many of `run`'s tasks coded `code` have started.
fn count_started(run: &JobRun, code: &str) -> usize {
    run.tasks()
        .filter(|task| task.code().as_str() == code && task.started_at().is_some())
        .count()
}

/// How many runs of `job` the store keeps under `storage`.
async fn count_kept_runs(storage: &JobsStorageConfig, job: &str) -> usize {
    let reader = JobStateReader::s3(storage.to_s3_config().expect("storage converts"))
        .await
        .expect("reader reaches the store");
    reader
        .list_iterations(&JobCode::new(job), &CancellationToken::new())
        .await
        .expect("iterations list")
        .len()
}

/// The jobs section over `services`, each `(label, storage)`, none of them the shift service.
async fn connect_section(services: Vec<(&str, JobsStorageConfig)>, trace_link_template: Option<&str>) -> JobsSection {
    connect_section_with_shift(services, trace_link_template, None).await
}

/// The jobs section over `services`, each `(label, storage)`, with `shift_service` the label of
/// the one that keeps the signals' shift jobs.
async fn connect_section_with_shift(
    services: Vec<(&str, JobsStorageConfig)>,
    trace_link_template: Option<&str>,
    shift_service: Option<&str>,
) -> JobsSection {
    let config = JobsConfig {
        services: services
            .into_iter()
            .map(|(label, storage)| JobServiceConfig {
                label: label.to_string(),
                storage,
            })
            .collect(),
        trace_link_template: trace_link_template.map(str::to_string),
        shift_service: shift_service.map(str::to_string),
    };
    JobsSection::connect(&config).await.expect("the section's config is valid")
}

/// A router over a fresh catalog, an empty in-memory WAL and `jobs`.
struct Console {
    router: axum::Router,
    wal: Arc<InMemory>,
    catalog: support::CatalogFixture,
    // Holds the static directory until the console drops.
    _static_dir: tempfile::TempDir,
}

impl Console {
    async fn start(jobs: Option<JobsSection>) -> Self {
        Self::start_bounded(jobs, REQUEST_TIMEOUT).await
    }

    /// A console whose screens give up after `request_timeout`.
    async fn start_bounded(jobs: Option<JobsSection>, request_timeout: Duration) -> Self {
        let wal = Arc::new(InMemory::new());
        Self::start_over(jobs, Arc::clone(&wal), wal, request_timeout).await
    }

    /// A console whose WAL listings never answer, giving up after `request_timeout`.
    async fn start_with_stalled_wal_listings(jobs: Option<JobsSection>, request_timeout: Duration) -> Self {
        let wal = Arc::new(InMemory::new());
        let stalling_store = Arc::new(support::StallingStore::new(
            Arc::clone(&wal) as Arc<dyn ObjectStore>,
            support::StalledCalls::Listings,
        ));
        Self::start_over(jobs, wal, stalling_store, request_timeout).await
    }

    /// `wal` is the in-memory WAL cases write segments to; `wal_read` is what the console reads,
    /// which is `wal` itself unless a case wraps it.
    async fn start_over(
        jobs: Option<JobsSection>,
        wal: Arc<InMemory>,
        wal_read: Arc<dyn ObjectStore>,
        request_timeout: Duration,
    ) -> Self {
        let catalog = support::build_catalog().await.expect("catalog fixture");
        let mut state = support::build_app_state(&catalog.catalog, wal_read).expect("app state");
        state.jobs = jobs;
        state.request_timeout = request_timeout;
        let static_dir = tempfile::tempdir().expect("temp dir");
        let router = build_router(state, static_dir.path());
        Self {
            router,
            wal,
            catalog,
            _static_dir: static_dir,
        }
    }

    async fn request(&self, path: &str) -> Response {
        let request = axum::http::Request::get(path).body(Body::empty()).expect("request builds");
        tokio::time::timeout(WAIT_LIMIT, self.router.clone().oneshot(request))
            .await
            .expect("the router answers within the wait limit")
            .expect("router is infallible")
    }

    async fn get(&self, path: &str) -> (StatusCode, String) {
        let response = self.request(path).await;
        let status = response.status();
        let body = response.into_body().collect().await.expect("body collects").to_bytes();
        (status, String::from_utf8(body.to_vec()).expect("body is UTF-8"))
    }
}

/// The table row of `body` that holds `marker`.
fn extract_row<'a>(body: &'a str, marker: &str) -> &'a str {
    let at = body.find(marker).unwrap_or_else(|| panic!("{marker} is on the page: {body}"));
    let start = body[..at].rfind("<tr").expect("the marker is inside a row");
    let end = at + body[at..].find("</tr>").expect("the row closes");
    &body[start..end]
}

/// The row group of `body` the service labelled `label` heads.
fn extract_service_group<'a>(body: &'a str, label: &str) -> &'a str {
    let heading = format!(r#"scope="rowgroup">{label}</th>"#);
    let at = body.find(&heading).unwrap_or_else(|| panic!("{label} heads a group: {body}"));
    let start = body[..at].rfind("<tbody").expect("the heading is inside a group");
    let end = at + body[at..].find("</tbody>").expect("the group closes");
    &body[start..end]
}

/// The task codes of a run page's task table, in page order.
fn collect_task_codes(body: &str) -> Vec<&str> {
    let table_start = body.find(r#"id="tasks""#).expect("the run page has a task table");
    let table = &body[table_start..];
    let table = &table[..table.find("</table>").expect("the task table closes")];
    let code_start = r#"<span class="font-mono">"#;
    table
        .match_indices(r#"<tr id="task-"#)
        .map(|(row, _)| {
            let cell = &table[row..];
            let code = &cell[cell.find(code_start).expect("the row names its task") + code_start.len()..];
            &code[..code.find('<').expect("the code closes")]
        })
        .collect()
}

/// The heads of a run page's task table, in page order.
fn collect_task_table_heads(body: &str) -> Vec<&str> {
    let table_start = body.find(r#"id="tasks""#).expect("the run page has a task table");
    let head = &body[table_start..];
    let head = &head[..head.find("</thead>").expect("the task table has a head")];
    head.split("<th>")
        .skip(1)
        .map(|cell| &cell[..cell.find("</th>").expect("the head cell closes")])
        .collect()
}

#[tokio::test]
async fn run_page_stacks_each_task_with_every_field_labelled() {
    // Six columns fit a laptop's panel; on a phone each task is a block of labelled cells.
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "steady").await;
    let console = Console::start(Some(connect_section(vec![("shift", shift)], None).await)).await;

    let (status, body) = console.get("/jobs/shift/steady/runs/1").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let tasks = &body[body.find(r#"id="tasks""#).expect("the run page has a task table")..];
    assert!(
        tasks.starts_with(r#"id="tasks" class="#)
            && tasks.contains(r#"<div class="table-container" data-stack-rows><table class="table">"#),
        "{body}"
    );
    let heads = collect_task_table_heads(&body);
    assert_eq!(
        heads,
        ["Task", "Condition", "Worked on", "Last error", "Execution", "Baggage"],
        "{body}"
    );
    let row = extract_row(&body, ">work</span>");
    for head in heads {
        assert!(
            row.contains(&format!(r#"sm:hidden">{head}</div>"#)),
            "the {head} cell is labelled on a phone: {row}"
        );
    }
    for field in [
        ">attempt 1/",
        ">held by</dt>",
        ">started</dt>",
        ">completed</dt>",
        ">duration</dt>",
        ">deadline</dt>",
        ">lifetime deadline</dt>",
    ] {
        assert!(row.contains(field), "{field}: {row}");
    }
    assert!(
        body.contains("<dt>Task count</dt>"),
        "the count reads apart from the Tasks heading: {body}"
    );
}

#[tokio::test]
async fn jobs_page_lists_each_service_and_job_with_health() {
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    let compaction = store.storage("compaction-state");
    run_completed_job(&shift, "steady").await;
    let flaky_pool = start_pool(&compaction, 1, Arc::new(NoopMetrics), |builder| {
        builder.job("flaky", |job| {
            job.add_task(
                TaskDefinition::new("merge", TASK_TIMEOUT).with_max_attempts(3),
                refuse_every_time(),
            );
            job.max_iterations(1);
        })
    })
    .await;
    let (state_key, pool_written_state) =
        capture_state_object(&store, &compaction, "compaction-state/flaky", "flaky", |run| {
            is_retry_pending(run, "merge")
        })
        .await;
    flaky_pool.shutdown().await.expect("pool stops");
    store
        .object_store()
        .put(&state_key, pool_written_state)
        .await
        .expect("the captured state is written back");
    let console = Console::start(Some(
        connect_section(vec![("shift", shift), ("compaction", compaction)], None).await,
    ))
    .await;

    let (status, body) = console.get("/jobs").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains(r#"href="/jobs" aria-current="page""#), "{body}");
    let steady_row = extract_row(&body, r#"href="/jobs/shift/steady""#);
    assert!(steady_row.contains(">ok</span>"), "{steady_row}");
    assert!(
        steady_row.contains(r#"href="/jobs/shift/steady/runs/1""#),
        "{steady_row}"
    );
    let flaky_row = extract_row(&body, r#"href="/jobs/compaction/flaky""#);
    assert!(flaky_row.contains(">retrying</span>"), "{flaky_row}");
    assert!(
        flaky_row.contains(">merge</a>"),
        "the refused task is named: {flaky_row}"
    );
    assert!(flaky_row.contains(REFUSAL), "the refusal is shown: {flaky_row}");
    assert!(
        extract_service_group(&body, "shift").contains("steady"),
        "each job sits in its service's group: {body}"
    );
    assert!(extract_service_group(&body, "compaction").contains("flaky"), "{body}");
}

/// Builds a shift-shaped job, `code`: a plan that creates two shift tasks, reading segments
/// `first_offset` and `first_offset + 1`, and a commit of both. The shift of the second segment
/// runs `second_shift`.
fn add_shift_shaped_job(
    builder: JobsManagerBuilder,
    code: &str,
    first_offset: u64,
    second_shift: Arc<dyn TaskExecutor>,
) -> JobsManagerBuilder {
    let shift = task_fn(move |ctx| {
        let second_shift = Arc::clone(&second_shift);
        async move {
            let input: ShiftInput =
                serde_json::from_slice(ctx.task().get_input()).expect("the plan wrote a shift input");
            if input.segments.iter().any(|segment| segment.segment_offset == first_offset + 1) {
                return second_shift.execute(ctx).await;
            }
            let output = ShiftOutput {
                parquet_files: vec![format!("s3://warehouse/logs/data/shifted-{first_offset}.parquet")],
                trace_context: None,
            };
            Ok(TaskOutcome::Completed(
                serde_json::to_vec(&output).expect("output serializes"),
            ))
        }
    });
    let plan = task_fn(move |ctx| async move {
        let shift_input = |offset: u64| ShiftInput {
            segments: vec![SegmentToRead {
                segment_offset: offset,
                row_groups: Vec::new(),
            }],
        };
        let mut shifts = Vec::with_capacity(2);
        for offset in [first_offset, first_offset + 1] {
            shifts.push(
                ctx.job().add_task(
                    TaskDefinition::new("shift", HELD_TASK_TIMEOUT)
                        .with_input(serde_json::to_vec(&shift_input(offset)).expect("input serializes")),
                )?,
            );
        }
        let commit_input = CommitInput {
            last_offset: first_offset + 1,
            trace_context: None,
        };
        ctx.job().add_task(
            TaskDefinition::new("commit", TASK_TIMEOUT)
                .with_input(serde_json::to_vec(&commit_input).expect("input serializes"))
                .with_dependencies(shifts),
        )?;
        Ok(TaskOutcome::empty())
    });
    builder.job(code, |job| {
        job.add_task(TaskDefinition::new("plan", TASK_TIMEOUT), plan);
        job.add_task_executor("shift", shift);
        job.add_task_executor("commit", complete_at_once());
        job.max_iterations(1);
    })
}

#[tokio::test]
async fn run_page_orders_tasks_by_first_start() {
    // The second shift is held, so the commit waiting on it has never started: an unstarted task
    // comes last, after every started one. By code alone the commit would come first, so the page
    // order is the first-start sort, not its code tie-break.
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    let held_task = HeldTask::new();
    let pool = start_pool(&shift, 2, Arc::new(NoopMetrics), |builder| {
        add_shift_shaped_job(builder, "shift_logs", 7, held_task.executor())
    })
    .await;
    let (state_key, pool_written_state) =
        capture_state_object(&store, &shift, "shift-state/shift_logs", "shift_logs", |run| {
            count_started(run, "shift") == 2
        })
        .await;
    held_task.release();
    wait_for_job(&pool, "shift_logs").await;
    pool.shutdown().await.expect("pool stops");
    store
        .object_store()
        .put(&state_key, pool_written_state)
        .await
        .expect("the captured state is written back");
    let console = Console::start(Some(connect_section(vec![("shift", shift.clone())], None).await)).await;

    let (status, body) = console.get("/jobs/shift/shift_logs/runs/1").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        collect_task_codes(&body),
        ["plan", "shift", "shift", "commit"],
        "{body}"
    );
    assert!(
        extract_row(&body, ">commit</span>").contains(">waiting</span>"),
        "{body}"
    );
}

#[tokio::test]
async fn run_page_links_nothing_from_the_payloads_of_a_run_without_baggage() {
    // A run written before tasks carried baggage: its payloads name a segment the WAL holds and
    // the offset a snapshot recorded, but links come from baggage alone.
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    let pool = start_pool(&shift, 1, Arc::new(NoopMetrics), |builder| {
        add_shift_shaped_job(builder, "shift_logs", 7, complete_at_once())
    })
    .await;
    wait_for_job(&pool, "shift_logs").await;
    pool.shutdown().await.expect("pool stops");
    let console = Console::start(Some(connect_section(vec![("shift", shift)], None).await)).await;
    support::put_segment(console.wal.as_ref(), "logs", 7)
        .await
        .expect("segment is written");
    support::commit_logs_shift(&console.catalog.catalog, 8)
        .await
        .expect("shift commit");

    let (status, body) = console.get("/jobs/shift/shift_logs/runs/1").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        body.contains(r#"<div><span class="font-mono">#7</span></div>"#),
        "{body}"
    );
    assert!(body.contains(r#"up to <span class="font-mono">#8</span>"#), "{body}");
    assert!(!body.contains("/queue/logs"), "{body}");
    assert!(!body.contains("/catalog/icegate/logs"), "{body}");
    assert!(
        body.contains("shifted-7.parquet"),
        "the files a shift wrote are named: {body}"
    );
}

#[tokio::test]
async fn run_page_links_a_task_to_the_snapshot_its_baggage_names() {
    let store = JobStore::start().await;
    let storage = store.storage("shift-state");
    let console = Console::start(Some(connect_section(vec![("shift", storage.clone())], None).await)).await;
    let snapshot_id = support::commit_logs_shift(&console.catalog.catalog, 8)
        .await
        .expect("shift commit");
    run_job_with_baggage(
        &storage,
        "committing",
        &[(TABLE_KEY, LOGS_TABLE)],
        vec![(SNAPSHOT_ID_KEY, snapshot_id.to_string())],
    )
    .await;

    let (status, body) = console.get("/jobs/shift/committing/runs/1").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let row = extract_row(&body, ">work</span>");
    assert!(
        row.contains(
            r#"<dt class="text-muted-foreground">table</dt><dd><a class="font-mono" href="/catalog/icegate/logs">logs</a></dd>"#
        ),
        "{row}"
    );
    assert!(
        row.contains(&format!(r#"href="/catalog/icegate/logs/snapshots/{snapshot_id}""#)),
        "{row}"
    );
}

#[tokio::test]
async fn run_page_leaves_a_snapshot_the_table_lost_unlinked() {
    // The table reads, so it links; it holds no snapshot 4242, which shows as text.
    let store = JobStore::start().await;
    let storage = store.storage("shift-state");
    let console = Console::start(Some(connect_section(vec![("shift", storage.clone())], None).await)).await;
    support::commit_logs_shift(&console.catalog.catalog, 8)
        .await
        .expect("shift commit");
    run_job_with_baggage(
        &storage,
        "committing",
        &[(TABLE_KEY, LOGS_TABLE)],
        vec![(SNAPSHOT_ID_KEY, "4242".to_string())],
    )
    .await;

    let (status, body) = console.get("/jobs/shift/committing/runs/1").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let row = extract_row(&body, ">work</span>");
    assert!(row.contains(r#"href="/catalog/icegate/logs""#), "{row}");
    assert!(
        row.contains(
            r#"<dt class="text-muted-foreground">snapshot</dt><dd><span class="font-mono"><span class="wrap-anywhere" title="4242">4242</span></span><span class="whitespace-normal text-muted-foreground"> (no longer in the table)</span></dd>"#
        ),
        "{row}"
    );
    assert!(!row.contains("/snapshots/"), "{row}");
}

#[tokio::test]
async fn run_page_links_a_held_offset_range() {
    let store = JobStore::start().await;
    let storage = store.storage("shift-state");
    let console = Console::start(Some(connect_section(vec![("shift", storage.clone())], None).await)).await;
    for offset in [7, 8, 9] {
        support::put_segment(console.wal.as_ref(), "logs", offset)
            .await
            .expect("segment is written");
    }
    run_job_with_baggage(
        &storage,
        "shifting",
        &[
            (WAL_TOPIC_KEY, "logs"),
            (WAL_OFFSETS_KEY, "7-9"),
            (WAL_SEGMENTS_KEY, "3"),
        ],
        Vec::new(),
    )
    .await;

    let (status, body) = console.get("/jobs/shift/shifting/runs/1").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let row = extract_row(&body, ">work</span>");
    assert!(
        row.contains(
            r#"<dt class="text-muted-foreground">WAL</dt><dd>3 segments within <a class="font-mono" href="/queue/logs/segments/7">#7</a>–<a class="font-mono" href="/queue/logs/segments/9">#9</a> of <a href="/queue/logs">logs</a></dd>"#
        ),
        "{row}"
    );
}

#[tokio::test]
async fn run_page_leaves_a_cleaned_segment_unlinked() {
    // WAL cleanup removed the first segment of the range; the last is still held.
    let store = JobStore::start().await;
    let storage = store.storage("shift-state");
    let console = Console::start(Some(connect_section(vec![("shift", storage.clone())], None).await)).await;
    for offset in [8, 9] {
        support::put_segment(console.wal.as_ref(), "logs", offset)
            .await
            .expect("segment is written");
    }
    run_job_with_baggage(
        &storage,
        "committing",
        &[(WAL_TOPIC_KEY, "logs"), (WAL_OFFSETS_KEY, "7-9")],
        Vec::new(),
    )
    .await;

    let (status, body) = console.get("/jobs/shift/committing/runs/1").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let row = extract_row(&body, ">work</span>");
    assert!(
        row.contains(
            r#"<dd><span class="font-mono">#7</span>–<a class="font-mono" href="/queue/logs/segments/9">#9</a> of <a href="/queue/logs">logs</a></dd>"#
        ),
        "{row}"
    );
    assert!(!row.contains("/queue/logs/segments/7"), "{row}");
}

#[tokio::test]
async fn run_page_shows_an_unknown_baggage_key_as_text() {
    let store = JobStore::start().await;
    let storage = store.storage("maintain-state");
    let console = Console::start(Some(connect_section(vec![("maintain", storage.clone())], None).await)).await;
    run_job_with_baggage(&storage, "custom", &[("x.custom", "v")], Vec::new()).await;

    let (status, body) = console.get("/jobs/maintain/custom/runs/1").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let row = extract_row(&body, ">work</span>");
    assert!(
        row.contains(
            r#"<dt class="text-muted-foreground"><span class="wrap-anywhere" title="x.custom">x.custom</span></dt><dd><span class="wrap-anywhere" title="v">v</span></dd>"#
        ),
        "{row}"
    );
}

#[tokio::test]
async fn run_page_shows_a_baggage_value_it_cannot_read_as_text() {
    // A range that is no range and a snapshot id that is no number: each entry stays as stored,
    // and nothing links, though the WAL holds segment 7 and the table reads.
    let store = JobStore::start().await;
    let storage = store.storage("shift-state");
    let console = Console::start(Some(connect_section(vec![("shift", storage.clone())], None).await)).await;
    support::put_segment(console.wal.as_ref(), "logs", 7)
        .await
        .expect("segment is written");
    run_job_with_baggage(
        &storage,
        "committing",
        &[(WAL_TOPIC_KEY, "logs"), (WAL_OFFSETS_KEY, "7-x")],
        vec![(SNAPSHOT_ID_KEY, "latest".to_string())],
    )
    .await;

    let (status, body) = console.get("/jobs/shift/committing/runs/1").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let row = extract_row(&body, ">work</span>");
    // In key order, each key past twelve characters free to wrap, as every long value is.
    let entries = [
        ("icegate.snapshot.id", "latest"),
        ("icegate.wal.offsets", "7-x"),
        ("icegate.wal.topic", "logs"),
    ]
    .map(|(key, value)| {
        format!(
            r#"<dt class="text-muted-foreground"><span class="inline-block min-w-[12ch] whitespace-normal"><span class="wrap-anywhere" title="{key}">{key}</span></span></dt><dd><span class="wrap-anywhere" title="{value}">{value}</span></dd>"#
        )
    });
    assert!(row.contains(&entries.concat()), "{row}");
    assert!(!row.contains("href="), "{row}");
}

/// Installs, once for the whole test binary, a `tracing-opentelemetry` layer over an SDK tracer
/// as the global subscriber, so a pool's start hook records the trace this layer gives its
/// executions. The tracer exports nothing.
///
/// Global rather than the test thread's default: installed as the thread's default, the layer left
/// the pool's spans unrecorded whenever other cases ran beside this one - the executor read an
/// all-zero trace id - while this case alone read a real one. No other case reads a trace, so the
/// layer changes nothing for them.
fn install_opentelemetry_layer() {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(|| {
        let tracer = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .build()
            .tracer("icegate_console_test");
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer)),
        )
        .expect("no other case sets a global subscriber");
    });
}

/// Trace id of the span the caller runs in, as the `OpenTelemetry` layer names it.
fn read_current_trace_id() -> String {
    use opentelemetry::trace::TraceContextExt as _;
    use tracing_opentelemetry::OpenTelemetrySpanExt as _;

    tracing::Span::current().context().span().span_context().trace_id().to_string()
}

#[tokio::test]
async fn task_with_a_recorded_trace_links_to_it() {
    install_opentelemetry_layer();
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    let executed_trace_id = Arc::new(watch::Sender::new(None::<String>));
    let executed_trace_id_for_executor = Arc::clone(&executed_trace_id);
    let traced = task_fn(move |_ctx| {
        let executed_trace_id = Arc::clone(&executed_trace_id_for_executor);
        async move {
            executed_trace_id.send_replace(Some(read_current_trace_id()));
            Ok(TaskOutcome::empty())
        }
    });
    let pool = start_pool(&shift, 1, Arc::new(NoopMetrics), |builder| {
        builder.task_hook(Arc::new(TraceStartBaggage)).job("traced", |job| {
            job.add_task(TaskDefinition::new("work", TASK_TIMEOUT), traced);
            job.max_iterations(1);
        })
    })
    .await;
    wait_for_job(&pool, "traced").await;
    pool.shutdown().await.expect("pool stops");
    let trace_id = executed_trace_id.borrow().clone().expect("the executor read its trace");
    let console = Console::start(Some(
        connect_section(vec![("shift", shift)], Some(TRACE_LINK_TEMPLATE)).await,
    ))
    .await;

    let (run_status, run_page) = console.get("/jobs/shift/traced/runs/1").await;
    let (_, overview) = console.get("/jobs").await;

    assert_eq!(run_status, StatusCode::OK, "{run_page}");
    let link = format!(r#"href="https://grafana.test/explore?trace={trace_id}""#);
    assert!(run_page.contains(&link), "{trace_id}: {run_page}");
    assert!(
        extract_row(&overview, r#"href="/jobs/shift/traced""#).contains(&link),
        "{overview}"
    );
}

/// An S3 endpoint in front of a case's store that forwards every request unchanged, the
/// `Host` header included so the signature still holds, except where a case changes the answer.
struct StoreProxy {
    endpoint: String,
    rules: Arc<ProxyRules>,
    server: tokio::task::JoinHandle<()>,
}

/// What a [`StoreProxy`] changes.
struct ProxyRules {
    upstream: String,
    client: reqwest::Client,
    /// Every object under this prefix is deleted once the first listing has passed through and
    /// before the console gets it: cleanup between the console's listing and its read.
    cleanup_after_listing: Option<(Arc<dyn ObjectStore>, StorePath)>,
    is_cleanup_done: AtomicBool,
    /// Reads of objects whose request path starts here are refused with `403`.
    refused_reads: Option<String>,
    /// Once set, no request is answered: a store that stopped answering.
    is_stalled: AtomicBool,
}

/// An S3 `AccessDenied` answer.
const ACCESS_DENIED: &str =
    r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"#;

impl StoreProxy {
    async fn start(
        upstream: &str,
        cleanup_after_listing: Option<(Arc<dyn ObjectStore>, StorePath)>,
        refused_reads: Option<String>,
    ) -> Self {
        let rules = Arc::new(ProxyRules {
            upstream: upstream.to_string(),
            client: reqwest::Client::builder().no_proxy().build().expect("client builds"),
            cleanup_after_listing,
            is_cleanup_done: AtomicBool::new(false),
            refused_reads,
            is_stalled: AtomicBool::new(false),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("proxy binds");
        let endpoint = format!("http://{}", listener.local_addr().expect("proxy address"));
        let router = axum::Router::new().fallback(forward).with_state(Arc::clone(&rules));
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.expect("proxy serves");
        });
        Self {
            endpoint,
            rules,
            server,
        }
    }

    /// From now on, answer no request.
    fn stall(&self) {
        self.rules.is_stalled.store(true, Ordering::SeqCst);
    }
}

impl Drop for StoreProxy {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn forward(State(rules): State<Arc<ProxyRules>>, request: Request) -> Response {
    match forward_request(&rules, request).await {
        Ok(response) => response,
        Err(error) => (StatusCode::BAD_GATEWAY, error.to_string()).into_response(),
    }
}

async fn forward_request(
    rules: &ProxyRules,
    request: Request,
) -> Result<Response, Box<dyn std::error::Error + Send + Sync>> {
    if rules.is_stalled.load(Ordering::SeqCst) {
        return std::future::pending().await;
    }
    let (parts, body) = request.into_parts();
    let path = parts.uri.path();
    if parts.method == Method::GET && rules.refused_reads.as_deref().is_some_and(|refused| path.starts_with(refused)) {
        return Ok((
            StatusCode::FORBIDDEN,
            [(header::CONTENT_TYPE, "application/xml")],
            ACCESS_DENIED,
        )
            .into_response());
    }
    let is_listing = parts.uri.query().is_some_and(|query| query.contains("list-type=2"));
    let body = axum::body::to_bytes(body, usize::MAX).await?;
    let target = format!(
        "{}{}",
        rules.upstream,
        parts.uri.path_and_query().map_or(path, |target| target.as_str())
    );
    let mut upstream_request = rules.client.request(parts.method.clone(), target).body(body);
    for (name, value) in &parts.headers {
        if name != header::CONTENT_LENGTH && name != header::CONNECTION && name != header::TRANSFER_ENCODING {
            upstream_request = upstream_request.header(name, value);
        }
    }
    let answer = upstream_request.send().await?;
    let status = answer.status();
    let headers: HeaderMap = answer.headers().clone();
    let bytes = answer.bytes().await?;
    if is_listing
        && let Some((store, prefix)) = &rules.cleanup_after_listing
        && !rules.is_cleanup_done.swap(true, Ordering::SeqCst)
    {
        let keys: Vec<StorePath> = store
            .list(Some(prefix))
            .map(|object| object.map(|object| object.location))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<_, _>>()?;
        for key in keys {
            store.delete(&key).await?;
        }
    }
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    for (name, value) in &headers {
        if name != header::CONNECTION && name != header::TRANSFER_ENCODING {
            response.headers_mut().append(name, value.clone());
        }
    }
    Ok(response)
}

#[tokio::test]
async fn overview_row_survives_a_run_cleaned_up_after_listing() {
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "kept").await;
    run_completed_job(&shift, "cleaned").await;
    let proxy = StoreProxy::start(
        store.endpoint(),
        Some((store.object_store(), StorePath::from("shift-state/cleaned"))),
        None,
    )
    .await;
    let proxied_storage = store.storage_at(&proxy.endpoint, JOBS_BUCKET, "shift-state");
    let console = Console::start(Some(connect_section(vec![("shift", proxied_storage)], None).await)).await;

    let (status, body) = console.get("/jobs").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        extract_row(&body, r#"href="/jobs/shift/kept""#).contains(">ok</span>"),
        "{body}"
    );
    let cleaned_row = extract_row(&body, r#"href="/jobs/shift/cleaned""#);
    assert!(cleaned_row.contains("no longer kept"), "{cleaned_row}");
    assert!(
        !cleaned_row.contains("/runs/"),
        "a run that is gone is not linked: {cleaned_row}"
    );
}

#[tokio::test]
async fn unreachable_service_store_fails_only_its_rows() {
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "steady").await;
    let absent_storage = store.storage_at(store.endpoint(), "absent-bucket", "compaction-state");
    let console = Console::start(Some(
        connect_section(vec![("shift", shift), ("compaction", absent_storage)], None).await,
    ))
    .await;

    let (status, body) = console.get("/jobs").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        extract_row(&body, r#"href="/jobs/shift/steady""#).contains(">ok</span>"),
        "{body}"
    );
    let compaction_group = extract_service_group(&body, "compaction");
    assert!(compaction_group.contains(r#"role="alert""#), "{compaction_group}");
    assert!(
        !extract_service_group(&body, "shift").contains(r#"role="alert""#),
        "{body}"
    );
}

/// The request timeout of a console whose job store stops answering: short, so the case is quick,
/// and far below what the store's own request timeout and retries add up to.
const SHORT_REQUEST_TIMEOUT: Duration = Duration::from_secs(4);

/// Request timeout of the storage behind a [`StoreProxy`] that stalls: one request alone outlasts
/// every console request timeout a case uses.
const STALLED_STORE_REQUEST_TIMEOUT_SECS: u64 = 120;

/// A storage reached through a proxy over `store`'s jobs bucket under `prefix`, whose requests
/// time out only after [`STALLED_STORE_REQUEST_TIMEOUT_SECS`].
async fn start_stallable_storage(store: &JobStore, prefix: &str) -> (StoreProxy, JobsStorageConfig) {
    let proxy = StoreProxy::start(store.endpoint(), None, None).await;
    let mut storage = store.storage_at(&proxy.endpoint, JOBS_BUCKET, prefix);
    storage.request_timeout_secs = STALLED_STORE_REQUEST_TIMEOUT_SECS;
    (proxy, storage)
}

#[tokio::test]
async fn store_that_stops_answering_fails_only_its_rows_in_time() {
    // Whatever the store's own request timeout and retries add up to, the page answers within its
    // own timeout, with the other services' rows.
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "steady").await;
    let (proxy, compaction) = start_stallable_storage(&store, "compaction-state").await;
    let console = Console::start_bounded(
        Some(connect_section(vec![("shift", shift), ("compaction", compaction)], None).await),
        SHORT_REQUEST_TIMEOUT,
    )
    .await;
    proxy.stall();

    let (status, body) = console.get("/jobs").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        extract_row(&body, r#"href="/jobs/shift/steady""#).contains(">ok</span>"),
        "{body}"
    );
    assert!(
        extract_service_group(&body, "compaction").contains(r#"role="alert""#),
        "{body}"
    );
}

#[tokio::test]
async fn newest_run_is_found_without_waiting_for_later_services() {
    // The first service in configuration order that keeps the job answers the link; a service
    // listed after it that stopped answering is not waited for.
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "shift_logs").await;
    let (proxy, compaction) = start_stallable_storage(&store, "compaction-state").await;
    let console = Console::start(Some(
        connect_section(vec![("shift", shift), ("compaction", compaction)], None).await,
    ))
    .await;
    proxy.stall();

    let newest_run = tokio::time::timeout(
        SHORT_REQUEST_TIMEOUT,
        console.request("/jobs/newest-run?job=shift_logs"),
    )
    .await
    .expect("the newest run is found without waiting for the stalled store");

    assert_eq!(newest_run.status(), StatusCode::SEE_OTHER);
    assert_eq!(newest_run.headers()[header::LOCATION], "/jobs/shift/shift_logs/runs/1");
}

#[tokio::test]
async fn run_resolver_redirects_to_the_service_that_keeps_the_job() {
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "shift_logs").await;
    let console = Console::start(Some(
        connect_section(
            vec![("compaction", store.storage("compaction-state")), ("shift", shift)],
            None,
        )
        .await,
    ))
    .await;
    let (status, run_page) = console.get("/jobs/shift/shift_logs/runs/1").await;
    assert_eq!(status, StatusCode::OK, "{run_page}");
    let marker = r#"<tr id="task-"#;
    let task_start = run_page.find(marker).expect("the run page has a task row") + marker.len();
    let task = &run_page[task_start..task_start + run_page[task_start..].find('"').expect("the id closes")];

    let resolved = console
        .request(&format!("/jobs/run?job=shift_logs&iteration=1&task={task}"))
        .await;

    assert_eq!(resolved.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        resolved.headers()[header::LOCATION],
        format!("/jobs/shift/shift_logs/runs/1#task-{task}").as_str()
    );
    assert!(run_page.contains(&format!(r#"id="task-{task}""#)), "{run_page}");
}

/// Labels are unique, job codes need not be: each of two stores keeps a run 1 of `shift_logs`, and
/// only the task decides which service ran it.
#[tokio::test]
async fn run_resolver_redirects_to_the_service_whose_run_holds_the_task() {
    let store = JobStore::start().await;
    let shift_eu = store.storage("shift-eu-state");
    let shift_us = store.storage("shift-us-state");
    run_completed_job(&shift_eu, "shift_logs").await;
    run_completed_job(&shift_us, "shift_logs").await;
    let us_run = read_newest_run(&shift_us, "shift_logs").await.expect("the run is stored");
    let task = us_run.tasks().next().expect("the run holds its task").id();
    let console = Console::start(Some(
        connect_section(vec![("shift-eu", shift_eu), ("shift-us", shift_us)], None).await,
    ))
    .await;

    let resolved = console
        .request(&format!("/jobs/run?job=shift_logs&iteration=1&task={task}"))
        .await;
    let (unheld_status, unheld_body) = console
        .get("/jobs/run?job=shift_logs&iteration=1&task=0192f3a4-7b1c-7d2e-9a10-5c3b8e4f6a21")
        .await;

    assert_eq!(resolved.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        resolved.headers()[header::LOCATION],
        format!("/jobs/shift-us/shift_logs/runs/1#task-{task}").as_str()
    );
    assert_eq!(
        unheld_status,
        StatusCode::NOT_FOUND,
        "no kept copy of the run holds the task: {unheld_body}"
    );
}

#[tokio::test]
async fn snapshot_page_links_the_task_that_wrote_it() {
    let store = JobStore::start().await;
    let console = Console::start(Some(
        connect_section(vec![("shift", store.storage("shift-state"))], None).await,
    ))
    .await;
    let task = "0192f3a4-7b1c-7d2e-9a10-5c3b8e4f6a21";
    let properties = [
        ("icegate.job.code", "shift_logs"),
        ("icegate.job.iteration", "12"),
        ("icegate.job.task", task),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect();
    let committed = support::append_logs_rows(&console.catalog.catalog, &[("tenant-a", 1)], properties)
        .await
        .expect("commit");

    let (status, body) = console
        .get(&format!("/catalog/icegate/logs/snapshots/{}", committed.snapshot_id))
        .await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let Some((written_by, _)) = body
        .split_once("<dt>Written by</dt>")
        .and_then(|(_, rest)| rest.split_once("</dd>"))
    else {
        panic!("the page names the task that wrote the snapshot: {body}");
    };
    assert!(
        written_by.contains(&format!(
            r#"href="/jobs/run?job=shift_logs&amp;iteration=12&amp;task={task}""#
        )),
        "{written_by}"
    );
    assert!(
        written_by.contains(&format!(r#"title="{task}">0192f3…4f6a21</span>"#)),
        "{written_by}"
    );
    assert!(
        written_by.contains(&format!(r#"data-copy="{task}" aria-label="Copy task id""#)),
        "{written_by}"
    );
}

#[tokio::test]
async fn run_resolver_answers_not_found_for_an_unknown_job() {
    let store = JobStore::start().await;
    let console = Console::start(Some(
        connect_section(vec![("shift", store.storage("shift-state"))], None).await,
    ))
    .await;

    let (status, body) = console
        .get("/jobs/run?job=nothing_here&iteration=1&task=0192f3a4-7b1c-7d2e-9a10-5c3b8e4f6a21")
        .await;

    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test]
async fn run_resolver_refuses_a_bad_iteration() {
    let store = JobStore::start().await;
    let console = Console::start(Some(
        connect_section(vec![("shift", store.storage("shift-state"))], None).await,
    ))
    .await;

    for query in [
        "job=shift_logs&iteration=abc&task=0192f3a4-7b1c-7d2e-9a10-5c3b8e4f6a21",
        "job=shift_logs&iteration=1&task=not-a-uuid",
        "job=shift_logs&iteration=1",
    ] {
        let (status, body) = console.get(&format!("/jobs/run?{query}")).await;

        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert!(
            body.contains("<html"),
            "an error page, not a plain-text rejection: {body}"
        );
    }
}

#[tokio::test]
async fn job_whose_newest_run_cannot_be_read_shows_its_own_error() {
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "readable").await;
    run_completed_job(&shift, "denied").await;
    let proxy = StoreProxy::start(
        store.endpoint(),
        None,
        Some(format!("/{JOBS_BUCKET}/shift-state/denied/")),
    )
    .await;
    let proxied_storage = store.storage_at(&proxy.endpoint, JOBS_BUCKET, "shift-state");
    let console = Console::start(Some(connect_section(vec![("shift", proxied_storage)], None).await)).await;

    let (status, body) = console.get("/jobs").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let readable_row = extract_row(&body, r#"href="/jobs/shift/readable""#);
    assert!(readable_row.contains(">ok</span>"), "{readable_row}");
    assert!(!readable_row.contains(r#"role="alert""#), "{readable_row}");
    assert!(
        extract_row(&body, r#"href="/jobs/shift/denied""#).contains(r#"role="alert""#),
        "{body}"
    );
}

#[tokio::test]
async fn stale_run_link_points_to_the_newest_run() {
    // Seven runs, five kept: the pool's cleaner removes the first two, as it does on a stand.
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    let pool = start_pool(&shift, 1, Arc::new(NoopMetrics), |builder| {
        builder.job("rolling", |job| {
            job.add_task(TaskDefinition::new("work", TASK_TIMEOUT), complete_at_once());
            job.max_iterations(7);
            job.keep_iterations(5);
        })
    })
    .await;
    wait_for_job(&pool, "rolling").await;
    tokio::time::timeout(WAIT_LIMIT, async {
        while count_kept_runs(&shift, "rolling").await > 5 {
            tokio::time::sleep(POLL_PAUSE).await;
        }
    })
    .await
    .expect("the cleaner trims the runs to five within the wait limit");
    pool.shutdown().await.expect("pool stops");
    let console = Console::start(Some(connect_section(vec![("shift", shift)], None).await)).await;

    let (status, body) = console.get("/jobs/shift/rolling/runs/1").await;

    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(body.contains(r#"class="empty""#), "{body}");
    assert!(body.contains(r#"href="/jobs/shift/rolling/runs/7""#), "{body}");
    assert!(
        !body.contains(r#"role="alert""#),
        "a stale link is not a failure: {body}"
    );
}

/// The run numbers a job page's run history links to, in page order.
fn collect_run_numbers(body: &str, job_url: &str) -> Vec<u64> {
    let history_start = body.find(">Runs</h2>").expect("the job page has a run history");
    let history = &body[history_start..];
    let prefix = format!(r#"href="{job_url}/runs/"#);
    history
        .match_indices(&prefix)
        .map(|(start, _)| {
            let rest = &history[start + prefix.len()..];
            rest[..rest.find('"').expect("href closes")]
                .parse()
                .expect("run number is a number")
        })
        .collect()
}

#[tokio::test]
async fn job_page_shows_the_newest_run_and_every_kept_run_newest_first() {
    // The label holds a space, so the links only work if each one stays one path segment.
    let store = JobStore::start().await;
    let wal_cleanup = store.storage("wal-cleanup-state");
    let pool = start_pool(&wal_cleanup, 1, Arc::new(NoopMetrics), |builder| {
        builder.job("clean_wal_logs", |job| {
            job.add_task(TaskDefinition::new("clean", TASK_TIMEOUT), complete_at_once());
            job.max_iterations(3);
        })
    })
    .await;
    wait_for_job(&pool, "clean_wal_logs").await;
    pool.shutdown().await.expect("pool stops");
    let console = Console::start(Some(connect_section(vec![("WAL cleanup", wal_cleanup)], None).await)).await;
    let job_url = "/jobs/WAL%20cleanup/clean_wal_logs";

    let (_, overview) = console.get("/jobs").await;
    let (status, body) = console.get(job_url).await;

    assert!(overview.contains(&format!(r#"href="{job_url}""#)), "{overview}");
    assert_eq!(status, StatusCode::OK, "{body}");
    let newest_summary = &body[..body.find(">Runs</h2>").expect("the job page has a run history")];
    assert!(
        newest_summary.contains(&format!(r#"href="{job_url}/runs/3""#)),
        "{body}"
    );
    // No health label is asserted: the pool writes the three runs milliseconds apart, so the job
    // turns quiet milliseconds after its last run, and the label depends on how soon the page is
    // read. The rule itself is pinned by the health module's own tests.
    assert_eq!(collect_run_numbers(&body, job_url), [3, 2, 1], "{body}");
}

#[tokio::test]
async fn run_newer_than_the_newest_is_not_found() {
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "steady").await;
    let console = Console::start(Some(connect_section(vec![("shift", shift)], None).await)).await;

    let (status, body) = console.get("/jobs/shift/steady/runs/2").await;

    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(body.contains(r#"role="alert""#), "{body}");
    assert!(
        !body.contains(r#"class="empty""#),
        "a run never written is not stale: {body}"
    );
}

#[tokio::test]
async fn unknown_service_or_job_is_not_found() {
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "steady").await;
    let console = Console::start(Some(connect_section(vec![("shift", shift)], None).await)).await;

    for path in [
        "/jobs/compaction/steady",
        "/jobs/compaction/steady/runs/1",
        "/jobs/shift/absent",
        "/jobs/shift/absent/runs/1",
    ] {
        let (status, body) = console.get(path).await;

        assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {body}");
    }
}

#[tokio::test]
async fn store_unreachable_at_startup_is_read_once_it_is_up() {
    let store = JobStore::start().await;
    let late_storage = store.storage_at(store.endpoint(), "late-bucket", "shift-state");
    let console = Console::start(Some(connect_section(vec![("shift", late_storage.clone())], None).await)).await;
    let (_, page_before) = console.get("/jobs").await;
    create_s3_bucket(store.endpoint(), "late-bucket")
        .await
        .expect("late bucket is created");
    run_completed_job(&late_storage, "steady").await;

    let (status, page_after) = console.get("/jobs").await;

    assert!(
        extract_service_group(&page_before, "shift").contains(r#"role="alert""#),
        "{page_before}"
    );
    assert_eq!(status, StatusCode::OK, "{page_after}");
    assert!(
        extract_row(&page_after, r#"href="/jobs/shift/steady""#).contains(">ok</span>"),
        "{page_after}"
    );
}

#[tokio::test]
async fn sidebar_has_no_jobs_without_a_jobs_block() {
    let console = Console::start(None).await;

    let (_, pipeline) = console.get("/").await;
    let (status, _) = console.get("/jobs").await;

    assert!(!pipeline.contains(r#"href="/jobs""#), "{pipeline}");
    assert!(!pipeline.contains("/jobs/newest-run"), "{pipeline}");
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn pipeline_links_a_signal_to_its_shift_job() {
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "shift_logs").await;
    let console = Console::start(Some(
        connect_section_with_shift(vec![("shift", shift)], None, Some("shift")).await,
    ))
    .await;

    let (_, pipeline) = console.get("/").await;
    let newest_run = console.request("/jobs/newest-run?job=shift_logs").await;
    let (missing_status, _) = console.get("/jobs/newest-run?job=shift_spans").await;

    for signal in icegate_common::WAL_SIGNALS {
        let link = format!(r#"href="/jobs/newest-run?job={}""#, signal.shift_job);
        assert!(
            extract_row(&pipeline, &format!(r#"href="/queue/{}""#, signal.topic)).contains(&link),
            "{}: {pipeline}",
            signal.topic
        );
    }
    assert_eq!(newest_run.status(), StatusCode::SEE_OTHER);
    assert_eq!(newest_run.headers()[header::LOCATION], "/jobs/shift/shift_logs/runs/1");
    assert_eq!(missing_status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn pipeline_links_no_shift_job_without_a_shift_service() {
    // Only maintain's services are listed, so no store keeps a shift job: a link would always
    // land on "not found".
    let store = JobStore::start().await;
    let compaction = store.storage("compaction-state");
    run_completed_job(&compaction, "compact_logs").await;
    let console = Console::start(Some(connect_section(vec![("compaction", compaction)], None).await)).await;

    let (status, pipeline) = console.get("/").await;

    assert_eq!(status, StatusCode::OK, "{pipeline}");
    assert!(
        pipeline.contains(r#"href="/jobs""#),
        "the Jobs section is shown: {pipeline}"
    );
    assert!(!pipeline.contains("/jobs/newest-run"), "{pipeline}");
}

/// The code of the task `find_culprit` picks in `run` at `now`.
fn find_culprit_code(run: &JobRun, now: chrono::DateTime<Utc>) -> Option<&str> {
    find_culprit(run, now).map(|task| task.code().as_str())
}

/// Whether the task of `run` coded `code` was refused and now waits out its retry pause.
///
/// A case waits for this stored condition rather than for a count of refusals: jobmanager retries
/// a refusal once its `FAILED_TASK_RETRY_PAUSE` has passed, so a read timed by a count can land on
/// the retry, and a count does not say which task was refused.
fn is_retry_pending(run: &JobRun, code: &str) -> bool {
    matches!(
        read_task_condition(run, code, Utc::now()),
        TaskCondition::RetryPending { .. }
    )
}

/// What the state of the task of `run` coded `code` means at `now`.
fn read_task_condition(run: &JobRun, code: &str, now: chrono::DateTime<Utc>) -> TaskCondition {
    run.condition(find_task(run, code).id(), now)
        .expect("a task the run lists is a task the run holds")
}

/// The task of `run` coded `code`.
fn find_task<'a>(run: &'a JobRun, code: &str) -> &'a jobmanager::TaskRun {
    run.tasks()
        .find(|task| task.code().as_str() == code)
        .unwrap_or_else(|| panic!("{code} is in the run"))
}

#[tokio::test]
async fn culprit_ranks_stuck_over_failed_for_good_over_retrying() {
    let store = JobStore::start().await;
    let storage = store.storage("maintain-state");
    let held_task = HeldTask::new();
    let pool = start_pool(&storage, 3, Arc::new(NoopMetrics), |builder| {
        builder.job("ranked", |job| {
            job.add_task(TaskDefinition::new("held", HELD_TASK_TIMEOUT), held_task.executor());
            job.add_task(
                TaskDefinition::new("final", TASK_TIMEOUT).with_max_attempts(1),
                refuse_every_time(),
            );
            job.add_task(
                TaskDefinition::new("flaky", HELD_TASK_TIMEOUT).with_max_attempts(3),
                refuse_every_time(),
            );
            job.max_iterations(1);
        })
    })
    .await;
    held_task.wait_until_started().await;
    let run = wait_for_run(&storage, "ranked", |run| {
        read_task_condition(run, "final", Utc::now()) == TaskCondition::FailedForGood && is_retry_pending(run, "flaky")
    })
    .await;
    let read_at = Utc::now();
    held_task.release();
    pool.shutdown().await.expect("pool stops");
    let held_deadline_expired_at =
        find_task(&run, "held").deadline_at().expect("held task has a deadline") + TimeDelta::milliseconds(1);

    let culprit_while_held = find_culprit_code(&run, read_at);
    let culprit_past_the_deadline = find_culprit_code(&run, held_deadline_expired_at);

    assert_eq!(read_task_condition(&run, "held", read_at), TaskCondition::Running);
    assert_eq!(
        read_task_condition(&run, "final", read_at),
        TaskCondition::FailedForGood
    );
    assert!(
        matches!(
            read_task_condition(&run, "flaky", read_at),
            TaskCondition::RetryPending { .. }
        ),
        "a retry is in the run when the refusal outranks it"
    );
    assert!(matches!(
        read_task_condition(&run, "flaky", held_deadline_expired_at),
        TaskCondition::RetryPending { .. }
    ));
    assert_eq!(
        read_task_condition(&run, "held", held_deadline_expired_at),
        TaskCondition::DeadlineExpired
    );
    assert_eq!(culprit_while_held, Some("final"), "refused for good outranks a retry");
    assert_eq!(
        culprit_past_the_deadline,
        Some("held"),
        "an expired deadline outranks a refusal"
    );
}

#[tokio::test]
async fn culprit_in_trouble_outranks_the_slowest_task() {
    let store = JobStore::start().await;
    let storage = store.storage("maintain-state");
    let held_task = HeldTask::new();
    let pool = start_pool(&storage, 2, Arc::new(NoopMetrics), |builder| {
        builder.job("outranked", |job| {
            job.add_task(TaskDefinition::new("held", HELD_TASK_TIMEOUT), held_task.executor());
            job.add_task(
                TaskDefinition::new("flaky", HELD_TASK_TIMEOUT).with_max_attempts(3),
                refuse_every_time(),
            );
            job.max_iterations(1);
        })
    })
    .await;
    held_task.wait_until_started().await;
    let run = wait_for_run(&storage, "outranked", |run| is_retry_pending(run, "flaky")).await;
    held_task.release();
    pool.shutdown().await.expect("pool stops");
    let judged_at = find_task(&run, "held").started_at().expect("held task started") + JUDGED_LATER;

    let culprit = find_culprit_code(&run, judged_at);

    assert_eq!(read_task_condition(&run, "held", judged_at), TaskCondition::Running);
    assert_eq!(culprit, Some("flaky"));
}

#[tokio::test]
async fn culprit_without_trouble_is_the_slowest_started_task() {
    // The quick task's execution ends at its completion, not at the moment judged: judged an hour
    // into the slow one, the quick one would otherwise be the longer.
    let store = JobStore::start().await;
    let storage = store.storage("maintain-state");
    let held_task = HeldTask::new();
    let pool = start_pool(&storage, 1, Arc::new(NoopMetrics), |builder| {
        builder.job("untroubled", |job| {
            let quick = job.add_task(TaskDefinition::new("quick", TASK_TIMEOUT), complete_at_once());
            let slow = job.add_task(TaskDefinition::new("slow", HELD_TASK_TIMEOUT), held_task.executor());
            job.chain(&[quick, slow]);
            job.max_iterations(1);
        })
    })
    .await;
    held_task.wait_until_started().await;
    let run = read_newest_run(&storage, "untroubled").await.expect("the run is stored");
    held_task.release();
    pool.shutdown().await.expect("pool stops");
    let judged_at = find_task(&run, "slow").started_at().expect("slow task started") + JUDGED_LATER;

    let culprit = find_culprit_code(&run, judged_at);

    assert_eq!(read_task_condition(&run, "quick", judged_at), TaskCondition::Completed);
    assert_eq!(read_task_condition(&run, "slow", judged_at), TaskCondition::Running);
    assert_eq!(culprit, Some("slow"));
}

/// The refusals of [`culprit_among_one_trouble_is_the_task_started_first`] that start only once
/// `first` has refused for good. Their codes sort before `first`, so a tie settled by code would
/// pick one of them.
const LATER_REFUSALS: [&str; 2] = ["after_0", "after_1"];

#[tokio::test]
async fn culprit_among_one_trouble_is_the_task_started_first() {
    // One worker runs `first` alone; `gate` survives its refusal and only then lets the later
    // refusals start, so `first` started before every other task refused for good. The later
    // refusals' codes sort before `first`, so only the start, not the code tie-break, picks it.
    let store = JobStore::start().await;
    let storage = store.storage("maintain-state");
    let pool = start_pool(&storage, 1, Arc::new(NoopMetrics), |builder| {
        builder.job("refusals", |job| {
            let first_refusal = job.add_task(
                TaskDefinition::new("first", TASK_TIMEOUT).with_max_attempts(1),
                refuse_every_time(),
            );
            let gate = job.add_task(
                TaskDefinition::new("gate", TASK_TIMEOUT).with_dependency_tolerance(DependencyTolerance {
                    allows_failed: true,
                    allows_skipped: false,
                }),
                complete_at_once(),
            );
            job.depends_on(gate, &[first_refusal]);
            for code in LATER_REFUSALS {
                let later_refusal = job.add_task(
                    TaskDefinition::new(code, TASK_TIMEOUT).with_max_attempts(1),
                    refuse_every_time(),
                );
                job.depends_on(later_refusal, &[gate]);
            }
            job.max_iterations(1);
        })
    })
    .await;
    wait_for_job(&pool, "refusals").await;
    pool.shutdown().await.expect("pool stops");
    let run = read_newest_run(&storage, "refusals").await.expect("the run is stored");
    let read_at = Utc::now();
    let first_started_at = find_task(&run, "first").started_at().expect("first started");

    let culprit = find_culprit_code(&run, read_at);

    let refusals: Vec<_> = run
        .tasks()
        .filter(|task| run.condition(task.id(), read_at) == Some(TaskCondition::FailedForGood))
        .collect();
    let mut refusal_codes: Vec<&str> = refusals.iter().map(|task| task.code().as_str()).collect();
    refusal_codes.sort_unstable();
    assert_eq!(
        refusal_codes,
        [LATER_REFUSALS[0], LATER_REFUSALS[1], "first"],
        "every refusal is final"
    );
    assert!(
        refusals
            .iter()
            .filter(|task| task.code().as_str() != "first")
            .all(|task| task.started_at() > Some(first_started_at)),
        "every later refusal started after the first"
    );
    assert_eq!(culprit, Some("first"));
}

/// The codes of the tasks of [`culprit_tie_goes_to_the_code_then_the_id_that_sort_first`] and
/// [`run_page_orders_never_started_tasks_by_code_then_id`], in the order they are added: two
/// share the code that sorts first, so the tie between them falls to the id.
const TIED_CODES: [&str; 3] = ["zeta", "alpha", "alpha"];

/// The ids of the tasks of `run` coded `code`, smallest first.
fn collect_sorted_task_ids(run: &JobRun, code: &str) -> Vec<jobmanager::Uuid> {
    let mut task_ids: Vec<_> = run
        .tasks()
        .filter(|task| task.code().as_str() == code)
        .map(jobmanager::TaskRun::id)
        .collect();
    task_ids.sort_unstable();
    task_ids
}

#[tokio::test]
async fn culprit_tie_goes_to_the_code_then_the_id_that_sort_first() {
    // Every refusal is rewritten to have started at one instant, so trouble and start tie and only
    // the code, then the id, picks the culprit.
    let store = JobStore::start().await;
    let storage = store.storage("maintain-state");
    let pool = start_pool(&storage, 1, Arc::new(NoopMetrics), |builder| {
        builder.job("tied", |job| {
            // One executor per task code: the two `alpha` tasks share theirs.
            let refusal = refuse_every_time();
            for code in TIED_CODES {
                job.add_task(
                    TaskDefinition::new(code, TASK_TIMEOUT).with_max_attempts(1),
                    Arc::clone(&refusal),
                );
            }
            job.max_iterations(1);
        })
    })
    .await;
    wait_for_job(&pool, "tied").await;
    pool.shutdown().await.expect("pool stops");
    rewrite_stored_tasks(&store, "maintain-state/tied", |tasks| {
        let shared_start = tasks[0]["started_at"].clone();
        for task in tasks.iter_mut() {
            task["started_at"] = shared_start.clone();
        }
    })
    .await;
    let run = read_newest_run(&storage, "tied").await.expect("the run is stored");
    let read_at = Utc::now();
    let alpha_ids = collect_sorted_task_ids(&run, "alpha");

    let culprit = find_culprit(&run, read_at).expect("a refusal is the culprit");

    let start_count = run
        .tasks()
        .map(jobmanager::TaskRun::started_at)
        .collect::<std::collections::HashSet<_>>()
        .len();
    assert_eq!(start_count, 1, "every refusal started at one instant");
    assert!(
        run.tasks()
            .all(|task| run.condition(task.id(), read_at) == Some(TaskCondition::FailedForGood)),
        "every refusal is final"
    );
    assert_eq!(
        culprit.code().as_str(),
        "alpha",
        "the code that sorts first wins the tie"
    );
    assert_eq!(
        Some(&culprit.id()),
        alpha_ids.first(),
        "between equal codes the smaller id wins"
    );
}

#[tokio::test]
async fn run_page_orders_never_started_tasks_by_code_then_id() {
    // Every tied task waits on `held`, which is held while the page is read, so none of them has
    // started: they tie on their first start and fall to code, then id.
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    let held_task = HeldTask::new();
    let pool = start_pool(&shift, 1, Arc::new(NoopMetrics), |builder| {
        builder.job("waiting", |job| {
            let held = job.add_task(TaskDefinition::new("held", HELD_TASK_TIMEOUT), held_task.executor());
            // One executor per task code: the two `alpha` tasks share theirs.
            let completion = complete_at_once();
            for code in TIED_CODES {
                let waiting = job.add_task(TaskDefinition::new(code, TASK_TIMEOUT), Arc::clone(&completion));
                job.depends_on(waiting, &[held]);
            }
            job.max_iterations(1);
        })
    })
    .await;
    held_task.wait_until_started().await;
    let run = wait_for_run(&shift, "waiting", |run| count_started(run, "held") == 1).await;
    let console = Console::start(Some(connect_section(vec![("shift", shift.clone())], None).await)).await;

    let (status, body) = console.get("/jobs/shift/waiting/runs/1").await;

    held_task.release();
    pool.shutdown().await.expect("pool stops");
    let alpha_rows: Vec<usize> = collect_sorted_task_ids(&run, "alpha")
        .iter()
        .map(|task_id| {
            body.find(&format!(r#"<tr id="task-{task_id}""#))
                .unwrap_or_else(|| panic!("task {task_id} has a row: {body}"))
        })
        .collect();
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(collect_task_codes(&body), ["held", "alpha", "alpha", "zeta"], "{body}");
    assert!(
        alpha_rows.is_sorted(),
        "between equal codes the smaller id comes first: {body}"
    );
}

#[tokio::test]
async fn culprit_refused_for_good_is_named_in_a_run_that_completed() {
    // The dependent survives the refusal and outlasts it, so the run completes and its slowest
    // task is not the refused one: the refusal is still the task to read.
    let store = JobStore::start().await;
    let storage = store.storage("maintain-state");
    let slow_completion = task_fn(|_ctx| async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        Ok(TaskOutcome::empty())
    });
    let pool = start_pool(&storage, 1, Arc::new(NoopMetrics), |builder| {
        builder.job("survived", |job| {
            let refusal = job.add_task(
                TaskDefinition::new("refused", TASK_TIMEOUT).with_max_attempts(1),
                refuse_every_time(),
            );
            let survivor = job.add_task(
                TaskDefinition::new("survivor", TASK_TIMEOUT).with_dependency_tolerance(DependencyTolerance {
                    allows_failed: true,
                    allows_skipped: false,
                }),
                slow_completion,
            );
            job.depends_on(survivor, &[refusal]);
            job.max_iterations(1);
        })
    })
    .await;
    wait_for_job(&pool, "survived").await;
    pool.shutdown().await.expect("pool stops");
    let run = read_newest_run(&storage, "survived").await.expect("the run is stored");
    let read_at = Utc::now();

    let culprit = find_culprit_code(&run, read_at);

    assert_eq!(*run.status(), JobStatus::Completed);
    assert_eq!(
        read_task_condition(&run, "refused", read_at),
        TaskCondition::FailedForGood
    );
    let measure_task_execution = |code| icegate_console::jobs::measure_execution(find_task(&run, code), read_at);
    assert!(
        measure_task_execution("survivor") > measure_task_execution("refused"),
        "the survivor is the slowest task"
    );
    assert_eq!(culprit, Some("refused"));
}

#[tokio::test]
async fn newest_run_link_shows_the_failure_of_the_only_store() {
    // No store answered that it keeps the job, and one could not be read: that one may keep it,
    // so the link answers with its failure, not "not found".
    let store = JobStore::start().await;
    let absent_storage = store.storage_at(store.endpoint(), "absent-bucket", "shift-state");
    let console = Console::start(Some(connect_section(vec![("shift", absent_storage)], None).await)).await;

    let (status, body) = console.get("/jobs/newest-run?job=shift_logs").await;

    assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    assert!(body.contains(r#"role="alert""#), "{body}");
}

#[tokio::test]
async fn newest_run_link_finds_the_job_past_a_store_that_fails() {
    let store = JobStore::start().await;
    let absent_storage = store.storage_at(store.endpoint(), "absent-bucket", "broken-state");
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "shift_logs").await;
    let console = Console::start(Some(
        connect_section(vec![("broken", absent_storage), ("shift", shift)], None).await,
    ))
    .await;

    let newest_run = console.request("/jobs/newest-run?job=shift_logs").await;

    assert_eq!(newest_run.status(), StatusCode::SEE_OTHER);
    assert_eq!(newest_run.headers()[header::LOCATION], "/jobs/shift/shift_logs/runs/1");
}

#[tokio::test]
async fn run_cleaned_up_between_listing_and_read_is_no_longer_kept() {
    let store = JobStore::start().await;
    let shift = store.storage("shift-state");
    run_completed_job(&shift, "cleaned").await;
    let proxy = StoreProxy::start(
        store.endpoint(),
        Some((store.object_store(), StorePath::from("shift-state/cleaned"))),
        None,
    )
    .await;
    let proxied_storage = store.storage_at(&proxy.endpoint, JOBS_BUCKET, "shift-state");
    let console = Console::start(Some(connect_section(vec![("shift", proxied_storage)], None).await)).await;

    let (status, body) = console.get("/jobs/shift/cleaned/runs/1").await;

    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(body.contains(r#"class="empty""#), "{body}");
    assert!(
        !body.contains(r#"role="alert""#),
        "a run gone after the listing named it is not a failure: {body}"
    );
    // The listing named run #1 as the newest, and cleanup removed every run: there is none to
    // point to instead, least of all #1.
    assert!(
        !body.contains(r#"href="/jobs/shift/cleaned/runs/"#),
        "no run is linked: {body}"
    );
}

#[tokio::test]
async fn run_page_orders_a_retried_task_by_its_first_start() {
    // `retried` first starts before `after_gate`, is refused, and starts again after it: by its
    // current start it would come later.
    let store = JobStore::start().await;
    let storage = store.storage("maintain-state");
    let attempts = Arc::new(AtomicUsize::new(0));
    let is_first_attempt_done = Arc::new(watch::Sender::new(false));
    let retried_executor = {
        let attempts = Arc::clone(&attempts);
        let is_first_attempt_done = Arc::clone(&is_first_attempt_done);
        task_fn(move |_ctx| {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            let is_first_attempt_done = Arc::clone(&is_first_attempt_done);
            async move {
                if attempt == 0 {
                    is_first_attempt_done.send_replace(true);
                    return Err(JobError::Other(REFUSAL.to_string()).into());
                }
                Ok(TaskOutcome::empty())
            }
        })
    };
    let gate_executor = {
        let is_first_attempt_done = Arc::clone(&is_first_attempt_done);
        task_fn(move |_ctx| {
            let mut receiver = is_first_attempt_done.subscribe();
            async move {
                receiver.wait_for(|is_done| *is_done).await.expect("the attempt flag lives");
                Ok(TaskOutcome::empty())
            }
        })
    };
    let pool = start_pool(&storage, 2, Arc::new(NoopMetrics), |builder| {
        builder.job("retrying", |job| {
            job.add_task(TaskDefinition::new("retried", TASK_TIMEOUT), retried_executor);
            let gate = job.add_task(TaskDefinition::new("gate", TASK_TIMEOUT), gate_executor);
            let after_gate = job.add_task(TaskDefinition::new("after_gate", TASK_TIMEOUT), complete_at_once());
            job.depends_on(after_gate, &[gate]);
            job.max_iterations(1);
        })
    })
    .await;
    wait_for_job(&pool, "retrying").await;
    pool.shutdown().await.expect("pool stops");
    let run = read_newest_run(&storage, "retrying").await.expect("the run is stored");
    let console = Console::start(Some(connect_section(vec![("maintain", storage)], None).await)).await;

    let (status, body) = console.get("/jobs/maintain/retrying/runs/1").await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(find_task(&run, "retried").attempt(), 2, "the task was retried");
    assert!(
        find_task(&run, "retried").started_at() > find_task(&run, "after_gate").started_at(),
        "the retry started after the later task"
    );
    let codes = collect_task_codes(&body);
    let find_position = |code| {
        codes
            .iter()
            .position(|listed_code| *listed_code == code)
            .expect("the task is listed")
    };
    assert!(find_position("retried") < find_position("after_gate"), "{codes:?}");
}

/// The request timeout of a case whose link checks fail or stall: longer than such a check may
/// take, so a page that bounds its checks answers.
const LINK_CHECK_REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

/// What a page whose link checks run out may take beyond `LINK_CHECK_TIMEOUT`: its own
/// reads of the job store and the catalog. A real clock, since the page reads a store and a
/// catalog over the network, where a paused tokio clock would fire every timeout at once.
const LINK_CHECK_MARGIN: Duration = Duration::from_secs(3);

#[tokio::test]
async fn run_page_does_not_wait_on_a_stalled_wal_listing_or_a_missing_table() {
    // The WAL holds the segment the baggage names, but its listing never answers; the table it
    // names is gone. Both checks only decide links: the page answers with the entries as text.
    assert!(LINK_CHECK_REQUEST_TIMEOUT > LINK_CHECK_TIMEOUT + LINK_CHECK_MARGIN);
    let store = JobStore::start().await;
    let storage = store.storage("shift-state");
    let console = Console::start_with_stalled_wal_listings(
        Some(connect_section(vec![("shift", storage.clone())], None).await),
        LINK_CHECK_REQUEST_TIMEOUT,
    )
    .await;
    support::put_segment(console.wal.as_ref(), "logs", 7)
        .await
        .expect("segment is written");
    let snapshot_id = support::commit_logs_shift(&console.catalog.catalog, 7)
        .await
        .expect("shift commit");
    console
        .catalog
        .catalog
        .drop_table(&icegate_table_ident(LOGS_TABLE))
        .await
        .expect("logs table is dropped");
    run_job_with_baggage(
        &storage,
        "committing",
        &[
            (WAL_TOPIC_KEY, "logs"),
            (WAL_OFFSETS_KEY, "7-7"),
            (TABLE_KEY, LOGS_TABLE),
        ],
        vec![(SNAPSHOT_ID_KEY, snapshot_id.to_string())],
    )
    .await;

    let requested_at = Instant::now();
    let (status, body) = console.get("/jobs/shift/committing/runs/1").await;
    let answered_in = requested_at.elapsed();

    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        answered_in < LINK_CHECK_TIMEOUT + LINK_CHECK_MARGIN,
        "the stalled check gave up at its own timeout, not the request's: {answered_in:?}"
    );
    let row = extract_row(&body, ">work</span>");
    assert!(
        row.contains(r#"<dd><span class="font-mono">#7</span> of <a href="/queue/logs">logs</a></dd>"#),
        "{row}"
    );
    assert!(
        row.contains(r#"<dt class="text-muted-foreground">table</dt><dd><span class="font-mono">logs</span></dd>"#),
        "{row}"
    );
    assert!(row.contains(&format!(r#"title="{snapshot_id}""#)), "{row}");
    assert!(!row.contains("/queue/logs/segments/"), "{row}");
    assert!(!row.contains("/catalog/icegate/logs"), "{row}");
    assert!(
        !row.contains("no longer in the table"),
        "a table that could not be read says nothing of its snapshots: {row}"
    );
}
