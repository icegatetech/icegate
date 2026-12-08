//! Waiting on the job state a pool keeps in object storage.

use std::time::{Duration, Instant};

use jobmanager::{JobCode, JobRun, JobStateReader, TaskStatus};
use tokio_util::sync::CancellationToken;

/// Bound of [`wait_for_settled_task`], so a stuck pool fails the test instead of hanging it.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Interval between job-state reads while waiting.
const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Reads the newest iteration of `job_code`, or `None` while the job state stores none.
pub async fn read_newest_iteration(reader: &JobStateReader, job_code: &JobCode) -> Option<JobRun> {
    let cancel_token = CancellationToken::new();
    let iterations = reader
        .list_iterations(job_code, &cancel_token)
        .await
        .expect("list the iterations of the job");
    let newest_iteration = iterations.first()?;
    reader
        .read_iteration(job_code, newest_iteration, &cancel_token)
        .await
        .expect("read the newest iteration")
}

/// Polls the job state until the newest iteration of `job_code` holds a task that completed or
/// failed, and answers that iteration.
///
/// Such a task ended an execution, so the start hook of that execution has run. A skipped task is
/// left out: it can be skipped without ever being started.
pub async fn wait_for_settled_task(reader: &JobStateReader, job_code: &JobCode) -> JobRun {
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    loop {
        let mut newest_job_run = read_newest_iteration(reader, job_code).await;
        if let Some(job_run) = newest_job_run.take_if(|job_run| {
            job_run
                .tasks()
                .any(|task| matches!(task.status(), TaskStatus::Completed | TaskStatus::Failed))
        }) {
            return job_run;
        }
        assert!(
            Instant::now() < deadline,
            "no task of '{}' settled within {SETTLE_TIMEOUT:?}; {}",
            job_code.as_str(),
            describe_task_statuses(newest_job_run.as_ref())
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// The statuses of the tasks of `job_run`, or that no iteration is stored: the last state a
/// timed-out wait on the job state observed.
pub fn describe_task_statuses(job_run: Option<&JobRun>) -> String {
    job_run.map_or_else(
        || "no iteration stored".to_string(),
        |job_run| {
            let task_statuses: Vec<(&str, &TaskStatus)> =
                job_run.tasks().map(|task| (task.code().as_str(), task.status())).collect();
            format!("task statuses of the newest iteration: {task_statuses:?}")
        },
    )
}
