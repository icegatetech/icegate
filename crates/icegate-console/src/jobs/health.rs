//! How healthy a job is, judged from its newest run and the spacing of its runs.
//!
//! The rules take plain values - the run's status, its tasks' conditions at one moment, and when
//! the job's runs were written - so one moment gives one verdict, whichever page asks.

use std::cmp::Reverse;

use chrono::{DateTime, TimeDelta, Utc};
use jobmanager::{JobRun, JobStatus, TaskCondition, TaskRun};

/// How a job stands, as its health badge names it.
///
/// Each variant is settled, waiting or a fault. Only faults are red: a quiet job may have been
/// switched off on purpose, and storage cannot tell that from a service that died.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobHealth {
    /// Settled: none of the other variants applies. That is a newest run that completed, even
    /// one where a dependent survived a task refused for good; one with a task running;
    /// and a recent one where no task is running, such as one between two tasks.
    Ok,
    /// Waiting: a task was refused and is to be started again.
    Retrying,
    /// A fault: a task's deadline expired, or a task outlived its maximum lifetime.
    Stuck,
    /// A fault: the newest run failed.
    Failed,
    /// Waiting: the job wrote no run for longer than [`QUIET_AFTER_GAPS`] of its own median gaps,
    /// and no task of its newest run is running.
    Quiet {
        /// When the newest run was written: nothing was heard of the job since.
        since: DateTime<Utc>,
    },
}

/// How many of its own median gaps between runs ([`measure_cadence`]) a job may go without
/// writing a run before it is [`JobHealth::Quiet`].
///
/// The console is not told how often a job should run, so the spacing is measured from the runs
/// the store keeps; the slack of several gaps keeps one late run from reading as silence.
pub const QUIET_AFTER_GAPS: u32 = 5;

/// What a task's condition holds against its job, worst first: the order both [`judge_health`]
/// and [`find_culprit`] rank by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum TaskTrouble {
    /// Its deadline expired, or it outlived its maximum lifetime.
    Stuck,
    /// It was refused for good.
    FailedForGood,
    /// It was refused and is to be started again.
    Retrying,
}

impl TaskTrouble {
    /// The trouble `condition` shows; `None` for a task waiting, running, unreachable, skipped or
    /// completed.
    ///
    /// A task skipped, or to be skipped, for a failed dependency is not trouble of its own: the
    /// dependency is.
    const fn from_condition(condition: TaskCondition) -> Option<Self> {
        match condition {
            TaskCondition::DeadlineExpired | TaskCondition::PastLifetime => Some(Self::Stuck),
            TaskCondition::FailedForGood => Some(Self::FailedForGood),
            TaskCondition::RetryPending { .. } => Some(Self::Retrying),
            TaskCondition::Waiting
            | TaskCondition::Running
            | TaskCondition::Unreachable(_)
            | TaskCondition::Skipped(_)
            | TaskCondition::Completed => None,
        }
    }
}

/// Judge a job at `now` from its newest run's `status`, the `conditions` of that run's tasks at
/// `now`, and `written`: when each of the job's runs was written, newest first.
///
/// When several labels apply the worst wins, in this order:
///
/// 1. [`JobHealth::Stuck`]: a task's deadline expired, or a task is past its maximum lifetime.
/// 2. [`JobHealth::Failed`]: `status` is [`JobStatus::Failed`]. A task refused for good does
///    not fail the job by itself: a dependent may survive the refusal and the run complete, and
///    the run's own status says which it came to.
/// 3. [`JobHealth::Retrying`]: a task is to be started again.
/// 4. [`JobHealth::Quiet`]: the newest run is older than [`QUIET_AFTER_GAPS`] times the job's
///    cadence ([`measure_cadence`]), and no task is running
///    ([`TaskCondition::Running`]): a task at work is the job running, not silent, however long
///    since the run was written. A job whose cadence cannot be measured - fewer than two runs
///    written, or no positive median gap between them - is never quiet.
/// 5. [`JobHealth::Ok`] when none of the above applies: a run that completed, even past a task
///    refused for good that a dependent survived; one with a task running; or a recent one
///    where no task is running.
pub fn judge_health(
    status: &JobStatus,
    conditions: &[TaskCondition],
    written: &[DateTime<Utc>],
    now: DateTime<Utc>,
) -> JobHealth {
    let has_trouble = |trouble| {
        conditions
            .iter()
            .any(|condition| TaskTrouble::from_condition(*condition) == Some(trouble))
    };
    if has_trouble(TaskTrouble::Stuck) {
        JobHealth::Stuck
    } else if *status == JobStatus::Failed {
        JobHealth::Failed
    } else if has_trouble(TaskTrouble::Retrying) {
        JobHealth::Retrying
    } else if !conditions.contains(&TaskCondition::Running)
        && let Some(since) = find_quiet_since(written, now)
    {
        JobHealth::Quiet { since }
    } else {
        JobHealth::Ok
    }
}

/// When the job went silent - its newest write - if at `now` that is longer ago than
/// [`QUIET_AFTER_GAPS`] of its cadence; `None` when it is not, or no cadence can be measured.
fn find_quiet_since(written: &[DateTime<Utc>], now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let newest_write = *written.first()?;
    let cadence = measure_cadence(written)?;
    let silence = now - newest_write;
    // Compared in milliseconds: `TimeDelta` multiplies only by an `i32`, and the count is a `u32`.
    let quiet_after_ms = cadence.num_milliseconds().saturating_mul(i64::from(QUIET_AFTER_GAPS));
    (silence.num_milliseconds() > quiet_after_ms).then_some(newest_write)
}

/// The job's cadence: the median gap between consecutive runs, from `written`, when each run
/// was written, newest first.
///
/// The median, so one long pause - a restart, a slow run - does not stretch it; of an even count
/// of gaps it takes the longer middle one, so a job is called quiet later rather than sooner.
/// `None` with fewer than two runs, and when the median gap is not positive: a store naming
/// write times in whole seconds gives runs written within one second one instant, and a zero gap
/// measures nothing.
pub fn measure_cadence(written: &[DateTime<Utc>]) -> Option<TimeDelta> {
    let mut gaps: Vec<TimeDelta> = written.windows(2).map(|pair| pair[0] - pair[1]).collect();
    if gaps.is_empty() {
        return None;
    }
    let middle = gaps.len() / 2;
    // Selection rather than a sort: only the middle gap is needed, in linear time.
    let (_, median, _) = gaps.select_nth_unstable(middle);
    Some(*median).filter(|gap| *gap > TimeDelta::zero())
}

/// The task of `run` to read first at `now`: the one in the worst trouble, or else the slowest.
///
/// 1. A task in trouble, worst first: stuck (its deadline expired, or past its maximum lifetime),
///    then refused for good, then to be started again - [`judge_health`]'s order, so the task
///    explains the job's label. Among tasks in the same trouble, the one whose current execution
///    started earliest; one never started comes last. A task refused for good is picked even in
///    a run that completed - a dependent survived the refusal - since its error is still the one
///    worth reading.
/// 2. Otherwise the slowest started task: the longest current execution, measured to the task's
///    resolution, or to `now` while it has not resolved since it started.
/// 3. `None` when no task is in trouble and none has started.
///
/// A tie goes to the task whose code sorts first, then whose id does: [`JobRun::tasks`] gives the
/// tasks in no fixed order, so the pick does not change between two reads of one run.
pub fn find_culprit(run: &JobRun, now: DateTime<Utc>) -> Option<&TaskRun> {
    let task_in_worst_trouble = run
        .tasks()
        .filter_map(|task| Some((TaskTrouble::from_condition(run.condition(task.id(), now)?)?, task)))
        .min_by_key(|(trouble, task)| {
            (
                *trouble,
                task.started_at().is_none(),
                task.started_at(),
                task.code().as_str(),
                task.id(),
            )
        });
    task_in_worst_trouble.map(|(_, task)| task).or_else(|| {
        run.tasks()
            .filter_map(|task| Some((measure_execution(task, now)?, task)))
            .min_by_key(|(execution, task)| (Reverse(*execution), task.code().as_str(), task.id()))
            .map(|(_, task)| task)
    })
}

/// How long `task`'s current execution has taken at `now`: up to its resolution, or up to `now`
/// while it has not resolved since it started; `None` before its first start.
///
/// A resolution earlier than the start belongs to an execution before the current one, such as
/// the refusal a retry follows, so it does not end this one.
#[must_use]
pub fn measure_execution(task: &TaskRun, now: DateTime<Utc>) -> Option<TimeDelta> {
    let started_at = task.started_at()?;
    let ended_at = task
        .completed_at()
        .filter(|completed_at| *completed_at >= started_at)
        .unwrap_or(now);
    Some(ended_at - started_at)
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, TimeDelta, TimeZone, Utc};
    use jobmanager::{JobStatus, SkipCause, TaskCondition};

    use super::{JobHealth, judge_health, measure_cadence};

    /// The moment every case is judged at.
    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 1, 12, 0, 0)
            .single()
            .expect("a valid fixed instant")
    }

    /// The instant `seconds` before [`now`].
    fn seconds_ago(seconds: i64) -> DateTime<Utc> {
        now() - TimeDelta::seconds(seconds)
    }

    /// Runs written 30 s apart with the newest `newest_age` seconds old, newest first.
    fn runs_every_30_s(newest_age: i64) -> [DateTime<Utc>; 3] {
        [
            seconds_ago(newest_age),
            seconds_ago(newest_age + 30),
            seconds_ago(newest_age + 60),
        ]
    }

    /// Runs recent for their 30 s cadence, so no case below is quiet unless it says so.
    fn recent_runs() -> [DateTime<Utc>; 3] {
        runs_every_30_s(10)
    }

    #[test]
    fn completed_run_is_ok() {
        let conditions = [TaskCondition::Completed, TaskCondition::Completed];

        let health = judge_health(&JobStatus::Completed, &conditions, &recent_runs(), now());

        assert_eq!(health, JobHealth::Ok);
    }

    #[test]
    fn task_retry_pending_is_retrying() {
        let conditions = [
            TaskCondition::Completed,
            TaskCondition::RetryPending { attempts_left: 2 },
        ];

        let health = judge_health(&JobStatus::Running, &conditions, &recent_runs(), now());

        assert_eq!(health, JobHealth::Retrying);
    }

    #[test]
    fn deadline_expired_is_stuck() {
        let conditions = [TaskCondition::Completed, TaskCondition::DeadlineExpired];

        let health = judge_health(&JobStatus::Running, &conditions, &recent_runs(), now());

        assert_eq!(health, JobHealth::Stuck);
    }

    #[test]
    fn past_lifetime_is_stuck() {
        let conditions = [TaskCondition::Completed, TaskCondition::PastLifetime];

        let health = judge_health(&JobStatus::Running, &conditions, &recent_runs(), now());

        assert_eq!(health, JobHealth::Stuck);
    }

    #[test]
    fn failed_run_is_failed() {
        // What a failed iteration holds: the refusal that ended it and the dependent skipped for it.
        let conditions = [
            TaskCondition::FailedForGood,
            TaskCondition::Skipped(SkipCause::FailedDependency),
        ];

        let health = judge_health(&JobStatus::Failed, &conditions, &recent_runs(), now());

        assert_eq!(health, JobHealth::Failed);
    }

    #[test]
    fn stuck_outranks_failed() {
        let conditions = [TaskCondition::FailedForGood, TaskCondition::DeadlineExpired];

        let health = judge_health(&JobStatus::Failed, &conditions, &recent_runs(), now());

        assert_eq!(health, JobHealth::Stuck);
    }

    #[test]
    fn failed_outranks_retrying_which_outranks_quiet() {
        let retrying = [TaskCondition::RetryPending { attempts_left: 1 }];
        let quiet_runs = runs_every_30_s(600);

        let failed_and_retrying = judge_health(&JobStatus::Failed, &retrying, &quiet_runs, now());
        let retrying_and_quiet = judge_health(&JobStatus::Running, &retrying, &quiet_runs, now());

        assert_eq!(failed_and_retrying, JobHealth::Failed);
        assert_eq!(retrying_and_quiet, JobHealth::Retrying);
    }

    #[test]
    fn quiet_after_five_gaps() {
        let conditions = [TaskCondition::Completed];
        let judge = |written: &[DateTime<Utc>]| judge_health(&JobStatus::Completed, &conditions, written, now());

        // Five gaps of 30 s is 150 s of silence: one second past it is quiet, at or below it is not.
        assert_eq!(
            judge(&runs_every_30_s(151)),
            JobHealth::Quiet {
                since: seconds_ago(151)
            }
        );
        assert_eq!(judge(&runs_every_30_s(150)), JobHealth::Ok);
        assert_eq!(judge(&runs_every_30_s(149)), JobHealth::Ok);
    }

    #[test]
    fn running_run_is_never_quiet() {
        // A running task is the job at work, however long since its newest write.
        let conditions = [TaskCondition::Completed, TaskCondition::Running];

        let health = judge_health(&JobStatus::Running, &conditions, &runs_every_30_s(600), now());

        assert_eq!(health, JobHealth::Ok);
    }

    #[test]
    fn single_run_is_never_quiet() {
        let conditions = [TaskCondition::Completed];
        let written = [seconds_ago(86_400)];

        let health = judge_health(&JobStatus::Completed, &conditions, &written, now());

        assert_eq!(health, JobHealth::Ok);
    }

    #[test]
    fn cadence_is_the_median_gap() {
        // One long pause among regular runs does not stretch the cadence.
        let written = [seconds_ago(0), seconds_ago(30), seconds_ago(60), seconds_ago(360)];

        assert_eq!(measure_cadence(&written), Some(TimeDelta::seconds(30)));
    }

    #[test]
    fn runs_written_within_one_instant_have_no_cadence() {
        // Some stores name last-modified times in whole seconds, so runs written within one second
        // carry one instant; a zero gap measures nothing, and must not make the job quiet at once.
        let written = [seconds_ago(5), seconds_ago(5), seconds_ago(5)];

        assert_eq!(measure_cadence(&written), None);
        assert_eq!(
            judge_health(&JobStatus::Completed, &[TaskCondition::Completed], &written, now()),
            JobHealth::Ok
        );
    }
}
