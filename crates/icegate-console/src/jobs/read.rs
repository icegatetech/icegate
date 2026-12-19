//! Reading the services' job state: one store per configured service, its job listings and runs.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::StreamExt;
use futures::future::join_all;
use futures::stream::FuturesOrdered;
use icegate_common::jobs_storage::JobStateStoreConfig;
use jobmanager::{IterationListing, JobCode, JobListing, JobRun, JobStateReader, RetrierConfig, Uuid};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::config::{JobServiceConfig, JobsConfig};
use crate::error::ConsoleError;

/// Requests one job-state call makes before its failure is shown, the first included.
///
/// A page answers a person, so a store that keeps refusing must reach the page as an error within
/// a few of the service's request timeouts, each attempt being bounded by one.
const STORE_REQUEST_ATTEMPTS: usize = 3;

/// Pause before each repeated request: long enough for a throttled store to recover, short
/// enough that the page does not wait on it.
const STORE_RETRY_DELAY: Duration = Duration::from_millis(200);

/// Random spread added to each pause, so the reads of one page do not repeat in lockstep.
const STORE_RETRY_JITTER: Duration = Duration::from_millis(50);

/// How many newest runs [`JobsReader::read_overview`] reads at once from one service's store:
/// enough to overlap the store's latency, few enough that a prefix holding many jobs does not
/// open a request per job at once. A run's state object holds every task's payload, so this also
/// bounds what one service holds in flight. Counted per service, so a store that is slow to
/// answer reads holds up none of the others'.
const RUN_READ_CONCURRENCY: usize = 8;

/// The retry policy every store the console reads is given; see [`STORE_REQUEST_ATTEMPTS`].
fn build_store_retrier_config() -> RetrierConfig {
    RetrierConfig {
        max_attempts: STORE_REQUEST_ATTEMPTS,
        rand_delay: STORE_RETRY_JITTER,
        // One delay per attempt, so every repetition pauses alike whichever attempt it follows.
        delays: vec![STORE_RETRY_DELAY; STORE_REQUEST_ATTEMPTS],
    }
}

/// The configuration of `service`'s store, with the console's retry policy.
///
/// # Errors
///
/// [`ConsoleError::Config`] when the storage names only one half of a key pair.
fn build_store_config(service: &JobServiceConfig) -> Result<JobStateStoreConfig, ConsoleError> {
    let store_config = service
        .storage
        .to_store_config()
        .map_err(|error| ConsoleError::Config(format!("jobs service {:?} storage: {error}", service.label)))?;
    Ok(store_config.with_retrier_config(build_store_retrier_config()))
}

/// One service on the overview.
#[derive(Debug, Clone)]
pub struct ServiceJobs {
    /// Name the configuration gives the service.
    pub label: String,
    /// Every job the service's store holds state of, in the order of their codes; the error, as
    /// the page shows it, when the store could not be reached or listed.
    pub jobs: Result<Vec<JobSummary>, String>,
}

/// One job on the overview: what the listing named, and its newest run.
#[derive(Debug, Clone)]
pub struct JobSummary {
    /// The job's code and every iteration the listing named, newest first.
    pub listing: JobListing,
    /// The newest iteration as read: `Ok(None)` when it was deleted between the listing and the
    /// read; the error, as the page shows it, when it could not be read or decoded.
    pub newest: Result<Option<JobRun>, String>,
}

/// One job's page: the iterations its store keeps, and the newest of them read.
#[derive(Debug, Clone)]
pub struct JobHistory {
    /// Code of the job.
    pub code: JobCode,
    /// Every iteration the store keeps, newest first, as one listing named them; never empty.
    pub iterations: Vec<IterationListing>,
    /// The newest iteration as read; `None` when it was deleted between the listing and the read.
    pub newest: Option<JobRun>,
}

/// One run's page.
#[derive(Debug, Clone)]
pub enum RunDetail {
    /// The run as its state object holds it.
    Kept(JobRun),
    /// The store kept the job when it was listed, but no longer keeps this run: cleanup deleted
    /// it.
    NoLongerKept {
        /// Number of the newest run the store still keeps, for the page to point to instead;
        /// `None` when it keeps no other run of the job.
        newest_iter: Option<u64>,
    },
}

/// Where the newest run of a job is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunLocation<'a> {
    /// Label of the service whose store keeps the job.
    pub service: &'a str,
    /// Number of the newest run that store keeps.
    pub iter_num: u64,
}

/// The iterations of one job a listing found, with the store it found them in.
struct KeptIterations<'a> {
    store: &'a JobStateReader,
    /// The first of `iterations`, the one workers run on.
    newest: IterationListing,
    /// Newest first; never empty.
    iterations: Vec<IterationListing>,
}

impl KeptIterations<'_> {
    /// Whether run `iter_num` of the job `code`, as this store keeps it, holds task `task_id`.
    ///
    /// One read, when the listing names the run.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::JobState`] when the run cannot be read or does not decode.
    async fn find_task_holding(
        &self,
        code: &JobCode,
        iter_num: u64,
        task_id: Uuid,
        cancel: &CancellationToken,
    ) -> Result<TaskHolding, ConsoleError> {
        let Some(iteration) = self.iterations.iter().find(|iteration| iteration.iter_num() == iter_num) else {
            return Ok(TaskHolding::RunNotKept);
        };
        Ok(match self.store.read_iteration(code, iteration, cancel).await? {
            Some(run) if run.tasks().any(|task| task.id() == task_id) => TaskHolding::HoldsTask,
            Some(_) => TaskHolding::LacksTask,
            // Cleanup deleted the run between the listing and the read.
            None => TaskHolding::RunNotKept,
        })
    }
}

/// What one store's copy of a run says about a task of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TaskHolding {
    /// The store keeps the run, and the run holds the task.
    HoldsTask,
    /// The store keeps the run, and the run does not hold the task.
    LacksTask,
    /// The store does not keep the run, so cannot tell.
    RunNotKept,
}

/// One configured service and, once reached, the reader of its store.
#[derive(Debug)]
struct ServiceReader {
    config: JobServiceConfig,
    /// Set by the first connection kept ([`load_or_connect_store`]). Empty while the store has not
    /// been reached, so the service's next read tries again.
    store: OnceLock<JobStateReader>,
}

impl ServiceReader {
    /// The reader of the store `store_config` names, connecting unless a connection already
    /// succeeded.
    async fn connect_store(&self, store_config: JobStateStoreConfig) -> Result<&JobStateReader, ConsoleError> {
        Ok(load_or_connect_store(&self.store, || store_config.connect_reader()).await?)
    }

    /// The reader of the service's store, connecting first while no connection has succeeded.
    async fn load_store(&self) -> Result<&JobStateReader, ConsoleError> {
        match self.store.get() {
            Some(store) => Ok(store),
            // Boxed: the future that builds a store's client is large (clippy's `large_futures`),
            // and every read awaiting this one would carry it inline, though it runs only until a
            // connection is kept.
            None => Box::pin(self.connect_store(build_store_config(&self.config)?)).await,
        }
    }

    /// Every job the store holds state of, with the store it was listed in.
    async fn list_jobs(&self, cancel: &CancellationToken) -> Result<(&JobStateReader, Vec<JobListing>), ConsoleError> {
        let store = self.load_store().await?;
        Ok((store, store.list_jobs(cancel).await?))
    }

    /// The overview's group of this service: every job its store holds state of, each with its
    /// newest run, read [`RUN_READ_CONCURRENCY`] at a time; every read ends when `budget` runs out.
    async fn summarize_jobs(&self, budget: ReadBudget, cancel: &CancellationToken) -> ServiceJobs {
        let jobs = match read_within(budget, self.list_jobs(cancel)).await {
            Ok((store, job_listings)) => Ok(futures::stream::iter(job_listings)
                .map(|listing| summarize_job(store, listing, budget, cancel))
                // `buffered` keeps the listing's order, which is the order of the jobs' codes.
                .buffered(RUN_READ_CONCURRENCY)
                .collect()
                .await),
            Err(error) => Err(error.to_string()),
        };
        ServiceJobs {
            label: self.config.label.clone(),
            jobs,
        }
    }

    /// The iterations of `code` the store keeps.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] when the store keeps none: a job is known only by its state.
    async fn list_kept_iterations(
        &self,
        code: &JobCode,
        cancel: &CancellationToken,
    ) -> Result<KeptIterations<'_>, ConsoleError> {
        let store = self.load_store().await?;
        let iterations = store.list_iterations(code, cancel).await?;
        let newest_iteration = *iterations.first().ok_or_else(|| ConsoleError::NotFound {
            what: format!("job {code} of {}", self.config.label),
        })?;
        Ok(KeptIterations {
            store,
            newest: newest_iteration,
            iterations,
        })
    }
}

/// Reads the job state of every service the configuration names, from each service's own store.
///
/// Read-only: it lists and reads state objects, and never writes under a job prefix. A service
/// whose store cannot be reached or listed costs only that service's rows; the others are read as
/// usual, and that service's next read tries to reach its store again. Nothing is cached beyond
/// the connections: every call reads the stores again.
///
/// Every read takes a `read_budget`, and a service's reads not done when it runs out are given
/// up as [`ConsoleError::TimedOut`]: a store that stops answering would otherwise hold its caller
/// for as long as its own request timeout and retries add up to, whatever the caller's own
/// deadline. The reads are dropped, which cancels them, as the token the store's reader takes
/// would.
///
/// `Clone` copies a pointer: every clone shares the services and their connections.
#[derive(Debug, Clone)]
pub struct JobsReader {
    /// In the order the configuration lists them, which is the order the overview shows them in.
    services: Arc<[ServiceReader]>,
}

impl JobsReader {
    /// A reader over every service `config` names, each store reached here where it can be.
    ///
    /// A store that cannot be reached does not fail the call: the failure is logged, and that
    /// service's reads try to reach it again, so a store that comes up after the console is read
    /// without a restart.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::Config`] when a service's storage names only one half of a key pair.
    pub async fn connect(config: &JobsConfig) -> Result<Self, ConsoleError> {
        let store_configs = config.services.iter().map(build_store_config).collect::<Result<Vec<_>, _>>()?;
        let services: Arc<[ServiceReader]> = config
            .services
            .iter()
            .map(|service| ServiceReader {
                config: service.clone(),
                store: OnceLock::new(),
            })
            .collect();

        let connections = join_all(
            services
                .iter()
                .zip(store_configs)
                .map(|(service, store_config)| service.connect_store(store_config)),
        )
        .await;
        for (service, connection) in services.iter().zip(connections) {
            if let Err(error) = connection {
                tracing::warn!(
                    service = %service.config.label,
                    %error,
                    "Job state store not reached; the service's next read tries again"
                );
            }
        }

        Ok(Self { services })
    }

    /// Every service with every job its store holds state of, and each job's newest run, each
    /// service read within `read_budget`.
    ///
    /// One listing per service and one read per job, every service concurrently, each service's
    /// reads a bounded number at a time once its listing is in. Never fails as a whole: a service
    /// whose store cannot be reached or listed in time is that service's error, and a newest run
    /// that cannot be read in time is that job's.
    pub async fn read_overview(&self, read_budget: Duration, cancel: &CancellationToken) -> Vec<ServiceJobs> {
        let budget = ReadBudget::new(read_budget);
        join_all(self.services.iter().map(|service| service.summarize_jobs(budget, cancel))).await
    }

    /// The job `code` of the service labelled `service`: every iteration its store keeps, and the
    /// newest of them read, within `read_budget`.
    ///
    /// One listing of the job and one read.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] when no service has that label, or its store keeps no state of
    /// the job; [`ConsoleError::JobState`] when the store cannot be reached, listed or read, or
    /// the newest run does not decode; [`ConsoleError::TimedOut`] when `read_budget` runs out.
    pub async fn read_job(
        &self,
        service: &str,
        code: &JobCode,
        read_budget: Duration,
        cancel: &CancellationToken,
    ) -> Result<JobHistory, ConsoleError> {
        let service = self.find_service(service)?;
        read_within(ReadBudget::new(read_budget), async {
            let kept_iterations = service.list_kept_iterations(code, cancel).await?;
            let newest_run = kept_iterations
                .store
                .read_iteration(code, &kept_iterations.newest, cancel)
                .await?;
            Ok(JobHistory {
                code: code.clone(),
                iterations: kept_iterations.iterations,
                newest: newest_run,
            })
        })
        .await
    }

    /// Run `iter_num` of the job `code` of the service labelled `service`, read within
    /// `read_budget`.
    ///
    /// One listing of the job, and one read when the listing names the run. A run the store no
    /// longer keeps, including one deleted between the listing and the read, is
    /// [`RunDetail::NoLongerKept`]. When that deleted run was the newest the listing named, the
    /// job is listed a second time, so the newest run named instead is one the store still keeps.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] when no service has that label, its store keeps no state of the
    /// job, or `iter_num` is newer than the newest run it keeps - a run that was never written
    /// cannot have been cleaned up; [`ConsoleError::JobState`] when the store cannot be reached,
    /// listed or read, or the run does not decode; [`ConsoleError::TimedOut`] when `read_budget`
    /// runs out.
    pub async fn read_run(
        &self,
        service: &str,
        code: &JobCode,
        iter_num: u64,
        read_budget: Duration,
        cancel: &CancellationToken,
    ) -> Result<RunDetail, ConsoleError> {
        let service = self.find_service(service)?;
        read_within(ReadBudget::new(read_budget), async {
            let kept_iterations = service.list_kept_iterations(code, cancel).await?;
            let newest_iter = kept_iterations.newest.iter_num();
            let Some(iteration) = kept_iterations
                .iterations
                .iter()
                .find(|iteration| iteration.iter_num() == iter_num)
            else {
                if iter_num > newest_iter {
                    return Err(ConsoleError::NotFound {
                        what: format!("run #{iter_num} of job {code}"),
                    });
                }
                return Ok(RunDetail::NoLongerKept {
                    newest_iter: Some(newest_iter),
                });
            };
            if let Some(run) = kept_iterations.store.read_iteration(code, iteration, cancel).await? {
                return Ok(RunDetail::Kept(run));
            }
            if iter_num != newest_iter {
                return Ok(RunDetail::NoLongerKept {
                    newest_iter: Some(newest_iter),
                });
            }
            // The listing's newest run is the one that went, so only a fresh listing can name
            // another; cleanup may also have left none.
            let newest_kept_iter = match service.list_kept_iterations(code, cancel).await {
                Ok(relisted) => Some(relisted.newest.iter_num()).filter(|relisted_newest| *relisted_newest != iter_num),
                Err(ConsoleError::NotFound { .. }) => None,
                Err(error) => return Err(error),
            };
            Ok(RunDetail::NoLongerKept {
                newest_iter: newest_kept_iter,
            })
        })
        .await
    }

    /// Where the newest run of the job `code` is: in the first service, in configuration order,
    /// whose store keeps state of it.
    ///
    /// One listing of the job per service, all concurrent, each within `read_budget`. The answer
    /// comes as soon as the services before the first that keeps the job have answered: the
    /// services after it are not waited for. A service whose store cannot be reached or listed
    /// does not hide the job when another service keeps it.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] when no store keeps state of the job. When none does but a
    /// store could not be reached or listed in time, the first such failure instead, since that
    /// store may be the one keeping it.
    pub async fn find_newest_run(
        &self,
        code: &JobCode,
        read_budget: Duration,
        cancel: &CancellationToken,
    ) -> Result<RunLocation<'_>, ConsoleError> {
        let budget = ReadBudget::new(read_budget);
        // Polled together, answered in the order they were pushed: the configuration's.
        let mut listings: FuturesOrdered<_> = self
            .services
            .iter()
            .map(|service| async move {
                let listing = read_within(budget, service.list_kept_iterations(code, cancel)).await;
                (service, listing)
            })
            .collect();
        let mut first_failure = None;
        while let Some((service, listing)) = listings.next().await {
            match listing {
                // Returning drops the listings still running, which cancels them.
                Ok(kept_iterations) => {
                    return Ok(RunLocation {
                        service: &service.config.label,
                        iter_num: kept_iterations.newest.iter_num(),
                    });
                }
                Err(ConsoleError::NotFound { .. }) => {}
                Err(error) => {
                    if first_failure.is_none() {
                        first_failure = Some(error);
                    }
                }
            }
        }
        Err(first_failure.unwrap_or_else(|| ConsoleError::NotFound {
            what: format!("job {code} in any service"),
        }))
    }

    /// Label of the service that ran task `task_id` of run `iter_num` of the job `code`.
    ///
    /// One listing of the job per service, all concurrent, and every read within `read_budget`.
    /// When one store keeps the job, its service is the answer and no run is read. When several
    /// do - labels are unique, job codes need not be - run `iter_num` is read from each of them:
    /// the service whose run holds the task is the answer; failing that, the first, in
    /// configuration order, whose store no longer keeps the run, since only that run could have
    /// held it. A service whose store cannot be reached or listed does not hide the job when
    /// another service keeps it.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] when no store keeps state of the job, or when several do and each
    /// keeps run `iter_num` without the task. When no store keeps the job but one could not be
    /// reached or listed, the first such failure instead, since that store may be the one keeping
    /// it; likewise, when no store's run holds the task but a run could not be read, that read's
    /// failure. [`ConsoleError::TimedOut`] when `read_budget` runs out.
    pub async fn find_task_service(
        &self,
        code: &JobCode,
        iter_num: u64,
        task_id: Uuid,
        read_budget: Duration,
        cancel: &CancellationToken,
    ) -> Result<&str, ConsoleError> {
        let budget = ReadBudget::new(read_budget);
        let listings = join_all(self.services.iter().map(|service| async move {
            let listing = read_within(budget, service.list_kept_iterations(code, cancel)).await;
            (service, listing)
        }))
        .await;
        let mut first_failure = None;
        let mut keepers = Vec::with_capacity(listings.len());
        for (service, listing) in listings {
            match listing {
                Ok(kept_iterations) => keepers.push((service, kept_iterations)),
                Err(ConsoleError::NotFound { .. }) => {}
                Err(error) => {
                    first_failure.get_or_insert(error);
                }
            }
        }
        let [(first_keeper, _), ..] = keepers.as_slice() else {
            return Err(first_failure.unwrap_or_else(|| ConsoleError::NotFound {
                what: format!("job {code} in any service"),
            }));
        };
        if keepers.len() == 1 {
            return Ok(&first_keeper.config.label);
        }
        // Only a job several stores keep pays for reading the run, once per store.
        let holdings = join_all(keepers.iter().map(|(service, kept_iterations)| async move {
            let holding = read_within(
                budget,
                kept_iterations.find_task_holding(code, iter_num, task_id, cancel),
            )
            .await;
            (*service, holding)
        }))
        .await;
        let mut first_read_failure = None;
        let mut first_without_run = None;
        for (service, holding) in holdings {
            match holding {
                Ok(TaskHolding::HoldsTask) => return Ok(&service.config.label),
                Ok(TaskHolding::LacksTask) => {}
                Ok(TaskHolding::RunNotKept) => {
                    first_without_run.get_or_insert(service);
                }
                Err(error) => {
                    first_read_failure.get_or_insert(error);
                }
            }
        }
        match (first_read_failure, first_without_run) {
            (Some(error), _) => Err(error),
            (None, Some(service)) => Ok(&service.config.label),
            (None, None) => Err(ConsoleError::NotFound {
                what: format!("task {task_id} of run #{iter_num} of job {code}"),
            }),
        }
    }

    /// The service the configuration labels `label`.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] when no service has that label.
    fn find_service(&self, label: &str) -> Result<&ServiceReader, ConsoleError> {
        self.services
            .iter()
            .find(|service| service.config.label == label)
            .ok_or_else(|| ConsoleError::NotFound {
                what: format!("job service {label}"),
            })
    }
}

/// The reader `store` holds, or else the one `connect_store` makes, kept in `store` unless
/// another was kept first.
///
/// No lock is held while connecting: callers that find `store` empty each make an attempt of
/// their own, so a store that does not answer costs each of them one attempt rather than a queue
/// of everyone's, which would outlast the request timeout and lose whole pages. When several
/// succeed, all get the first one kept and the others are dropped. A failure leaves `store` empty,
/// so the next call tries again.
async fn load_or_connect_store<T, E, F, Fut>(store: &OnceLock<T>, connect_store: F) -> Result<&T, E>
where
    T: Send + Sync,
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, E>> + Send,
{
    if let Some(kept_reader) = store.get() {
        return Ok(kept_reader);
    }
    let new_reader = connect_store().await?;
    // `get_or_init` only moves the new reader in, so its lock is held for no I/O.
    Ok(store.get_or_init(|| new_reader))
}

/// The overview's summary of the job `listing` names: the listing and the newest iteration, read
/// from `store` before `budget` runs out.
async fn summarize_job(
    store: &JobStateReader,
    listing: JobListing,
    budget: ReadBudget,
    cancel: &CancellationToken,
) -> JobSummary {
    let newest_read = async { Ok(store.read_iteration(listing.code(), listing.newest(), cancel).await?) };
    let newest_run = read_within(budget, newest_read).await.map_err(|error| error.to_string());
    JobSummary {
        listing,
        newest: newest_run,
    }
}

/// A read budget and the moment it runs out, fixed when the budget is given: every read under it
/// ends by that moment, however late it starts.
#[derive(Debug, Clone, Copy)]
struct ReadBudget {
    /// How long the reads were given, which is what a read given up reports.
    duration: Duration,
    /// When the reads are given up.
    deadline: Instant,
}

impl ReadBudget {
    /// A budget of `duration`, running from now.
    fn new(duration: Duration) -> Self {
        Self {
            duration,
            deadline: Instant::now() + duration,
        }
    }
}

/// The outcome of `read`, given up when `budget` runs out.
///
/// # Errors
///
/// The error of `read`, or [`ConsoleError::TimedOut`] once `budget` runs out, naming the whole
/// budget: a read that starts late under a budget it shares names what the reads were given, not
/// the remainder it had.
async fn read_within<T>(
    budget: ReadBudget,
    read: impl Future<Output = Result<T, ConsoleError>>,
) -> Result<T, ConsoleError> {
    tokio::time::timeout_at(budget.deadline, read)
        .await
        .unwrap_or_else(|_elapsed| Err(ConsoleError::TimedOut { after: budget.duration }))
}

#[cfg(test)]
mod tests {
    use std::sync::OnceLock;
    use std::time::Duration;

    use icegate_common::jobs_storage::JobsStorageConfig;
    use tokio::time::Instant;

    use super::{JobsReader, ReadBudget, load_or_connect_store, read_within};
    use crate::config::{JobServiceConfig, JobsConfig};
    use crate::error::ConsoleError;

    /// How long each fake connection below takes, on the paused clock.
    const CONNECT_TIME: Duration = Duration::from_secs(10);

    /// The budget the reads below are given, on the paused clock.
    const READ_BUDGET: Duration = Duration::from_secs(10);

    /// A connection that takes [`CONNECT_TIME`] and then fails, like one to a store that does not
    /// answer within its request timeouts.
    async fn connect_unanswered() -> Result<u32, &'static str> {
        tokio::time::sleep(CONNECT_TIME).await;
        Err("store did not answer")
    }

    #[tokio::test(start_paused = true)]
    async fn failed_connections_do_not_queue_behind_each_other() {
        // Two pages reading one unreachable service at once must each wait for one attempt only:
        // queued attempts add up, and enough of them outlast the request timeout and lose the page.
        let store = OnceLock::new();
        let started = Instant::now();

        let (first, second) = tokio::join!(
            load_or_connect_store(&store, connect_unanswered),
            load_or_connect_store(&store, connect_unanswered),
        );
        let elapsed = started.elapsed();

        assert_eq!(first, Err("store did not answer"));
        assert_eq!(second, Err("store did not answer"));
        assert!(
            elapsed < CONNECT_TIME * 2,
            "the second attempt waited for the first: both done after {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn failed_connection_leaves_the_store_to_connect_again() {
        let store = OnceLock::new();

        let failed_load = load_or_connect_store(&store, || async { Err::<u32, &str>("store refused") }).await;
        let retried_load = load_or_connect_store(&store, || async { Ok::<u32, &str>(7) }).await;

        assert_eq!(failed_load, Err("store refused"));
        assert_eq!(retried_load, Ok(&7));
    }

    #[tokio::test(start_paused = true)]
    async fn first_kept_connection_is_shared_and_reused() {
        // Two pages connect at once and both succeed: both read through the reader kept first, and
        // a later read connects no more.
        let store = OnceLock::new();
        let connect_after = |seconds: u64, reader: u32| {
            move || async move {
                tokio::time::sleep(Duration::from_secs(seconds)).await;
                Ok::<u32, &str>(reader)
            }
        };

        let (faster_load, slower_load) = tokio::join!(
            load_or_connect_store(&store, connect_after(1, 1)),
            load_or_connect_store(&store, connect_after(2, 2)),
        );
        let later_load = load_or_connect_store(&store, || async { Err::<u32, &str>("connected again") }).await;

        assert_eq!(faster_load, Ok(&1));
        assert_eq!(slower_load, Ok(&1));
        assert_eq!(later_load, Ok(&1));
    }

    #[tokio::test(start_paused = true)]
    async fn read_not_done_within_its_budget_is_given_up_as_timed_out() {
        let read_start = Instant::now();
        let budget = ReadBudget::new(READ_BUDGET);

        let unanswered_read = read_within(budget, std::future::pending::<Result<u32, ConsoleError>>()).await;
        let ready_read = read_within(budget, async { Ok::<u32, ConsoleError>(7) }).await;

        assert!(
            matches!(unanswered_read, Err(ConsoleError::TimedOut { after }) if after == READ_BUDGET),
            "got {unanswered_read:?}"
        );
        assert_eq!(
            read_start.elapsed(),
            READ_BUDGET,
            "given up when the budget runs out, not later"
        );
        assert!(
            matches!(ready_read, Ok(7)),
            "a read ready when the budget has run out is kept: got {ready_read:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn read_started_late_in_its_budget_reports_the_whole_budget() {
        // The overview gives a service's listing and each job's read one budget, so a job's read
        // can start with a second of it left: it must name the budget, not "within 1 s".
        let budget = ReadBudget::new(READ_BUDGET);
        tokio::time::sleep(Duration::from_secs(9)).await;
        let late_read_start = Instant::now();

        let late_read = read_within(budget, std::future::pending::<Result<u32, ConsoleError>>()).await;

        assert!(
            matches!(late_read, Err(ConsoleError::TimedOut { after }) if after == READ_BUDGET),
            "got {late_read:?}"
        );
        assert_eq!(
            late_read_start.elapsed(),
            Duration::from_secs(1),
            "given up when the shared budget runs out"
        );
    }

    #[tokio::test]
    async fn connect_refuses_half_a_key_pair_as_a_config_error() {
        // The configuration check leaves the key pair to the conversion, so `connect` is where a
        // half-set pair surfaces; it must stop startup as a bad config, not pass as an outage.
        let mut storage = JobsStorageConfig::with_default_prefix("jobs/shift");
        storage.bucket = "job-state".to_string();
        storage.access_key_id = Some("access-key".to_string());
        let config = JobsConfig {
            services: vec![JobServiceConfig {
                label: "shift".to_string(),
                storage,
            }],
            trace_link_template: None,
            shift_service: None,
        };

        let connection = JobsReader::connect(&config).await;

        assert!(
            matches!(connection, Err(ConsoleError::Config(_))),
            "expected a config error, got {connection:?}"
        );
    }
}
