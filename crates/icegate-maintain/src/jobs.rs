//! Worker pool and job-state storage configuration, shared by every maintain
//! service that runs on a jobmanager pool.
//!
//! Compaction, the orphan sweep, WAL cleanup, and the pricing crawler each own a
//! pool, and every one of them is configured through the same
//! `jobsmanager.{worker_count, poll_interval_ms, scan_interval_secs, storage}`
//! shape — the shape ingest's `shift::config` exposes too. The types live here
//! rather than in one service's module so no service owns another's knobs, and
//! so a validation message can name the block it came from.

use icegate_common::jobs_storage::{JobStateStoreConfig, JobsStorageConfig};
use jobmanager::S3Config;
use serde::{Deserialize, Deserializer, Serialize};

use crate::error::MaintainError;

/// Default number of concurrent workers in a pool.
///
/// Mirrors ingest's `default_jobs_manager_worker_count`: half of the available
/// CPU parallelism (rounded up), leaving headroom for other work on the node.
fn default_worker_count() -> usize {
    std::thread::available_parallelism().map_or(1, |parallelism| parallelism.get().div_ceil(2))
}

/// Worker pool, discovery cadence, and job-state storage of one service.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct JobsManagerConfig {
    /// Number of concurrent tasks the pool runs (the jobmanager's own worker count).
    pub worker_count: usize,
    /// Jobmanager worker poll interval, in milliseconds.
    pub poll_interval_ms: u64,
    /// Period of the discovery loop, in seconds (maps to the jobmanager
    /// iteration interval).
    pub scan_interval_secs: u64,
    /// Jobs-state storage (S3), the same shape ingest's shift uses.
    #[serde(deserialize_with = "deserialize_jobs_storage")]
    pub storage: JobsStorageConfig,
}

/// The prefix a storage block that omits one keeps.
///
/// Every service's own `Default` names its prefix; this one is what a block that is present
/// but leaves `prefix` out falls back to, whichever service it belongs to.
const DEFAULT_JOBS_STATE_PREFIX: &str = "compactor";

fn deserialize_jobs_storage<'de, D: Deserializer<'de>>(deserializer: D) -> Result<JobsStorageConfig, D::Error> {
    JobsStorageConfig::deserialize_with_default_prefix(DEFAULT_JOBS_STATE_PREFIX, deserializer)
}

impl Default for JobsManagerConfig {
    fn default() -> Self {
        Self {
            worker_count: default_worker_count(),
            poll_interval_ms: 1_000,
            scan_interval_secs: 300,
            storage: JobsStorageConfig::with_default_prefix(DEFAULT_JOBS_STATE_PREFIX),
        }
    }
}

impl JobsManagerConfig {
    /// Validate the jobs-manager tunables and the job-state storage.
    ///
    /// `caller` names the section these values were read from; it prefixes every message so
    /// an operator is told which block to fix, not which validator ran.
    ///
    /// # Errors
    ///
    /// Returns [`MaintainError::Config`] if a tunable is zero or the
    /// [`JobsStorageConfig`] is invalid.
    pub fn validate(&self, caller: &str) -> Result<(), MaintainError> {
        if self.worker_count == 0 {
            return Err(MaintainError::Config(format!(
                "{caller}.jobsmanager.worker_count must be greater than zero"
            )));
        }
        if self.poll_interval_ms == 0 {
            return Err(MaintainError::Config(format!(
                "{caller}.jobsmanager.poll_interval_ms must be greater than zero"
            )));
        }
        if self.scan_interval_secs == 0 {
            return Err(MaintainError::Config(format!(
                "{caller}.jobsmanager.scan_interval_secs must be greater than zero"
            )));
        }
        self.storage
            .validate(&format!("{caller}.jobsmanager.storage"))
            .map_err(|error| MaintainError::Config(error.to_string()))
    }

    /// Convert the job-state storage to jobmanager's S3 configuration.
    ///
    /// `config_block` names the section these values were read from, as in [`Self::validate`].
    ///
    /// # Errors
    ///
    /// Returns [`MaintainError::Config`] naming the `{config_block}.jobsmanager.storage` block
    /// when only one of the two static keys is set.
    pub fn to_s3_config(&self, config_block: &str) -> Result<S3Config, MaintainError> {
        self.storage
            .to_s3_config()
            .map_err(|error| MaintainError::Config(format!("{config_block}.jobsmanager.storage: {error}")))
    }

    /// Convert the job-state storage to the jobmanager store it selects: Azure Blob when the
    /// block names an `azure` account, S3 otherwise.
    ///
    /// # Errors
    ///
    /// Same as [`Self::to_s3_config`] for an S3 store.
    pub fn to_store_config(&self, config_block: &str) -> Result<JobStateStoreConfig, MaintainError> {
        self.storage
            .to_store_config()
            .map_err(|error| MaintainError::Config(format!("{config_block}.jobsmanager.storage: {error}")))
    }
}

#[cfg(test)]
mod tests {
    use super::JobsManagerConfig;
    use crate::error::MaintainError;

    /// A config populated enough to pass validation: the bucket alone, with no
    /// endpoint and no keys.
    fn valid_config() -> JobsManagerConfig {
        let mut config = JobsManagerConfig::default();
        config.storage.bucket = "jobs".to_string();
        config
    }

    #[test]
    fn to_s3_config_succeeds_without_keys_or_endpoint() {
        assert!(valid_config().to_s3_config("gc").is_ok());
    }

    #[test]
    fn half_a_key_pair_names_the_config_block() {
        let halves = [(Some("access-key"), None), (None, Some("secret-key"))];

        for (access_key_id, secret_access_key) in halves {
            let mut config = valid_config();
            config.storage.access_key_id = access_key_id.map(str::to_string);
            config.storage.secret_access_key = secret_access_key.map(str::to_string);

            assert!(
                matches!(
                    config.to_s3_config("gc"),
                    Err(MaintainError::Config(ref message)) if message.contains("gc.jobsmanager.storage")
                ),
                "half a key pair ({access_key_id:?}, {secret_access_key:?}) must be a config error naming the block"
            );
        }
    }

    /// The block path is the machine-readable half of a config error: it is what
    /// tells an operator which of the four `jobsmanager` blocks to fix, and the
    /// shared validator used to name `compaction` for all of them.
    #[test]
    fn a_validation_error_names_the_block_it_came_from() {
        let config = JobsManagerConfig {
            worker_count: 0,
            ..JobsManagerConfig::default()
        };

        let error = config.validate("wal_cleanup").expect_err("zero workers must be rejected");

        assert!(
            error.to_string().contains("wal_cleanup.jobsmanager.worker_count"),
            "the error must name the block that carries the value, got: {error}"
        );
    }

    /// The same for the storage half, which is validated through the manager.
    #[test]
    fn a_storage_error_names_the_block_it_came_from() {
        let error = JobsManagerConfig::default()
            .validate("gc")
            .expect_err("an empty bucket must be rejected");

        assert!(
            error.to_string().contains("gc.jobsmanager.storage.bucket"),
            "the error must name the block that carries the value, got: {error}"
        );
    }

    /// The pool sizes itself from the node it runs on; a default that stopped
    /// doing so would silently under-use every maintain deployment.
    #[test]
    fn the_default_worker_count_follows_available_parallelism() {
        assert_eq!(JobsManagerConfig::default().worker_count, super::default_worker_count());
    }

    #[test]
    fn a_populated_config_validates() {
        valid_config().validate("compaction").expect("a populated config validates");
    }
}
