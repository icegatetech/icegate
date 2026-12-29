//! Job-state storage settings: where a service's jobmanager pool keeps its job state.
//!
//! Ingest's shift and each maintain service run their own pool against one S3 bucket and
//! keep their state under their own `prefix`. The settings are read by the services that
//! run a pool and by the console that reads that state, so they live here once.

use std::fmt;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};

use crate::storage::{AzureBlobConfig, REDACTED};

/// Job state serialization format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JobStateCodec {
    /// JSON-encoded job state.
    #[default]
    Json,
    /// CBOR-encoded job state.
    Cbor,
}

#[cfg(feature = "jobs")]
impl From<JobStateCodec> for jobmanager::JobStateCodecKind {
    fn from(codec: JobStateCodec) -> Self {
        match codec {
            JobStateCodec::Json => Self::Json,
            JobStateCodec::Cbor => Self::Cbor,
        }
    }
}

/// A job-state storage setting that is not usable.
///
/// The message is prefixed with the config path the caller passed to
/// [`JobsStorageConfig::validate`], so an operator is told which block to fix.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{block}.{field} {requirement}")]
pub struct JobsStorageError {
    block: String,
    field: &'static str,
    requirement: &'static str,
}

/// Job-state storage of one service: an S3 bucket, or an Azure Blob container when `azure` is
/// set.
///
/// Every service points its own `prefix` at the same bucket, so one service's job state
/// never collides with another's. There is deliberately no [`Default`]: the prefix default
/// belongs to the service, so a value is built with [`Self::with_default_prefix`] and a
/// config block is read with [`Self::deserialize_with_default_prefix`].
///
/// `Debug` redacts `secret_access_key`.
#[derive(Clone, Serialize)]
pub struct JobsStorageConfig {
    /// S3 endpoint URL, for an S3-compatible store or an AWS endpoint the SDK would not pick on
    /// its own. Its scheme selects TLS: `https://` connects over TLS, `http://` does not.
    /// Absent (or blank) means the SDK resolves the regional AWS endpoint.
    pub endpoint: Option<String>,
    /// Bucket name for job state.
    pub bucket: String,
    /// Prefix for job state objects.
    pub prefix: String,
    /// AWS region name.
    pub region: String,
    /// Job state serialization codec.
    pub job_state_codec: JobStateCodec,
    /// Request timeout for S3 operations, in seconds.
    pub request_timeout_secs: u64,
    /// Static access key ID for S3. Set together with `secret_access_key`, or leave both unset to
    /// sign with the AWS SDK's default credential chain. Blank counts as unset.
    pub access_key_id: Option<String>,
    /// Static secret access key for S3. Set together with `access_key_id`; see there.
    pub secret_access_key: Option<String>,
    /// Azure Blob account holding job state. When set, `bucket` names the blob container and
    /// the S3-only settings (`endpoint`, `region`, the key pair) are not read.
    pub azure: Option<AzureBlobConfig>,
}

// Manual `Debug` so an accidental log of a config holding the storage can never leak the
// secret key; the access key id is an identifier, not a secret.
impl fmt::Debug for JobsStorageConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobsStorageConfig")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("region", &self.region)
            .field("job_state_codec", &self.job_state_codec)
            .field("request_timeout_secs", &self.request_timeout_secs)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &self.secret_access_key.as_ref().map(|_| REDACTED))
            .field("azure", &self.azure)
            .finish()
    }
}

/// Declares the settings of a config block as written, each of them optional, as two structs
/// that read a key naming no setting differently, and the conversion between them.
///
/// The list of settings is written once, below, for both. What a struct does with an unknown key
/// is fixed when serde derives its reader, so the lenient and the strict read need a struct each.
macro_rules! declare_jobs_storage_fields {
    ($($setting:ident: $value:ty),+ $(,)?) => {
        /// The settings of a config block as written: any of them may be absent, and a key that
        /// names no setting is skipped.
        #[derive(Default, Deserialize)]
        #[serde(default)]
        struct JobsStorageFields {
            $($setting: Option<$value>,)+
        }

        /// [`JobsStorageFields`], refusing a key that names no setting.
        #[derive(Default, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        struct StrictJobsStorageFields {
            $($setting: Option<$value>,)+
        }

        impl From<StrictJobsStorageFields> for JobsStorageFields {
            fn from(fields: StrictJobsStorageFields) -> Self {
                Self {
                    $($setting: fields.$setting,)+
                }
            }
        }
    };
}

declare_jobs_storage_fields!(
    endpoint: String,
    bucket: String,
    prefix: String,
    region: String,
    job_state_codec: JobStateCodec,
    request_timeout_secs: u64,
    access_key_id: String,
    secret_access_key: String,
    azure: AzureBlobConfig,
);

impl JobsStorageConfig {
    /// A storage with every setting at its default, keeping job state under `prefix`.
    ///
    /// The bucket is empty, so [`Self::validate`] rejects the value until one is set.
    #[must_use]
    pub fn with_default_prefix(prefix: &str) -> Self {
        Self {
            endpoint: None,
            bucket: String::new(),
            prefix: prefix.to_string(),
            region: "us-east-1".to_string(),
            job_state_codec: JobStateCodec::default(),
            request_timeout_secs: 5,
            access_key_id: None,
            secret_access_key: None,
            azure: None,
        }
    }

    /// Read a config block, taking every setting the block omits from
    /// [`Self::with_default_prefix`] with `default_prefix`.
    ///
    /// Meant for a `#[serde(deserialize_with = ...)]` wrapper of the service that owns the
    /// block, so a block that leaves `prefix` out keeps that service's prefix.
    ///
    /// # Errors
    ///
    /// Returns the deserializer's error when the block is not a map of the settings.
    pub fn deserialize_with_default_prefix<'de, D>(default_prefix: &str, deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let fields = JobsStorageFields::deserialize(deserializer)?;
        Ok(Self::from_fields(fields, default_prefix))
    }

    /// Read a config block that must name its `prefix`, taking every other setting the block
    /// omits from [`Self::with_default_prefix`].
    ///
    /// For a reader of another service's job state: it has no prefix of its own to fall back
    /// to, and a guessed one would read the wrong service's state. For the same reason a key
    /// that names no setting is rejected rather than ignored: a misspelled `endpoint` would
    /// otherwise read the regional AWS endpoint instead of the store the block names.
    ///
    /// # Errors
    ///
    /// Returns the deserializer's error when the block is not a map of the settings, when it
    /// has no `prefix`, or when it holds a key that names no setting.
    pub fn deserialize_requiring_prefix<'de, D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let fields = JobsStorageFields::from(StrictJobsStorageFields::deserialize(deserializer)?);
        let prefix = fields.prefix.clone().ok_or_else(|| D::Error::missing_field("prefix"))?;
        Ok(Self::from_fields(fields, &prefix))
    }

    /// Complete the settings a block wrote with the defaults, keeping job state under
    /// `default_prefix` when the block names no prefix.
    fn from_fields(fields: JobsStorageFields, default_prefix: &str) -> Self {
        let defaults = Self::with_default_prefix(default_prefix);
        Self {
            endpoint: fields.endpoint,
            bucket: fields.bucket.unwrap_or(defaults.bucket),
            prefix: fields.prefix.unwrap_or(defaults.prefix),
            region: fields.region.unwrap_or(defaults.region),
            job_state_codec: fields.job_state_codec.unwrap_or(defaults.job_state_codec),
            request_timeout_secs: fields.request_timeout_secs.unwrap_or(defaults.request_timeout_secs),
            access_key_id: fields.access_key_id,
            secret_access_key: fields.secret_access_key,
            azure: fields.azure,
        }
    }

    /// Validate the values.
    ///
    /// `block` is the config path of this storage (`"gc.jobsmanager.storage"`), and prefixes
    /// the error so the operator is told which block to fix.
    ///
    /// An absent endpoint and absent keys are valid: they select the AWS regional endpoint and
    /// the default credential chain. Half a key pair is rejected by [`Self::to_s3_config`],
    /// where the keys are read.
    ///
    /// # Errors
    ///
    /// Returns [`JobsStorageError`] when the bucket, prefix or region is blank or the request
    /// timeout is zero.
    pub fn validate(&self, block: &str) -> Result<(), JobsStorageError> {
        let invalid = |field, requirement| JobsStorageError {
            block: block.to_string(),
            field,
            requirement,
        };
        if self.bucket.trim().is_empty() {
            return Err(invalid("bucket", "cannot be empty"));
        }
        if self.prefix.trim().is_empty() {
            return Err(invalid("prefix", "cannot be empty"));
        }
        // The region signs S3 requests only; an Azure container has none.
        if self.azure.is_none() && self.region.trim().is_empty() {
            return Err(invalid("region", "cannot be empty"));
        }
        if let Some(azure) = &self.azure {
            let azure_fields = [
                ("azure.endpoint", &azure.endpoint),
                ("azure.account_name", &azure.account_name),
                ("azure.account_key", &azure.account_key),
            ];
            if let Some((field, _)) = azure_fields.into_iter().find(|(_, value)| value.trim().is_empty()) {
                return Err(invalid(field, "cannot be empty"));
            }
        }
        if self.request_timeout_secs == 0 {
            return Err(invalid("request_timeout_secs", "must be greater than zero"));
        }
        Ok(())
    }

    /// Convert to jobmanager's S3 storage configuration.
    ///
    /// Static keys, when configured, sign every request; otherwise the AWS SDK's default
    /// credential chain does. No environment variable is read here.
    ///
    /// # Errors
    ///
    /// Returns [`crate::storage::StaticCredentialsError`] when only one of the two keys is
    /// set; the caller prefixes its own config path.
    #[cfg(feature = "jobs")]
    pub fn to_s3_config(&self) -> Result<jobmanager::S3Config, crate::storage::StaticCredentialsError> {
        let credentials = crate::storage::StaticCredentials::from_parts(
            self.access_key_id.clone(),
            self.secret_access_key.clone(),
            None,
        )?;

        let mut s3_config = jobmanager::S3Config::new(self.bucket.as_str(), self.region.as_str());
        if let Some(endpoint) = self.resolve_endpoint() {
            s3_config = s3_config.with_endpoint(endpoint);
        }
        if let Some(credentials) = credentials {
            s3_config = s3_config.with_static_credentials(
                credentials.access_key_id,
                credentials.secret_access_key,
                credentials.session_token,
            );
        }

        Ok(s3_config
            .with_state_prefix(self.prefix.as_str())
            .with_job_state_codec(self.job_state_codec.into())
            .with_request_timeout(std::time::Duration::from_secs(self.request_timeout_secs)))
    }

    /// Convert to the jobmanager store this block selects: Azure Blob when `azure` is set,
    /// S3 otherwise.
    ///
    /// # Errors
    ///
    /// Same as [`Self::to_s3_config`] for an S3 store; an Azure store cannot fail here.
    #[cfg(feature = "jobs")]
    pub fn to_store_config(&self) -> Result<JobStateStoreConfig, crate::storage::StaticCredentialsError> {
        let Some(azure) = self.azure.as_ref() else {
            return Ok(JobStateStoreConfig::S3(Box::new(self.to_s3_config()?)));
        };
        let azure_config = jobmanager::AzureConfig::new(
            azure.endpoint.as_str(),
            azure.account_name.as_str(),
            azure.account_key.as_str(),
            self.bucket.as_str(),
        )
        .with_state_prefix(self.prefix.as_str())
        .with_job_state_codec(self.job_state_codec.into())
        .with_request_timeout(std::time::Duration::from_secs(self.request_timeout_secs));
        Ok(JobStateStoreConfig::Azure(Box::new(azure_config)))
    }

    /// The endpoint to connect to, or `None` when the SDK should resolve the regional AWS one.
    ///
    /// A blank value counts as absent: a deployment that renders `endpoint: ""` for "no endpoint"
    /// must not hand the SDK an endpoint named by the empty string.
    #[cfg(any(feature = "jobs", test))]
    fn resolve_endpoint(&self) -> Option<&str> {
        self.endpoint.as_deref().filter(|endpoint| !endpoint.trim().is_empty())
    }
}

/// The jobmanager store that holds one service's job state.
// Boxed because the two configs differ widely in size; `Box` keeps the enum small.
#[cfg(feature = "jobs")]
pub enum JobStateStoreConfig {
    /// An S3-compatible bucket.
    S3(Box<jobmanager::S3Config>),
    /// An Azure Blob Storage container.
    Azure(Box<jobmanager::AzureConfig>),
}

// The jobmanager configs implement no `Debug` and carry credentials, so only the store kind
// is named.
#[cfg(feature = "jobs")]
impl fmt::Debug for JobStateStoreConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::S3(_) => formatter.write_str("JobStateStoreConfig::S3"),
            Self::Azure(_) => formatter.write_str("JobStateStoreConfig::Azure"),
        }
    }
}

#[cfg(feature = "jobs")]
impl JobStateStoreConfig {
    /// Point a pool's `builder` at this store.
    #[must_use]
    pub fn attach_to(self, builder: jobmanager::JobsManagerBuilder) -> jobmanager::JobsManagerBuilder {
        match self {
            Self::S3(s3_config) => builder.s3(*s3_config),
            Self::Azure(azure_config) => builder.azure(*azure_config),
        }
    }

    /// Replace the retry policy of the store's requests.
    #[must_use]
    pub fn with_retrier_config(self, retrier_config: jobmanager::RetrierConfig) -> Self {
        match self {
            Self::S3(s3_config) => Self::S3(Box::new(s3_config.with_retrier_config(retrier_config))),
            Self::Azure(azure_config) => Self::Azure(Box::new(azure_config.with_retrier_config(retrier_config))),
        }
    }

    /// Open a read-only reader of the job state in this store.
    ///
    /// # Errors
    ///
    /// Returns the jobmanager error when the store cannot be reached.
    pub async fn connect_reader(self) -> jobmanager::Result<jobmanager::JobStateReader> {
        match self {
            Self::S3(s3_config) => jobmanager::JobStateReader::s3(*s3_config).await,
            Self::Azure(azure_config) => jobmanager::JobStateReader::azure(*azure_config).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::{JobStateCodec, JobsStorageConfig};
    use crate::storage::AzureBlobConfig;

    /// A service config holding the storage the way the services do.
    #[derive(Deserialize)]
    struct Holder {
        #[serde(deserialize_with = "read_gc_storage")]
        storage: JobsStorageConfig,
    }

    fn read_gc_storage<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<JobsStorageConfig, D::Error> {
        JobsStorageConfig::deserialize_with_default_prefix("gc", deserializer)
    }

    fn read(yaml: &str) -> JobsStorageConfig {
        serde_yaml::from_str::<Holder>(yaml).expect("parse storage block").storage
    }

    fn valid_storage() -> JobsStorageConfig {
        JobsStorageConfig {
            bucket: "jobs".to_string(),
            ..JobsStorageConfig::with_default_prefix("gc")
        }
    }

    #[test]
    fn a_block_without_a_prefix_keeps_the_default_prefix_and_other_defaults() {
        let storage = read("storage:\n  bucket: jobs\n");

        assert_eq!(storage.prefix, "gc");
        assert_eq!(storage.bucket, "jobs");
        assert_eq!(storage.region, "us-east-1");
        assert_eq!(storage.request_timeout_secs, 5);
        assert_eq!(storage.job_state_codec, JobStateCodec::Json);
        assert_eq!(storage.endpoint, None);
    }

    /// A reader of another service's state has no prefix to fall back to.
    #[test]
    fn a_block_read_requiring_a_prefix_rejects_one_without() {
        #[derive(Deserialize)]
        struct Reader {
            #[serde(deserialize_with = "JobsStorageConfig::deserialize_requiring_prefix")]
            storage: JobsStorageConfig,
        }

        let error = serde_yaml::from_str::<Reader>("storage:\n  bucket: jobs\n")
            .err()
            .expect("a block without a prefix is rejected");
        assert!(error.to_string().contains("prefix"), "got {error}");

        let reader = serde_yaml::from_str::<Reader>("storage:\n  bucket: jobs\n  prefix: own\n")
            .expect("a block with a prefix is read");
        assert_eq!(reader.storage.prefix, "own");
        assert_eq!(reader.storage.region, "us-east-1");
    }

    /// A reader of another service's state gets no default for a key it misspells.
    #[test]
    fn a_block_read_requiring_a_prefix_rejects_an_unknown_key() {
        #[derive(Debug, Deserialize)]
        struct Reader {
            #[serde(deserialize_with = "JobsStorageConfig::deserialize_requiring_prefix")]
            #[allow(dead_code, reason = "only the outcome of reading the block is asserted")]
            storage: JobsStorageConfig,
        }

        let error =
            serde_yaml::from_str::<Reader>("storage:\n  bucket: jobs\n  endpont: http://s3:9000\n  prefix: own\n")
                .expect_err("an unknown key is rejected");

        assert!(error.to_string().contains("endpont"), "got {error}");
        assert_eq!(
            error.location().map(|location| (location.line(), location.column())),
            Some((3, 3)),
            "the error points at the unknown key: {error}"
        );
    }

    /// A value the strict read refuses is pointed at where the file holds it.
    #[test]
    fn a_block_read_requiring_a_prefix_points_at_a_value_it_refuses() {
        #[derive(Debug, Deserialize)]
        struct Reader {
            #[serde(deserialize_with = "JobsStorageConfig::deserialize_requiring_prefix")]
            #[allow(dead_code, reason = "only the outcome of reading the block is asserted")]
            storage: JobsStorageConfig,
        }

        let error =
            serde_yaml::from_str::<Reader>("storage:\n  bucket: jobs\n  prefix: own\n  request_timeout_secs: soon\n")
                .expect_err("a timeout that is not a number is rejected");

        assert_eq!(
            error.location().map(|location| (location.line(), location.column())),
            Some((4, 25)),
            "the error points at the refused value: {error}"
        );
    }

    /// An unquoted `2024` is text to a setting that is text: the strict read takes it as the
    /// lenient read does.
    #[test]
    fn a_block_read_requiring_a_prefix_reads_a_number_like_text_as_the_lenient_read_does() {
        #[derive(Deserialize)]
        struct Reader {
            #[serde(deserialize_with = "JobsStorageConfig::deserialize_requiring_prefix")]
            storage: JobsStorageConfig,
        }
        let block = "storage:\n  bucket: 2024\n  prefix: 2024\n  region: 1\n";

        let strict_storage = serde_yaml::from_str::<Reader>(block).expect("number-like text is read").storage;
        let lenient_storage = read(block);

        assert_eq!(strict_storage.bucket, "2024");
        assert_eq!(strict_storage.prefix, "2024");
        assert_eq!(strict_storage.region, "1");
        assert_eq!(
            serde_yaml::to_value(&strict_storage).expect("the strict read's config serializes"),
            serde_yaml::to_value(&lenient_storage).expect("the lenient read's config serializes"),
            "both reads give the same config"
        );
    }

    /// The strict read reads every setting as its type, an enum and a number included.
    #[test]
    fn a_block_read_requiring_a_prefix_reads_every_value_it_sets() {
        #[derive(Deserialize)]
        struct Reader {
            #[serde(deserialize_with = "JobsStorageConfig::deserialize_requiring_prefix")]
            storage: JobsStorageConfig,
        }

        let storage = serde_yaml::from_str::<Reader>(
            "storage:\n  endpoint: http://s3:9000\n  bucket: jobs\n  prefix: own\n  region: eu-west-1\n  \
             job_state_codec: cbor\n  request_timeout_secs: 9\n  access_key_id: key\n  secret_access_key: secret\n",
        )
        .expect("a block naming every setting is read")
        .storage;

        assert_eq!(storage.endpoint.as_deref(), Some("http://s3:9000"));
        assert_eq!(storage.bucket, "jobs");
        assert_eq!(storage.prefix, "own");
        assert_eq!(storage.region, "eu-west-1");
        assert_eq!(storage.job_state_codec, JobStateCodec::Cbor);
        assert_eq!(storage.request_timeout_secs, 9);
        assert_eq!(storage.access_key_id.as_deref(), Some("key"));
        assert_eq!(storage.secret_access_key.as_deref(), Some("secret"));
        // A console config may be TOML too, whose integers are signed.
        let toml_storage = toml::from_str::<Reader>(
            "[storage]\nbucket = \"jobs\"\nprefix = \"own\"\njob_state_codec = \"cbor\"\nrequest_timeout_secs = 9\n",
        )
        .expect("a TOML block is read")
        .storage;
        assert_eq!(toml_storage.job_state_codec, JobStateCodec::Cbor);
        assert_eq!(toml_storage.request_timeout_secs, 9);
    }

    /// The services' own blocks stay lenient, so a config they loaded before keeps loading.
    #[test]
    fn a_block_read_with_a_default_prefix_ignores_an_unknown_key() {
        let storage = read("storage:\n  bucket: jobs\n  unknown_key: 1\n");

        assert_eq!(storage.bucket, "jobs");
        assert_eq!(storage.prefix, "gc");
    }

    #[test]
    fn a_block_reads_every_value_it_sets() {
        let storage = read(
            "storage:\n  endpoint: http://s3:9000\n  bucket: jobs\n  prefix: own\n  region: eu-west-1\n  \
             job_state_codec: cbor\n  request_timeout_secs: 9\n  access_key_id: key\n  secret_access_key: secret\n",
        );

        assert_eq!(storage.endpoint.as_deref(), Some("http://s3:9000"));
        assert_eq!(storage.prefix, "own");
        assert_eq!(storage.region, "eu-west-1");
        assert_eq!(storage.job_state_codec, JobStateCodec::Cbor);
        assert_eq!(storage.request_timeout_secs, 9);
        assert_eq!(storage.access_key_id.as_deref(), Some("key"));
        assert_eq!(storage.secret_access_key.as_deref(), Some("secret"));
    }

    #[test]
    fn validate_names_the_block_and_the_field() {
        let cases = [
            (
                JobsStorageConfig {
                    bucket: " ".to_string(),
                    ..valid_storage()
                },
                "gc.jobsmanager.storage.bucket cannot be empty",
            ),
            (
                JobsStorageConfig {
                    prefix: String::new(),
                    ..valid_storage()
                },
                "gc.jobsmanager.storage.prefix cannot be empty",
            ),
            (
                JobsStorageConfig {
                    region: String::new(),
                    ..valid_storage()
                },
                "gc.jobsmanager.storage.region cannot be empty",
            ),
            (
                JobsStorageConfig {
                    request_timeout_secs: 0,
                    ..valid_storage()
                },
                "gc.jobsmanager.storage.request_timeout_secs must be greater than zero",
            ),
            (
                JobsStorageConfig {
                    azure: Some(AzureBlobConfig {
                        endpoint: "http://azurite:10000/devstoreaccount1".to_string(),
                        account_name: "devstoreaccount1".to_string(),
                        account_key: " ".to_string(),
                    }),
                    ..valid_storage()
                },
                "gc.jobsmanager.storage.azure.account_key cannot be empty",
            ),
            (
                JobsStorageConfig {
                    azure: Some(AzureBlobConfig {
                        endpoint: " ".to_string(),
                        account_name: "devstoreaccount1".to_string(),
                        account_key: "key".to_string(),
                    }),
                    ..valid_storage()
                },
                "gc.jobsmanager.storage.azure.endpoint cannot be empty",
            ),
            (
                JobsStorageConfig {
                    azure: Some(AzureBlobConfig {
                        endpoint: "http://azurite:10000/devstoreaccount1".to_string(),
                        account_name: String::new(),
                        account_key: "key".to_string(),
                    }),
                    ..valid_storage()
                },
                "gc.jobsmanager.storage.azure.account_name cannot be empty",
            ),
        ];

        for (storage, message) in cases {
            let error = storage.validate("gc.jobsmanager.storage").expect_err("must be rejected");
            assert_eq!(error.to_string(), message);
        }
        valid_storage().validate("gc.jobsmanager.storage").expect("valid storage");
    }

    #[test]
    fn a_blank_endpoint_counts_as_absent() {
        let cases = [
            (None, None),
            (Some(""), None),
            (Some("  "), None),
            (Some("http://localhost:9000"), Some("http://localhost:9000")),
        ];

        for (configured, resolved) in cases {
            let storage = JobsStorageConfig {
                endpoint: configured.map(str::to_string),
                ..valid_storage()
            };

            assert_eq!(storage.resolve_endpoint(), resolved, "endpoint {configured:?}");
        }
    }

    /// The secret reaches logs through any `{:?}` of a config that holds the storage.
    #[test]
    fn debug_output_does_not_contain_the_secret_access_key() {
        let storage = JobsStorageConfig {
            access_key_id: Some("access-key".to_string()),
            secret_access_key: Some("secret-key-must-not-leak".to_string()),
            ..valid_storage()
        };

        let formatted = format!("{storage:?}");

        assert!(!formatted.contains("secret-key-must-not-leak"), "got {formatted}");
        assert!(
            formatted.contains("access-key"),
            "the key id is an identifier, got {formatted}"
        );
    }

    #[test]
    fn to_s3_config_accepts_no_keys_and_a_full_pair_and_rejects_half_a_pair() {
        assert!(valid_storage().to_s3_config().is_ok());
        let pair = JobsStorageConfig {
            access_key_id: Some("access-key".to_string()),
            secret_access_key: Some("secret-key".to_string()),
            ..valid_storage()
        };
        assert!(pair.to_s3_config().is_ok());
        let blank = JobsStorageConfig {
            access_key_id: Some(String::new()),
            secret_access_key: Some("  ".to_string()),
            ..valid_storage()
        };
        assert!(blank.to_s3_config().is_ok(), "blank keys are absent keys");

        let halves = [(Some("access-key"), None), (None, Some("secret-key"))];
        for (access_key_id, secret_access_key) in halves {
            let half = JobsStorageConfig {
                access_key_id: access_key_id.map(str::to_string),
                secret_access_key: secret_access_key.map(str::to_string),
                ..valid_storage()
            };
            assert!(
                half.to_s3_config().is_err(),
                "half a key pair ({access_key_id:?}, {secret_access_key:?})"
            );
        }
    }

    /// The block an Azure deployment writes: no region, the account under `azure`.
    const AZURE_BLOCK: &str = "storage:\n  bucket: jobs\n  region: \"\"\n  azure:\n    endpoint: http://127.0.0.1:10000/devstoreaccount1\n    account_name: devstoreaccount1\n    account_key: a2V5\n";

    #[test]
    fn an_azure_block_reads_the_account_and_needs_no_region() {
        let storage = read(AZURE_BLOCK);

        let azure = storage.azure.as_ref().expect("azure account");
        assert_eq!(azure.endpoint, "http://127.0.0.1:10000/devstoreaccount1");
        assert_eq!(azure.account_name, "devstoreaccount1");
        assert_eq!(azure.account_key, "a2V5");
        assert_eq!(storage.validate("gc.jobsmanager.storage"), Ok(()));
    }

    #[test]
    fn an_s3_block_without_a_region_is_rejected() {
        let storage = JobsStorageConfig {
            region: String::new(),
            ..valid_storage()
        };
        assert!(storage.validate("gc.jobsmanager.storage").is_err());
    }

    #[test]
    fn the_debug_output_of_an_azure_block_hides_the_account_key() {
        let rendered = format!("{:?}", read(AZURE_BLOCK));
        assert!(!rendered.contains("a2V5"), "account key leaked: {rendered}");
    }

    #[cfg(feature = "jobs")]
    #[test]
    fn the_store_is_azure_exactly_when_an_account_is_configured() {
        use super::JobStateStoreConfig;

        assert!(matches!(
            read(AZURE_BLOCK).to_store_config(),
            Ok(JobStateStoreConfig::Azure(_))
        ));
        assert!(matches!(
            valid_storage().to_store_config(),
            Ok(JobStateStoreConfig::S3(_))
        ));
    }
}
