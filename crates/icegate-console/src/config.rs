//! Console configuration.

use std::path::{Path, PathBuf};

use icegate_common::{CatalogConfig, StorageConfig, TlsConfig, TracingConfig};
use icegate_queue::QueueConfig;
use serde::Deserialize;

use crate::error::ConsoleError;

/// Where the image ships the stylesheets and scripts the pages link to.
const DEFAULT_STATIC_DIR: &str = "/usr/local/share/icegate/console/static";

/// Console configuration.
///
/// Unknown keys are rejected, so a misspelled key fails the load instead of leaving its
/// setting at a default the file claims to override (pinned by `config_rejects_unknown_fields`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConsoleConfig {
    /// Iceberg catalog to read.
    pub catalog: CatalogConfig,
    /// Storage backend the catalog's files live in.
    pub storage: StorageConfig,
    /// WAL queue location. Must name the same `base_path` ingest writes to.
    pub queue: QueueConfig,
    /// HTTP listener.
    #[serde(default)]
    pub http: HttpConfig,
    /// Server-side TLS for the listener. Absent means plaintext.
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    /// `OpenTelemetry` tracing.
    #[serde(default)]
    pub tracing: TracingConfig,
    /// Directory served under `/static`.
    #[serde(default = "default_static_dir")]
    pub static_dir: PathBuf,
}

/// HTTP listener settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HttpConfig {
    /// Address to bind.
    pub host: String,
    /// Port to bind.
    pub port: u16,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".to_string(),
            port: 8282,
        }
    }
}

fn default_static_dir() -> PathBuf {
    PathBuf::from(DEFAULT_STATIC_DIR)
}

impl ConsoleConfig {
    /// Load the configuration from a TOML or YAML file, then validate it.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::Config`] when the file cannot be read or parsed, contains an unknown key,
    /// or fails [`Self::validate`].
    pub fn from_file(path: &Path) -> Result<Self, ConsoleError> {
        let config: Self = icegate_common::load_config_file(path).map_err(into_config_error)?;
        config.validate()?;
        Ok(config)
    }

    /// Check everything that can be judged from the file alone: catalog, storage, queue, TLS,
    /// tracing, and a non-empty `http.host`.
    ///
    /// The TLS certificate and key files are judged when the listener loads them.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::Config`] naming the first invalid setting.
    pub fn validate(&self) -> Result<(), ConsoleError> {
        self.catalog.validate().map_err(into_config_error)?;
        self.storage.validate().map_err(into_config_error)?;
        self.queue.validate().map_err(into_config_error)?;
        if let Some(tls) = &self.tls {
            tls.validate().map_err(into_config_error)?;
        }
        self.tracing.validate().map_err(into_config_error)?;
        if self.http.host.trim().is_empty() {
            return Err(ConsoleError::Config("http.host must not be empty".to_string()));
        }
        Ok(())
    }
}

/// Report a sub-config failure as [`ConsoleError::Config`] whatever type it came as.
///
/// Generic over the error so one mapping serves `icegate-common` and `icegate-queue` alike.
fn into_config_error(error: impl std::fmt::Display) -> ConsoleError {
    ConsoleError::Config(error.to_string())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::ConsoleConfig;

    #[test]
    fn config_defaults_http_and_static_dir() {
        let yaml = r"
catalog:
  backend: !memory
  warehouse: s3://warehouse/
storage:
  backend: !memory
queue:
  common:
    base_path: s3://wal/queue
";
        let config: ConsoleConfig = serde_yaml::from_str(yaml).expect("a minimal config parses");

        assert_eq!(config.http.port, 8282);
        assert_eq!(config.http.host, "0.0.0.0");
        assert_eq!(
            config.static_dir,
            PathBuf::from("/usr/local/share/icegate/console/static")
        );
    }
}
