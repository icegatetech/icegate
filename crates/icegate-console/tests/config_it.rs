//! Loading the console configuration from a file.

// Helpers below `expect` on setup that cannot fail in a healthy test run; clippy exempts only
// `#[test]` bodies themselves.
#![allow(clippy::expect_used)]

use std::path::PathBuf;

use icegate_console::config::ConsoleConfig;
use icegate_console::error::ConsoleError;

const VALID_BODY: &str = r"
catalog:
  backend: !memory
  warehouse: s3://warehouse/
storage:
  backend: !memory
tracing:
  enabled: false
";

fn write_config(dir: &tempfile::TempDir, body: &str) -> PathBuf {
    let path = dir.path().join("console.yaml");
    std::fs::write(&path, body).expect("write config");
    path
}

#[test]
fn config_loads_a_valid_file() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = write_config(
        &dir,
        &format!("{VALID_BODY}queue:\n  common:\n    base_path: s3://wal/queue\n"),
    );

    let config = ConsoleConfig::from_file(&path).expect("a valid config loads");

    assert_eq!(config.queue.common.base_path, "s3://wal/queue");
}

#[test]
fn config_rejects_unknown_fields() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = write_config(
        &dir,
        &format!("{VALID_BODY}queue:\n  common:\n    base_path: s3://wal/queue\nextra: 1\n"),
    );

    let error = ConsoleConfig::from_file(&path).expect_err("an unknown key is rejected");

    assert!(matches!(error, ConsoleError::Config(_)), "got {error:?}");
}

#[test]
fn config_rejects_empty_queue_base_path() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = write_config(&dir, &format!("{VALID_BODY}queue:\n  common:\n    base_path: ''\n"));

    let error = ConsoleConfig::from_file(&path).expect_err("an empty base path is rejected");

    // Config, not the Queue read-failure variant: a bad file must not report as a 502.
    assert!(
        matches!(&error, ConsoleError::Config(message) if message.contains("base_path")),
        "got {error:?}"
    );
}

#[test]
fn config_rejects_empty_http_host() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = write_config(
        &dir,
        &format!("{VALID_BODY}queue:\n  common:\n    base_path: s3://wal/queue\nhttp:\n  host: ''\n"),
    );

    let error = ConsoleConfig::from_file(&path).expect_err("an empty host is rejected");

    assert!(matches!(error, ConsoleError::Config(_)), "got {error:?}");
}
