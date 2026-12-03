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

const QUEUE_BODY: &str = "queue:\n  common:\n    base_path: s3://wal/queue\n";

/// The five services the shipped stacks list, each under its own prefix in one bucket.
const JOBS_BODY: &str = r"
jobs:
  trace_link_template: http://grafana/explore?trace={trace_id}
  shift_service: shift
  services:
    - label: shift
      storage: { endpoint: 'http://s3:9000', bucket: jobs, prefix: shifter }
    - label: compaction
      storage: { endpoint: 'http://s3:9000', bucket: jobs, prefix: compactor }
    - label: GC
      storage: { endpoint: 'http://s3:9000', bucket: jobs, prefix: gc }
    - label: WAL cleanup
      storage: { endpoint: 'http://s3:9000', bucket: jobs, prefix: wal_cleanup }
    - label: pricing
      storage: { endpoint: 'http://s3:9000', bucket: jobs, prefix: pricing }
";

fn load_with_jobs(jobs_body: &str) -> Result<ConsoleConfig, ConsoleError> {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = write_config(&dir, &format!("{VALID_BODY}{QUEUE_BODY}{jobs_body}"));
    ConsoleConfig::from_file(&path)
}

fn expect_config_error(jobs_body: &str, needle: &str) {
    let error = load_with_jobs(jobs_body).expect_err("the block is rejected");

    assert!(
        matches!(&error, ConsoleError::Config(message) if message.contains(needle)),
        "want a config error naming {needle:?}, got {error:?}"
    );
}

#[test]
fn jobs_block_loads_with_every_service() {
    let config = load_with_jobs(JOBS_BODY).expect("the jobs block loads");

    let jobs = config.jobs.expect("the block is kept");
    let services: Vec<_> = jobs
        .services
        .iter()
        .map(|service| (service.label.as_str(), service.storage.prefix.as_str()))
        .collect();
    assert_eq!(
        services,
        [
            ("shift", "shifter"),
            ("compaction", "compactor"),
            ("GC", "gc"),
            ("WAL cleanup", "wal_cleanup"),
            ("pricing", "pricing"),
        ]
    );
    assert_eq!(
        jobs.trace_link_template.as_deref(),
        Some("http://grafana/explore?trace={trace_id}")
    );
    assert_eq!(jobs.shift_service.as_deref(), Some("shift"));
}

/// The Pipeline links a signal's shift job into the shift service; a label no service carries
/// would link into nothing.
#[test]
fn jobs_block_rejects_a_shift_service_it_does_not_list() {
    let body = JOBS_BODY.replace("shift_service: shift", "shift_service: shifter");

    expect_config_error(&body, "jobs.shift_service");
}

#[test]
fn jobs_block_without_a_shift_service_loads() {
    let config = load_with_jobs(&JOBS_BODY.replace("  shift_service: shift\n", "")).expect("the jobs block loads");

    assert_eq!(config.jobs.expect("the block is kept").shift_service, None);
}

#[test]
fn jobs_block_rejects_a_template_without_trace_id() {
    let body = JOBS_BODY.replace("{trace_id}", "trace");

    expect_config_error(&body, "trace_id");
}

#[test]
fn jobs_block_rejects_duplicate_labels() {
    let body = JOBS_BODY.replace("label: GC", "label: shift");

    expect_config_error(&body, "shift");
}

#[test]
fn jobs_block_rejects_empty_services() {
    expect_config_error("jobs:\n  services: []\n", "jobs.services");
}

#[test]
fn jobs_block_rejects_a_blank_label() {
    let body = JOBS_BODY.replace("label: GC", "label: ' '");

    expect_config_error(&body, "label");
}

/// A label is one segment of the job pages' paths, and a browser resolves a `.` or `..` segment,
/// percent-encoded or not, before it requests the page: the link would reach another path.
#[test]
fn jobs_block_rejects_a_dot_segment_label() {
    for label in [".", ".."] {
        let body = JOBS_BODY.replace("label: GC", &format!("label: '{label}'"));

        expect_config_error(&body, "jobs.services[2].label");
    }
}

/// The console reads other services' state, so a missing prefix must not fall back to a guess.
#[test]
fn jobs_block_rejects_a_service_without_a_prefix() {
    let body = JOBS_BODY.replace(", prefix: gc", "");

    expect_config_error(&body, "prefix");
}

#[test]
fn jobs_block_names_the_service_whose_storage_is_invalid() {
    let body = JOBS_BODY.replace("bucket: jobs, prefix: gc", "bucket: '', prefix: gc");

    expect_config_error(&body, "jobs.services[2].storage.bucket");
}

#[test]
fn jobs_block_rejects_unknown_fields() {
    let body = format!("{JOBS_BODY}  extra: 1\n");

    expect_config_error(&body, "extra");
}

/// A misspelled key would otherwise leave its setting at a default: `endpont` would read the
/// regional AWS endpoint instead of the store the file names.
#[test]
fn jobs_block_rejects_an_unknown_storage_key() {
    let body = JOBS_BODY.replace(
        "storage: { endpoint: 'http://s3:9000', bucket: jobs, prefix: gc }",
        "storage: { endpont: 'http://s3:9000', bucket: jobs, prefix: gc }",
    );

    expect_config_error(&body, "endpont");
}

#[test]
fn console_runs_without_a_jobs_block() {
    let config = load_with_jobs("").expect("a config without jobs loads");

    assert!(config.jobs.is_none());
}

/// The Compose config `file` of a service that writes job state, parsed.
fn read_compose_config(file: &str) -> serde_yaml::Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/docker").join(file);
    let text = std::fs::read_to_string(&path).expect("the Compose config reads");
    serde_yaml::from_str(&text).expect("the Compose config is YAML")
}

/// The Compose stack's file is the example the README points at, so it must keep loading, with
/// the services whose state the stack's other configs write: each service's store is the one its
/// writer names, or the console reads another place than the service writes to.
#[test]
fn compose_config_loads_with_its_job_services() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/docker/console.yaml");
    // Each label, with the Compose config and the block whose `jobsmanager.storage` writes its state.
    let writers = [
        ("shift", "ingest.yaml", "shift"),
        ("compaction", "maintain.yaml", "compaction"),
        ("GC", "maintain.yaml", "gc"),
        ("WAL cleanup", "maintain.yaml", "wal_cleanup"),
        ("pricing", "maintain.yaml", "pricing"),
    ];

    let config = ConsoleConfig::from_file(&path).expect("config/docker/console.yaml loads");

    let jobs = config.jobs.expect("the Compose stack shows jobs");
    let labels: Vec<_> = jobs.services.iter().map(|service| service.label.as_str()).collect();
    assert_eq!(labels, writers.map(|(label, _, _)| label));
    // The shift service is the one ingest's shift writes its jobs from.
    assert_eq!(jobs.shift_service.as_deref(), Some("shift"));
    for ((label, file, block), service) in writers.iter().zip(&jobs.services) {
        let writer_storage = &read_compose_config(file)[*block]["jobsmanager"]["storage"];
        let console_storage = &service.storage;
        for (key, console_value) in [
            ("endpoint", console_storage.endpoint.as_deref()),
            ("bucket", Some(console_storage.bucket.as_str())),
            ("prefix", Some(console_storage.prefix.as_str())),
            ("region", Some(console_storage.region.as_str())),
        ] {
            assert_eq!(
                writer_storage.get(key).and_then(serde_yaml::Value::as_str),
                console_value,
                "{label}: {file} {block}.jobsmanager.storage.{key}"
            );
        }
    }
}
