//! Testing utilities for integration tests and benchmarks.
//!
//! This module provides reusable infrastructure for setting up test environments:
//! - Object-storage containers for S3-compatible object storage
//! - An Azure Blob Storage emulator container
//! - AWS S3 client configuration helpers
//! - Draining the server task a test or benchmark harness spawned
//! - A catalog wrapper that commits as another writer right after a commit
//! - The check that each task of a pool recorded the trace of its execution
//!
//! Split across features so a consumer pays only for what it uses: the
//! object-storage helpers need `testing`, the harness helpers only
//! `test-harness`, and the check of a pool's execution traces needs `testing`
//! together with `jobs`. `testing` also enables the in-memory span exporter of
//! `opentelemetry_sdk` that check reads.

/// Azure Blob Storage emulator testcontainer setup.
#[cfg(feature = "testing")]
pub mod azurite;
/// A catalog wrapper that interleaves another writer's commit.
#[cfg(feature = "testing")]
pub mod catalog;
/// Object-storage testcontainer setup.
#[cfg(feature = "testing")]
pub mod container;
/// The check that a pool's tasks recorded their execution traces.
#[cfg(all(feature = "testing", feature = "jobs"))]
pub mod execution_trace;
/// AWS S3 client helpers.
#[cfg(feature = "testing")]
pub mod s3;
/// Draining a harness-spawned server task.
#[cfg(feature = "test-harness")]
pub mod server_task;

#[cfg(feature = "testing")]
pub use azurite::{AZURITE_ACCOUNT_KEY, AZURITE_ACCOUNT_NAME, AzuriteTestContainer};
#[cfg(feature = "testing")]
pub use catalog::CatalogWithInterleavedAppend;
#[cfg(feature = "testing")]
pub use container::S3TestContainer;
#[cfg(all(feature = "testing", feature = "jobs"))]
pub use execution_trace::{ExecutionTraceError, verify_task_execution_traces};
#[cfg(feature = "testing")]
pub use s3::{create_s3_bucket, create_s3_object_store};
