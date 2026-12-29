//! Common utilities for IceGate.

/// The Iceberg catalog name registered with `DataFusion`.
pub const ICEBERG_CATALOG: &str = "iceberg";

/// The Iceberg namespace for `IceGate` tables.
pub const ICEGATE_NAMESPACE: &str = "icegate";

/// Table name constants.
pub const LOGS_TABLE: &str = "logs";
/// Table name for distributed trace spans.
pub const SPANS_TABLE: &str = "spans";
/// Table name for semantic events.
pub const EVENTS_TABLE: &str = "events";
/// Table name for metrics.
pub const METRICS_TABLE: &str = "metrics";
/// Table name for LLM operations.
pub const OPERATIONS_TABLE: &str = "operations";

/// Fully qualified table name for logs (`iceberg.icegate.logs`).
pub const LOGS_TABLE_FQN: &str = "iceberg.icegate.logs";
/// Fully qualified table name for spans (`iceberg.icegate.spans`).
pub const SPANS_TABLE_FQN: &str = "iceberg.icegate.spans";
/// Fully qualified table name for events (`iceberg.icegate.events`).
pub const EVENTS_TABLE_FQN: &str = "iceberg.icegate.events";
/// Fully qualified table name for metrics (`iceberg.icegate.metrics`).
pub const METRICS_TABLE_FQN: &str = "iceberg.icegate.metrics";
/// Fully qualified table name for operations (`iceberg.icegate.operations`).
pub const OPERATIONS_TABLE_FQN: &str = "iceberg.icegate.operations";

/// Table name for global LLM rate cards.
pub const PRICES_TABLE: &str = "prices";
/// Fully qualified table name for prices (`iceberg.icegate.prices`).
pub const PRICES_TABLE_FQN: &str = "iceberg.icegate.prices";
// TODO: remove this view once its readers query
// `PRICES_EFFECTIVE_BY_TIME_OF_DAY_TABLE` with the time-of-day predicate; it
// exists only so readers written before the week-minute columns keep one row
// per key without a change coordinated with the release that added them.
/// View name exposing the rows of [`PRICES_TABLE`] that are not time-scoped
/// (both week-minute columns NULL), with a derived `valid_to` column.
///
/// At any instant it holds at most one row per context tier of a rate line,
/// as it did before the time-of-day columns existed, so a reader that does not
/// filter on the time of day cannot match a model several times. A model
/// priced only by time-of-day windows is absent from it.
pub const PRICES_EFFECTIVE_TABLE: &str = "prices_effective";
/// View name exposing every [`PRICES_TABLE`] row with a derived `valid_to`,
/// time-scoped rows included. A reader of it applies the time-of-day
/// predicate documented on [`schema::prices_schema`].
pub const PRICES_EFFECTIVE_BY_TIME_OF_DAY_TABLE: &str = "prices_effective_by_time_of_day";

/// Tables in the IceGate namespace that carry no `tenant_id` and hold identical
/// rows for every tenant.
///
/// The tenant-scoped catalog that `icegate-query` installs on a query session (its
/// `engine::tenant_scope` module) consults this allowlist and passes matching
/// tables through **unwrapped**. Everything absent from this list is still
/// wrapped, and a table with no `tenant_id` column fails closed at
/// catalog-resolution time — so forgetting to add a genuinely tenant-scoped
/// table here is an error, never a silent cross-tenant leak.
pub const GLOBAL_TABLES: &[&str] = &[
    PRICES_TABLE,
    PRICES_EFFECTIVE_TABLE,
    PRICES_EFFECTIVE_BY_TIME_OF_DAY_TABLE,
];

/// Build the [`iceberg::TableIdent`] for a table name inside the IceGate
/// namespace ([`ICEGATE_NAMESPACE`]).
///
/// Every IceGate table lives in the same namespace, so the
/// `TableIdent::new(NamespaceIdent::new(ICEGATE_NAMESPACE…), table…)` construction
/// was repeated across the ingest shift, compaction, and migrate paths. Defining
/// it once keeps namespace resolution in a single place.
#[must_use]
pub fn icegate_table_ident(table: &str) -> iceberg::TableIdent {
    iceberg::TableIdent::new(
        iceberg::NamespaceIdent::new(ICEGATE_NAMESPACE.to_string()),
        table.to_string(),
    )
}

/// Topic name for logs in the WAL queue.
pub const LOGS_TOPIC: &str = "logs";

/// Topic name for spans in the WAL queue.
pub const SPANS_TOPIC: &str = "spans";

/// Topic name for metrics in the WAL queue.
pub const METRICS_TOPIC: &str = "metrics";

/// Topic name for operations in the WAL queue.
pub const OPERATIONS_TOPIC: &str = "operations";

/// A WAL topic paired with the Iceberg table the shift moves it into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalSignal {
    /// WAL topic name.
    pub topic: &'static str,
    /// Iceberg table the topic shifts into.
    pub table: &'static str,
    /// Name of the shift job that moves the topic into the table.
    pub shift_job: &'static str,
}

/// Every WAL topic the shift moves into an Iceberg table, and that table.
///
/// Tables absent here (e.g. `events`) have no WAL topic.
pub const WAL_SIGNALS: [WalSignal; 4] = [
    WalSignal {
        topic: LOGS_TOPIC,
        table: LOGS_TABLE,
        shift_job: "shift_logs",
    },
    WalSignal {
        topic: SPANS_TOPIC,
        table: SPANS_TABLE,
        shift_job: "shift_spans",
    },
    WalSignal {
        topic: METRICS_TOPIC,
        table: METRICS_TABLE,
        shift_job: "shift_metrics",
    },
    WalSignal {
        topic: OPERATIONS_TOPIC,
        table: OPERATIONS_TABLE,
        shift_job: "shift_operations",
    },
];

/// Iceberg snapshot summary key for the last committed WAL queue offset.
///
/// Written by the Shifter after each WAL-to-Iceberg commit and read by the
/// query engine to determine the WAL/Iceberg boundary.
pub const WAL_OFFSET_PROPERTY: &str = "icegate.queue.offset";

/// Stored-attribute-key to wire (Loki label) name mapping.
pub mod attribute_key;
/// Catalog management for Iceberg catalogs.
pub mod catalog;
/// Common configuration utilities.
pub mod config;
/// Error types for common operations.
pub mod error;
/// Shared Iceberg Parquet write pipeline (Arrow batches → data files).
pub mod iceberg_write;
/// Baggage keys of the job tasks and the task identity a snapshot summary names.
pub mod job_baggage;
/// Task payloads and task codes of the shift and compaction jobs.
pub mod job_payload;
/// Job-state storage settings shared by every service that runs a jobmanager pool.
pub mod jobs_storage;
/// Server-side listener plumbing: the listener every server binds, plaintext or TLS with a
/// reloadable certificate.
pub mod listener;
/// Snapshot data-file enumeration with decoded sort-key bounds (compaction).
pub mod manifest_scan;
/// Container memory-pressure request-shedding guard.
pub mod memory;
/// Sort-merge primitives shared across ingest, the Shifter, and compaction.
pub mod merge;
/// Prometheus metrics utilities.
pub mod metrics;
/// Per-column Parquet encoding overrides shared across writers.
pub mod parquet_encoding;
/// Shared opener for reading existing Iceberg Parquet data files.
pub mod parquet_source;
/// Parquet `WriterProperties` builder shared by ingest writers.
///
/// Consumes the per-column encoding lists from [`parquet_encoding`].
pub mod parquet_writer;
/// Retry utilities.
pub mod retrier;
/// Schema definitions for Iceberg tables.
pub mod schema;
/// Bringing Arrow batches of an older or newer schema to a table's current schema.
pub mod schema_transition;
/// Storage configuration.
pub mod storage;
/// Tenant identification and the tenant policy every surface resolves through.
pub mod tenant;
/// Tonic interceptor resolving the tenant of one gRPC request.
#[cfg(feature = "grpc")]
pub mod tenant_interceptor;
/// OpenTelemetry tracing configuration and utilities.
pub mod tracing;
/// Compaction-safe resolution of the last committed WAL offset from snapshots.
pub mod wal_offset;

/// Testing utilities (available with the `testing` or `test-harness` feature).
#[cfg(any(feature = "testing", feature = "test-harness"))]
pub mod testing;

// Re-export commonly used types
pub use attribute_key::{matches_wire_name, normalize_attribute_key};
pub use catalog::{CatalogBackend, CatalogBuilder, CatalogConfig, IoHandle};
pub use config::{ServerConfig, check_port_conflicts, load_config_file};
pub use error::{CommonError as Error, Result};
pub use listener::{
    ApplicationProtocol, CertificateReload, Connection, DEFAULT_TLS_RELOAD_INTERVAL_SECS, ListenerRuntime,
    MAX_TLS_RELOAD_INTERVAL_SECS, ServerCertificate, ServerListener, TlsConfig, start_listener_runtime,
};
pub use manifest_scan::{DataFileStats, list_data_files_with_stats};
#[cfg(feature = "grpc")]
pub use memory::MemoryShedInterceptor;
pub use memory::{
    MemoryPressure, MemoryPressureConfig, MemoryPressureSampler, SHED_RETRY_AFTER_SECS, ShedPolicy, UsageReader,
    default_shed_response, drain_request_body, shed_when_pressured,
};
/// The name [`OperationalConfig`] carried before the operational listener was
/// separated from the metrics endpoint.
///
/// Kept for `icegate-ee`, which imports it from this crate's root; nothing
/// inside this crate uses it. Removed together with the `metrics` configuration
/// key — see the TODO in [`metrics`].
pub use metrics::OperationalConfig as MetricsConfig;
pub use metrics::{HEALTH_PATH, MetricsRuntime, OperationalConfig, run_operational_server};
pub use retrier::{Retrier, RetrierConfig, RetryError};
pub use storage::{
    AzureBlobConfig, IceGateStorage, IceGateStorageFactory, ObjectStoreWithPath, OperatorRegistry, PrefetchConfig,
    S3Config, StorageBackend, StorageCache, StorageConfig, StorageLayersConfig, build_storage_cache,
    is_persistent_base_path, is_retryable_error_source, is_retryable_object_store_error, register_foyer_metrics,
    strip_s3_scheme,
};
pub use tenant::{
    DEFAULT_TENANT_ID, TENANT_ID_HEADER, TenantHeader, TenantId, TenantPolicy, TenantRejection,
    TenantRejectionRecorder, TenantResolver, is_valid_tenant_id,
};
#[cfg(feature = "grpc")]
pub use tenant_interceptor::TenantPolicyInterceptor;
// Re-exported so `CatalogBuilder::from_config` callers can name the shutdown
// token type without a direct `tokio-util` dependency.
pub use tokio_util::sync::CancellationToken;
pub use tracing::{
    TracingConfig, TracingGuard, add_span_link, add_span_links, extract_current_trace_context, init_tracing,
    traceparent_to_context,
};
pub use wal_offset::{next_offset_to_shift, resolve_committed_offset};

#[cfg(test)]
mod operations_const_tests {
    use super::{OPERATIONS_TABLE, OPERATIONS_TABLE_FQN, OPERATIONS_TOPIC};

    #[test]
    fn operations_consts_have_canonical_values() {
        assert_eq!(OPERATIONS_TABLE, "operations");
        assert_eq!(OPERATIONS_TABLE_FQN, "iceberg.icegate.operations");
        assert_eq!(OPERATIONS_TOPIC, "operations");
    }
}
