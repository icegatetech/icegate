use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use async_trait::async_trait;
use futures::{Stream, StreamExt, TryStreamExt};
use iceberg::{
    Catalog, TableIdent,
    arrow::schema_to_arrow_schema,
    spec::DataFile,
    table::Table,
    transaction::{ApplyTransactionAction, Transaction},
};
/// Result of writing batches into parquet data files.
///
/// Re-exported from [`icegate_common::iceberg_write`] so the single write
/// pipeline owns the type; existing shift call sites keep referring to
/// `crate::shift::iceberg_storage::WrittenDataFiles`.
pub use icegate_common::iceberg_write::WrittenDataFiles;
/// Compute the writer rollover budget from the planner's per-task upper bound.
///
/// Re-exported from [`icegate_common::iceberg_write`]; ingest still sizes the
/// rolling writer from this failover policy.
pub use icegate_common::iceberg_write::writer_max_parquet_bytes;
use icegate_common::{
    WAL_OFFSET_PROPERTY,
    iceberg_write::{WriteConfig, write_record_batches_to_parquet},
    icegate_table_ident,
    job_baggage::TaskIdentity,
    parquet_writer::ColumnEncoding,
    resolve_committed_offset,
    retrier::{Retrier, RetrierConfig},
};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use super::{config::ShiftConfig, parquet_meta_reader::data_files_from_parquet_paths};
use crate::error::{IngestError, Result};

/// Stream of merge-ordered record batches written to Iceberg.
pub type BoxRecordBatchStream = Pin<Box<dyn Stream<Item = Result<RecordBatch>> + Send>>;

/// The snapshot a commit wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommittedSnapshot {
    /// Id of the snapshot, as the table the commit returned names its current one.
    pub snapshot_id: i64,
}

/// The table one write attempt loads once: batches are brought to its schema and
/// written into it, so the two can never come from different loads.
pub trait WriteTarget: Send {
    /// Arrow form of the table's current schema.
    fn arrow_schema(&self) -> &SchemaRef;
}

/// Iceberg storage dependency surface for shift executors.
#[async_trait]
pub trait Storage: Send + Sync {
    /// Table a write attempt brings its batches to and writes them into.
    type Target: WriteTarget;

    /// Fetch the last committed offset, if any.
    async fn get_last_offset(&self, cancel_token: &CancellationToken) -> Result<Option<u64>>;

    /// Load the table the next write attempt writes into; a cached table is
    /// served until its TTL expires or [`Self::reload_write_target`] replaces it.
    async fn load_write_target(&self, cancel_token: &CancellationToken) -> Result<Self::Target>;

    /// Read the table from the catalog, whatever the cache holds, and cache it.
    ///
    /// The returned table reflects the catalog at the time of this call. A read
    /// that started earlier can still overwrite the cache afterwards, so a later
    /// [`Self::load_write_target`] may serve an older table.
    async fn reload_write_target(&self, cancel_token: &CancellationToken) -> Result<Self::Target>;

    /// Write parquet files from record batches into `target` without committing.
    async fn write_record_batches(
        &self,
        target: Self::Target,
        batches: BoxRecordBatchStream,
        cancel_token: &CancellationToken,
    ) -> Result<WrittenDataFiles>;

    /// Build Iceberg data files from parquet paths.
    async fn get_data_files(&self, parquet_paths: &[String], cancel_token: &CancellationToken)
    -> Result<Vec<DataFile>>;

    /// Commit data files to Iceberg with the provided offset, naming `writer` in the snapshot
    /// summary, and answer the snapshot written.
    ///
    /// # Errors
    ///
    /// Fails when there is no data file to commit, when the commit is refused, and when the table
    /// the commit returns has no current snapshot: the snapshot id is never guessed.
    async fn commit(
        &self,
        data_files: Vec<DataFile>,
        record_type: &str,
        last_offset: u64,
        writer: &TaskIdentity,
        cancel_token: &CancellationToken,
    ) -> Result<CommittedSnapshot>;
}

/// Iceberg storage for shift operations.
pub struct IcebergStorage {
    loader: TableLoader,
    row_group_size: usize,
    max_file_size_bytes: u64,
    /// Maximum Parquet data page size in bytes, forwarded to
    /// `WriterProperties::set_data_page_size_limit`.
    data_page_size_limit_bytes: usize,
    /// Column names that should get a Parquet bloom filter when written.
    ///
    /// The list is owned by the caller (typically a per-table
    /// `ShiftJobSpec`); this struct stays table-agnostic and just
    /// forwards the list to the writer-properties builder.
    bloom_filter_columns: &'static [&'static str],
    /// Per-column Parquet encoding overrides (empty = parquet-rs defaults).
    ///
    /// Forwarded to `set_column_encoding` on the writer-properties
    /// builder. Entries for columns absent from the table's schema are
    /// silently ignored, so a single combined list works across tables.
    column_encodings: &'static [ColumnEncoding],
    retrier: Retrier,
}

impl IcebergStorage {
    /// Creates a new Iceberg storage for the provided table and catalog.
    ///
    /// `bloom_filter_columns` is the per-table list of columns that
    /// should have a Parquet bloom filter; pass `&[]` if none.
    /// `column_encodings` is the per-column encoding override list;
    /// pass `&[]` to use parquet-rs defaults.
    pub fn new(
        catalog: Arc<dyn Catalog>,
        table: impl Into<String>,
        shift_config: &ShiftConfig,
        max_file_size_bytes: u64,
        bloom_filter_columns: &'static [&'static str],
        column_encodings: &'static [ColumnEncoding],
    ) -> Self {
        let table = table.into();
        let table_ident = icegate_table_ident(&table);
        Self {
            loader: TableLoader::new(catalog, table_ident, shift_config.write.table_cache_ttl_secs),
            row_group_size: shift_config.write.row_group_size,
            data_page_size_limit_bytes: shift_config.write.data_page_size_limit_bytes,
            max_file_size_bytes,
            bloom_filter_columns,
            column_encodings,
            retrier: Retrier::new(RetrierConfig::default()),
        }
    }

    /// Load the table the next write attempt writes into; see [`Storage::load_write_target`].
    pub async fn load_write_target(&self, cancel_token: &CancellationToken) -> Result<CachedTable> {
        self.retry(cancel_token, || self.loader.load_cached()).await
    }

    /// Read the table from the catalog; see [`Storage::reload_write_target`].
    pub async fn reload_write_target(&self, cancel_token: &CancellationToken) -> Result<CachedTable> {
        self.retry(cancel_token, || self.loader.load_fresh()).await
    }

    async fn load_table_fresh(&self, cancel_token: &CancellationToken) -> Result<Table> {
        self.retry(cancel_token, || async { Ok(self.loader.load_fresh().await?.table) })
            .await
    }

    /// Returns the last committed WAL offset from the Iceberg snapshot history.
    ///
    /// Resolves the offset via [`resolve_committed_offset`], which walks the snapshot
    /// parent chain. Reading only the current snapshot would be wrong: compaction
    /// commits `replace` snapshots that omit [`WAL_OFFSET_PROPERTY`], so after a
    /// compaction the current snapshot has no offset and the Shifter would resume
    /// from 0, re-committing the whole WAL and duplicating every committed row.
    pub async fn get_last_offset(&self, cancel_token: &CancellationToken) -> Result<Option<u64>> {
        let table = self.load_table_fresh(cancel_token).await?;
        Ok(resolve_committed_offset(table.metadata())?)
    }

    /// Builds Iceberg data files from parquet file paths by reading parquet metadata.
    pub async fn get_data_files(
        &self,
        file_paths: &[String],
        cancel_token: &CancellationToken,
    ) -> Result<Vec<DataFile>> {
        let table = self.load_table_fresh(cancel_token).await?;
        self.retry(cancel_token, || data_files_from_parquet_paths(&table, file_paths))
            .await
    }

    /// Writes record batches into parquet data files without committing to Iceberg.
    ///
    /// Delegates to the shared
    /// [`icegate_common::iceberg_write::write_record_batches_to_parquet`]
    /// pipeline (partition split → fanout rolling Parquet writer → orphan
    /// cleanup on failure), which also moves the CPU-heavy Arrow → Parquet
    /// encoding onto a `spawn_blocking` thread so the ingest hot path is not
    /// starved. This method only assembles the [`WriteConfig`] from the
    /// storage's per-table tunables and bridges the ingest stream's error type.
    pub async fn write_record_batches(
        &self,
        target: CachedTable,
        batches: BoxRecordBatchStream,
        cancel_token: &CancellationToken,
    ) -> Result<WrittenDataFiles> {
        let cfg = WriteConfig {
            row_group_size: self.row_group_size,
            data_page_size_limit_bytes: self.data_page_size_limit_bytes,
            max_file_size_bytes: self.max_file_size_bytes,
            bloom_filter_columns: self.bloom_filter_columns,
            column_encodings: self.column_encodings,
        };

        // Bridge the stream's error type: this method accepts an `IngestError`
        // stream (the production shift path deliberately reclassifies the shared
        // merger's `icegate_common::Error` back to `IngestError` for typed
        // Cancelled/queue-read accounting before calling here), while the common
        // pipeline wants `icegate_common::Error`. The orphan rule and dependency
        // direction forbid a `From<IngestError> for icegate_common::Error` impl,
        // so map explicitly at the call site. A schema-transition failure keeps
        // its type so it returns as `IngestError::SchemaTransition`.
        let common_stream = batches
            .map_err(|e| match e {
                IngestError::SchemaTransition(e) => icegate_common::Error::SchemaTransition(e),
                other => icegate_common::Error::Write(other.to_string()),
            })
            .boxed();

        // `?` converts the returned `icegate_common::Error` into `IngestError`
        // via the existing `From` impl (write-pipeline messages map to `Shift`).
        Ok(write_record_batches_to_parquet(target.table, cfg, common_stream, cancel_token).await?)
    }

    /// Commits parquet data files to Iceberg with offset tracking; see [`Storage::commit`].
    pub async fn commit(
        &self,
        data_files: Vec<DataFile>,
        record_type: &str,
        last_offset: u64,
        writer: &TaskIdentity,
        cancel_token: &CancellationToken,
    ) -> Result<CommittedSnapshot> {
        let data_files = Arc::new(data_files);
        let record_type = record_type.to_string();
        self.retry(cancel_token, || {
            let data_files = Arc::clone(&data_files);
            let record_type = record_type.clone();
            async move {
                self.commit_data_files_once(
                    data_files.as_ref().clone(),
                    &record_type,
                    last_offset,
                    writer,
                    cancel_token,
                )
                .await
            }
        })
        .await
    }

    async fn commit_data_files_once(
        &self,
        data_files: Vec<DataFile>,
        record_type: &str,
        last_offset: u64,
        writer: &TaskIdentity,
        cancel_token: &CancellationToken,
    ) -> Result<CommittedSnapshot> {
        if data_files.is_empty() {
            return Err(IngestError::Shift(
                "no data files to commit, so there is no snapshot to name".to_string(),
            ));
        }

        let total_rows: u64 = data_files.iter().map(DataFile::record_count).sum();
        let total_rows =
            usize::try_from(total_rows).map_err(|_| IngestError::Shift("row count exceeds usize".to_string()))?;

        tracing::info!(
            "Start committing Iceberg with {} parquet files with {} total rows for '{}'",
            data_files.len(),
            total_rows,
            record_type
        );

        let table = self.load_table_fresh(cancel_token).await?;
        let tx = Transaction::new(&table);

        // Store offset in snapshot summary properties
        let mut snapshot_props = HashMap::new();
        snapshot_props.insert(WAL_OFFSET_PROPERTY.to_string(), last_offset.to_string());
        tracing::debug!("Setting snapshot property: {}={}", WAL_OFFSET_PROPERTY, last_offset);
        writer.write_summary_properties(&mut snapshot_props);

        let append_action = tx
            .fast_append()
            .set_snapshot_properties(snapshot_props)
            .add_data_files(data_files);
        let tx = append_action
            .apply(tx)
            .map_err(|e| IngestError::Shift(format!("failed to apply fast append: {e}")))?;
        tracing::debug!("Fast append applied to transaction");

        // Commit transaction
        let commit_result = tx
            .commit(self.loader.catalog())
            .await
            .map_err(|e| IngestError::Shift(format!("failed to commit transaction: {e}")));
        match &commit_result {
            Ok(_) => tracing::debug!("Transaction commit succeeded"),
            Err(e) => tracing::error!("Transaction commit failed: {e}"),
        }
        let committed_table = commit_result?;
        // Not retryable: the append has landed, so running it again would duplicate its rows.
        let snapshot_id = committed_table.metadata().current_snapshot_id().ok_or_else(|| {
            IngestError::Shift(format!(
                "the table returned by the commit of offset {last_offset} has no current snapshot"
            ))
        })?;

        tracing::info!(
            "Committed {} rows to Iceberg table in snapshot {}, offset updated to {}",
            total_rows,
            snapshot_id,
            last_offset
        );

        Ok(CommittedSnapshot { snapshot_id })
    }

    async fn retry<F, Fut, T>(&self, cancel_token: &CancellationToken, mut op: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let result = self
            .retrier
            .retry::<_, _, Result<T>, IngestError>(
                || {
                    let fut = op();
                    async move {
                        match fut.await {
                            Ok(value) => Ok((false, Ok(value))),
                            Err(err) => {
                                let retryable = err.is_retryable();
                                if retryable {
                                    tracing::warn!(error = %err, "Iceberg storage operation failed, retrying");
                                } else {
                                    tracing::debug!(?err, retryable, "Iceberg storage operation failed, not retryable");
                                }
                                Ok((retryable, Err(err)))
                            }
                        }
                    }
                },
                cancel_token,
            )
            .await?;

        match result {
            Ok(value) => Ok(value),
            Err(err) => Err(err),
        }
    }
}

#[async_trait]
impl Storage for IcebergStorage {
    type Target = CachedTable;

    async fn get_last_offset(&self, cancel_token: &CancellationToken) -> Result<Option<u64>> {
        self.get_last_offset(cancel_token).await
    }

    async fn load_write_target(&self, cancel_token: &CancellationToken) -> Result<CachedTable> {
        self.load_write_target(cancel_token).await
    }

    async fn reload_write_target(&self, cancel_token: &CancellationToken) -> Result<CachedTable> {
        self.reload_write_target(cancel_token).await
    }

    async fn write_record_batches(
        &self,
        target: CachedTable,
        batches: BoxRecordBatchStream,
        cancel_token: &CancellationToken,
    ) -> Result<WrittenDataFiles> {
        self.write_record_batches(target, batches, cancel_token).await
    }

    async fn get_data_files(
        &self,
        parquet_paths: &[String],
        cancel_token: &CancellationToken,
    ) -> Result<Vec<DataFile>> {
        self.get_data_files(parquet_paths, cancel_token).await
    }

    async fn commit(
        &self,
        data_files: Vec<DataFile>,
        record_type: &str,
        last_offset: u64,
        writer: &TaskIdentity,
        cancel_token: &CancellationToken,
    ) -> Result<CommittedSnapshot> {
        self.commit(data_files, record_type, last_offset, writer, cancel_token).await
    }
}

// Table loader with caching
struct TableLoader {
    catalog: Arc<dyn Catalog>,
    table_ident: TableIdent,
    cache: RwLock<Option<CachedTable>>,
    ttl: Duration,
}

/// A table as one catalog read loaded it; the [`WriteTarget`] of [`IcebergStorage`].
#[derive(Clone)]
pub struct CachedTable {
    table: Table,
    /// Arrow form of `table`'s current schema, converted once per catalog read
    /// rather than once per shift attempt.
    arrow_schema: SchemaRef,
    loaded_at: Instant,
}

impl WriteTarget for CachedTable {
    fn arrow_schema(&self) -> &SchemaRef {
        &self.arrow_schema
    }
}

impl TableLoader {
    fn new(catalog: Arc<dyn Catalog>, table_ident: TableIdent, ttl_secs: u64) -> Self {
        Self {
            catalog,
            table_ident,
            cache: RwLock::new(None),
            ttl: Duration::from_secs(ttl_secs),
        }
    }

    fn catalog(&self) -> &dyn Catalog {
        self.catalog.as_ref()
    }

    async fn load_cached(&self) -> Result<CachedTable> {
        if let Some(cached) = self.cache.read().await.as_ref()
            && cached.loaded_at.elapsed() <= self.ttl
        {
            return Ok(cached.clone());
        }

        self.load_fresh().await
    }

    async fn load_fresh(&self) -> Result<CachedTable> {
        let table = self.catalog.load_table(&self.table_ident).await.map_err(|e| {
            IngestError::Iceberg(
                e.with_context("operation", "load table")
                    .with_context("table", self.table_ident.name()),
            )
        })?;
        let arrow_schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).map_err(|e| {
            IngestError::Shift(format!(
                "failed to convert the schema of table '{}' to Arrow: {e}",
                self.table_ident.name()
            ))
        })?);
        let cached = CachedTable {
            table,
            arrow_schema,
            loaded_at: Instant::now(),
        };

        *self.cache.write().await = Some(cached.clone());

        Ok(cached)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use iceberg::{ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation};
    use icegate_common::{
        ICEGATE_NAMESPACE, LOGS_TABLE, LOGS_TOPIC,
        catalog::{CatalogBackend, CatalogBuilder, CatalogConfig, IoHandle},
        job_baggage::JOB_CODE_PROPERTY,
        schema::{logs_partition_spec, logs_schema, logs_sort_order},
        schema_transition::SchemaTransitionError,
        testing::CatalogWithInterleavedAppend,
    };
    use uuid::Uuid;

    use super::*;
    use crate::shift::test_utils::two_tenant_ingest_batches_with_schema;

    /// A memory catalog holding the logs table in the IceGate namespace.
    async fn create_memory_logs_catalog() -> Arc<dyn Catalog> {
        let catalog = CatalogBuilder::from_config(
            &CatalogConfig {
                backend: CatalogBackend::Memory,
                warehouse: format!("memory://iceberg-storage-{}", Uuid::new_v4()),
                properties: HashMap::new(),
                cache: None,
            },
            &IoHandle::noop(),
            CancellationToken::new(),
        )
        .await
        .expect("memory catalog");
        let namespace = NamespaceIdent::new(ICEGATE_NAMESPACE.to_string());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .expect("create namespace");
        let schema = logs_schema().expect("logs schema");
        let partition_spec = logs_partition_spec(&schema).expect("logs partition spec");
        let sort_order = logs_sort_order(&schema).expect("logs sort order");
        catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name(LOGS_TABLE.to_string())
                    .schema(schema)
                    .partition_spec(partition_spec.into_unbound())
                    .sort_order(sort_order)
                    .build(),
            )
            .await
            .expect("create logs table");
        catalog
    }

    /// Catalog whose first `failures_left` table loads fail, flagged retryable or not.
    #[derive(Debug)]
    struct CatalogFailingLoads {
        inner: Arc<dyn Catalog>,
        failures_left: AtomicUsize,
        is_failure_retryable: bool,
        load_calls: AtomicUsize,
    }

    #[async_trait]
    impl Catalog for CatalogFailingLoads {
        async fn list_namespaces(&self, parent: Option<&NamespaceIdent>) -> iceberg::Result<Vec<NamespaceIdent>> {
            self.inner.list_namespaces(parent).await
        }

        async fn create_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> iceberg::Result<Namespace> {
            self.inner.create_namespace(namespace, properties).await
        }

        async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
            self.inner.get_namespace(namespace).await
        }

        async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
            self.inner.namespace_exists(namespace).await
        }

        async fn update_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> iceberg::Result<()> {
            self.inner.update_namespace(namespace, properties).await
        }

        async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
            self.inner.drop_namespace(namespace).await
        }

        async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
            self.inner.list_tables(namespace).await
        }

        async fn create_table(&self, namespace: &NamespaceIdent, creation: TableCreation) -> iceberg::Result<Table> {
            self.inner.create_table(namespace, creation).await
        }

        async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
            self.load_calls.fetch_add(1, Ordering::SeqCst);
            let is_failing = self
                .failures_left
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1))
                .is_ok();
            if is_failing {
                return Err(iceberg::Error::new(ErrorKind::Unexpected, "catalog load failed")
                    .with_retryable(self.is_failure_retryable));
            }
            self.inner.load_table(table).await
        }

        async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
            self.inner.drop_table(table).await
        }

        async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
            self.inner.purge_table(table).await
        }

        async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
            self.inner.table_exists(table).await
        }

        async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
            self.inner.rename_table(src, dest).await
        }

        async fn register_table(&self, table: &TableIdent, metadata_location: String) -> iceberg::Result<Table> {
            self.inner.register_table(table, metadata_location).await
        }

        async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
            self.inner.update_table(commit).await
        }
    }

    /// The catalog decides what is transient, so its flag has to survive the mapping to
    /// `IngestError`: as a `Shift` message the failure would end the attempt without a retry.
    #[tokio::test]
    async fn load_write_target_retries_a_catalog_failure_flagged_retryable() {
        let catalog = Arc::new(CatalogFailingLoads {
            inner: create_memory_logs_catalog().await,
            failures_left: AtomicUsize::new(1),
            is_failure_retryable: true,
            load_calls: AtomicUsize::new(0),
        });
        let storage = IcebergStorage::new(
            Arc::clone(&catalog) as Arc<dyn Catalog>,
            LOGS_TABLE,
            &ShiftConfig::default(),
            64 * 1024 * 1024,
            &[],
            &[],
        );

        storage
            .load_write_target(&CancellationToken::new())
            .await
            .expect("the retry after the transient failure must load the table");

        assert_eq!(catalog.load_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn load_write_target_does_not_retry_a_catalog_failure_not_flagged_retryable() {
        let catalog = Arc::new(CatalogFailingLoads {
            inner: create_memory_logs_catalog().await,
            failures_left: AtomicUsize::new(1),
            is_failure_retryable: false,
            load_calls: AtomicUsize::new(0),
        });
        let storage = IcebergStorage::new(
            Arc::clone(&catalog) as Arc<dyn Catalog>,
            LOGS_TABLE,
            &ShiftConfig::default(),
            64 * 1024 * 1024,
            &[],
            &[],
        );

        let error = storage
            .load_write_target(&CancellationToken::new())
            .await
            .err()
            .expect("a terminal catalog failure must reach the caller");

        assert!(matches!(error, IngestError::Iceberg(_)), "got {error:?}");
        // Reads the rendered error and checks the identifier, not the wording around it.
        assert!(
            error.to_string().contains(LOGS_TABLE),
            "the error must name the table: {error}"
        );
        assert_eq!(catalog.load_calls.load(Ordering::SeqCst), 1);
    }

    /// A catalog hiccup during the reload must not end the attempt: the reload decides whether the
    /// table gained a column, and a failed read says nothing about that.
    #[tokio::test]
    async fn reload_write_target_retries_a_catalog_failure_flagged_retryable() {
        let catalog = Arc::new(CatalogFailingLoads {
            inner: create_memory_logs_catalog().await,
            failures_left: AtomicUsize::new(1),
            is_failure_retryable: true,
            load_calls: AtomicUsize::new(0),
        });
        let storage = IcebergStorage::new(
            Arc::clone(&catalog) as Arc<dyn Catalog>,
            LOGS_TABLE,
            &ShiftConfig::default(),
            64 * 1024 * 1024,
            &[],
            &[],
        );

        storage
            .reload_write_target(&CancellationToken::new())
            .await
            .expect("the retry after the transient failure must reload the table");

        assert_eq!(catalog.load_calls.load(Ordering::SeqCst), 2);
    }

    /// The verdict "the table lacks this column" ends a shift task, so it must rest on a catalog
    /// read: a table some other read left in the cache says nothing about a migration committed
    /// since.
    #[tokio::test]
    async fn reload_write_target_reads_the_catalog_while_the_cached_table_is_within_its_ttl() {
        let catalog = create_memory_logs_catalog().await;
        let storage = IcebergStorage::new(
            Arc::clone(&catalog),
            LOGS_TABLE,
            &ShiftConfig::default(),
            64 * 1024 * 1024,
            &[],
            &[],
        );
        let cancel = CancellationToken::new();
        storage.load_write_target(&cancel).await.expect("load write target");
        let table = catalog.load_table(&icegate_table_ident(LOGS_TABLE)).await.expect("load table");
        let tx = Transaction::new(&table);
        let tx = tx
            .update_schema()
            .add_column(iceberg::transaction::AddColumn::optional(
                "environment",
                iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::String),
            ))
            .apply(tx)
            .expect("add column applies");
        tx.commit(catalog.as_ref()).await.expect("add column commits");

        let cached = storage.load_write_target(&cancel).await.expect("load cached target");
        let reloaded = storage.reload_write_target(&cancel).await.expect("reload write target");
        let next = storage.load_write_target(&cancel).await.expect("load after the reload");

        assert!(
            cached.arrow_schema().field_with_name("environment").is_err(),
            "the fixture needs a cached table"
        );
        assert!(reloaded.arrow_schema().field_with_name("environment").is_ok());
        assert!(
            next.arrow_schema().field_with_name("environment").is_ok(),
            "the reload refreshes the cache"
        );
    }

    /// A commit of no data file writes no snapshot, so it has no snapshot id to answer: it fails
    /// rather than make one up, and leaves the table without a snapshot.
    #[tokio::test]
    async fn commit_of_no_data_file_fails_without_writing_a_snapshot() {
        let catalog = create_memory_logs_catalog().await;
        let storage = IcebergStorage::new(
            Arc::clone(&catalog),
            LOGS_TABLE,
            &ShiftConfig::default(),
            64 * 1024 * 1024,
            &[],
            &[],
        );

        let error = storage
            .commit(
                Vec::new(),
                LOGS_TOPIC,
                7,
                &TaskIdentity::new("shift_logs", 1, Uuid::nil()),
                &CancellationToken::new(),
            )
            .await
            .err();

        assert!(matches!(error, Some(IngestError::Shift(_))), "got {error:?}");
        let table = catalog.load_table(&icegate_table_ident(LOGS_TABLE)).await.expect("load table");
        assert!(table.metadata().current_snapshot().is_none());
    }

    /// The snapshot id a commit answers with is the one of the snapshot it wrote, read off the table
    /// the commit returned: a table loaded afterwards may already name a later writer's snapshot.
    #[tokio::test]
    async fn commit_names_its_own_snapshot_when_another_writer_commits_right_after_it() {
        let inner_catalog = create_memory_logs_catalog().await;
        let writing_storage = IcebergStorage::new(
            Arc::clone(&inner_catalog),
            LOGS_TABLE,
            &ShiftConfig::default(),
            64 * 1024 * 1024,
            &[],
            &[],
        );
        let cancel_token = CancellationToken::new();
        let target = writing_storage
            .load_write_target(&cancel_token)
            .await
            .expect("load write target");
        let [own_batch, interleaved_batch] = two_tenant_ingest_batches_with_schema(target.arrow_schema());
        let own_files = writing_storage
            .write_record_batches(
                target.clone(),
                futures::stream::iter([Ok(own_batch)]).boxed(),
                &cancel_token,
            )
            .await
            .expect("write the committed files")
            .data_files;
        let interleaved_file = writing_storage
            .write_record_batches(
                target,
                futures::stream::iter([Ok(interleaved_batch)]).boxed(),
                &cancel_token,
            )
            .await
            .expect("write the interleaved file")
            .data_files
            .into_iter()
            .next()
            .expect("a written batch yields a data file");
        let catalog = Arc::new(CatalogWithInterleavedAppend::new(
            Arc::clone(&inner_catalog),
            interleaved_file,
        ));
        let storage = IcebergStorage::new(catalog, LOGS_TABLE, &ShiftConfig::default(), 64 * 1024 * 1024, &[], &[]);

        let commit_outcome = storage
            .commit(
                own_files,
                LOGS_TOPIC,
                7,
                &TaskIdentity::new("shift_logs", 1, Uuid::nil()),
                &cancel_token,
            )
            .await
            .expect("commit the files");

        let table = inner_catalog
            .load_table(&icegate_table_ident(LOGS_TABLE))
            .await
            .expect("load table");
        let own_snapshot_ids: Vec<i64> = table
            .metadata()
            .snapshots()
            .filter(|snapshot| {
                let properties = &snapshot.summary().additional_properties;
                properties.get(WAL_OFFSET_PROPERTY).map(String::as_str) == Some("7")
                    && properties.get(JOB_CODE_PROPERTY).map(String::as_str) == Some("shift_logs")
            })
            .map(|snapshot| snapshot.snapshot_id())
            .collect();
        assert_eq!(own_snapshot_ids, vec![commit_outcome.snapshot_id]);
        let current_snapshot_id = table.metadata().current_snapshot_id();
        assert!(
            current_snapshot_id.is_some() && current_snapshot_id != Some(commit_outcome.snapshot_id),
            "the interleaved append must be the current snapshot, got {current_snapshot_id:?}"
        );
    }

    /// The Shifter tells a stale cached table from any other write failure by this error's type,
    /// so the type has to survive the trip through the shared write pipeline and back: as a plain
    /// message it would come out as a terminal `IngestError::Shift`, and the table would not be
    /// read again.
    #[tokio::test]
    async fn write_record_batches_keeps_the_type_of_a_schema_transition_error_from_the_stream() {
        let catalog = create_memory_logs_catalog().await;
        let storage = IcebergStorage::new(catalog, LOGS_TABLE, &ShiftConfig::default(), 64 * 1024 * 1024, &[], &[]);
        let cancel = CancellationToken::new();
        let target = storage.load_write_target(&cancel).await.expect("load write target");
        let batches = futures::stream::once(async {
            Err(IngestError::SchemaTransition(SchemaTransitionError::ColumnNotInTable {
                column: "extra".to_string(),
            }))
        })
        .boxed();

        let error = storage.write_record_batches(target, batches, &cancel).await.err();

        assert!(
            matches!(
                &error,
                Some(IngestError::SchemaTransition(SchemaTransitionError::ColumnNotInTable { column }))
                    if column == "extra"
            ),
            "got {error:?}"
        );
    }
}
