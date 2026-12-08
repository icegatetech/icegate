//! Fixtures shared by the console integration tests.
//!
//! The single test-support module: every integration test binary declares `mod support;` and
//! gets its own compiled copy. It holds the batch builder, the memory-catalog fixture (the
//! `icegate` namespace and the four WAL signal tables, each created from its `schema.rs`
//! schema, partition spec and sort order), the helpers that write WAL segments and commit
//! snapshots the way the shift does, the helpers that break what the console reads, and a
//! store that counts listings. Only fixtures write; the console itself never does.

// Each test binary compiles this module separately and uses a different subset of it, so an
// item one binary does not call would otherwise warn.
#![allow(
    dead_code,
    reason = "each test binary uses a different subset of the shared fixtures"
)]

use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow::{
    array::{ArrayRef, MapArray, StringArray, StructArray, TimestampMicrosecondArray, new_empty_array, new_null_array},
    buffer::OffsetBuffer,
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use iceberg::spec::{TableMetadata, TableProperties};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, MetadataLocation, NamespaceIdent, TableCreation, TableIdent};
use icegate_common::{
    CatalogBackend, CatalogConfig, ICEGATE_NAMESPACE, IoHandle, LOGS_TABLE, METRICS_TABLE, OPERATIONS_TABLE,
    SPANS_TABLE, WAL_OFFSET_PROPERTY, WAL_SIGNALS,
    catalog::CatalogBuilder,
    iceberg_write::{WriteConfig, write_record_batches_to_parquet},
    icegate_table_ident, schema,
};
use icegate_console::catalog::CatalogReader;
use icegate_console::pipeline::PipelineReader;
use icegate_console::queue::WalReader;
use icegate_console::server::{AppState, REQUEST_TIMEOUT};
use icegate_queue::{
    ParquetQueueReader, PreparedWalRowGroup, QueueConfig, QueueWriter, SegmentId, WriteRequest, channel,
};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parquet::arrow::ArrowWriter;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

/// Rows in every WAL segment [`put_segment`] writes.
pub const SEGMENT_ROWS: usize = 3;

/// Tenant of every row the fixtures write.
const FIXTURE_TENANT: &str = "acme";

/// Timestamp stamped on every generated row, in microseconds since the epoch.
const FIXTURE_TIMESTAMP_MICROS: i64 = 1_700_000_000_000_000;

/// Builds a logs batch of `rows` rows, all belonging to `tenant`.
///
/// The columns come from `icegate_common::schema::logs_schema()` converted to Arrow, so the
/// batch always matches the table schema. Required columns are filled with fixed values (the
/// tenant, one timestamp, empty attribute maps) and every optional column is null.
///
/// # Errors
///
/// Returns an error when the table schema cannot be built or converted, or when a column type
/// is not one this builder knows how to fill.
pub fn build_logs_batch(tenant: &str, rows: usize) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    build_logs_batch_for(&icegate_common::schema::logs_schema()?, tenant, rows)
}

/// Builds the same batch as [`build_logs_batch`] for `iceberg_schema`.
///
/// A table created in a catalog gets fresh field ids, so a data file bound for that table needs a
/// batch built from the table's own current schema, not from `schema.rs`.
///
/// # Errors
///
/// The errors of [`build_logs_batch`].
pub fn build_logs_batch_for(
    iceberg_schema: &iceberg::spec::Schema,
    tenant: &str,
    rows: usize,
) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let schema = Arc::new(iceberg::arrow::schema_to_arrow_schema(iceberg_schema)?);
    let columns = schema
        .fields()
        .iter()
        .map(|field| -> Result<ArrayRef, Box<dyn std::error::Error>> {
            if field.name() == "tenant_id" {
                return Ok(Arc::new(StringArray::from(vec![tenant; rows])));
            }
            if field.is_nullable() {
                return Ok(new_null_array(field.data_type(), rows));
            }
            match field.data_type() {
                DataType::Timestamp(_, _) => Ok(Arc::new(TimestampMicrosecondArray::from(vec![
                    FIXTURE_TIMESTAMP_MICROS;
                    rows
                ]))),
                DataType::Map(entries, _) => build_empty_maps(entries, rows),
                other => Err(format!("no fixture value for required column {} of type {other}", field.name()).into()),
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(Arc::clone(&schema) as Arc<Schema>, columns)?)
}

/// Builds `rows` empty maps whose entries field is `entries_field`.
///
/// The field is taken from the schema, not rebuilt: a `RecordBatch` rejects a map whose entries
/// field name differs from the schema's.
fn build_empty_maps(entries_field: &Arc<Field>, rows: usize) -> Result<ArrayRef, Box<dyn std::error::Error>> {
    let DataType::Struct(entry_fields) = entries_field.data_type() else {
        return Err(format!("map entries are not a struct: {}", entries_field.data_type()).into());
    };
    let entries = StructArray::new(
        entry_fields.clone(),
        entry_fields.iter().map(|field| new_empty_array(field.data_type())).collect(),
        None,
    );
    // `rows + 1` zero offsets: every row's map spans no entries.
    let offsets = OffsetBuffer::new(vec![0_i32; rows + 1].into());
    Ok(Arc::new(MapArray::try_new(
        Arc::clone(entries_field),
        offsets,
        entries,
        None,
        false,
    )?))
}

/// A memory catalog holding the four WAL signal tables, empty.
pub struct CatalogFixture {
    /// The catalog the readers under test open.
    pub catalog: Arc<dyn Catalog>,
    /// Holds the warehouse directory until the fixture drops.
    _warehouse: tempfile::TempDir,
}

/// Builds a memory catalog with the `icegate` namespace and the four WAL signal tables.
///
/// Each table is created from the definition `schema.rs` owns, so the fixture cannot drift from
/// the real tables.
///
/// # Errors
///
/// Returns an error when the catalog or any table cannot be created.
pub async fn build_catalog() -> Result<CatalogFixture, Box<dyn std::error::Error>> {
    let warehouse = tempfile::tempdir()?;
    let catalog_config = CatalogConfig {
        backend: CatalogBackend::Memory,
        warehouse: warehouse.path().to_str().ok_or("warehouse path is not UTF-8")?.to_string(),
        properties: HashMap::new(),
        cache: None,
    };
    let catalog = CatalogBuilder::from_config(&catalog_config, &IoHandle::noop(), CancellationToken::new()).await?;

    let namespace = NamespaceIdent::new(ICEGATE_NAMESPACE.to_string());
    catalog.create_namespace(&namespace, HashMap::new()).await?;
    for signal in WAL_SIGNALS {
        // Built before the await: the error a failed build returns is not `Send`.
        let creation = build_table_creation(signal.table, signal.table)?;
        catalog.create_table(&namespace, creation).await?;
    }

    Ok(CatalogFixture {
        catalog,
        _warehouse: warehouse,
    })
}

/// A creation of the table `name` from the definition `schema.rs` owns for `definition`, one of
/// the WAL signal tables.
///
/// # Errors
///
/// Returns an error when `definition` is not a WAL signal table or its definition does not build.
fn build_table_creation(name: &str, definition: &str) -> Result<TableCreation, Box<dyn std::error::Error>> {
    let (table_schema, partition_spec, sort_order) = match definition {
        LOGS_TABLE => {
            let table_schema = schema::logs_schema()?;
            let spec = schema::logs_partition_spec(&table_schema)?;
            let order = schema::logs_sort_order(&table_schema)?;
            (table_schema, spec, order)
        }
        SPANS_TABLE => {
            let table_schema = schema::spans_schema()?;
            let spec = schema::spans_partition_spec(&table_schema)?;
            let order = schema::spans_sort_order(&table_schema)?;
            (table_schema, spec, order)
        }
        METRICS_TABLE => {
            let table_schema = schema::metrics_schema()?;
            let spec = schema::metrics_partition_spec(&table_schema)?;
            let order = schema::metrics_sort_order(&table_schema)?;
            (table_schema, spec, order)
        }
        OPERATIONS_TABLE => {
            let table_schema = schema::operations_schema()?;
            let spec = schema::operations_partition_spec(&table_schema)?;
            let order = schema::operations_sort_order(&table_schema)?;
            (table_schema, spec, order)
        }
        other => return Err(format!("no table definition for WAL signal table {other}").into()),
    };
    Ok(TableCreation::builder()
        .name(name.to_string())
        .schema(table_schema)
        .partition_spec(partition_spec)
        .sort_order(sort_order)
        .build())
}

/// Name of the table [`create_nested_table`] creates: a literal `%41`, which a second
/// percent-decoding would turn into `A`, and a space, which a URL must encode.
pub const NESTED_TABLE_NAME: &str = "50%41 x";

/// Creates the nested namespace `icegate.sub` and, in it, a logs-shaped table named
/// [`NESTED_TABLE_NAME`]; returns the table's identifier.
///
/// # Errors
///
/// Returns an error when the namespace or the table cannot be created.
pub async fn create_nested_table(catalog: &Arc<dyn Catalog>) -> Result<TableIdent, Box<dyn std::error::Error>> {
    let namespace = NamespaceIdent::from_strs([ICEGATE_NAMESPACE, "sub"])?;
    catalog.create_namespace(&namespace, HashMap::new()).await?;
    let creation = build_table_creation(NESTED_TABLE_NAME, LOGS_TABLE)?;
    catalog.create_table(&namespace, creation).await?;
    Ok(TableIdent::new(namespace, NESTED_TABLE_NAME.to_string()))
}

/// Deletes the current metadata file of the table `ident`, so the catalog still lists the table
/// but can no longer load it.
///
/// # Errors
///
/// Returns an error when the table cannot be loaded beforehand or the file cannot be deleted.
pub async fn delete_table_metadata(
    catalog: &Arc<dyn Catalog>,
    ident: &TableIdent,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = catalog.load_table(ident).await?;
    let metadata_location = table.metadata_location().ok_or("loaded table has no metadata location")?;
    table.file_io().delete(metadata_location).await?;
    Ok(())
}

/// Deletes the object of the data file entry `entry_index` of manifest `manifest_index` of the
/// `logs` snapshot `snapshot_id` names, leaving the manifest's record of it in place; returns
/// the deleted path.
///
/// # Errors
///
/// Returns an error when the table, the manifest or the entry cannot be read, or the object
/// cannot be deleted.
pub async fn delete_logs_data_file(
    catalog: &Arc<dyn Catalog>,
    snapshot_id: i64,
    manifest_index: usize,
    entry_index: usize,
) -> Result<String, Box<dyn std::error::Error>> {
    let reader = CatalogReader::new(Arc::clone(catalog));
    let table = reader.load_table(&icegate_table_ident(LOGS_TABLE)).await?;
    let (_, manifest) = reader.load_manifest(&table, snapshot_id, manifest_index).await?;
    let path = manifest
        .entries()
        .get(entry_index)
        .ok_or("the manifest has no such entry")?
        .file_path()
        .to_string();
    table.file_io().delete(&path).await?;
    Ok(path)
}

/// Deletes the file of manifest `manifest_index` of the `logs` snapshot `snapshot_id` names,
/// leaving the manifest list's record of it in place; returns the deleted path.
///
/// # Errors
///
/// Returns an error when the table or the manifest list cannot be read, the list has no such
/// manifest, or the file cannot be deleted.
pub async fn delete_logs_manifest(
    catalog: &Arc<dyn Catalog>,
    snapshot_id: i64,
    manifest_index: usize,
) -> Result<String, Box<dyn std::error::Error>> {
    let reader = CatalogReader::new(Arc::clone(catalog));
    let table = reader.load_table(&icegate_table_ident(LOGS_TABLE)).await?;
    let (_, manifests) = reader.load_snapshot_manifests(&table, snapshot_id).await?;
    let path = manifests
        .entries()
        .get(manifest_index)
        .ok_or("the manifest list has no such manifest")?
        .manifest_path
        .clone();
    table.file_io().delete(&path).await?;
    Ok(path)
}

/// Overwrites the file of manifest `to_index` of the `logs` snapshot `snapshot_id` names with
/// the bytes of manifest `from_index`, so the list's counts for `to_index` no longer describe
/// the file at its path.
///
/// # Errors
///
/// Returns an error when the table or the manifest list cannot be read, the list has no such
/// manifest, or a file cannot be read or written.
pub async fn copy_logs_manifest(
    catalog: &Arc<dyn Catalog>,
    snapshot_id: i64,
    from_index: usize,
    to_index: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let reader = CatalogReader::new(Arc::clone(catalog));
    let table = reader.load_table(&icegate_table_ident(LOGS_TABLE)).await?;
    let (_, manifests) = reader.load_snapshot_manifests(&table, snapshot_id).await?;
    let path_of = |index: usize| {
        manifests
            .entries()
            .get(index)
            .map(|manifest| manifest.manifest_path.clone())
            .ok_or("the manifest list has no such manifest")
    };
    let bytes = table.file_io().new_input(path_of(from_index)?)?.read().await?;
    table.file_io().new_output(path_of(to_index)?)?.write(bytes).await?;
    Ok(())
}

/// The file name both of [`write_twin_metadata_files`]'s files carry: a version and a UUID, as
/// every metadata file name does, the same in both directories.
const TWIN_METADATA_FILE_NAME: &str = "00001-00000000-0000-0000-0000-000000000001.metadata.json";

/// Two metadata files of the `logs` table under one name in two directories, as
/// [`write_twin_metadata_files`] wrote them.
pub struct TwinMetadataFiles {
    /// The table as created, with no snapshot.
    pub older: String,
    /// The table after one shift commit, holding one snapshot.
    pub newer: String,
    /// The metadata [`Self::newer`] holds, the base a log naming both is built on.
    pub committed: TableMetadata,
}

/// Writes the `logs` table as created, then after one shift commit, to two metadata files of
/// the same name in two directories under the table's location.
///
/// # Errors
///
/// Returns an error when the table cannot be loaded or committed to, or a file cannot be
/// written.
pub async fn write_twin_metadata_files(
    catalog: &Arc<dyn Catalog>,
) -> Result<TwinMetadataFiles, Box<dyn std::error::Error>> {
    let created = catalog.load_table(&icegate_table_ident(LOGS_TABLE)).await?;
    commit_logs_shift(catalog, 0).await?;
    let committed = catalog.load_table(&icegate_table_ident(LOGS_TABLE)).await?;
    let location = created.metadata().location();
    let older = format!("{location}/twin-a/metadata/{TWIN_METADATA_FILE_NAME}");
    let newer = format!("{location}/twin-b/metadata/{TWIN_METADATA_FILE_NAME}");
    for (table, path) in [(&created, &older), (&committed, &newer)] {
        table
            .metadata()
            .write_to(table.file_io(), &MetadataLocation::from_str(path)?)
            .await?;
    }
    Ok(TwinMetadataFiles {
        older,
        newer,
        committed: committed.metadata().clone(),
    })
}

/// Registers the `logs` table afresh from `base` with a metadata log naming exactly
/// `logged_files`, oldest first, as a log that has dropped every older entry does.
///
/// # Errors
///
/// Returns an error when the metadata cannot be built or written, or the table cannot be
/// dropped and registered again.
pub async fn register_logs_with_metadata_log(
    catalog: &Arc<dyn Catalog>,
    base: &TableMetadata,
    logged_files: &[&str],
) -> Result<(), Box<dyn std::error::Error>> {
    let mut metadata = base.clone();
    for (step, logged_file) in logged_files.iter().enumerate() {
        // Each build logs the file it was given and keeps no more entries than `logged_files`.
        metadata = metadata
            .into_builder(Some((*logged_file).to_string()))
            .set_properties(HashMap::from([
                (
                    TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX.to_string(),
                    logged_files.len().to_string(),
                ),
                ("fixture.step".to_string(), step.to_string()),
            ]))?
            .build()?
            .metadata;
    }
    let ident = icegate_table_ident(LOGS_TABLE);
    let table = catalog.load_table(&ident).await?;
    let location = MetadataLocation::try_new_with_metadata(&metadata)?;
    metadata.write_to(table.file_io(), &location).await?;
    catalog.drop_table(&ident).await?;
    catalog.register_table(&ident, location.to_string()).await?;
    Ok(())
}

/// Writes one WAL segment of `topic` at `offset` straight into `store`, holding
/// [`SEGMENT_ROWS`] logs rows.
///
/// The bytes are put at the queue's own path for the segment, bypassing the queue writer, so a
/// test controls exactly which offsets exist. The rows are logs rows whatever the topic: the
/// readers under test look at listings and footers, not at row content.
///
/// # Errors
///
/// Returns an error when the segment cannot be encoded or stored.
pub async fn put_segment(store: &dyn ObjectStore, topic: &str, offset: u64) -> Result<(), Box<dyn std::error::Error>> {
    let batch = build_logs_batch(FIXTURE_TENANT, SEGMENT_ROWS)?;
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;

    let segment = SegmentId {
        topic: topic.to_string(),
        offset,
    };
    store.put(&segment.to_relative_path(), PutPayload::from(buffer)).await?;
    Ok(())
}

/// Bytes [`put_unreadable_segment`] stores: no Parquet magic and no footer.
const UNREADABLE_SEGMENT_BYTES: [u8; 64] = [0xab; 64];

/// Stores bytes that are not a Parquet file at the queue's own path for the segment of `topic`
/// at `offset`, so the segment is listed but its footer cannot be read.
///
/// # Errors
///
/// Returns an error when the bytes cannot be stored.
pub async fn put_unreadable_segment(
    store: &dyn ObjectStore,
    topic: &str,
    offset: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let segment = SegmentId {
        topic: topic.to_string(),
        offset,
    };
    store
        .put(
            &segment.to_relative_path(),
            PutPayload::from(UNREADABLE_SEGMENT_BYTES.to_vec()),
        )
        .await?;
    Ok(())
}

/// Longest a fixture waits for the queue writer to acknowledge a write, and again for it to
/// stop. Far longer than a healthy in-memory write needs: the bound only turns a hang into a
/// failure.
const QUEUE_WRITER_WAIT: Duration = Duration::from_secs(30);

/// Writes `row_groups` to `topic` through the production `QueueWriter`, under `base_path` in
/// `store`, then stops the writer.
///
/// Waits at most [`QUEUE_WRITER_WAIT`] for the acknowledgement and as long again for the
/// writer to stop.
///
/// # Errors
///
/// Returns an error when the writer cannot start, the write is refused or not acknowledged in
/// time, or the writer does not stop cleanly in time.
pub async fn write_with_queue_writer(
    store: Arc<dyn ObjectStore>,
    base_path: &str,
    topic: &str,
    row_groups: Vec<PreparedWalRowGroup>,
) -> Result<(), Box<dyn std::error::Error>> {
    let config = QueueConfig::new(base_path).with_flush_interval_ms(50);
    let (sender, receiver) = channel(config.common.channel_capacity);
    let handle = QueueWriter::new(config, store).start(receiver).await?;

    let (response_tx, response_rx) = oneshot::channel();
    sender
        .send(WriteRequest {
            topic: topic.to_string(),
            row_groups,
            response_tx,
            trace_context: None,
        })
        .await?;
    let result = tokio::time::timeout(QUEUE_WRITER_WAIT, response_rx)
        .await
        .map_err(|_| format!("queue writer did not acknowledge the write within {QUEUE_WRITER_WAIT:?}"))??;
    if !result.is_success() {
        return Err(format!("queue writer refused the write: {:?}", result.reason()).into());
    }

    drop(sender);
    tokio::time::timeout(QUEUE_WRITER_WAIT, handle)
        .await
        .map_err(|_| format!("queue writer did not stop within {QUEUE_WRITER_WAIT:?}"))???;
    Ok(())
}

/// An object store that counts the listings made through it and forwards every call to the
/// store it wraps.
#[derive(Debug)]
pub struct ListingCountingStore {
    inner: Arc<dyn ObjectStore>,
    listings: AtomicUsize,
}

impl ListingCountingStore {
    /// Wraps `inner`, with no listing counted yet.
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            listings: AtomicUsize::new(0),
        }
    }

    /// How many listings have been started through this store.
    pub fn count_listings(&self) -> usize {
        self.listings.load(Ordering::SeqCst)
    }

    fn record_listing(&self) {
        self.listings.fetch_add(1, Ordering::SeqCst);
    }
}

impl fmt::Display for ListingCountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ListingCountingStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for ListingCountingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.record_listing();
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.record_listing();
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.record_listing();
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The calls a [`StallingStore`] never answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StalledCalls {
    /// Every listing.
    Listings,
    /// Every `HEAD`, the metadata-only `get` a segment check makes.
    Heads,
}

/// An object store whose `stalled` calls never answer, standing in for storage that hangs;
/// every other call goes to the store it wraps.
#[derive(Debug)]
pub struct StallingStore {
    inner: Arc<dyn ObjectStore>,
    stalled: StalledCalls,
}

impl StallingStore {
    /// Wraps `inner`, stalling every call of the `stalled` kind made through it.
    pub fn new(inner: Arc<dyn ObjectStore>, stalled: StalledCalls) -> Self {
        Self { inner, stalled }
    }

    fn is_stalled(&self, calls: StalledCalls) -> bool {
        self.stalled == calls
    }
}

impl fmt::Display for StallingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "StallingStore({:?}, {})", self.stalled, self.inner)
    }
}

#[async_trait]
impl ObjectStore for StallingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if options.head && self.is_stalled(StalledCalls::Heads) {
            return std::future::pending().await;
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if self.is_stalled(StalledCalls::Listings) {
            return futures::stream::pending().boxed();
        }
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if self.is_stalled(StalledCalls::Listings) {
            return futures::stream::pending().boxed();
        }
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        if self.is_stalled(StalledCalls::Listings) {
            return std::future::pending().await;
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Commits one logs data file to the `logs` table with `committed_offset` recorded on the
/// snapshot, the way the shift commits; returns the new snapshot's id.
///
/// # Errors
///
/// Returns an error when the table cannot be loaded, the file cannot be written, or the commit
/// fails.
pub async fn commit_logs_shift(
    catalog: &Arc<dyn Catalog>,
    committed_offset: u64,
) -> Result<i64, Box<dyn std::error::Error>> {
    let committed = append_logs_rows(
        catalog,
        &[(FIXTURE_TENANT, SEGMENT_ROWS)],
        HashMap::from([(WAL_OFFSET_PROPERTY.to_string(), committed_offset.to_string())]),
    )
    .await?;
    Ok(committed.snapshot_id)
}

/// Commits one logs data file with no queue offset on the snapshot, so the table's committed
/// offset cannot be resolved; returns the new snapshot's id.
///
/// # Errors
///
/// The errors of [`commit_logs_shift`].
pub async fn commit_logs_without_offset(catalog: &Arc<dyn Catalog>) -> Result<i64, Box<dyn std::error::Error>> {
    let committed = append_logs_rows(catalog, &[(FIXTURE_TENANT, SEGMENT_ROWS)], HashMap::new()).await?;
    Ok(committed.snapshot_id)
}

/// Rows [`commit_two_tenant_logs`] writes for the first tenant.
pub const TENANT_A_ROWS: u8 = 3;

/// Rows [`commit_two_tenant_logs`] writes for the second tenant.
pub const TENANT_B_ROWS: u8 = 2;

/// Queue offset [`commit_two_tenant_logs`] stamps on its snapshot.
pub const TWO_TENANT_OFFSET: u64 = 7;

/// Commits one `fast_append` to `logs` holding [`TENANT_A_ROWS`] rows of `tenant-a` and
/// [`TENANT_B_ROWS`] rows of `tenant-b`, stamped with [`TWO_TENANT_OFFSET`].
///
/// # Errors
///
/// The errors of [`append_logs_rows`].
pub async fn commit_two_tenant_logs(catalog: &Arc<dyn Catalog>) -> Result<CommittedAppend, Box<dyn std::error::Error>> {
    append_logs_rows(
        catalog,
        &[
            ("tenant-a", usize::from(TENANT_A_ROWS)),
            ("tenant-b", usize::from(TENANT_B_ROWS)),
        ],
        HashMap::from([(WAL_OFFSET_PROPERTY.to_string(), TWO_TENANT_OFFSET.to_string())]),
    )
    .await
}

/// What [`append_logs_rows`] committed.
pub struct CommittedAppend {
    /// The snapshot the commit created.
    pub snapshot_id: i64,
    /// Data files the commit added.
    pub file_count: usize,
}

/// The [`WriteConfig`] every fixture write uses, with the sizes a fixture needs; no bloom filters or encoding
/// overrides, since no test reads them back.
const FIXTURE_WRITE_CONFIG: WriteConfig = WriteConfig {
    row_group_size: 1_024,
    data_page_size_limit_bytes: 1_024 * 1_024,
    max_file_size_bytes: 1_024 * 1_024 * 1_024,
    bloom_filter_columns: &[],
    column_encodings: &[],
};

/// Commits one `fast_append` to the `logs` table holding, for each `(tenant, rows)` in `tenants`,
/// `rows` rows of that tenant, with `snapshot_properties` stamped on the snapshot.
///
/// The rows go through the production write pipeline, so each tenant lands in its own partition
/// file exactly as a shift writes them.
///
/// # Errors
///
/// Returns an error when the table cannot be loaded, a file cannot be written, or the commit
/// fails.
pub async fn append_logs_rows(
    catalog: &Arc<dyn Catalog>,
    tenants: &[(&str, usize)],
    snapshot_properties: HashMap<String, String>,
) -> Result<CommittedAppend, Box<dyn std::error::Error>> {
    let table = catalog.load_table(&icegate_table_ident(LOGS_TABLE)).await?;
    let batches = tenants
        .iter()
        .map(|(tenant, rows)| build_logs_batch_for(table.metadata().current_schema(), tenant, *rows))
        .collect::<Result<Vec<_>, _>>()?;
    let written = write_record_batches_to_parquet(
        table.clone(),
        FIXTURE_WRITE_CONFIG,
        Box::pin(futures::stream::iter(batches.into_iter().map(Ok))),
        &CancellationToken::new(),
    )
    .await?;
    let file_count = written.data_files.len();

    let transaction = Transaction::new(&table);
    let transaction = transaction
        .fast_append()
        .add_data_files(written.data_files)
        .set_snapshot_properties(snapshot_properties)
        .apply(transaction)?;
    let committed = transaction.commit(catalog.as_ref()).await?;
    let snapshot_id = committed
        .metadata()
        .current_snapshot()
        .map(|snapshot| snapshot.snapshot_id())
        .ok_or("commit left the table without a current snapshot")?;
    Ok(CommittedAppend {
        snapshot_id,
        file_count,
    })
}

/// Rows the queue reader is configured to read per group; the console lists and reads footers
/// only, so the value never matters to a test.
const READER_ROW_GROUP_SIZE: usize = 8_192;

/// An [`AppState`] over `catalog` and a WAL read from `wal_store`.
///
/// The single place a test builds the state, so a new field touches one function.
///
/// # Errors
///
/// Returns an error when the queue reader cannot be built.
pub fn build_app_state(
    catalog: &Arc<dyn Catalog>,
    wal_store: Arc<dyn ObjectStore>,
) -> Result<AppState, Box<dyn std::error::Error>> {
    let queue_reader = ParquetQueueReader::new("", Arc::clone(&wal_store), READER_ROW_GROUP_SIZE)?;
    let wal = WalReader::new(Arc::new(queue_reader), wal_store);
    let pipeline = PipelineReader::new(Arc::clone(catalog), wal.clone());
    Ok(AppState {
        shutdown: CancellationToken::new(),
        wal,
        pipeline,
        catalog: CatalogReader::new(Arc::clone(catalog)),
        jobs: None,
        request_timeout: REQUEST_TIMEOUT,
    })
}
