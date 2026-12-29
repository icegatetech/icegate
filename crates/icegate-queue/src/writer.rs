//! Queue writer for durable Parquet segments on object storage. A common component for storage, it doesn't know what data it uses.

use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Bytes;
use futures::{StreamExt, future::join_all};
use icegate_common::parquet_writer::ColumnEncoding;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, path::Path};
use parquet::{
    arrow::ArrowWriter,
    file::{
        metadata::KeyValue,
        properties::{EnabledStatistics, WriterProperties, WriterVersion},
    },
    schema::types::ColumnPath,
};
use tokio::sync::RwLock;
use tracing::{Instrument, debug, error, info, instrument, trace, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{
    Topic, WAL_ROW_GROUP_METADATA_KEY as ROW_GROUP_METADATA_KEY,
    accumulator::TopicAccumulator,
    channel::{PreparedWalRowGroup, WriteReceiver, WriteRequest},
    config::QueueConfig,
    error::{QueueError, Result},
    segment::{SegmentId, parse_segment_offset, topic_prefix},
};

/// Builds the Parquet [`WriterProperties`] [`QueueWriter`] writes a WAL segment with, so a
/// segment written elsewhere (a test fixture, a tool) is encoded the way the queue encodes it.
///
/// The properties write `PARQUET_2_0` with page-level statistics, compress with
/// `config.write.compression` and cap a row group at `config.common.max_row_group_size` rows.
/// Every column of `column_encodings` is written in its encoding with the dictionary disabled,
/// and every column of `bloom_filter_columns` carries a bloom filter sized for
/// `max_row_group_size` distinct values, the most one row group can hold.
/// `key_value_metadata` goes into the file footer unchanged; `None` writes none.
#[must_use]
pub fn build_wal_writer_properties(
    config: &QueueConfig,
    bloom_filter_columns: &[&str],
    column_encodings: &[ColumnEncoding],
    key_value_metadata: Option<Vec<KeyValue>>,
) -> WriterProperties {
    let max_row_group_size = config.common.max_row_group_size;
    let mut builder = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(config.write.compression.to_parquet_compression())
        .set_max_row_group_row_count(Some(max_row_group_size))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_key_value_metadata(key_value_metadata);

    // The dictionary is disabled on every column with an explicit encoding,
    // so the configured encoding is the one written. Pinned by the query
    // crate's OpenSearch search test
    // `a_trace_id_term_reads_a_bloom_filtered_delta_encoded_wal_segment_and_never_another_tenants_row`,
    // which reads a segment built here and asserts format version 2 and
    // DELTA_BYTE_ARRAY ids with no dictionary.
    for &(column, encoding) in column_encodings {
        let path = ColumnPath::from(column);
        builder = builder
            .set_column_dictionary_enabled(path.clone(), false)
            .set_column_encoding(path, encoding);
    }

    let ndv = u64::try_from(max_row_group_size).unwrap_or(u64::MAX);
    for column in bloom_filter_columns {
        let path = ColumnPath::from(*column);
        builder = builder
            .set_column_bloom_filter_enabled(path.clone(), true)
            .set_column_bloom_filter_ndv(path, ndv);
    }

    builder.build()
}

/// Offsets a caller knows to be consumed downstream, one per topic.
///
/// Named after the key, not just the value: a caller that resolves these offsets
/// per topic also holds the committed offsets of a single downstream table, and
/// the two must not read as the same thing at a call site.
///
/// Lives beside [`QueueWriter::with_committed_offsets`], the only thing that
/// takes one: it is an input to writer recovery, not a channel type.
pub type CommittedOffsetsByTopic = HashMap<Topic, u64>;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct RowGroupMetadataEntry {
    row_group_idx: usize,
    payload: String,
}

/// Queue writer that persists Arrow `RecordBatches` to Parquet on object
/// storage.
///
/// The writer receives batches via a channel and accumulates them until a flush
/// threshold is reached. Each flush writes accumulated batches as a single
/// Parquet segment. Writes are atomic using `If-None-Match` to prevent
/// duplicate segments.
pub struct QueueWriter {
    /// Configuration for the queue.
    config: QueueConfig,

    /// Object store backend.
    store: Arc<dyn ObjectStore>,

    /// Current offset per topic.
    offsets: Arc<RwLock<HashMap<Topic, u64>>>,

    /// Per-topic batch accumulators.
    accumulators: Arc<RwLock<HashMap<Topic, TopicAccumulator>>>,

    /// Events handler for queue writer operations.
    events: Arc<dyn QueueWriterEvents>,

    /// Per-topic Parquet bloom-filter columns.
    ///
    /// The queue writer is intentionally topic-agnostic; callers
    /// (typically the ingest binary) inject this map via
    /// [`Self::with_bloom_filter_columns`] to declare which columns
    /// should get a bloom filter for each topic. Topics not present
    /// in the map are written without bloom filters.
    bloom_filter_columns: HashMap<Topic, &'static [&'static str]>,

    /// Per-topic Parquet column-encoding overrides.
    ///
    /// Encoding effectiveness depends on data shape per table (e.g.
    /// `trace_id` collapses to runs on the spans table where it is a
    /// sort key, but is random on logs), so the queue writer takes a
    /// per-topic map. Topics absent from the map fall back to
    /// parquet-rs defaults.
    column_encodings: HashMap<Topic, &'static [ColumnEncoding]>,

    /// Per-topic offsets the caller knows to be consumed downstream.
    ///
    /// Injected via [`Self::with_committed_offsets`]; empty unless the caller
    /// supplies it.
    committed_offsets: CommittedOffsetsByTopic,
}

impl QueueWriter {
    /// Creates a new queue writer.
    pub fn new(config: QueueConfig, store: Arc<dyn ObjectStore>) -> Self {
        Self {
            config,
            store,
            offsets: Arc::new(RwLock::new(HashMap::new())),
            accumulators: Arc::new(RwLock::new(HashMap::new())),
            events: Arc::new(NoopQueueWriterEvents),
            bloom_filter_columns: HashMap::new(),
            column_encodings: HashMap::new(),
            committed_offsets: HashMap::new(),
        }
    }

    /// Set a custom events handler.
    #[must_use]
    pub fn with_events(mut self, events: Arc<dyn QueueWriterEvents>) -> Self {
        self.events = events;
        self
    }

    /// Declare, per topic, the offset up to and including which the queue has
    /// already been consumed downstream.
    ///
    /// The map is the CALLER's knowledge; this crate has no idea where it comes
    /// from (in IceGate it is the offset the Shifter recorded on its last
    /// Iceberg commit). Recovery uses it as the floor of the maximum search, so
    /// a topic whose lower segments were cleaned away still resumes at the right
    /// counter, and it makes an empty topic prefix detectable as the anomaly it
    /// is: something was committed, yet nothing survives to have committed it.
    #[must_use]
    pub fn with_committed_offsets(mut self, offsets: CommittedOffsetsByTopic) -> Self {
        self.committed_offsets = offsets;
        self
    }

    /// Configure which columns should get a Parquet bloom filter, per
    /// topic.
    ///
    /// Bloom filters cheaply skip whole row groups when an equality
    /// predicate on a high-cardinality column does not match, which
    /// is the access pattern for Tempo trace-by-id and Loki `LogQL`
    /// `{trace_id="..."}` lookups against fresh WAL data.
    ///
    /// Topics absent from `columns_by_topic` are written without
    /// bloom filters; pass `&[]` for a topic to make that intent
    /// explicit.
    #[must_use]
    pub fn with_bloom_filter_columns(mut self, columns_by_topic: HashMap<Topic, &'static [&'static str]>) -> Self {
        self.bloom_filter_columns = columns_by_topic;
        self
    }

    /// Configure per-topic Parquet column-encoding overrides.
    ///
    /// Used together with `WriterVersion::PARQUET_2_0` (also enabled by
    /// the queue writer) to access DELTA / `BYTE_STREAM_SPLIT` encodings.
    /// Each topic gets its own list because encoding effectiveness
    /// depends on data shape: e.g. `trace_id` is sorted on the spans
    /// topic but random on the logs topic.
    ///
    /// Topics absent from the map fall back to parquet-rs defaults.
    #[must_use]
    pub fn with_column_encodings(mut self, encodings_by_topic: HashMap<Topic, &'static [ColumnEncoding]>) -> Self {
        self.column_encodings = encodings_by_topic;
        self
    }

    /// Recovers the per-topic offset counters, then starts the writer consuming
    /// from the provided receiver.
    ///
    /// Recovery runs BEFORE anything is spawned and its failure is returned to
    /// the caller, so a queue state that cannot be resumed (see
    /// [`Self::recover_offsets`]) stops the caller's startup instead of reaching
    /// the request loop, where the first write would claim an offset that is
    /// already taken.
    ///
    /// Once recovery succeeds, two background tasks are spawned:
    /// 1. the main task that processes write requests and accumulates batches;
    /// 2. a flush ticker that periodically checks for time-based flushes.
    ///
    /// Returns a handle to the main task.
    ///
    /// # Errors
    ///
    /// Returns [`QueueError`] when offset recovery fails.
    pub async fn start(self, mut receiver: WriteReceiver) -> Result<tokio::task::JoinHandle<Result<()>>> {
        let writer = Arc::new(self);
        writer.recover_offsets().await?;
        let flush_writer = Arc::clone(&writer);
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        // Spawn flush ticker task
        // To make a flush interval is more precise make the check interval is smaller than the one
        let check_flush_interval = Duration::from_millis(writer.config.write.flush_interval_ms / 4);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(check_flush_interval);
            // Use Delay mode: wait for full interval AFTER each flush completes
            // This prevents tick accumulation when flush_due_topics takes longer than interval
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    tick = interval.tick() => {
                        trace!("Flush ticker ticked {}ms", tick.elapsed().as_millis());
                        if let Err(e) = flush_writer.flush_due_topics().await {
                            warn!("Flush ticker error: {}", e);
                        }
                    }
                    _ = &mut shutdown_rx => {
                        break;
                    }
                }
            }
        });

        // Main request processing task
        let handle = tokio::spawn(async move {
            info!("Queue writer started");

            while let Some(request) = receiver.recv().await {
                // Extract remote parent context from W3C trace context
                let parent_cx = request
                    .trace_context
                    .as_ref()
                    .map_or_else(opentelemetry::Context::current, |tc| {
                        icegate_common::traceparent_to_context(tc)
                    });

                // Create a span with the remote parent context
                let span = tracing::info_span!("process_request");
                let _ = span.set_parent(parent_cx);
                let _guard = span.enter();

                let writer = Arc::clone(&writer);
                let result = writer.handle_request(request).await;
                if let Err(e) = result {
                    error!("Failed to handle write request: {}", e);
                }
            }

            // Flush all pending batches on shutdown
            info!("Queue writer shutting down, flushing pending batches...");
            writer.flush_all().await?;

            // Signal the flush ticker task to stop
            let _ = shutdown_tx.send(());

            info!("Queue writer stopped (channel closed)");
            Ok(())
        });

        Ok(handle)
    }

    /// Handles a single write request by accumulating all of its batches.
    ///
    /// The request is added to the topic's accumulator. If thresholds are met,
    /// a flush is triggered automatically.
    #[allow(clippy::significant_drop_tightening)] // Lock must be held while checking flush condition
    #[tracing::instrument(skip(self, request), fields(topic = %request.topic))]
    async fn handle_request(&self, request: WriteRequest) -> Result<()> {
        debug!("Start handle request to WAL");
        let topic = request.topic.clone();
        let trace_context = request.trace_context.clone();
        let (pending_batches, pending_records, pending_bytes) = {
            trace!("Start accumulator acquisition");
            let mut accumulators = self.accumulators.write().await;
            trace!("Accumulator acquisition complete");
            let accumulator = accumulators.entry(topic).or_insert_with(TopicAccumulator::new);
            accumulator.add(request.row_groups, request.response_tx, trace_context);
            (
                accumulator.pending_batches(),
                accumulator.pending_records(),
                accumulator.pending_bytes(),
            )
        };
        trace!("Accumulator block finished");

        self.events.on_accumulator_state_update(
            request.topic.as_str(),
            saturating_u64(pending_batches),
            saturating_u64(pending_records),
            saturating_u64(pending_bytes),
        );

        Ok(())
    }

    /// Flushes all topics that have exceeded their time threshold.
    #[tracing::instrument(skip(self))]
    async fn flush_due_topics(&self) -> Result<()> {
        let topics_to_flush: Vec<Topic> = {
            let accumulators = self.accumulators.read().await;
            accumulators
                .iter()
                .filter(|(_, acc)| acc.should_flush(&self.config))
                .map(|(topic, _)| topic.clone())
                .collect()
        };

        let errors: Vec<_> = join_all(
            topics_to_flush
                .into_iter()
                .map(|topic| async move { self.flush_topic(&topic).await }),
        )
        .await
        .into_iter()
        .filter_map(Result::err)
        .collect();
        if !errors.is_empty() {
            return Err(QueueError::Multiple(errors));
        }
        Ok(())
    }

    /// Flushes all accumulated batches for a topic.
    #[tracing::instrument(skip(self), fields(topic = %topic))]
    async fn flush_topic(&self, topic: &Topic) -> Result<()> {
        let flush_start = Instant::now();
        let mut pending_flush = {
            let mut accumulators = self.accumulators.write().await;
            if let Some(accumulator) = accumulators.get_mut(topic) {
                accumulator.take_pending_flush()
            } else {
                return Ok(());
            }
        };

        if pending_flush.is_empty() {
            debug!("No batches to flush");
            return Ok(());
        }
        self.events.on_accumulator_state_update(topic.as_str(), 0, 0, 0);

        let abandoned_request_count = pending_flush.drop_abandoned_requests();
        if abandoned_request_count > 0 {
            warn!(
                requests = abandoned_request_count,
                "Dropped write requests whose callers stopped waiting for the result"
            );
            if pending_flush.is_empty() {
                return Ok(());
            }
        }

        let request_count = pending_flush.request_count();
        let total_row_groups = pending_flush.row_group_count();
        debug!(
            requests = request_count,
            row_groups = total_row_groups,
            "Flushing topic batches"
        );

        // Add span links for all trace contexts from batched requests
        icegate_common::add_span_links(pending_flush.trace_contexts());

        // Extract trace context from current flush_topic span
        let flush_trace_context = icegate_common::extract_current_trace_context();

        // Write the accumulated batches directly (each becomes a row group)
        match self.write_batches(topic, pending_flush.row_groups()).await {
            Ok(offset) => {
                self.events.on_flush_finish(topic.as_str(), "ok", flush_start.elapsed());
                debug!(offset, "Flush completed");
                pending_flush.send_success(offset, flush_trace_context.as_deref());
                Ok(())
            }
            Err(e) => {
                self.events.on_flush_finish(topic.as_str(), "error", flush_start.elapsed());
                self.events.on_write_error(topic.as_str(), write_error_reason(&e));
                let reason = e.to_string();
                pending_flush.send_failure(reason, flush_trace_context.as_deref());
                Err(e)
            }
        }
    }

    /// Flushes all topics (used for graceful shutdown).
    async fn flush_all(&self) -> Result<()> {
        let topics: Vec<Topic> = {
            let accumulators = self.accumulators.read().await;
            accumulators.keys().cloned().collect()
        };

        for topic in topics {
            if let Err(e) = self.flush_topic(&topic).await {
                error!("Failed to flush topic {} on shutdown: {}", topic, e);
            }
        }

        Ok(())
    }

    /// Writes accumulated batches to object storage, returning the offset.
    ///
    /// Each batch becomes a separate Parquet row group, preserving original
    /// batch boundaries. This avoids an expensive `concat_batches` copy by
    /// passing individual batches directly to the Parquet writer.
    #[tracing::instrument(
        skip(self, row_groups),
        fields(topic = %topic)
    )]
    async fn write_batches(&self, topic: &Topic, row_groups: Vec<PreparedWalRowGroup>) -> Result<u64> {
        let record_count: usize = row_groups.iter().map(|row_group| row_group.batch.num_rows()).sum();
        if record_count == 0 {
            debug!("Empty batches, skipping write");
            return Ok(self.get_current_offset(topic).await);
        }
        self.validate_row_group_sizes(&row_groups)?;

        // Convert to Parquet bytes — each batch becomes a row group
        let row_group_count = row_groups.len();
        let writer_properties = self.build_segment_properties(topic, &row_groups)?;
        let span = tracing::Span::current();
        let parquet_bytes = tokio::task::spawn_blocking(move || {
            span.in_scope(|| Self::batches_to_parquet(writer_properties, &row_groups))
        })
        .await??;
        let size_bytes = parquet_bytes.len() as u64;
        debug!(
            records = record_count,
            size_bytes,
            row_groups = row_group_count,
            "Parquet payload prepared"
        );

        // Write with retry on conflict
        let offset = self.write_with_retry(topic, parquet_bytes).await?;

        self.events.on_write_complete(
            topic.as_str(),
            WriteBatchOutcome {
                offset,
                records: saturating_u64(record_count),
                size_bytes,
                row_groups: saturating_u64(row_group_count),
            },
        );

        Ok(offset)
    }

    fn validate_row_group_sizes(&self, row_groups: &[PreparedWalRowGroup]) -> Result<()> {
        let max_row_group_size = self.config.common.max_row_group_size;
        for (row_group_idx, row_group) in row_groups.iter().enumerate() {
            let row_count = row_group.batch.num_rows();
            if row_count > max_row_group_size {
                return Err(QueueError::Config(format!(
                    "row group {row_group_idx} has {row_count} rows, exceeds common.max_row_group_size={max_row_group_size}"
                )));
            }
        }
        Ok(())
    }

    /// Converts record batches to Parquet bytes.
    #[instrument(skip_all, fields(row_groups.len = row_groups.len()))]
    fn batches_to_parquet(props: WriterProperties, row_groups: &[PreparedWalRowGroup]) -> Result<Bytes> {
        if row_groups.is_empty() {
            return Err(QueueError::Config("No batches to write".to_string()));
        }

        let schema = row_groups[0].batch.schema();
        let mut buffer = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buffer, schema, Some(props))?;

            for row_group in row_groups {
                writer.write(&row_group.batch)?;
                // Flush after each batch to create separate row groups
                writer.flush()?;
            }

            writer.close()?;
        }

        Ok(Bytes::from(buffer))
    }

    /// Builds the Parquet writer properties of one segment of `topic`: the
    /// properties of [`build_wal_writer_properties`] with the topic's bloom-filter
    /// columns (see [`Self::with_bloom_filter_columns`]) and column encodings (see
    /// [`Self::with_column_encodings`]), and the per-row-group metadata of
    /// `row_groups` in the footer. The writer itself stays topic-agnostic.
    fn build_segment_properties(&self, topic: &Topic, row_groups: &[PreparedWalRowGroup]) -> Result<WriterProperties> {
        let metadata_entries = row_groups
            .iter()
            .enumerate()
            .filter_map(|(row_group_idx, row_group)| {
                row_group.metadata.as_ref().map(|payload| RowGroupMetadataEntry {
                    row_group_idx,
                    payload: payload.clone(),
                })
            })
            .collect::<Vec<_>>();
        let key_value_metadata = if metadata_entries.is_empty() {
            None
        } else {
            Some(vec![KeyValue {
                key: ROW_GROUP_METADATA_KEY.to_string(),
                value: Some(serde_json::to_string(&metadata_entries)?),
            }])
        };

        Ok(build_wal_writer_properties(
            &self.config,
            self.bloom_filter_columns.get(topic).copied().unwrap_or_default(),
            self.column_encodings.get(topic).copied().unwrap_or_default(),
            key_value_metadata,
        ))
    }

    /// Claims the next available offset for a topic.
    ///
    /// Reads the current counter, scans forward with HEAD requests to find the
    /// first offset where no segment exists, updates the counter, and returns
    /// the claimed offset. Combines counter management and availability probing
    /// in a single operation.
    async fn claim_offset(&self, topic: &Topic) -> Result<u64> {
        let start_offset = self.get_current_offset(topic).await;
        trace!(topic = %topic, start_offset, "claiming offset");
        let mut offset = start_offset;
        loop {
            let found_free = !self.segment_exists(&SegmentId::new(topic, offset)).await?;
            let next = offset.checked_add(1).ok_or_else(|| QueueError::Write {
                topic: topic.clone(),
                offset,
                source: "offset space exhausted (u64::MAX reached)".into(),
            })?;
            if found_free {
                let skipped = offset - start_offset;
                if skipped > 0 {
                    debug!(topic = %topic, offset, skipped, "claimed offset after skipping occupied slots");
                } else {
                    trace!(topic = %topic, offset, "claimed offset");
                }
                return Ok(offset);
            }
            trace!(topic = %topic, offset, "offset occupied, advancing");
            offset = next;
        }
    }

    /// Writes Parquet bytes to object storage with retry on conflict.
    ///
    /// On `AlreadyExists`, probes forward with HEAD requests to find the
    /// first available offset instead of sleeping. This resolves conflicts
    /// in ~5-10ms (HEAD roundtrip) rather than 150-250ms (sleep + jitter).
    #[tracing::instrument(skip(self, data), fields(topic = %topic))]
    async fn write_with_retry(&self, topic: &Topic, data: Bytes) -> Result<u64> {
        let mut attempts = 0;
        let max_attempts = self.config.write.write_retries;

        loop {
            let offset = self.claim_offset(topic).await?;
            let segment_id = SegmentId::new(topic, offset);
            let attempt = attempts + 1;

            match self.try_write(&segment_id, data.clone(), attempt).await {
                Ok(()) => {
                    self.set_offset(topic, offset + 1).await;
                    debug!("Wrote segment {}/{}", topic, offset);
                    return Ok(offset);
                }
                Err(QueueError::AlreadyExists { .. }) => {
                    attempts += 1;
                    self.events.on_write_retry(topic.as_str(), "already_exists");
                    if attempts >= max_attempts {
                        return Err(QueueError::Write {
                            topic: topic.clone(),
                            offset,
                            source: "max retries exceeded on conflict".into(),
                        });
                    }
                    debug!(
                        conflicted_offset = offset,
                        attempt = attempts,
                        "Segment already exists, will probe for next available offset"
                    );
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Builds the full object store path for a segment.
    fn segment_full_path(&self, segment_id: &SegmentId) -> Path {
        if self.config.common.base_path.is_empty() {
            segment_id.to_relative_path()
        } else {
            Path::from(format!(
                "{}/{}",
                self.config.common.base_path,
                segment_id.to_relative_path()
            ))
        }
    }

    /// Attempts to write a segment to object storage.
    ///
    /// Uses `If-None-Match: *` for atomic write (fails if file exists).
    #[tracing::instrument(
        skip(self, data),
        fields(topic = %segment_id.topic, offset = segment_id.offset, attempt, pending_bytes = data.len())
    )]
    async fn try_write(&self, segment_id: &SegmentId, data: Bytes, attempt: usize) -> Result<()> {
        debug!("Try to save segments in store");
        let full_path = self.segment_full_path(segment_id);
        let pending_bytes = data.len();

        let opts = PutOptions {
            mode: PutMode::Create, // If-None-Match: *
            ..Default::default()
        };

        let payload = PutPayload::from_bytes(data);
        let put_started = Instant::now();
        let put_span = tracing::info_span!(
            "store.put_opts",
            topic = %segment_id.topic,
            offset = segment_id.offset,
            attempt,
            pending_bytes
        );
        let put_result = self.store.put_opts(&full_path, payload, opts).instrument(put_span).await;
        let elapsed_ms = u64::try_from(put_started.elapsed().as_millis()).unwrap_or(u64::MAX);

        let result = put_result.map_err(|e| {
            if matches!(e, object_store::Error::AlreadyExists { .. }) {
                debug!(
                    reason = object_store_error_reason(&e),
                    elapsed_ms,
                    error = %e,
                    "store.put_opts conflict (expected in multi-replica)"
                );
                QueueError::AlreadyExists {
                    topic: segment_id.topic.clone(),
                    offset: segment_id.offset,
                }
            } else {
                warn!(
                    reason = object_store_error_reason(&e),
                    elapsed_ms,
                    error = %e,
                    "store.put_opts failed"
                );
                QueueError::Write {
                    topic: segment_id.topic.clone(),
                    offset: segment_id.offset,
                    source: Box::new(e),
                }
            }
        })?;

        debug!(
            elapsed_ms,
            e_tag = result.e_tag.as_deref().unwrap_or("none"),
            version = result.version.as_deref().unwrap_or("none"),
            "Segment written"
        );

        Ok(())
    }

    /// Gets the current offset for a topic (without incrementing).
    async fn get_current_offset(&self, topic: &Topic) -> u64 {
        let offsets = self.offsets.read().await;
        offsets.get(topic).copied().unwrap_or(0)
    }

    /// Sets the offset for a topic (used during recovery).
    pub async fn set_offset(&self, topic: &Topic, offset: u64) {
        let mut offsets = self.offsets.write().await;
        offsets.insert(topic.clone(), offset);
    }

    /// Checks whether a segment exists in object storage via HEAD request.
    async fn segment_exists(&self, segment_id: &SegmentId) -> Result<bool> {
        let path = self.segment_full_path(segment_id);
        match self.store.head(&path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(QueueError::ObjectStore(e)),
        }
    }

    /// Discovers topic directories in object storage.
    ///
    /// Uses `list_with_delimiter` to find topic-level prefixes without
    /// listing individual segments.
    async fn discover_topics(&self) -> Result<Vec<Topic>> {
        let base_path = if self.config.common.base_path.is_empty() {
            None
        } else {
            Some(Path::from(self.config.common.base_path.as_str()))
        };
        let result = self.store.list_with_delimiter(base_path.as_ref()).await?;

        let base_prefix = if self.config.common.base_path.is_empty() {
            String::new()
        } else {
            format!("{}/", self.config.common.base_path)
        };

        Ok(result
            .common_prefixes
            .iter()
            .filter_map(|prefix| {
                let prefix_str = prefix.as_ref();
                let relative = if base_prefix.is_empty() {
                    prefix_str
                } else {
                    prefix_str.strip_prefix(&base_prefix)?
                };
                if relative.is_empty() {
                    None
                } else {
                    Some(relative.to_string())
                }
            })
            .collect())
    }

    /// Builds the object store prefix holding one topic's segments.
    fn topic_prefix(&self, topic: &Topic) -> Path {
        topic_prefix(&self.config.common.base_path, topic)
    }

    /// Parses the segment offset out of a listed object key, or `None` when the
    /// key is not a segment (see [`parse_segment_offset`]).
    fn segment_offset_of(&self, location: &Path) -> Option<u64> {
        parse_segment_offset(&self.config.common.base_path, location)
    }

    /// Reports whether the topic holds any segment above `offset`.
    ///
    /// The predicate is monotone in `offset` for ANY surviving set of segments:
    /// true while `offset` is below the maximum, false at and above it, holes
    /// included. That is what a point "does segment N exist" probe cannot offer
    /// once WAL cleanup has punched a hole, and the maximum search below depends
    /// on it. The answer also does not depend on the order the listing yields
    /// (`ObjectStore::list_with_offset` guarantees none): what is asked of the
    /// listing is whether a matching key exists at all, not which key comes first.
    async fn exists_above(&self, topic: &Topic, offset: u64) -> Result<bool> {
        let prefix = self.topic_prefix(topic);
        let start = self.segment_full_path(&SegmentId::new(topic, offset));
        let mut stream = self.store.list_with_offset(Some(&prefix), &start);
        while let Some(meta) = stream.next().await {
            let meta = meta?;
            if self.segment_offset_of(&meta.location).is_some_and(|found| found > offset) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Finds the offset of an arbitrary existing segment for a topic, used to
    /// seed the maximum search.
    ///
    /// Any surviving segment is a valid seed: the seed only has to be at or
    /// below the maximum, and every existing segment is. The listing order is
    /// not guaranteed, so this is deliberately not "the lowest" — asking for
    /// that would mean draining the whole topic prefix for no gain.
    ///
    /// Returns `None` when the topic prefix holds no segment at all.
    async fn find_existing_segment_offset(&self, topic: &Topic) -> Result<Option<u64>> {
        let prefix = self.topic_prefix(topic);
        let mut stream = self.store.list(Some(&prefix));
        while let Some(meta) = stream.next().await {
            let meta = meta?;
            if let Some(offset) = self.segment_offset_of(&meta.location) {
                return Ok(Some(offset));
            }
        }
        Ok(None)
    }

    /// Finds the highest segment offset at or above `base` for a topic.
    ///
    /// Searches for the smallest `X >= base` where [`Self::exists_above`] is
    /// false: that `X` is the maximum, or `base` itself when nothing was ever
    /// written above it. Exponential probing establishes the upper bound, then
    /// binary search closes in — O(log N) listings, no full enumeration.
    ///
    /// `base` MUST be an offset the caller knows to be at or below the maximum
    /// (an existing segment, or a committed offset), otherwise the returned
    /// value is `base`.
    async fn find_max_offset(&self, topic: &Topic, base: u64) -> Result<u64> {
        if !self.exists_above(topic, base).await? {
            return Ok(base);
        }

        // Phase 1: double the step until the predicate flips. `exists_above` is
        // false at `u64::MAX` (no key can sort above the last offset), so the
        // saturating step always terminates the loop.
        let mut lo = base;
        let mut step: u64 = 1;
        let hi = loop {
            let probe = base.saturating_add(step);
            if !self.exists_above(topic, probe).await? {
                break probe;
            }
            lo = probe;
            step = step.saturating_mul(2);
        };

        // Phase 2: binary search the flip point in `(lo, hi]`, holding the
        // invariant `exists_above(lo) && !exists_above(hi)`.
        let mut hi = hi;
        while hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            if self.exists_above(topic, mid).await? {
                lo = mid;
            } else {
                hi = mid;
            }
        }

        Ok(hi)
    }

    /// Recovers the per-topic offset counters from object storage on startup.
    ///
    /// Every topic that has a prefix in the store OR a committed offset from
    /// [`Self::with_committed_offsets`] is examined — a topic whose segments
    /// were all cleaned away has no prefix to discover, and it is exactly the
    /// one whose committed offset must still be honoured. Per topic, the search
    /// for the maximum starts at the committed offset when there is one and at
    /// an arbitrary surviving segment otherwise, then walks up in O(log N)
    /// listings rather than enumerating the topic.
    ///
    /// # Errors
    ///
    /// Returns [`QueueError::Recovery`] when a topic has a committed offset but
    /// no segment at all: something downstream consumed segments that the store
    /// says never existed, so any counter this writer picked would risk
    /// overwriting live data. `Some(0)` counts — segment 0 was committed, so an
    /// empty prefix is just as impossible there.
    ///
    /// Returns [`QueueError::Write`] if the recovered maximum is `u64::MAX` and
    /// the counter cannot be advanced past it.
    async fn recover_offsets(&self) -> Result<()> {
        // Sorted so the recovery log reads in a stable order across restarts.
        let mut topics: BTreeSet<Topic> = self.discover_topics().await?.into_iter().collect();
        topics.extend(self.committed_offsets.keys().cloned());

        for topic in &topics {
            let committed = self.committed_offsets.get(topic).copied();
            let existing = self.find_existing_segment_offset(topic).await?;
            let base = match (committed, existing) {
                (Some(committed), None) => {
                    return Err(QueueError::Recovery {
                        topic: topic.clone(),
                        reason: format!(
                            "offset {committed} is recorded as committed downstream, but the topic prefix \
                             holds no segment: refusing to start on a queue whose history cannot be resumed"
                        ),
                    });
                }
                (None, None) => continue,
                (None, Some(existing)) => existing,
                (Some(committed), Some(_)) => committed,
            };
            let max_offset = self.find_max_offset(topic, base).await?;
            let next_offset = max_offset.checked_add(1).ok_or_else(|| QueueError::Write {
                topic: topic.clone(),
                offset: max_offset,
                source: "offset space exhausted during recovery (u64::MAX reached)".into(),
            })?;
            self.set_offset(topic, next_offset).await;
            info!("Recovered topic '{}': next offset = {}", topic, next_offset);
        }

        if !topics.is_empty() {
            info!("Recovery complete: {} topics", topics.len());
        }

        Ok(())
    }

    /// Gets a reference to the object store.
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// Gets a reference to the config.
    pub const fn config(&self) -> &QueueConfig {
        &self.config
    }
}

/// Write outcome details for a single WAL segment.
#[derive(Debug, Clone, Copy)]
pub struct WriteBatchOutcome {
    /// Offset of the written segment.
    pub offset: u64,
    /// Total records written in the segment.
    pub records: u64,
    /// Segment size in bytes.
    pub size_bytes: u64,
    /// Row groups per segment.
    pub row_groups: u64,
}

/// Events interface for queue writer instrumentation.
pub trait QueueWriterEvents: Send + Sync {
    /// Record accumulator state for a topic.
    fn on_accumulator_state_update(&self, _topic: &str, _batches: u64, _records: u64, _bytes: u64) {}

    /// Record flush completion for a topic.
    fn on_flush_finish(&self, _topic: &str, _status: &str, _duration: Duration) {}

    /// Record a successful write outcome for a topic.
    fn on_write_complete(&self, _topic: &str, _outcome: WriteBatchOutcome) {}

    /// Record write retry attempt.
    fn on_write_retry(&self, _topic: &str, _reason: &str) {}

    /// Record write error.
    fn on_write_error(&self, _topic: &str, _reason: &str) {}
}

/// No-op events implementation.
#[derive(Debug, Default)]
pub struct NoopQueueWriterEvents;

impl QueueWriterEvents for NoopQueueWriterEvents {}

fn write_error_reason(error: &QueueError) -> &'static str {
    match error {
        QueueError::ObjectStore(_) => "object_store",
        QueueError::Parquet(_) => "parquet",
        QueueError::Arrow(_) => "arrow",
        QueueError::Config(_) => "config",
        QueueError::Write { source, .. } => {
            if source.downcast_ref::<object_store::Error>().is_some() {
                "object_store"
            } else if source.downcast_ref::<parquet::errors::ParquetError>().is_some() {
                "parquet"
            } else if source.downcast_ref::<arrow::error::ArrowError>().is_some() {
                "arrow"
            } else {
                "other"
            }
        }
        _ => "other",
    }
}

const fn object_store_error_reason(error: &object_store::Error) -> &'static str {
    match error {
        object_store::Error::AlreadyExists { .. } => "already_exists",
        object_store::Error::Precondition { .. } => "precondition",
        object_store::Error::NotModified { .. } => "not_modified",
        object_store::Error::NotFound { .. } => "not_found",
        object_store::Error::PermissionDenied { .. } => "permission_denied",
        object_store::Error::Unauthenticated { .. } => "unauthenticated",
        object_store::Error::NotImplemented { .. } => "not_implemented",
        _ => "other",
    }
}

fn saturating_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::{Int32Array, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use tokio::sync::oneshot;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{ParquetQueueReader, channel::channel};

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Utf8, false),
            Field::new("value", DataType::Int32, false),
        ]))
    }

    fn test_batch() -> RecordBatch {
        let schema = test_schema();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["acme", "globex", "acme", "globex"])),
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            ],
        )
        .unwrap()
    }

    fn prepared_batch() -> PreparedWalRowGroup {
        PreparedWalRowGroup {
            batch: test_batch(),
            metadata: None,
        }
    }

    fn prepared_batch_slice(offset: usize, length: usize) -> PreparedWalRowGroup {
        PreparedWalRowGroup {
            batch: test_batch().slice(offset, length),
            metadata: None,
        }
    }

    #[tokio::test]
    async fn test_write_batch_success() {
        let store = Arc::new(InMemory::new());
        let config = QueueConfig::new("queue");
        let writer = QueueWriter::new(config, store.clone());

        let offset = writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();

        assert_eq!(offset, 0);

        // Verify file exists
        let path = Path::from("queue/logs/00000000000000000000.parquet");
        let result = store.head(&path).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_sequential_offsets() {
        let store = Arc::new(InMemory::new());
        let config = QueueConfig::new("queue");
        let writer = QueueWriter::new(config, store);

        let offset1 = writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();
        let offset2 = writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();
        let offset3 = writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();

        assert_eq!(offset1, 0);
        assert_eq!(offset2, 1);
        assert_eq!(offset3, 2);
    }

    #[tokio::test]
    async fn test_channel_write() {
        let store = Arc::new(InMemory::new());
        let config = QueueConfig::new("queue");
        let writer = QueueWriter::new(config, store);

        let (tx, rx) = channel(10);
        let _handle = writer.start(rx).await.unwrap();

        let (response_tx, response_rx) = oneshot::channel();

        tx.send(WriteRequest {
            topic: "logs".to_string(),
            row_groups: vec![prepared_batch()],
            response_tx,
            trace_context: None,
        })
        .await
        .unwrap();

        let result = response_rx.await.unwrap();
        assert!(result.is_success());
        assert_eq!(result.offset(), Some(0));
        assert_eq!(result.records(), Some(4));
    }

    #[tokio::test]
    async fn test_channel_write_acknowledges_only_request_records() {
        let store = Arc::new(InMemory::new());
        // Keep the first request buffered (8 rows), then trigger deterministic
        // flush when the second request arrives (total 12 rows reaches limit).
        // A large flush interval avoids timing-based flush races in the test.
        let config = QueueConfig::new("queue")
            .with_max_row_group_size(12)
            .with_flush_interval_ms(60_000);
        let writer = QueueWriter::new(config, store);

        let (tx, rx) = channel(10);
        let handle = writer.start(rx).await.unwrap();

        let (first_response_tx, first_response_rx) = oneshot::channel();
        tx.send(WriteRequest {
            topic: "logs".to_string(),
            row_groups: vec![prepared_batch(), prepared_batch()],
            response_tx: first_response_tx,
            trace_context: None,
        })
        .await
        .unwrap();

        let (second_response_tx, second_response_rx) = oneshot::channel();
        tx.send(WriteRequest {
            topic: "logs".to_string(),
            row_groups: vec![prepared_batch()],
            response_tx: second_response_tx,
            trace_context: None,
        })
        .await
        .unwrap();

        let result1 = first_response_rx.await.unwrap();
        let result2 = second_response_rx.await.unwrap();

        assert_eq!(result1.offset(), Some(0));
        assert_eq!(result2.offset(), Some(0));
        assert_eq!(result1.records(), Some(8));
        assert_eq!(result2.records(), Some(4));

        drop(tx);
        handle.await.unwrap().unwrap();
    }

    /// A caller that stopped waiting has already told its client to retry, so its rows must not
    /// be written: the retry would store them twice. The request still waiting is written alone.
    #[tokio::test]
    async fn flush_skips_a_request_whose_caller_stopped_waiting() {
        use parquet::file::reader::{FileReader, SerializedFileReader};

        let store = Arc::new(InMemory::new());
        let config = QueueConfig::new("queue")
            .with_max_row_group_size(12)
            .with_flush_interval_ms(60_000);
        let writer = QueueWriter::new(config, store.clone());
        let (tx, rx) = channel(10);
        let handle = writer.start(rx).await.unwrap();

        let (abandoned_response_tx, abandoned_response_rx) = oneshot::channel();
        drop(abandoned_response_rx);
        tx.send(WriteRequest {
            topic: "logs".to_string(),
            row_groups: vec![prepared_batch(), prepared_batch()],
            response_tx: abandoned_response_tx,
            trace_context: None,
        })
        .await
        .unwrap();
        let (waiting_response_tx, waiting_response_rx) = oneshot::channel();
        tx.send(WriteRequest {
            topic: "logs".to_string(),
            row_groups: vec![prepared_batch()],
            response_tx: waiting_response_tx,
            trace_context: None,
        })
        .await
        .unwrap();

        let result = waiting_response_rx.await.unwrap();
        drop(tx);
        handle.await.unwrap().unwrap();

        assert_eq!(result.offset(), Some(0));
        let path = Path::from("queue/logs/00000000000000000000.parquet");
        let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
        let segment = SerializedFileReader::new(bytes).unwrap();
        assert_eq!(
            segment.metadata().file_metadata().num_rows(),
            4,
            "only the waiting request is written"
        );
    }

    #[tokio::test]
    async fn test_max_row_group_size_limits_row_group_size() {
        let store = Arc::new(InMemory::new());
        let config = QueueConfig::new("queue").with_max_row_group_size(2);
        let writer = QueueWriter::new(config, store.clone());

        writer
            .write_batches(
                &"logs".to_string(),
                vec![prepared_batch_slice(0, 2), prepared_batch_slice(2, 2)],
            )
            .await
            .unwrap();

        let reader = ParquetQueueReader::new("queue", store, 2).unwrap();
        let cancel = CancellationToken::new();
        let batches = reader
            .read_segment(&"logs".to_string(), 0, &[0, 1], &cancel)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].num_rows(), 2);
        assert_eq!(batches[1].num_rows(), 2);
    }

    #[tokio::test]
    async fn test_write_batches_rejects_oversized_row_group() {
        let store = Arc::new(InMemory::new());
        let config = QueueConfig::new("queue").with_max_row_group_size(2);
        let writer = QueueWriter::new(config, store);

        let err = writer
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .expect_err("oversized row group must be rejected");

        match err {
            QueueError::Config(message) => {
                assert!(message.contains("exceeds common.max_row_group_size=2"));
            }
            other => panic!("expected config error, got: {other}"),
        }
    }

    #[tokio::test]
    async fn test_recover_empty() {
        let store = Arc::new(InMemory::new());
        let config = QueueConfig::new("queue");
        let writer = QueueWriter::new(config, store);

        // Recovery on empty store should succeed
        writer.recover_offsets().await.unwrap();

        // First write should start at offset 0
        let offset = writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();
        assert_eq!(offset, 0);
    }

    #[tokio::test]
    async fn test_recover_with_existing_segments() {
        let store = Arc::new(InMemory::new());

        // Write some segments with first writer
        let config1 = QueueConfig::new("queue");
        let writer1 = QueueWriter::new(config1, store.clone());
        writer1
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .unwrap();
        writer1
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .unwrap();
        writer1
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .unwrap();

        // Create new writer (simulating restart) and recover
        let config2 = QueueConfig::new("queue");
        let writer2 = QueueWriter::new(config2, store);
        writer2.recover_offsets().await.unwrap();

        // New write should continue from offset 3
        let offset = writer2
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .unwrap();
        assert_eq!(offset, 3);
    }

    #[tokio::test]
    async fn test_recover_multiple_topics() {
        let store = Arc::new(InMemory::new());

        // Write segments to different topics
        let config1 = QueueConfig::new("queue");
        let writer1 = QueueWriter::new(config1, store.clone());
        writer1
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .unwrap();
        writer1
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .unwrap();
        writer1
            .write_batches(&"events".to_string(), vec![prepared_batch()])
            .await
            .unwrap();

        // Create new writer and recover
        let config2 = QueueConfig::new("queue");
        let writer2 = QueueWriter::new(config2, store);
        writer2.recover_offsets().await.unwrap();

        // Writes should continue from recovered offsets
        let logs_offset = writer2
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .unwrap();
        let events_offset = writer2
            .write_batches(&"events".to_string(), vec![prepared_batch()])
            .await
            .unwrap();

        assert_eq!(logs_offset, 2);
        assert_eq!(events_offset, 1);
    }

    #[tokio::test]
    async fn test_recover_with_many_segments() {
        let store = Arc::new(InMemory::new());
        let config = QueueConfig::new("queue");
        let writer = QueueWriter::new(config, store.clone());

        // Write enough segments to validate exponential + binary search
        let segment_count = 2000;
        for _ in 0..segment_count {
            writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();
        }

        // Simulate restart
        let config2 = QueueConfig::new("queue");
        let writer2 = QueueWriter::new(config2, store);
        writer2.recover_offsets().await.unwrap();

        let offset = writer2
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .unwrap();
        assert_eq!(offset, segment_count);
    }

    #[tokio::test]
    async fn test_recover_with_ttl_cleared_segments() {
        let store = Arc::new(InMemory::new());

        // Write 10 segments (offsets 0-9)
        let config1 = QueueConfig::new("queue");
        let writer1 = QueueWriter::new(config1, store.clone());
        for _ in 0..10 {
            writer1
                .write_batches(&"logs".to_string(), vec![prepared_batch()])
                .await
                .unwrap();
        }

        // Delete segments 0-4 (simulating TTL clearing early segments)
        for offset in 0..5 {
            let segment_id = SegmentId::new("logs", offset);
            let path = Path::from(format!("queue/{}", segment_id.to_relative_path()));
            store.delete(&path).await.unwrap();
        }

        // Create new writer (simulating restart) and recover
        let config2 = QueueConfig::new("queue");
        let writer2 = QueueWriter::new(config2, store);
        writer2.recover_offsets().await.unwrap();

        // New write should continue from offset 10 (after the last existing segment 9)
        let offset = writer2
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .unwrap();
        assert_eq!(offset, 10);
    }

    /// A segment payload written straight into the store, bypassing the writer.
    /// Recovery reads keys only, so one well-formed file serves every offset.
    fn segment_payload() -> Bytes {
        let props = WriterProperties::builder().build();
        QueueWriter::batches_to_parquet(props, &[prepared_batch()]).unwrap()
    }

    /// Place a segment object for `topic` at `offset` under the `queue` base path.
    async fn put_segment(store: &InMemory, topic: &str, offset: u64, payload: &Bytes) {
        let path = Path::from(format!("queue/{}", SegmentId::new(topic, offset).to_relative_path()));
        store.put(&path, PutPayload::from_bytes(payload.clone())).await.unwrap();
    }

    /// WAL cleanup deletes a contiguous tail, and it can leave a HOLE when a
    /// later cycle stops early: here 400..499 is missing while 500..999 survives.
    /// A point "does segment N exist" probe is not monotone across that hole and
    /// settles on 399; the maximum must still come out as 999, or the writer
    /// would overwrite live segments after a restart.
    #[tokio::test]
    async fn recovery_finds_the_maximum_across_a_hole_left_by_cleanup() {
        let store = Arc::new(InMemory::new());
        let payload = segment_payload();
        for offset in (300..400).chain(500..1000) {
            put_segment(&store, "logs", offset, &payload).await;
        }

        let writer = QueueWriter::new(QueueConfig::new("queue"), Arc::clone(&store) as _);
        writer.recover_offsets().await.unwrap();

        let offset = writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();
        assert_eq!(offset, 1000);
    }

    /// Foreign objects sharing the topic prefix sort ABOVE every zero-padded
    /// segment key (digits precede letters), so a listing filter that only
    /// checks the `.parquet` suffix would report "a segment exists above N" for
    /// every N and drive the search off the end of the offset space.
    #[tokio::test]
    async fn recovery_ignores_foreign_objects_under_the_topic_prefix() {
        let store = Arc::new(InMemory::new());
        let payload = segment_payload();
        for offset in 0..3 {
            put_segment(&store, "logs", offset, &payload).await;
        }
        for foreign in ["queue/logs/notes.parquet", "queue/logs/README.txt"] {
            store
                .put(&Path::from(foreign), PutPayload::from_bytes(payload.clone()))
                .await
                .unwrap();
        }

        let writer = QueueWriter::new(QueueConfig::new("queue"), Arc::clone(&store) as _);
        writer.recover_offsets().await.unwrap();

        let offset = writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();
        assert_eq!(offset, 3);
    }

    /// One surviving segment is both the seed and the maximum: the counter
    /// resumes right above it, not at zero and not past a probe of its own.
    #[tokio::test]
    async fn recovery_resumes_above_a_lone_surviving_segment() {
        let store = Arc::new(InMemory::new());
        put_segment(&store, "logs", 7, &segment_payload()).await;

        let writer = QueueWriter::new(QueueConfig::new("queue"), Arc::clone(&store) as _);
        writer.recover_offsets().await.unwrap();

        let offset = writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();
        assert_eq!(offset, 7 + 1);
    }

    /// Cleanup removed everything the Shifter had committed and the topic now
    /// holds only older-looking segments: the committed offset is the floor, so
    /// the counter resumes above IT rather than above the surviving segments —
    /// reusing a committed offset would make the Shifter shift the same offset
    /// twice with different content.
    #[tokio::test]
    async fn recovery_resumes_above_the_committed_offset_when_it_exceeds_every_segment() {
        let store = Arc::new(InMemory::new());
        let payload = segment_payload();
        for offset in 0..3 {
            put_segment(&store, "logs", offset, &payload).await;
        }

        let writer = QueueWriter::new(QueueConfig::new("queue"), Arc::clone(&store) as _)
            .with_committed_offsets(HashMap::from([("logs".to_string(), 10)]));
        writer.recover_offsets().await.unwrap();

        let offset = writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();
        assert_eq!(offset, 11);
    }

    /// The committed offset seeds the search, and segments still exist above it
    /// with a hole in between. The true maximum wins over the seed.
    #[tokio::test]
    async fn recovery_finds_the_maximum_above_a_committed_offset_with_a_hole() {
        let store = Arc::new(InMemory::new());
        let payload = segment_payload();
        for offset in (0..2).chain(100..106) {
            put_segment(&store, "logs", offset, &payload).await;
        }

        let writer = QueueWriter::new(QueueConfig::new("queue"), Arc::clone(&store) as _)
            .with_committed_offsets(HashMap::from([("logs".to_string(), 3)]));
        writer.recover_offsets().await.unwrap();

        let offset = writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();
        assert_eq!(offset, 106);
    }

    /// A committed offset with an empty topic prefix is unresumable: something
    /// downstream consumed segments the store says never existed. Recovery must
    /// fail rather than pick a counter that could overwrite live data. The topic
    /// has no prefix to discover either, so this also proves the committed map
    /// itself drives the examination.
    #[tokio::test]
    async fn recovery_fails_when_a_committed_topic_has_no_segments() {
        let store = Arc::new(InMemory::new());

        let writer = QueueWriter::new(QueueConfig::new("queue"), store)
            .with_committed_offsets(HashMap::from([("logs".to_string(), 5)]));

        let error = writer
            .recover_offsets()
            .await
            .expect_err("a committed topic with no segments must not recover");
        assert!(matches!(error, QueueError::Recovery { .. }));
    }

    /// Recovery is what `start` runs before it spawns anything, so a queue whose
    /// history cannot be resumed stops the caller's startup (in IceGate, the
    /// ingest process reports readiness only once this returned a handle). A
    /// writer started anyway would claim an offset that is already taken on its
    /// first write, long after the process claimed to be up.
    #[tokio::test]
    async fn start_refuses_a_queue_whose_history_cannot_be_resumed() {
        let store = Arc::new(InMemory::new());
        let writer = QueueWriter::new(QueueConfig::new("queue"), Arc::clone(&store) as _)
            .with_committed_offsets(HashMap::from([("logs".to_string(), 5)]));
        let (_tx, rx) = channel(10);

        let error = writer
            .start(rx)
            .await
            .expect_err("an unresumable queue must not start the writer");

        assert!(matches!(error, QueueError::Recovery { .. }));
        let keys: Vec<Path> = store
            .list(None)
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .expect("list the store");
        assert!(keys.is_empty(), "no task may have run and written, got: {keys:?}");
    }

    /// `Some(0)` is a committed offset like any other — segment 0 was committed,
    /// so an empty prefix is just as impossible as it is for a higher offset.
    #[tokio::test]
    async fn recovery_fails_when_committed_offset_zero_has_no_segments() {
        let store = Arc::new(InMemory::new());

        let writer = QueueWriter::new(QueueConfig::new("queue"), store)
            .with_committed_offsets(HashMap::from([("logs".to_string(), 0)]));

        let error = writer
            .recover_offsets()
            .await
            .expect_err("committed offset 0 with no segments must not recover");
        assert!(matches!(error, QueueError::Recovery { .. }));
    }

    #[tokio::test]
    async fn test_conflict_probe_skips_taken_offsets() {
        let store = Arc::new(InMemory::new());
        let config = QueueConfig::new("queue");
        let writer = QueueWriter::new(config, store.clone());

        // Pre-write segments at offsets 0, 1, 2 directly to the store
        // (simulating other replicas having written these offsets)
        let batch = prepared_batch();
        let props = WriterProperties::builder().build();
        let parquet_bytes = QueueWriter::batches_to_parquet(props, &[batch]).unwrap();
        for offset in 0..3 {
            let segment_id = SegmentId::new("logs", offset);
            let path = Path::from(format!("queue/{}", segment_id.to_relative_path()));
            store.put(&path, PutPayload::from_bytes(parquet_bytes.clone())).await.unwrap();
        }

        // Writer starts at offset 0 (no recovery called, counter is at 0).
        // First attempt at offset 0 will conflict, then probe forward
        // past 1 and 2, and successfully write at offset 3.
        let offset = writer.write_batches(&"logs".to_string(), vec![prepared_batch()]).await.unwrap();
        assert_eq!(offset, 3);

        // Verify the segment at offset 3 exists
        let path = Path::from("queue/logs/00000000000000000003.parquet");
        assert!(store.head(&path).await.is_ok());
    }

    /// Reads back the WAL segment that `topic` last wrote to and
    /// returns, for each column in `cols`, whether the file's first
    /// row group carries a bloom filter for that column.
    async fn bloom_filter_presence_for_topic(store: &InMemory, topic: &str, cols: &[&str]) -> Vec<bool> {
        use parquet::file::{
            metadata::ColumnChunkMetaData,
            reader::{FileReader, SerializedFileReader},
        };

        let path = Path::from(format!("queue/{topic}/00000000000000000000.parquet"));
        let bytes = store.get(&path).await.expect("get segment").bytes().await.expect("bytes");
        let reader = SerializedFileReader::new(bytes).expect("serialized reader");
        let row_group = reader.metadata().row_group(0);
        cols.iter()
            .map(|name| {
                row_group
                    .columns()
                    .iter()
                    .find(|c| c.column_path().string() == *name)
                    .and_then(ColumnChunkMetaData::bloom_filter_offset)
                    .is_some()
            })
            .collect()
    }

    #[tokio::test]
    async fn writer_emits_bloom_filter_for_columns_listed_for_topic() {
        // The shift-into-iceberg writer is not the only producer of
        // parquet that the query engine reads — the WAL writer is too.
        // When a topic declares bloom-filter columns, those columns
        // must show up in the parquet footer of the WAL segment.
        let store = Arc::new(InMemory::new());
        let config = QueueConfig::new("queue");
        let bloom_columns: HashMap<Topic, &'static [&'static str]> =
            HashMap::from([("logs".to_string(), &["tenant_id"] as &'static [&'static str])]);
        let writer = QueueWriter::new(config, Arc::clone(&store) as _).with_bloom_filter_columns(bloom_columns);

        writer
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .expect("write batch");

        let presence = bloom_filter_presence_for_topic(&store, "logs", &["tenant_id", "value"]).await;
        assert_eq!(presence, vec![true, false]);
    }

    #[tokio::test]
    async fn writer_skips_bloom_filter_for_topics_not_in_map() {
        // Default policy (empty map) and topics absent from a
        // populated map both yield zero bloom filters, so unrelated
        // queues do not pay the write-side cost.
        let store = Arc::new(InMemory::new());
        let config = QueueConfig::new("queue");
        let bloom_columns: HashMap<Topic, &'static [&'static str]> =
            HashMap::from([("spans".to_string(), &["trace_id"] as &'static [&'static str])]);
        let writer = QueueWriter::new(config, Arc::clone(&store) as _).with_bloom_filter_columns(bloom_columns);

        writer
            .write_batches(&"logs".to_string(), vec![prepared_batch()])
            .await
            .expect("write batch");

        let presence = bloom_filter_presence_for_topic(&store, "logs", &["tenant_id", "value"]).await;
        assert_eq!(presence, vec![false, false]);
    }
}
