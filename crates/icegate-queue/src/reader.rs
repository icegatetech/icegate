//! Queue reader for reading Parquet segments from object storage.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    num::NonZeroUsize,
    pin::Pin,
    sync::Arc,
};

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::{Stream, StreamExt, TryStreamExt};
use icegate_common::retrier::{Retrier, RetrierConfig};
use lru::LruCache;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use parquet::{
    arrow::{
        arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions},
        async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder},
    },
    errors::ParquetError,
    file::metadata::{ParquetMetaData, ParquetMetaDataReader},
};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::{
    Topic,
    error::{QueueError, Result},
    extract::{ExtractField, ExtractedValue, ResolvedField},
    segment::SegmentId,
};

const PLAN_ROW_GROUPS_TO_BLOCKING_THREAD: usize = 64;
const DEFAULT_PLAN_SEGMENT_READ_PARALLELISM: usize = 8;

/// A segment returned by the object store listing, carrying its identity, the
/// file size and the write time reported by the listing (no extra HEAD request
/// needed).
#[derive(Debug, Clone)]
pub struct ListedSegment {
    /// Parsed segment identity (topic + offset).
    pub id: SegmentId,
    /// File size in bytes, as reported by the object store listing.
    pub size: u64,
    /// Time the object store last modified the segment, as reported by the listing.
    pub last_modified: chrono::DateTime<chrono::Utc>,
}

/// Resolved segment file with its object store path and size.
#[derive(Debug, Clone)]
pub struct SegmentFile {
    /// Full object store path (including `base_path` prefix).
    pub path: String,
    /// File size in bytes.
    pub size: u64,
}

/// Result of planning segments record batches for processing.
///
/// The plan is a flat list of row-group entries, ordered deterministically
/// by `(segment_idx, row_group_idx)`. Higher-level grouping (per-tenant
/// bucketing, sort-key clustering, bin-packing) is the responsibility of the
/// caller (see `icegate-ingest::shift::planner_algorithm`).
#[derive(Debug, Clone)]
pub struct SegmentsPlan {
    /// Row-group entries across all planned segments, deterministically
    /// ordered by `(segment_idx, row_group_idx)`.
    pub entries: Vec<RowGroupPlanEntry>,
    /// Last segment offset observed in the planned segments.
    pub last_segment_offset: Option<u64>,
    /// Number of segments scanned in the plan.
    pub segments_count: usize,
    /// Total number of row groups across all planned segments.
    pub row_groups_total: usize,
    /// Total planned input size (compressed bytes) across all entries.
    pub input_bytes_total: u64,
}

/// One row-group entry in a flat segments plan.
#[derive(Debug, Clone)]
pub struct RowGroupPlanEntry {
    /// WAL segment offset.
    pub wal_offset: u64,
    /// Row group index inside the segment.
    pub row_group_idx: usize,
    /// Compressed row-group size in bytes.
    pub row_group_bytes: u64,
    /// Caller-requested field extractions, keyed by [`ExtractField::name`].
    ///
    /// Only fields whose extractor produced a value for this row group are
    /// present (e.g. `FileKeyValueRowGroupPayload` is absent when the WAL
    /// footer carries no entry for that row group).
    pub extracted: HashMap<String, ExtractedValue>,
}

/// Buffered row-group entries for a single WAL segment, used while reading
/// segment metadata in parallel.
struct SegmentRowGroups {
    entries: Vec<RowGroupPlanEntry>,
}

/// Queue reader dependency surface for shift executors.
pub type RecordBatchStream = Pin<Box<dyn Stream<Item = Result<RecordBatch>> + Send>>;

/// Queue reader dependency surface for shift executors.
#[async_trait]
pub trait QueueReader: Send + Sync {
    /// Build a flat plan of row-group entries to process.
    ///
    /// `fields` describes which per-row-group facts should be extracted from
    /// the parquet footer; values land in [`RowGroupPlanEntry::extracted`]
    /// keyed by [`ExtractField::name`].
    ///
    /// The returned `SegmentsPlan` does not perform any grouping or
    /// bin-packing: callers are expected to implement their own
    /// scheduling/clustering on top of the flat list.
    async fn plan_segments(
        &self,
        topic: &Topic,
        start_offset: u64,
        fields: &[ExtractField],
        cancel_token: &CancellationToken,
    ) -> Result<SegmentsPlan>;

    /// Describe every row group of the given segments from their footers.
    ///
    /// Entries come in the order of `segment_offsets`, then by row group index, and carry the
    /// same [`ExtractField`] extractions as [`Self::plan_segments`]. Nothing is listed: a segment
    /// whose footer has to be read and is gone is an error, not a shorter answer. A footer an
    /// implementation still holds in memory is described without checking that its segment
    /// still exists.
    async fn read_row_group_entries(
        &self,
        topic: &Topic,
        segment_offsets: &[u64],
        fields: &[ExtractField],
        cancel_token: &CancellationToken,
    ) -> Result<Vec<RowGroupPlanEntry>>;

    /// Open a streaming reader for a specific segment.
    async fn read_segment(
        &self,
        topic: &Topic,
        offset: u64,
        record_batch_idxs: &[usize],
        cancel_token: &CancellationToken,
    ) -> Result<RecordBatchStream>;
}

/// Queue reader for reading Parquet segments from object storage.
///
/// Provides methods to list segments and read record batches. Optionally
/// caches parsed Parquet metadata in a bounded LRU cache. WAL files are
/// immutable once written, so cached metadata never goes stale.
pub struct ParquetQueueReader {
    /// Base path for queue segments.
    base_path: String,

    /// Object store backend abstraction.
    store: Arc<dyn ObjectStore>,

    /// Maximum number of rows per emitted [`RecordBatch`] when reading a segment.
    record_batch_size_rows: usize,
    /// Maximum number of WAL segments to read in parallel while building the plan.
    plan_segment_read_parallelism: usize,

    retrier: Retrier,

    /// LRU cache for parsed Parquet metadata, keyed by segment file path.
    /// `None` when caching is disabled.
    metadata_cache: Option<Arc<Mutex<MetadataCache>>>,
}

/// Parsed footers bounded by an entry count, a memory budget, or both.
struct MetadataCache {
    entries: LruCache<String, Arc<ParquetMetaData>>,
    /// `None` leaves the memory of the entries unbounded.
    max_bytes: Option<usize>,
    bytes: usize,
}

impl MetadataCache {
    fn with_max_entries(max_entries: NonZeroUsize) -> Self {
        Self {
            entries: LruCache::new(max_entries),
            max_bytes: None,
            bytes: 0,
        }
    }

    fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            entries: LruCache::unbounded(),
            max_bytes: Some(max_bytes),
            bytes: 0,
        }
    }

    fn get(&mut self, path: &str) -> Option<Arc<ParquetMetaData>> {
        self.entries.get(path).map(Arc::clone)
    }

    /// Keeps `metadata` unless it alone is over the memory budget, then evicts the least
    /// recently used entries until the cache fits both bounds again.
    fn put(&mut self, path: String, metadata: Arc<ParquetMetaData>) {
        let size = metadata.memory_size();
        if self.max_bytes.is_some_and(|max_bytes| size > max_bytes) {
            return;
        }
        if let Some((_, replaced)) = self.entries.push(path, metadata) {
            self.bytes = self.bytes.saturating_sub(replaced.memory_size());
        }
        self.bytes += size;
        while self.max_bytes.is_some_and(|max_bytes| self.bytes > max_bytes) {
            let Some((_, evicted)) = self.entries.pop_lru() else {
                break;
            };
            self.bytes = self.bytes.saturating_sub(evicted.memory_size());
        }
    }
}

impl ParquetQueueReader {
    /// Creates a new queue reader.
    ///
    /// # Arguments
    ///
    /// * `base_path` - Base path for queue segments in object storage
    /// * `store` - Object store backend
    /// * `record_batch_size_rows` - Maximum rows per emitted `RecordBatch`
    ///
    /// # Errors
    ///
    /// Returns an error if `record_batch_size_rows` is zero.
    pub fn new(
        base_path: impl Into<String>,
        store: Arc<dyn ObjectStore>,
        record_batch_size_rows: usize,
    ) -> Result<Self> {
        Self::with_metadata_entries_cache_capacity(base_path, store, record_batch_size_rows, 0)
    }

    /// Creates a new queue reader with a Parquet metadata cache.
    ///
    /// When `metadata_entries_cache_capacity` is non-zero, parsed
    /// `ParquetMetaData` from WAL files is cached in a bounded LRU cache.
    /// Since WAL files are immutable, cached entries never go stale.
    ///
    /// # Arguments
    ///
    /// * `base_path` - Base path for queue segments in object storage
    /// * `store` - Object store backend
    /// * `record_batch_size_rows` - Maximum rows per emitted `RecordBatch`
    /// * `metadata_entries_cache_capacity` - LRU cache capacity (0 to disable)
    ///
    /// # Errors
    ///
    /// Returns an error if `record_batch_size_rows` is zero.
    pub fn with_metadata_entries_cache_capacity(
        base_path: impl Into<String>,
        store: Arc<dyn ObjectStore>,
        record_batch_size_rows: usize,
        metadata_entries_cache_capacity: usize,
    ) -> Result<Self> {
        if record_batch_size_rows == 0 {
            return Err(QueueError::Config(
                "record_batch_size_rows must be greater than zero".to_string(),
            ));
        }
        let metadata_cache = NonZeroUsize::new(metadata_entries_cache_capacity)
            .map(|cap| Arc::new(Mutex::new(MetadataCache::with_max_entries(cap))));
        Ok(Self {
            base_path: base_path.into(),
            store,
            record_batch_size_rows,
            plan_segment_read_parallelism: DEFAULT_PLAN_SEGMENT_READ_PARALLELISM,
            retrier: Retrier::new(RetrierConfig::default()),
            metadata_cache,
        })
    }

    /// Sets the WAL segment read parallelism used by the plan stage.
    ///
    /// # Errors
    ///
    /// Returns an error if `parallelism` is zero.
    pub fn with_plan_segment_read_parallelism(mut self, parallelism: usize) -> Result<Self> {
        if parallelism == 0 {
            return Err(QueueError::Config(
                "plan_segment_read_parallelism must be greater than zero".to_string(),
            ));
        }
        self.plan_segment_read_parallelism = parallelism;
        Ok(self)
    }

    /// Caches parsed Parquet metadata up to `max_bytes` of memory, replacing any cache this
    /// reader was built with.
    ///
    /// The budget counts the parsed footers, not the bytes read for them. A footer larger than
    /// the whole budget is not cached, and `0` disables caching.
    #[must_use]
    pub fn with_metadata_cache_max_bytes(mut self, max_bytes: usize) -> Self {
        self.metadata_cache = (max_bytes > 0).then(|| Arc::new(Mutex::new(MetadataCache::with_max_bytes(max_bytes))));
        self
    }

    /// Lists segments for a topic starting from a given offset.
    ///
    /// Returns listed segments (with file sizes) sorted by offset.
    ///
    /// Reports the segments that exist AS THEY ARE: it does NOT verify that the
    /// listing reaches down to `start_offset`, nor that it holds every offset in
    /// between. A caller that needs the contiguous run — an empty listing or an
    /// unbroken one starting exactly at `start_offset` — must use
    /// [`Self::list_segment_run`], which checks for the segments retention
    /// cleanup deleted and reports them
    /// ([`QueueError::SegmentsGone`], [`QueueError::SegmentMissing`]). This
    /// method silently returns the shorter list instead.
    pub async fn list_segments(
        &self,
        topic: &Topic,
        start_offset: u64,
        cancel_token: &CancellationToken,
    ) -> Result<Vec<ListedSegment>> {
        // TODO(high): if a lot of files have accumulated, we need to somehow batch them.
        // Build prefix path - handle empty base_path
        let prefix = if self.base_path.is_empty() {
            Path::from(topic.as_str())
        } else {
            Path::from(format!("{}/{}", self.base_path, topic))
        };

        // Build base prefix for stripping - empty means no prefix to strip
        let base_prefix = if self.base_path.is_empty() {
            String::new()
        } else {
            format!("{}/", self.base_path)
        };

        // list_with_offset returns objects where path > offset_path.
        // To include start_offset, we need a path that comes before it.
        // For offset 0, use the prefix; otherwise use (start_offset - 1)'s path.
        let offset_path = if start_offset == 0 {
            // All the .parquet under the prefix will be returned. This is the expected behavior for “zero offset".
            prefix.clone()
        } else {
            let segment_path = SegmentId::new(topic, start_offset - 1).to_relative_path();
            if self.base_path.is_empty() {
                segment_path
            } else {
                Path::from(format!("{}/{}", self.base_path, segment_path))
            }
        };

        debug!(
            "list_segments_from: base_path={:?}, topic={}, start_offset={}, prefix={:?}, offset_path={:?}",
            self.base_path, topic, start_offset, prefix, offset_path
        );

        let store = Arc::clone(&self.store);
        let items: Vec<_> = self
            .retry(cancel_token, move || {
                let store = Arc::clone(&store);
                let prefix = prefix.clone();
                let offset_path = offset_path.clone();
                async move { Ok(store.list_with_offset(Some(&prefix), &offset_path).try_collect().await?) }
            })
            .await?;

        debug!("list_segments_from: found {} items", items.len());

        let mut segments: Vec<ListedSegment> = items
            .into_iter()
            .filter_map(|meta| {
                let path_str = meta.location.as_ref();
                debug!("list_segments_from: checking path={}", path_str);
                // Only include .parquet files
                if path_str.ends_with(".parquet") {
                    // Strip base_path from the full path before parsing
                    let relative_path = if base_prefix.is_empty() {
                        path_str
                    } else if let Some(p) = path_str.strip_prefix(&base_prefix) {
                        p
                    } else {
                        debug!(
                            "list_segments_from: failed to strip prefix {:?} from {}",
                            base_prefix, path_str
                        );
                        return None;
                    };
                    let relative_path_obj = Path::from(relative_path);
                    match SegmentId::from_relative_path(&relative_path_obj) {
                        Ok(id) => {
                            debug!("list_segments_from: parsed segment {:?}", id);
                            Some(ListedSegment {
                                id,
                                size: meta.size,
                                last_modified: meta.last_modified,
                            })
                        }
                        Err(e) => {
                            debug!(
                                "list_segments_from: failed to parse segment from {:?}: {}",
                                relative_path_obj, e
                            );
                            None
                        }
                    }
                } else {
                    None
                }
            })
            .collect();

        // Sort by offset
        segments.sort_by_key(|s| s.id.offset);

        Ok(segments)
    }

    /// Lists the segments of a topic from `start_offset` upwards, ordered by
    /// offset ascending, with the size and write time of each.
    ///
    /// The result is either EMPTY — the topic holds nothing at or above
    /// `start_offset`, which is a queue its consumer has caught up with — or it
    /// is an UNBROKEN run of offsets starting at exactly `start_offset`.
    /// Segments retention cleanup has taken are a gap, not a shorter answer; see
    /// [`Self::verify_listing_continuity`].
    ///
    /// # Errors
    ///
    /// Returns [`QueueError::SegmentsGone`] when the lowest surviving segment is
    /// above `start_offset`, [`QueueError::SegmentMissing`] when a segment
    /// inside the range is gone, or an error if the segment listing fails.
    pub async fn list_segment_run(
        &self,
        topic: &Topic,
        start_offset: u64,
        cancel_token: &CancellationToken,
    ) -> Result<Vec<ListedSegment>> {
        let segments = self.list_segments(topic, start_offset, cancel_token).await?;
        Self::verify_listing_continuity(topic, start_offset, &segments)?;
        Ok(segments)
    }

    /// Lists segment files for a topic with their sizes, from `start_offset`
    /// upwards and ordered by offset ascending.
    ///
    /// File sizes are obtained directly from the object store listing,
    /// avoiding extra HEAD requests. The result obeys the contract of
    /// [`Self::list_segment_run`].
    ///
    /// # Errors
    ///
    /// The errors of [`Self::list_segment_run`].
    pub async fn list_segment_files(
        &self,
        topic: &Topic,
        start_offset: u64,
        cancel_token: &CancellationToken,
    ) -> Result<Vec<SegmentFile>> {
        let run = self.list_segment_run(topic, start_offset, cancel_token).await?;
        Ok(run
            .into_iter()
            .map(|segment| SegmentFile {
                path: self.segment_path(&segment.id).to_string(),
                size: segment.size,
            })
            .collect())
    }

    /// Whether a listing covers everything the caller asked for.
    ///
    /// An empty listing is fine: nothing at or above `start_offset` exists yet,
    /// which is the steady state of a queue its consumer has caught up with. A
    /// NON-empty listing must be an unbroken run of offsets from `start_offset`
    /// upwards, and both ways it can fall short cost the caller the same rows:
    /// handed a listing that starts higher, or one that skips an offset in the
    /// middle, they read it as "this is all there ever was" and lose in silence
    /// what was deleted. The writer never skips an offset (a failed write leaves
    /// the counter where it was, so the next one reclaims the same offset), so a
    /// break here is always something that removed a segment after the fact —
    /// retention cleanup stepping over a segment the store refused to delete, or
    /// a hand reaching into the bucket.
    ///
    /// [`Self::list_segments`] sorts by offset, so the first entry is the lowest
    /// and the last is the highest. An unbroken run therefore holds exactly as
    /// many steps between neighbours as there are offsets between those two, and
    /// a listing that holds fewer has lost some — which is the whole check, at a
    /// cost that does not grow with the listing. The offsets are only walked to
    /// NAME the first one lost, on the path that is already failing.
    ///
    /// # Errors
    ///
    /// Returns [`QueueError::SegmentsGone`] when the run starts above
    /// `start_offset` and [`QueueError::SegmentMissing`] when it breaks above
    /// its start, both with the offsets involved.
    fn verify_listing_continuity(topic: &Topic, start_offset: u64, segments: &[ListedSegment]) -> Result<()> {
        let (Some(lowest), Some(highest)) = (segments.first(), segments.last()) else {
            return Ok(());
        };
        if lowest.id.offset > start_offset {
            return Err(QueueError::SegmentsGone {
                topic: topic.clone(),
                requested_offset: start_offset,
                lowest_offset: lowest.id.offset,
            });
        }
        // Both subtractions are safe by construction: the listing is sorted, so
        // the highest offset is at or above the lowest, and it is non-empty, so
        // it holds at least one segment. Comparing the two spans rather than
        // count against offset-span-plus-one also keeps `u64::MAX` out of an
        // overflow.
        let offset_span = highest.id.offset - lowest.id.offset;
        let listed_span = segments.len() as u64 - 1;
        if listed_span < offset_span {
            let Some(missing_offset) = find_missing_offset(segments) else {
                // Unreachable while the listing is sorted, and stated as an
                // error rather than assumed away: with ascending offsets the
                // steps between neighbours add up to the span, so fewer steps
                // than span means one of them is longer than one. Falling
                // through to `Ok` here would hand back the very listing the
                // count just proved incomplete.
                return Err(QueueError::Metadata(format!(
                    "listing of topic '{topic}' covers offsets {}..={} in {} segments yet holds no gap: \
                     the listing is not sorted by offset",
                    lowest.id.offset,
                    highest.id.offset,
                    segments.len()
                )));
            };
            return Err(QueueError::SegmentMissing {
                topic: topic.clone(),
                requested_offset: start_offset,
                missing_offset,
            });
        }
        Ok(())
    }

    /// Lists segments and returns a flat plan of row-group entries.
    ///
    /// Entries are ordered deterministically by `(segment_idx, row_group_idx)`
    /// where `segment_idx` matches the listing order (sorted by WAL offset).
    ///
    /// The listing obeys the same contract as [`Self::list_segment_files`]:
    /// either empty, or an unbroken run starting at exactly `start_offset`.
    ///
    /// # Errors
    ///
    /// Returns [`QueueError::Config`] on a duplicate [`ExtractField::name`],
    /// [`QueueError::SegmentsGone`] when the lowest surviving segment is above
    /// `start_offset`, [`QueueError::SegmentMissing`] when a segment inside the
    /// range is gone, and the listing or metadata error otherwise.
    pub async fn plan_segments(
        &self,
        topic: &Topic,
        start_offset: u64,
        fields: &[ExtractField],
        cancel_token: &CancellationToken,
    ) -> Result<SegmentsPlan> {
        Self::verify_unique_field_names(fields)?;

        let listed = self.list_segments(topic, start_offset, cancel_token).await?;
        Self::verify_listing_continuity(topic, start_offset, &listed)?;
        if listed.is_empty() {
            return Ok(SegmentsPlan {
                entries: Vec::new(),
                last_segment_offset: None,
                segments_count: 0,
                row_groups_total: 0,
                input_bytes_total: 0,
            });
        }

        let last_offset = listed.last().map(|s| s.id.offset);
        let segments: Vec<SegmentId> = listed.into_iter().map(|s| s.id).collect();
        let (entries, row_groups_total, input_bytes_total) =
            self.plan_record_batches(segments.as_slice(), fields, cancel_token).await?;

        Ok(SegmentsPlan {
            entries,
            last_segment_offset: last_offset,
            segments_count: segments.len(),
            row_groups_total,
            input_bytes_total,
        })
    }

    /// Opens a streaming reader for specific record batches (by index) from a segment by topic and offset.
    pub async fn read_segment(
        &self,
        topic: &Topic,
        offset: u64,
        record_batch_idxs: &[usize],
        cancel_token: &CancellationToken,
    ) -> Result<RecordBatchStream> {
        if record_batch_idxs.is_empty() {
            return Ok(Box::pin(futures::stream::empty()));
        }

        // A footer cached by the plan or by an earlier open is handed to the builder, which spares
        // the store a HEAD and a footer read per open. The reader then fetches column chunks
        // only, so it needs no file size.
        let metadata = self.read_parquet_metadata(topic, offset, cancel_token).await?;
        let reader_metadata = ArrowReaderMetadata::try_new(metadata, ArrowReaderOptions::new())?;
        let path = self.segment_path(&SegmentId::new(topic, offset));
        let reader = ParquetObjectReader::new(Arc::clone(&self.store), path);
        let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, reader_metadata);
        let stream = builder
            .with_batch_size(self.record_batch_size_rows)
            .with_row_groups(record_batch_idxs.to_vec())
            .build()?;

        Ok(Box::pin(stream.map_err(QueueError::from)))
    }

    /// Describe every row group of the given segments from their footers.
    ///
    /// Footers go through the metadata cache, so a later [`Self::read_segment`] of the same
    /// segment does not read its footer again while the entry is cached.
    ///
    /// # Errors
    ///
    /// Returns [`QueueError::Config`] on a duplicate [`ExtractField::name`], and the metadata or
    /// object store error of a segment whose footer cannot be read, a missing one included. A
    /// cached footer is not read, so a segment deleted after its footer was cached is still
    /// described.
    pub async fn read_row_group_entries(
        &self,
        topic: &Topic,
        segment_offsets: &[u64],
        fields: &[ExtractField],
        cancel_token: &CancellationToken,
    ) -> Result<Vec<RowGroupPlanEntry>> {
        Self::verify_unique_field_names(fields)?;
        let segments: Vec<SegmentId> = segment_offsets.iter().map(|offset| SegmentId::new(topic, *offset)).collect();
        let (entries, _, _) = self.plan_record_batches(segments.as_slice(), fields, cancel_token).await?;
        Ok(entries)
    }

    /// Refuse two extractions under one name: their values would overwrite each other in
    /// [`RowGroupPlanEntry::extracted`].
    fn verify_unique_field_names(fields: &[ExtractField]) -> Result<()> {
        let mut seen_names = HashSet::with_capacity(fields.len());
        for field in fields {
            if !seen_names.insert(field.name.as_str()) {
                return Err(QueueError::Config(format!(
                    "duplicate ExtractField name: '{}'",
                    field.name
                )));
            }
        }
        Ok(())
    }

    /// Read row-group metadata for each segment in parallel and assemble a
    /// flat list of `RowGroupPlanEntry` ordered by `(segment_idx, row_group_idx)`.
    async fn plan_record_batches(
        &self,
        segments: &[SegmentId],
        fields: &[ExtractField],
        cancel_token: &CancellationToken,
    ) -> Result<(Vec<RowGroupPlanEntry>, usize, u64)> {
        // Clone once per call so async closures can move into spawn_blocking
        // without sharing the caller-owned slice.
        let fields: Arc<[ExtractField]> = Arc::from(fields.to_vec());
        let mut inline_segments = 0usize;
        let mut blocking_segments = 0usize;
        let mut stream = futures::stream::iter(segments.iter().cloned().enumerate().map(|(segment_idx, segment)| {
            let segment_topic = segment.topic;
            let wal_offset = segment.offset;
            let fields = Arc::clone(&fields);
            let cancel_token = cancel_token.clone();
            async move {
                let parquet_meta = self.read_parquet_metadata(&segment_topic, wal_offset, &cancel_token).await?;
                let row_groups = parquet_meta.row_groups().len();
                let uses_blocking = row_groups >= PLAN_ROW_GROUPS_TO_BLOCKING_THREAD;
                let segment_entries = if uses_blocking {
                    let span = tracing::Span::current();
                    tokio::task::spawn_blocking(move || {
                        span.in_scope(|| Self::collect_segment_plan_entries(&parquet_meta, wal_offset, &fields))
                    })
                    .await??
                } else {
                    Self::collect_segment_plan_entries(&parquet_meta, wal_offset, &fields)?
                };
                Ok::<(usize, bool, SegmentRowGroups), QueueError>((segment_idx, uses_blocking, segment_entries))
            }
        }))
        .buffer_unordered(self.plan_segment_read_parallelism);

        // Reassemble entries in deterministic `(segment_idx, row_group_idx)` order.
        let mut next_expected_idx = 0usize;
        let mut pending_segment_plans: BTreeMap<usize, (bool, SegmentRowGroups)> = BTreeMap::new();
        let mut entries: Vec<RowGroupPlanEntry> = Vec::new();
        let mut row_groups_total = 0usize;
        let mut input_bytes_total = 0u64;
        while let Some(result) = stream.next().await {
            let (segment_idx, uses_blocking, segment_entries) = result?;
            pending_segment_plans.insert(segment_idx, (uses_blocking, segment_entries));
            while let Some((uses_blocking, segment_entries)) = pending_segment_plans.remove(&next_expected_idx) {
                if uses_blocking {
                    blocking_segments += 1;
                } else {
                    inline_segments += 1;
                }
                let SegmentRowGroups {
                    entries: segment_entries,
                } = segment_entries;
                for entry in segment_entries {
                    row_groups_total = row_groups_total
                        .checked_add(1)
                        .ok_or_else(|| QueueError::Metadata("row group total overflow".to_string()))?;
                    input_bytes_total = input_bytes_total
                        .checked_add(entry.row_group_bytes)
                        .ok_or_else(|| QueueError::Metadata("input bytes total overflow".to_string()))?;
                    entries.push(entry);
                }
                next_expected_idx = next_expected_idx.checked_add(1).ok_or_else(|| {
                    QueueError::Metadata("segment index overflow while assembling plan entries".to_string())
                })?;
            }
        }

        debug!(
            "plan_record_batches: segments={} inline={} blocking={}",
            segments.len(),
            inline_segments,
            blocking_segments
        );

        Ok((entries, row_groups_total, input_bytes_total))
    }

    #[tracing::instrument(level = "debug", skip(parquet_meta, fields), fields(wal_offset, n_fields = fields.len()))]
    fn collect_segment_plan_entries(
        parquet_meta: &ParquetMetaData,
        wal_offset: u64,
        fields: &[ExtractField],
    ) -> Result<SegmentRowGroups> {
        // The temp buffer (`SegmentRowGroups`) is returned because the function
        // runs inside `spawn_blocking` for large segments.

        // Pre-resolve per-field state once per segment (column indices, parsed
        // KV-metadata payloads), so the per-row-group loop is O(R*F) without
        // repeated parquet schema scans or JSON parses.
        let resolved_fields: Vec<ResolvedField<'_>> = fields
            .iter()
            .map(|field| ResolvedField::resolve(field, parquet_meta, wal_offset))
            .collect::<Result<_>>()?;

        let mut entries = Vec::with_capacity(parquet_meta.row_groups().len());
        for (row_group_idx, row_group) in parquet_meta.row_groups().iter().enumerate() {
            let row_group_bytes = Self::row_group_compressed_bytes(row_group, row_group_idx)?;
            let mut extracted = HashMap::with_capacity(resolved_fields.len());
            for resolved in &resolved_fields {
                if let Some(value) = resolved.extract(row_group, row_group_idx, wal_offset)? {
                    extracted.insert(resolved.name().to_string(), value);
                }
            }
            entries.push(RowGroupPlanEntry {
                wal_offset,
                row_group_idx,
                row_group_bytes,
                extracted,
            });
        }

        if entries.is_empty() {
            return Err(QueueError::Metadata(format!(
                "no row groups found in WAL segment {wal_offset}"
            )));
        }

        Ok(SegmentRowGroups { entries })
    }

    fn row_group_compressed_bytes(
        row_group: &parquet::file::metadata::RowGroupMetaData,
        row_group_idx: usize,
    ) -> Result<u64> {
        let mut total_bytes: u64 = 0;
        for column in row_group.columns() {
            let compressed_size = column.compressed_size();
            let compressed_size = u64::try_from(compressed_size).map_err(|_| {
                QueueError::Metadata(format!(
                    "negative compressed size in row group {row_group_idx}: {compressed_size}"
                ))
            })?;
            total_bytes = total_bytes
                .checked_add(compressed_size)
                .ok_or_else(|| QueueError::Metadata("row group compressed bytes overflow".to_string()))?;
        }
        Ok(total_bytes)
    }

    /// Reads Parquet footer metadata, using the LRU cache when available.
    ///
    /// WAL files are immutable, so cached metadata never goes stale.
    async fn read_parquet_metadata(
        &self,
        topic: &Topic,
        offset: u64,
        cancel_token: &CancellationToken,
    ) -> Result<Arc<ParquetMetaData>> {
        let segment_id = SegmentId::new(topic, offset);
        let cache_key = self.segment_path(&segment_id).to_string();

        // Check cache first
        if let Some(cache) = &self.metadata_cache {
            let mut guard = cache.lock().await;
            if let Some(cached) = guard.get(&cache_key) {
                return Ok(cached);
            }
        }

        // Cache miss: read from S3
        let metadata = Arc::new(self.read_parquet_metadata_from_store(&cache_key, cancel_token).await?);

        // Insert into cache
        if let Some(cache) = &self.metadata_cache {
            let mut guard = cache.lock().await;
            guard.put(cache_key, Arc::clone(&metadata));
        }

        Ok(metadata)
    }

    /// Reads Parquet footer metadata from object storage using range requests.
    async fn read_parquet_metadata_from_store(
        &self,
        path_str: &str,
        cancel_token: &CancellationToken,
    ) -> Result<ParquetMetaData> {
        let path = Path::from(path_str);
        let store = Arc::clone(&self.store);
        let path_for_head = path.clone();
        let object_meta = self
            .retry(cancel_token, move || {
                let store = Arc::clone(&store);
                let path = path_for_head.clone();
                async move { Ok(store.head(&path).await?) }
            })
            .await?;
        let file_size = object_meta.size;

        if file_size < 8 {
            return Err(QueueError::Parquet(ParquetError::EOF(
                "file size is smaller than parquet footer".to_string(),
            )));
        }

        let file_size_usize = usize::try_from(file_size)
            .map_err(|_| QueueError::Metadata(format!("file size {file_size} exceeds addressable size")))?;
        let mut tail_len = std::cmp::min(file_size_usize, 64 * 1024);

        // TODO(high): need to use retrier
        // The footer size is taken from the end of the parquet file: the last 8 bytes are footer_len (4 bytes LE) + "PAR1".
        // Therefore, the code first reads the tail to 64 KB (or less if the file is small) in the hope that it will be enough right away.
        // If there is not enough, try_parse_sized returns NeedMoreData(need), and the code reads the larger tail.
        loop {
            let start = file_size - tail_len as u64;
            let store = Arc::clone(&self.store);
            let path = path.clone();
            let data = self
                .retry(cancel_token, move || {
                    let store = Arc::clone(&store);
                    let path = path.clone();
                    async move { Ok(store.get_range(&path, start..file_size).await?) }
                })
                .await?;
            let bytes = data;
            let mut reader = ParquetMetaDataReader::new();

            match reader.try_parse_sized(&bytes, file_size) {
                Ok(()) => return reader.finish().map_err(QueueError::Parquet),
                Err(ParquetError::NeedMoreData(need)) => {
                    if need as u64 > file_size {
                        return Err(QueueError::Parquet(ParquetError::NeedMoreData(need)));
                    }
                    if need <= tail_len {
                        return Err(QueueError::Parquet(ParquetError::NeedMoreData(need)));
                    }
                    tail_len = need;
                }
                Err(e) => return Err(QueueError::Parquet(e)),
            }
        }
    }

    /// Builds the full object store path of a segment, including `base_path`
    /// when one is configured.
    #[must_use]
    pub fn segment_path(&self, segment_id: &SegmentId) -> Path {
        let relative = format!("{}/{:0>20}.parquet", segment_id.topic, segment_id.offset);
        if self.base_path.is_empty() {
            Path::from(relative)
        } else {
            Path::from(format!("{}/{}", self.base_path, relative))
        }
    }

    async fn retry<T, Fut, F>(&self, cancel_token: &CancellationToken, mut op: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let result = self
            .retrier
            .retry::<_, _, Result<T>, QueueError>(
                || {
                    // TODO(high): add metric
                    let fut = op();
                    async move {
                        match fut.await {
                            Ok(value) => Ok((false, Ok(value))),
                            Err(err) => Ok((err.is_retryable(), Err(err))),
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

/// The lowest offset absent from an ascending listing, or `None` when the
/// listing holds every offset between its ends.
///
/// Runs only once a cheaper check has already established that something is
/// missing (see [`ParquetQueueReader::verify_listing_continuity`]), so the walk
/// costs a query that is failing anyway and buys it the offset to report.
fn find_missing_offset(segments: &[ListedSegment]) -> Option<u64> {
    segments
        .windows(2)
        // Saturating because the successor of `u64::MAX` is not an offset a
        // segment could hold: no key sorts above it, so the pair cannot exist
        // and the arithmetic must not decide the answer.
        .map(|pair| (pair[0].id.offset.saturating_add(1), pair[1].id.offset))
        .find_map(|(expected, found)| (found != expected).then_some(expected))
}

#[async_trait]
impl QueueReader for ParquetQueueReader {
    async fn plan_segments(
        &self,
        topic: &Topic,
        start_offset: u64,
        fields: &[ExtractField],
        cancel_token: &CancellationToken,
    ) -> Result<SegmentsPlan> {
        Self::plan_segments(self, topic, start_offset, fields, cancel_token).await
    }

    async fn read_row_group_entries(
        &self,
        topic: &Topic,
        segment_offsets: &[u64],
        fields: &[ExtractField],
        cancel_token: &CancellationToken,
    ) -> Result<Vec<RowGroupPlanEntry>> {
        Self::read_row_group_entries(self, topic, segment_offsets, fields, cancel_token).await
    }

    async fn read_segment(
        &self,
        topic: &Topic,
        offset: u64,
        record_batch_idxs: &[usize],
        cancel_token: &CancellationToken,
    ) -> Result<RecordBatchStream> {
        Self::read_segment(self, topic, offset, record_batch_idxs, cancel_token).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Topic every case below asks about; the value never reaches a store.
    const TOPIC: &str = "logs";

    /// Size every listed segment carries: continuity is decided by offsets
    /// alone, so the number only has to be a valid one.
    const SEGMENT_SIZE: u64 = 1;

    /// What [`ParquetQueueReader::verify_listing_continuity`] must answer for
    /// one listing, in the terms of the contract rather than of the error type.
    #[derive(Debug)]
    enum Continuity {
        /// The listing covers everything the caller asked for.
        Unbroken,
        /// The run starts above the requested offset, with this lowest offset.
        Gone { lowest_offset: u64 },
        /// The run breaks above its start, at this offset.
        Missing { missing_offset: u64 },
    }

    /// A listing of `offsets`, in the ascending order `list_segments` produces.
    fn listing(offsets: &[u64]) -> Vec<ListedSegment> {
        offsets
            .iter()
            .map(|&offset| ListedSegment {
                id: SegmentId::new(TOPIC, offset),
                size: SEGMENT_SIZE,
                last_modified: chrono::DateTime::UNIX_EPOCH,
            })
            .collect()
    }

    /// The rule every listing-driven read depends on, over the shapes retention
    /// cleanup and a hand in the bucket actually leave. The offsets reported are
    /// what an operator acts on, and the FIRST lost offset is the one that
    /// names the segment the reader would have read next — a check that named
    /// any other gap would send them after the wrong one.
    #[test]
    fn verify_listing_continuity_names_the_first_offset_a_listing_lost() {
        let cases: [(&str, u64, &[u64], Continuity); 6] = [
            (
                "a topic with nothing at or above the offset",
                4,
                &[],
                Continuity::Unbroken,
            ),
            ("a single surviving segment", 4, &[4], Continuity::Unbroken),
            ("two adjacent segments", 4, &[4, 5], Continuity::Unbroken),
            (
                "one segment missing from the middle",
                4,
                &[4, 6],
                Continuity::Missing { missing_offset: 5 },
            ),
            (
                "two gaps: the lower one is what the caller reads next",
                4,
                &[4, 6, 9],
                Continuity::Missing { missing_offset: 5 },
            ),
            (
                "the run starts above the requested offset",
                3,
                &[4, 5],
                Continuity::Gone { lowest_offset: 4 },
            ),
        ];

        for (case, start_offset, offsets, expected) in cases {
            let result =
                ParquetQueueReader::verify_listing_continuity(&TOPIC.to_string(), start_offset, &listing(offsets));
            match (&expected, result) {
                (Continuity::Unbroken, Ok(())) => {}
                (
                    Continuity::Gone { lowest_offset },
                    Err(QueueError::SegmentsGone {
                        requested_offset,
                        lowest_offset: reported,
                        ..
                    }),
                ) => {
                    assert_eq!(requested_offset, start_offset, "{case}");
                    assert_eq!(reported, *lowest_offset, "{case}");
                }
                (
                    Continuity::Missing { missing_offset },
                    Err(QueueError::SegmentMissing {
                        requested_offset,
                        missing_offset: reported,
                        ..
                    }),
                ) => {
                    assert_eq!(requested_offset, start_offset, "{case}");
                    assert_eq!(reported, *missing_offset, "{case}");
                }
                (expected, actual) => panic!("{case}: expected {expected:?}, got {actual:?}"),
            }
        }
    }

    /// Reader over an in-memory store holding one `logs` segment per offset,
    /// each with a payload whose length is its offset plus one so sizes differ.
    async fn reader_with_segments(offsets: &[u64]) -> (ParquetQueueReader, Arc<dyn ObjectStore>) {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        for &offset in offsets {
            let path = Path::from(format!("{TOPIC}/{offset:0>20}.parquet"));
            let payload = vec![0_u8; usize::try_from(offset).unwrap() + 1];
            store.put(&path, payload.into()).await.unwrap();
        }
        let reader = ParquetQueueReader::new("", Arc::clone(&store), 1).unwrap();
        (reader, store)
    }

    #[tokio::test]
    async fn list_segments_carries_last_modified() {
        let (reader, store) = reader_with_segments(&[0, 1, 3]).await;

        let listed = reader
            .list_segments(&TOPIC.to_string(), 0, &CancellationToken::new())
            .await
            .unwrap();

        assert_eq!(listed.len(), 3);
        for segment in listed {
            let head = store.head(&reader.segment_path(&segment.id)).await.unwrap();
            assert_eq!(
                segment.last_modified, head.last_modified,
                "offset {}",
                segment.id.offset
            );
        }
    }

    #[tokio::test]
    async fn list_segment_run_returns_identities_from_start() {
        let (reader, _store) = reader_with_segments(&[0, 1, 3]).await;
        let topic = TOPIC.to_string();
        let cancel_token = CancellationToken::new();

        let broken = reader.list_segment_run(&topic, 0, &cancel_token).await;
        assert!(
            matches!(broken, Err(QueueError::SegmentMissing { missing_offset: 2, .. })),
            "got {broken:?}"
        );

        let run = reader.list_segment_run(&topic, 3, &cancel_token).await.unwrap();
        let observed: Vec<(u64, u64)> = run.iter().map(|segment| (segment.id.offset, segment.size)).collect();
        assert_eq!(observed, vec![(3, 4)]);
    }

    #[tokio::test]
    async fn list_segment_run_reports_gone_below_lowest() {
        let (reader, _store) = reader_with_segments(&[5, 6]).await;

        let result = reader.list_segment_run(&TOPIC.to_string(), 2, &CancellationToken::new()).await;

        assert!(
            matches!(
                result,
                Err(QueueError::SegmentsGone {
                    requested_offset: 2,
                    lowest_offset: 5,
                    ..
                })
            ),
            "got {result:?}"
        );
    }

    #[tokio::test]
    async fn list_segment_run_is_empty_above_newest() {
        let (reader, _store) = reader_with_segments(&[5, 6]).await;

        let run = reader
            .list_segment_run(&TOPIC.to_string(), 7, &CancellationToken::new())
            .await
            .unwrap();

        assert!(run.is_empty());
    }

    /// Counts the HEAD and ranged GET requests a reader sends, so a test can tell a footer read
    /// from one served by the metadata cache.
    #[derive(Debug, Default)]
    struct CountingStore {
        inner: object_store::memory::InMemory,
        heads: std::sync::atomic::AtomicUsize,
        ranged_gets: std::sync::atomic::AtomicUsize,
    }

    impl CountingStore {
        fn request_counts(&self) -> (usize, usize) {
            (
                self.heads.load(std::sync::atomic::Ordering::SeqCst),
                self.ranged_gets.load(std::sync::atomic::Ordering::SeqCst),
            )
        }
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "CountingStore({})", self.inner)
        }
    }

    #[async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if options.head {
                self.heads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            } else if options.range.is_some() {
                self.ranged_gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// One `tenant_id` batch per tenant, each written as its own row group.
    fn tenant_batches(tenants: &[&str]) -> Vec<RecordBatch> {
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new(
            "tenant_id",
            arrow::datatypes::DataType::Utf8,
            false,
        )]));
        tenants
            .iter()
            .map(|tenant| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(arrow::array::StringArray::from(vec![*tenant, *tenant]))],
                )
                .expect("tenant batch")
            })
            .collect()
    }

    /// Write `batches` as the segment at `offset`, one row group per batch.
    async fn put_segment(store: &dyn ObjectStore, offset: u64, batches: &[RecordBatch]) {
        let schema = batches.first().expect("a segment holds a batch").schema();
        let mut payload = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut payload, schema, None).expect("parquet writer");
        for batch in batches {
            writer.write(batch).expect("write batch");
            writer.flush().expect("close the row group");
        }
        writer.close().expect("close the parquet file");
        let path = Path::from(format!("{TOPIC}/{offset:0>20}.parquet"));
        store.put(&path, payload.into()).await.expect("put segment");
    }

    fn tenant_field() -> ExtractField {
        ExtractField {
            name: "tenant_id".to_string(),
            extractor: crate::extract::FieldExtractor::ColumnStatsUtf8Singleton {
                column_name: "tenant_id".to_string(),
            },
        }
    }

    /// A shift task names its segments in no particular order and needs every row group of each,
    /// in that order, with the values its footer yields.
    #[tokio::test]
    async fn read_row_group_entries_describes_every_row_group_in_the_requested_order() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        put_segment(store.as_ref(), 0, &tenant_batches(&["a"])).await;
        put_segment(store.as_ref(), 1, &tenant_batches(&["b", "c"])).await;
        let reader = ParquetQueueReader::new("", store, 16).expect("reader");

        let entries = reader
            .read_row_group_entries(
                &TOPIC.to_string(),
                &[1, 0],
                &[tenant_field()],
                &CancellationToken::new(),
            )
            .await
            .expect("entries of both segments");

        let described = entries
            .iter()
            .map(|entry| {
                let Some(ExtractedValue::Utf8(tenant)) = entry.extracted.get("tenant_id") else {
                    panic!("tenant_id must be extracted for {entry:?}");
                };
                assert!(entry.row_group_bytes > 0, "{entry:?}");
                (entry.wal_offset, entry.row_group_idx, tenant.as_str())
            })
            .collect::<Vec<_>>();
        assert_eq!(described, [(1, 0, "b"), (1, 1, "c"), (0, 0, "a")]);
    }

    /// Nothing is listed, so a segment that is gone must fail the read rather than shorten it.
    #[tokio::test]
    async fn read_row_group_entries_fails_for_a_segment_that_is_gone() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        put_segment(store.as_ref(), 0, &tenant_batches(&["a"])).await;
        let reader = ParquetQueueReader::new("", store, 16).expect("reader");

        let result = reader
            .read_row_group_entries(
                &TOPIC.to_string(),
                &[0, 1],
                &[tenant_field()],
                &CancellationToken::new(),
            )
            .await;

        assert!(result.is_err(), "a missing segment must fail the read: {result:?}");
    }

    /// A cached footer is not read again, so it does not prove that its segment still exists:
    /// the deleted segment is still described. The cold-cache case above is what fails.
    #[tokio::test]
    async fn read_row_group_entries_describes_a_deleted_segment_from_its_cached_footer() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        put_segment(store.as_ref(), 0, &tenant_batches(&["a"])).await;
        let reader = ParquetQueueReader::new("", Arc::clone(&store), 16)
            .expect("reader")
            .with_metadata_cache_max_bytes(1024 * 1024);
        let topic = TOPIC.to_string();
        let cancel = CancellationToken::new();
        reader
            .read_row_group_entries(&topic, &[0], &[tenant_field()], &cancel)
            .await
            .expect("footer read");
        store
            .delete(&Path::from(format!("{TOPIC}/{:0>20}.parquet", 0)))
            .await
            .expect("delete segment");

        let entries = reader
            .read_row_group_entries(&topic, &[0], &[tenant_field()], &cancel)
            .await
            .expect("described from the cached footer");

        assert_eq!(entries.len(), 1);
    }

    /// Memory of the parsed footer of the segment at `offset`, as the metadata cache counts it.
    async fn footer_memory_size(store: &Arc<CountingStore>, offset: u64) -> usize {
        ParquetQueueReader::new("", Arc::clone(store) as Arc<dyn ObjectStore>, 16)
            .expect("reader")
            .read_parquet_metadata(&TOPIC.to_string(), offset, &CancellationToken::new())
            .await
            .expect("footer")
            .memory_size()
    }

    /// The budget holds one footer, so caching the second evicts the first: the first is read
    /// from the store again and the second is not.
    #[tokio::test]
    async fn metadata_cache_evicts_the_least_recent_footer_past_its_memory_budget() {
        let store = Arc::new(CountingStore::default());
        put_segment(store.as_ref(), 0, &tenant_batches(&["a"])).await;
        put_segment(store.as_ref(), 1, &tenant_batches(&["b"])).await;
        let budget = footer_memory_size(&store, 0).await.max(footer_memory_size(&store, 1).await);
        let reader = ParquetQueueReader::new("", Arc::clone(&store) as Arc<dyn ObjectStore>, 16)
            .expect("reader")
            .with_metadata_cache_max_bytes(budget);
        let topic = TOPIC.to_string();
        let cancel = CancellationToken::new();
        for offset in [0, 1] {
            reader
                .read_row_group_entries(&topic, &[offset], &[tenant_field()], &cancel)
                .await
                .expect("footer read");
        }

        let (heads_before, _) = store.request_counts();
        reader
            .read_row_group_entries(&topic, &[1], &[tenant_field()], &cancel)
            .await
            .expect("cached footer");
        let (heads_after_recent, _) = store.request_counts();
        reader
            .read_row_group_entries(&topic, &[0], &[tenant_field()], &cancel)
            .await
            .expect("evicted footer");
        let (heads_after_evicted, _) = store.request_counts();

        assert_eq!(heads_after_recent - heads_before, 0, "the recent footer stays cached");
        assert_eq!(
            heads_after_evicted - heads_after_recent,
            1,
            "the evicted footer is read again"
        );
    }

    /// A footer larger than the whole budget is not cached, so every use reads it again.
    #[tokio::test]
    async fn metadata_cache_skips_a_footer_larger_than_its_memory_budget() {
        let store = Arc::new(CountingStore::default());
        put_segment(store.as_ref(), 0, &tenant_batches(&["a"])).await;
        let budget = footer_memory_size(&store, 0).await - 1;
        let reader = ParquetQueueReader::new("", Arc::clone(&store) as Arc<dyn ObjectStore>, 16)
            .expect("reader")
            .with_metadata_cache_max_bytes(budget);
        let topic = TOPIC.to_string();
        let cancel = CancellationToken::new();

        let (heads_before, _) = store.request_counts();
        for _ in 0..2 {
            reader
                .read_row_group_entries(&topic, &[0], &[tenant_field()], &cancel)
                .await
                .expect("footer read");
        }
        let (heads_after, _) = store.request_counts();

        assert_eq!(
            heads_after - heads_before,
            2,
            "an oversized footer is read on every use"
        );
    }

    /// Opening a row group whose footer is cached must send the store no HEAD and no footer read:
    /// only the column chunk is fetched. Without the cache the same open sends both, which is what
    /// shows the fixture reaches the condition.
    #[tokio::test]
    async fn read_segment_opens_a_row_group_from_a_cached_footer() {
        let batches = tenant_batches(&["a", "b"]);
        let topic = TOPIC.to_string();
        let cancel = CancellationToken::new();

        let cached_store = Arc::new(CountingStore::default());
        put_segment(cached_store.as_ref(), 0, &batches).await;
        let cached_reader = ParquetQueueReader::with_metadata_entries_cache_capacity(
            "",
            Arc::clone(&cached_store) as Arc<dyn ObjectStore>,
            16,
            4,
        )
        .expect("reader");
        cached_reader
            .read_row_group_entries(&topic, &[0], &[tenant_field()], &cancel)
            .await
            .expect("footer read");
        let (heads_before, gets_before) = cached_store.request_counts();
        let read = cached_reader
            .read_segment(&topic, 0, &[1], &cancel)
            .await
            .expect("open row group")
            .try_collect::<Vec<_>>()
            .await
            .expect("read row group");
        let (heads_after, gets_after) = cached_store.request_counts();

        assert_eq!(read, [batches[1].clone()]);
        assert_eq!(heads_after - heads_before, 0, "a cached footer needs no HEAD");
        assert_eq!(gets_after - gets_before, 1, "only the column chunk is fetched");

        let uncached_store = Arc::new(CountingStore::default());
        put_segment(uncached_store.as_ref(), 0, &batches).await;
        let uncached_reader =
            ParquetQueueReader::new("", Arc::clone(&uncached_store) as Arc<dyn ObjectStore>, 16).expect("reader");
        uncached_reader
            .read_segment(&topic, 0, &[1], &cancel)
            .await
            .expect("open row group")
            .try_collect::<Vec<_>>()
            .await
            .expect("read row group");
        let (uncached_heads, uncached_gets) = uncached_store.request_counts();
        assert_eq!(uncached_heads, 1, "an uncached footer is located with a HEAD");
        assert_eq!(
            uncached_gets, 2,
            "an uncached open reads the footer and the column chunk"
        );
    }
}
