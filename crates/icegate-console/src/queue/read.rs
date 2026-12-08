//! Listing WAL segments and reading their footers.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use icegate_common::next_offset_to_shift;
use icegate_queue::{ListedSegment, ParquetQueueReader, QueueError, SegmentId};
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::async_reader::ParquetObjectReader;
use parquet::errors::ParquetError;
use tokio_util::sync::CancellationToken;

use crate::error::ConsoleError;
use crate::parquet_footer::{FooterView, read_footer};

/// How long an optional WAL link check may take, never the page's own read.
///
/// A check is a `HEAD`, a listing or a table load that only decides whether a page links a WAL
/// offset to its segment or to the snapshot that recorded it.
///
/// A check that runs out counts as finding nothing, which leaves the offset unlinked, so a
/// stalled store delays such a page by this much at most, never by the request timeout.
pub const WAL_LINK_CHECK_TIMEOUT: Duration = Duration::from_secs(5);

/// One WAL segment's object metadata and Parquet footer.
#[derive(Debug, Clone)]
pub struct SegmentFooter {
    /// Object store path of the segment, as the queue reader builds it.
    pub path: String,
    /// Object size in bytes.
    pub size: u64,
    /// When the object was last written.
    pub last_modified: DateTime<Utc>,
    /// What the footer records.
    pub footer: FooterView,
}

/// Read-only view of the WAL queue.
///
/// Every call reads the store afresh: there is no cache, so a page always shows the WAL as it is.
#[derive(Clone)]
pub struct WalReader {
    reader: Arc<ParquetQueueReader>,
    store: Arc<dyn ObjectStore>,
}

impl WalReader {
    /// Wrap `reader` for listings and `store` for footers.
    ///
    /// `store` must be the store `reader` lists, or a footer would be read from a different
    /// place than the listing it was chosen from.
    #[must_use]
    pub const fn new(reader: Arc<ParquetQueueReader>, store: Arc<dyn ObjectStore>) -> Self {
        Self { reader, store }
    }

    /// List the run of segments the shift has not committed yet: from the offset after
    /// `committed_offset` to the newest.
    ///
    /// Only that run is listed, never the whole topic, so the cost follows the backlog and not
    /// the WAL's age.
    ///
    /// # Errors
    ///
    /// [`QueueError::SegmentsGone`] when the WAL no longer reaches down to the offset the shift
    /// needs, [`QueueError::SegmentMissing`] when a segment inside the run is absent, or the
    /// listing's own failure.
    pub async fn list_pending(
        &self,
        topic: &str,
        committed_offset: Option<u64>,
        cancel: &CancellationToken,
    ) -> Result<Vec<ListedSegment>, QueueError> {
        self.reader
            .list_segment_run(&topic.to_owned(), next_offset_to_shift(committed_offset), cancel)
            .await
    }

    /// List every segment of `topic` that exists, ascending by offset.
    ///
    /// Unlike [`Self::list_pending`] this reports a hole as a shorter list and never as an error:
    /// the topic page shows what is there.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::Queue`] when the listing fails.
    pub async fn list_topic(
        &self,
        topic: &str,
        cancel: &CancellationToken,
    ) -> Result<Vec<ListedSegment>, ConsoleError> {
        self.list_segments_from(topic, 0, cancel).await
    }

    /// List every segment of `topic` at or above `start_offset` that exists, ascending by offset.
    ///
    /// The listing starts after the segment before `start_offset`, so it costs what lies above
    /// it, not the WAL's age. A hole is a shorter list, never an error, as with
    /// [`Self::list_topic`].
    ///
    /// # Errors
    ///
    /// [`ConsoleError::Queue`] when the listing fails.
    pub async fn list_segments_from(
        &self,
        topic: &str,
        start_offset: u64,
        cancel: &CancellationToken,
    ) -> Result<Vec<ListedSegment>, ConsoleError> {
        Ok(self.reader.list_segments(&topic.to_owned(), start_offset, cancel).await?)
    }

    /// Whether the WAL still holds the segment at `offset` of `topic`, by one `HEAD` request.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::ObjectStore`] when the store fails for a reason other than the segment
    /// being absent.
    pub async fn has_segment(&self, topic: &str, offset: u64) -> Result<bool, ConsoleError> {
        let path = self.reader.segment_path(&SegmentId {
            topic: topic.to_owned(),
            offset,
        });
        match self.store.head(&path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(other) => Err(other.into()),
        }
    }

    /// Whether the WAL is known to still hold the segment at `offset` of `topic`: `false` both
    /// when it does not and when asking failed, for a caller that only decides whether to link
    /// to the segment.
    pub async fn is_segment_known_held(&self, topic: &str, offset: u64) -> bool {
        self.has_segment(topic, offset).await.unwrap_or(false)
    }

    /// Read the footer of the segment at `offset` of `topic`.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] when no such segment exists, also when it is deleted while its
    /// footer is read, [`ConsoleError::ObjectStore`] when the store fails, and
    /// [`ConsoleError::Parquet`] when the object is not a readable Parquet file or its bytes
    /// cannot be fetched.
    pub async fn read_segment_footer(&self, topic: &str, offset: u64) -> Result<SegmentFooter, ConsoleError> {
        let path = self.reader.segment_path(&SegmentId {
            topic: topic.to_owned(),
            offset,
        });
        let meta = match self.store.head(&path).await {
            Ok(meta) => meta,
            Err(object_store::Error::NotFound { .. }) => return Err(build_segment_not_found(topic, offset)),
            Err(other) => return Err(other.into()),
        };
        // The size from `head` is handed over so the Parquet reader does not issue a second
        // request just to learn it.
        let mut reader = ParquetObjectReader::new(Arc::clone(&self.store), path.clone()).with_file_size(meta.size);
        let metadata = read_footer(&mut reader, meta.size)
            .await
            .map_err(|error| classify_footer_failure(error, topic, offset))?;
        Ok(SegmentFooter {
            path: path.to_string(),
            size: meta.size,
            last_modified: meta.last_modified,
            footer: FooterView::from_metadata(&metadata),
        })
    }
}

/// The error of a segment the WAL does not hold, as every read of one reports it.
fn build_segment_not_found(topic: &str, offset: u64) -> ConsoleError {
    ConsoleError::NotFound {
        what: format!("WAL segment {offset} of topic {topic}"),
    }
}

/// Classify a failed footer read of the segment at `offset` of `topic`.
///
/// WAL cleanup can delete the segment between its `HEAD` and the footer's range read; the
/// Parquet reader then wraps the store's `NotFound`, and the segment is reported absent, as a
/// failed `HEAD` reports it. A malformed footer and every other storage failure stay as read.
fn classify_footer_failure(error: ConsoleError, topic: &str, offset: u64) -> ConsoleError {
    match error {
        ConsoleError::Parquet(ParquetError::External(source))
            if matches!(
                source.downcast_ref::<object_store::Error>(),
                Some(object_store::Error::NotFound { .. })
            ) =>
        {
            build_segment_not_found(topic, offset)
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wrap_store_error(error: object_store::Error) -> ConsoleError {
        ConsoleError::Parquet(ParquetError::External(Box::new(error)))
    }

    #[test]
    fn segment_deleted_after_its_head_is_not_found() {
        // The Parquet reader wraps the store's `NotFound` for an object deleted between the
        // `HEAD` and the footer's range read.
        let gone = wrap_store_error(object_store::Error::NotFound {
            path: "logs/00000000000000000007.parquet".to_string(),
            source: "deleted".into(),
        });

        assert!(matches!(
            classify_footer_failure(gone, "logs", 7),
            ConsoleError::NotFound { .. }
        ));
    }

    #[test]
    fn malformed_footer_and_other_storage_failures_stay_read_errors() {
        let malformed = ConsoleError::Parquet(ParquetError::General("invalid footer".to_string()));
        let unavailable = wrap_store_error(object_store::Error::Generic {
            store: "S3",
            source: "connection reset".into(),
        });

        for error in [malformed, unavailable] {
            let classified = classify_footer_failure(error, "logs", 7);

            assert!(matches!(classified, ConsoleError::Parquet(_)), "{classified:?}");
        }
    }
}
