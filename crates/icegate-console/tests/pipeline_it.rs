//! The WAL and pipeline readers against a memory catalog and an in-memory WAL.

// Test setup `expect`s on steps that cannot fail in a healthy run.
#![allow(clippy::expect_used)]

mod support;

use std::sync::Arc;

use icegate_common::{
    LOGS_TABLE, LOGS_TOPIC, OPERATIONS_TABLE, SPANS_TABLE, WAL_SIGNALS, WalSignal, icegate_table_ident,
};
use icegate_console::error::ConsoleError;
use icegate_console::pipeline::{PipelineReader, ShiftRecord, SignalReading};
use icegate_console::queue::WalReader;
use icegate_console::shift::{GapKind, ShiftState};
use icegate_queue::ParquetQueueReader;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use tokio_util::sync::CancellationToken;

/// Row-group size handed to the queue reader; the console lists and reads footers only.
const READER_ROW_GROUP_SIZE: usize = 8_192;

/// The signal whose table is `table`, found in the list the console reads rather than rebuilt
/// here.
fn find_signal(table: &str) -> WalSignal {
    *WAL_SIGNALS
        .iter()
        .find(|signal| signal.table == table)
        .expect("the table is a WAL signal's")
}

/// The logs signal.
fn logs_signal() -> WalSignal {
    find_signal(LOGS_TABLE)
}

/// Readers over a fresh catalog fixture and an empty WAL.
struct World {
    catalog: support::CatalogFixture,
    /// Where fixtures write segments, around the readers' count of listings.
    store: Arc<InMemory>,
    /// The store the readers read the WAL through, counting their listings.
    listings: Arc<support::ListingCountingStore>,
    wal: WalReader,
    pipeline: PipelineReader,
}

impl World {
    async fn start() -> Self {
        let catalog = support::build_catalog().await.expect("catalog fixture");
        let store = Arc::new(InMemory::new());
        let listings = Arc::new(support::ListingCountingStore::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>
        ));
        let wal_store = Arc::clone(&listings) as Arc<dyn ObjectStore>;
        let queue_reader =
            ParquetQueueReader::new("", Arc::clone(&wal_store), READER_ROW_GROUP_SIZE).expect("queue reader");
        let wal = WalReader::new(Arc::new(queue_reader), wal_store);
        let pipeline = PipelineReader::new(Arc::clone(&catalog.catalog), wal.clone());
        Self {
            catalog,
            store,
            listings,
            wal,
            pipeline,
        }
    }

    async fn read_logs(&self) -> SignalReading {
        self.pipeline.read_signal(logs_signal(), &CancellationToken::new()).await
    }
}

#[tokio::test]
async fn pipeline_shows_behind_with_the_pending_run() {
    let world = World::start().await;
    for offset in 0..=4 {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }
    let snapshot_id = support::commit_logs_shift(&world.catalog.catalog, 2).await.expect("commit");

    let reading = world.read_logs().await;

    assert_eq!(reading.committed_offset, Ok(Some(2)));
    let ShiftState::Behind {
        committed_offset,
        pending,
    } = reading.shift
    else {
        panic!("expected Behind, got {:?}", reading.shift);
    };
    assert_eq!(committed_offset, 2);
    assert_eq!(
        (pending.first_offset, pending.last_offset, pending.segment_count),
        (3, 4, 2)
    );
    let heads = reading.table.expect("table heads");
    assert_eq!(heads.last_shift_commit.map(|head| head.snapshot_id), Some(snapshot_id));
    assert_eq!(heads.current.map(|head| head.snapshot_id), Some(snapshot_id));
}

#[tokio::test]
async fn pipeline_shows_caught_up() {
    let world = World::start().await;
    for offset in 0..=4 {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }
    support::commit_logs_shift(&world.catalog.catalog, 4).await.expect("commit");

    let reading = world.read_logs().await;

    assert_eq!(reading.shift, ShiftState::CaughtUp { committed_offset: 4 });
}

#[tokio::test]
async fn pipeline_shows_a_hole_as_gap() {
    let world = World::start().await;
    // Segment 4 is lost from the middle of the pending run 3..=5.
    for offset in [0, 1, 2, 3, 5] {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }
    support::commit_logs_shift(&world.catalog.catalog, 2).await.expect("commit");

    let reading = world.read_logs().await;

    assert_eq!(
        reading.shift,
        ShiftState::Gap {
            committed_offset: Some(2),
            expected_offset: 3,
            kind: GapKind::Missing { missing_offset: 4 },
        }
    );
}

#[tokio::test]
async fn pipeline_shows_a_lost_next_segment_as_gone() {
    let world = World::start().await;
    // The segment the shift needs next (3) is lost, so the listing starts above it: the queue
    // reports that as the WAL no longer reaching down to the offset, not as a hole.
    for offset in [0, 1, 2, 4] {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }
    support::commit_logs_shift(&world.catalog.catalog, 2).await.expect("commit");

    let reading = world.read_logs().await;

    assert_eq!(
        reading.shift,
        ShiftState::Gap {
            committed_offset: Some(2),
            expected_offset: 3,
            kind: GapKind::Gone { lowest_offset: 4 },
        }
    );
}

#[tokio::test]
async fn pipeline_shows_a_trimmed_head_without_snapshot_as_gap() {
    let world = World::start().await;
    for offset in [5, 6] {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }

    let reading = world.read_logs().await;

    assert_eq!(reading.committed_offset, Ok(None));
    assert_eq!(
        reading.shift,
        ShiftState::Gap {
            committed_offset: None,
            expected_offset: 0,
            kind: GapKind::Gone { lowest_offset: 5 },
        }
    );
}

#[tokio::test]
async fn pipeline_reports_a_missing_table_per_row() {
    let world = World::start().await;
    support::put_segment(world.store.as_ref(), LOGS_TOPIC, 0)
        .await
        .expect("segment");
    support::commit_logs_shift(&world.catalog.catalog, 0).await.expect("commit");
    world
        .catalog
        .catalog
        .drop_table(&icegate_table_ident(OPERATIONS_TABLE))
        .await
        .expect("drop operations");

    let readings = world.pipeline.read_signals(&CancellationToken::new()).await;

    assert_eq!(
        readings.iter().map(|reading| reading.signal).collect::<Vec<_>>(),
        WAL_SIGNALS.to_vec(),
        "rows come back in list order"
    );
    let operations = readings
        .iter()
        .find(|reading| reading.signal.table == OPERATIONS_TABLE)
        .expect("operations row");
    assert!(operations.committed_offset.is_err());
    assert!(matches!(operations.shift, ShiftState::Error { .. }));
    assert!(operations.table.is_err());
    let logs = readings
        .iter()
        .find(|reading| reading.signal.table == LOGS_TABLE)
        .expect("logs row");
    assert_eq!(logs.shift, ShiftState::CaughtUp { committed_offset: 0 });
}

#[tokio::test]
async fn segment_footer_of_an_absent_offset_is_not_found() {
    let world = World::start().await;

    let outcome = world.wal.read_segment_footer(LOGS_TOPIC, 999).await;

    assert!(matches!(outcome, Err(ConsoleError::NotFound { .. })), "got {outcome:?}");
}

#[tokio::test]
async fn segment_footer_of_bytes_that_are_not_parquet_is_a_parquet_error() {
    let world = World::start().await;
    support::put_unreadable_segment(world.store.as_ref(), LOGS_TOPIC, 7)
        .await
        .expect("segment");

    let outcome = world.wal.read_segment_footer(LOGS_TOPIC, 7).await;

    assert!(matches!(outcome, Err(ConsoleError::Parquet(_))), "got {outcome:?}");
}

#[tokio::test]
async fn committed_offset_is_read_without_the_rest_of_the_signal() {
    let world = World::start().await;
    // A hole after the committed offset: the full reading reports a Gap, while the committed
    // offset alone still resolves, because it does not list the WAL.
    for offset in [0, 1, 2, 4] {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }
    support::commit_logs_shift(&world.catalog.catalog, 2).await.expect("commit");
    world
        .catalog
        .catalog
        .drop_table(&icegate_table_ident(OPERATIONS_TABLE))
        .await
        .expect("drop operations");

    let committed_offset_of = |record: Result<ShiftRecord, String>| record.map(|record| record.committed_offset);
    let logs = committed_offset_of(world.pipeline.read_shift_record(logs_signal()).await);
    let spans = committed_offset_of(world.pipeline.read_shift_record(find_signal(SPANS_TABLE)).await);
    let operations = committed_offset_of(world.pipeline.read_shift_record(find_signal(OPERATIONS_TABLE)).await);
    let listings_by_offset_reads = world.listings.count_listings();
    let full = world.read_logs().await;

    assert_eq!(logs, Ok(Some(2)));
    assert_eq!(listings_by_offset_reads, 0, "the offset-only reads list no WAL");
    assert!(matches!(full.shift, ShiftState::Gap { .. }));
    assert!(
        world.listings.count_listings() > listings_by_offset_reads,
        "the full reading lists the pending run"
    );
    assert_eq!(spans, Ok(None), "a table never shifted to has nothing committed");
    assert!(
        operations.is_err(),
        "a table that cannot be loaded has no offset: {operations:?}"
    );
}

#[tokio::test]
async fn committed_offset_that_does_not_resolve_is_an_error() {
    let world = World::start().await;
    support::commit_logs_without_offset(&world.catalog.catalog)
        .await
        .expect("commit");

    let committed_offset = world
        .pipeline
        .read_shift_record(logs_signal())
        .await
        .map(|record| record.committed_offset);

    assert!(committed_offset.is_err(), "got {committed_offset:?}");
    assert_eq!(world.read_logs().await.committed_offset, committed_offset);
}

#[tokio::test]
async fn segment_footer_of_a_present_offset_reports_its_rows() {
    let world = World::start().await;
    support::put_segment(world.store.as_ref(), LOGS_TOPIC, 7)
        .await
        .expect("segment");

    let footer = world.wal.read_segment_footer(LOGS_TOPIC, 7).await.expect("footer");

    assert_eq!(footer.path, "logs/00000000000000000007.parquet");
    assert_eq!(
        footer.footer.num_rows,
        i64::try_from(support::SEGMENT_ROWS).expect("row count")
    );
    assert!(footer.size > 0);
}

#[tokio::test]
async fn list_topic_lists_from_zero_and_tolerates_holes() {
    let world = World::start().await;
    for offset in [0, 2, 3] {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }

    let segments = world
        .wal
        .list_topic(LOGS_TOPIC, &CancellationToken::new())
        .await
        .expect("listing");

    assert_eq!(
        segments.iter().map(|segment| segment.id.offset).collect::<Vec<_>>(),
        [0, 2, 3]
    );
}
