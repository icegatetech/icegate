//! Reads the footer of a real WAL segment written by `QueueWriter` into an in-memory store.

mod support;

use std::sync::Arc;

use icegate_console::parquet_footer::{FooterView, StatisticBound, read_footer};
use icegate_queue::{PreparedWalRowGroup, WAL_ROW_GROUP_METADATA_KEY};
use object_store::{ObjectStore, memory::InMemory, path::Path};
use parquet::arrow::async_reader::ParquetObjectReader;

const TENANT_A_ROWS: usize = 3;
const TENANT_B_ROWS: usize = 2;
const ROW_GROUP_METADATA_PAYLOAD: &str = "payload-for-tenant-a";

#[tokio::test]
async fn wal_segment_footer_matches_what_was_written() -> Result<(), Box<dyn std::error::Error>> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    support::write_with_queue_writer(
        Arc::clone(&store),
        "queue",
        "logs",
        vec![
            PreparedWalRowGroup::new(support::build_logs_batch("tenant-a", TENANT_A_ROWS)?)
                .with_metadata(ROW_GROUP_METADATA_PAYLOAD.to_string()),
            PreparedWalRowGroup::new(support::build_logs_batch("tenant-b", TENANT_B_ROWS)?),
        ],
    )
    .await?;

    let listing = store.list_with_delimiter(Some(&Path::from("queue/logs"))).await?;
    assert_eq!(
        listing.objects.len(),
        1,
        "one segment expected, got {:?}",
        listing.objects
    );
    let segment = &listing.objects[0];

    let mut reader =
        ParquetObjectReader::new(Arc::clone(&store), segment.location.clone()).with_file_size(segment.size);
    let metadata = read_footer(&mut reader, segment.size).await?;
    let view = FooterView::from_metadata(&metadata);

    assert_eq!(view.num_rows, 5);
    assert_eq!(view.row_groups.len(), 2);
    assert_eq!(view.row_groups.iter().map(|group| group.num_rows).sum::<i64>(), 5);
    assert!(view.columns.iter().any(|column| column.path == "tenant_id"));
    // The writer puts the row-group metadata in the file-level key-value metadata.
    let entry = view
        .key_values
        .iter()
        .find(|(key, _)| key == WAL_ROW_GROUP_METADATA_KEY)
        .ok_or("WAL row-group metadata key missing from the footer")?;
    assert!(
        entry
            .1
            .as_deref()
            .is_some_and(|value| value.contains(ROW_GROUP_METADATA_PAYLOAD)),
        "payload missing from {entry:?}"
    );
    // The page index was not loaded, yet presence is reported from the chunk offsets.
    assert!(metadata.column_index().is_none());
    assert!(
        view.row_groups[0]
            .columns
            .iter()
            .all(|chunk| chunk.has_column_index && chunk.has_offset_index)
    );
    // Each row group holds one tenant, so its `tenant_id` statistics name that tenant exactly,
    // rendered as the text its String logical type says it is.
    let tenant_bounds: Vec<_> = view
        .row_groups
        .iter()
        .map(|group| {
            group
                .columns
                .iter()
                .find(|chunk| chunk.path == "tenant_id")
                .map(|chunk| (chunk.min.clone(), chunk.max.clone()))
        })
        .collect();
    let exact_text = |text: &str| {
        Some(StatisticBound {
            text: text.to_string(),
            is_exact: true,
            is_raw: false,
        })
    };
    assert_eq!(
        tenant_bounds,
        vec![
            Some((exact_text("tenant-a"), exact_text("tenant-a"))),
            Some((exact_text("tenant-b"), exact_text("tenant-b"))),
        ]
    );
    Ok(())
}
