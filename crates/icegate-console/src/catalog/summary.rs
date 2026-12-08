//! The keys of Iceberg's standard snapshot summary that the console reads.
//!
//! One name per key for every screen and rule that reads it. The fork keeps its own constants
//! private, so they are named here.

/// Data files the snapshot added.
pub const ADDED_DATA_FILES_PROPERTY: &str = "added-data-files";

/// Data files the snapshot removed.
pub const DELETED_DATA_FILES_PROPERTY: &str = "deleted-data-files";

/// Records the snapshot added.
pub const ADDED_RECORDS_PROPERTY: &str = "added-records";

/// Records the snapshot removed.
pub const DELETED_RECORDS_PROPERTY: &str = "deleted-records";

/// Records in the table as of the snapshot.
pub const TOTAL_RECORDS_PROPERTY: &str = "total-records";

/// Data files in the table as of the snapshot.
pub const TOTAL_DATA_FILES_PROPERTY: &str = "total-data-files";

/// Bytes of every file, data and delete, in the table as of the snapshot.
pub const TOTAL_FILES_SIZE_PROPERTY: &str = "total-files-size";

/// Bytes added by the snapshot.
const ADDED_FILES_SIZE_PROPERTY: &str = "added-files-size";

/// Bytes removed by the snapshot.
const REMOVED_FILES_SIZE_PROPERTY: &str = "removed-files-size";

/// The standard summary metrics that are sizes in bytes.
const SIZE_METRICS: [&str; 3] = [
    ADDED_FILES_SIZE_PROPERTY,
    REMOVED_FILES_SIZE_PROPERTY,
    TOTAL_FILES_SIZE_PROPERTY,
];

/// The standard summary metrics that are counts: of files, records, deletes or partitions.
const COUNT_METRICS: [&str; 20] = [
    ADDED_DATA_FILES_PROPERTY,
    "added-delete-files",
    "added-equality-delete-files",
    "added-equality-deletes",
    "added-position-delete-files",
    "added-position-deletes",
    ADDED_RECORDS_PROPERTY,
    "changed-partition-count",
    DELETED_DATA_FILES_PROPERTY,
    DELETED_RECORDS_PROPERTY,
    "removed-delete-files",
    "removed-equality-delete-files",
    "removed-equality-deletes",
    "removed-position-delete-files",
    "removed-position-deletes",
    TOTAL_DATA_FILES_PROPERTY,
    "total-delete-files",
    "total-equality-deletes",
    "total-position-deletes",
    TOTAL_RECORDS_PROPERTY,
];

/// What a standard summary metric measures, which decides how its value is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SummaryMetric {
    /// A number of files, records, deletes or partitions.
    Count,
    /// A number of bytes.
    Size,
}

/// The standard metric the summary property `key` is, or `None` for any other property, which
/// a page shows as recorded.
#[must_use]
pub fn classify_summary_property(key: &str) -> Option<SummaryMetric> {
    if SIZE_METRICS.contains(&key) {
        Some(SummaryMetric::Size)
    } else if COUNT_METRICS.contains(&key) {
        Some(SummaryMetric::Count)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standard_metrics_are_classified_and_others_left_as_recorded() {
        assert_eq!(classify_summary_property("total-files-size"), Some(SummaryMetric::Size));
        assert_eq!(classify_summary_property("total-records"), Some(SummaryMetric::Count));
        assert_eq!(
            classify_summary_property("changed-partition-count"),
            Some(SummaryMetric::Count)
        );
        assert_eq!(classify_summary_property("icegate.queue.offset"), None);
        assert_eq!(classify_summary_property("spark.app.id"), None);
    }
}
