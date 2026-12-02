//! Reads a Parquet footer and renders it, for WAL segments and Iceberg data files alike.

/// Loads the footer of a Parquet file without its page indexes.
pub mod read;
/// The footer as plain values, and the HTML that shows them.
pub mod view;

pub use read::read_footer;
pub use view::{
    ColumnChunkView, FooterView, RowGroupView, SchemaColumnView, StatisticBound, render_footer, render_statistic,
};
