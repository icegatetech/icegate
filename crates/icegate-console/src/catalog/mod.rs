//! Read access to the Iceberg catalog: tables, snapshots, manifests, and data files.

/// Namespace identifiers, table names and storage locations as URL path segments.
pub mod ident;
/// Walks the catalog from a table down to a data file's Parquet footer.
pub mod read;
/// The snapshot-summary keys the console reads.
pub mod summary;
/// The catalog screens.
pub mod web;

pub use ident::{decode_namespace, encode_location, encode_namespace, encode_table_name, format_namespace};
pub use read::{
    CatalogReader, DataFileDetail, MetadataVersion, NamespaceDetail, TableListing, TableRow, UnreadableTable,
};
