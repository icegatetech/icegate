//! Reading the catalog from the table list down to a data file's Parquet footer.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures::future::join_all;
use futures::{StreamExt, TryStreamExt};
use iceberg::spec::{
    DataFileFormat, FormatVersion, Manifest, ManifestEntryRef, ManifestFile, ManifestList, MetadataLog, PartitionSpec,
    SchemaRef, SnapshotRef, TableMetadata,
};
use iceberg::table::Table;
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableIdent};
use icegate_common::parquet_source::open_arrow_file_reader;

use super::ident::format_namespace;
use crate::error::ConsoleError;
use crate::parquet_footer::{FooterView, read_footer};

/// One row of the table list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableListing {
    /// Namespace and name of the table.
    pub ident: TableIdent,
    /// Iceberg format version of the table metadata.
    pub format_version: FormatVersion,
    /// The current snapshot; `None` for a table nothing was committed to.
    pub current_snapshot_id: Option<i64>,
    /// When the table metadata last changed.
    pub last_updated: DateTime<Utc>,
    /// Snapshots the metadata still holds.
    pub snapshot_count: usize,
}

impl TableListing {
    /// Summarize `table`.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::Catalog`] when the last-updated time is out of range.
    fn from_table(table: &Table) -> Result<Self, ConsoleError> {
        let metadata = table.metadata();
        Ok(Self {
            ident: table.identifier().clone(),
            format_version: metadata.format_version(),
            current_snapshot_id: metadata.current_snapshot_id(),
            last_updated: metadata.last_updated_timestamp()?,
            snapshot_count: metadata.snapshots().len(),
        })
    }
}

/// A table the listing names but whose metadata could not be read or summarized.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreadableTable {
    /// Namespace and name of the table.
    pub ident: TableIdent,
    /// Why the table could not be read.
    pub reason: String,
}

/// One row of the table list: the table's summary, or why it could not be read.
pub type TableRow = Result<TableListing, UnreadableTable>;

/// The table a row is about, whichever way its read went.
const fn identify_row(row: &TableRow) -> &TableIdent {
    match row {
        Ok(listing) => &listing.ident,
        Err(table) => &table.ident,
    }
}

/// A manifest entry with the context needed to read the file it points at.
///
/// Not `Clone`: the footer's outcome holds a [`ConsoleError`], which is not.
#[derive(Debug)]
pub struct DataFileDetail {
    /// The manifest entry, as written.
    pub entry: ManifestEntryRef,
    /// The partition spec the manifest was written with.
    pub partition_spec: PartitionSpec,
    /// The table schema at the time the manifest was written.
    pub schema: SchemaRef,
    /// The file's Parquet footer, read on its own: `Ok(None)` when the file is not Parquet, and
    /// the read's error when the object is missing or holds no readable footer. The manifest's
    /// record above stands either way.
    pub footer: Result<Option<FooterView>, ConsoleError>,
}

/// A namespace's properties and its tables.
#[derive(Debug, Clone)]
pub struct NamespaceDetail {
    /// The namespace's properties, sorted by key.
    pub properties: Vec<(String, String)>,
    /// One row per table of the namespace, sorted by identifier; a table that cannot be read is
    /// a row of its own, as in [`CatalogReader::list_tables`].
    pub rows: Vec<TableRow>,
}

/// One earlier metadata file of a table: the metadata log's entry for it and what it holds.
#[derive(Debug, Clone)]
pub struct MetadataVersion {
    /// The entry: the file's location and when it was written.
    pub entry: MetadataLog,
    /// The entry's place in the metadata log it was found in, oldest first; the entries beside
    /// it there are the files written just before and after it.
    pub position: usize,
    /// The table metadata the file holds.
    pub metadata: TableMetadata,
}

/// How many manifests [`load_manifests`] reads at once: enough to overlap the store's latency,
/// few enough that a snapshot listing hundreds of manifests does not open hundreds of requests.
const MANIFEST_READ_CONCURRENCY: usize = 8;

/// Every manifest of `manifest_files`, read from `table`'s storage, in the order given.
///
/// One read per manifest, a bounded number at a time.
///
/// # Errors
///
/// [`ConsoleError::Catalog`] when a manifest cannot be read; the manifests read before it are
/// dropped, as a list missing one manifest's files would look complete.
pub async fn load_manifests<'a>(
    table: &Table,
    manifest_files: impl IntoIterator<Item = &'a ManifestFile>,
) -> Result<Vec<Manifest>, ConsoleError> {
    let file_io = table.file_io();
    // The reads are built up front and run as the stream polls them; a closure inside the stream
    // would leave its future's lifetime for the compiler to prove general enough for an axum
    // handler, which it cannot.
    let reads: Vec<_> = manifest_files
        .into_iter()
        .map(|manifest_file| manifest_file.load_manifest(file_io))
        .collect();
    Ok(futures::stream::iter(reads)
        .buffered(MANIFEST_READ_CONCURRENCY)
        .try_collect()
        .await?)
}

/// The Parquet footer of the data file `entry` points at, read from `table`'s storage; `None`
/// when the file is not Parquet, the only format whose footer the console can show.
///
/// # Errors
///
/// The error of opening the object, for example [`ConsoleError::Catalog`] when it is missing,
/// or [`ConsoleError::Parquet`] when its footer is unreadable.
async fn read_data_file_footer(table: &Table, entry: &ManifestEntryRef) -> Result<Option<FooterView>, ConsoleError> {
    if entry.file_format() != DataFileFormat::Parquet {
        return Ok(None);
    }
    let size = entry.file_size_in_bytes();
    let mut reader = open_arrow_file_reader(table.file_io(), entry.file_path(), size).await?;
    Ok(Some(FooterView::from_metadata(&read_footer(&mut reader, size).await?)))
}

/// A table as every page names it: namespace levels and name joined by dots.
fn describe_table(ident: &TableIdent) -> String {
    format!(
        "table {}.{}",
        format_namespace(&ident.namespace.to_url_string()),
        ident.name
    )
}

/// Reads the Iceberg catalog on behalf of the catalog screens.
///
/// Read-only and cache-free: every call goes to the catalog and the warehouse again.
#[derive(Debug, Clone)]
pub struct CatalogReader {
    catalog: Arc<dyn Catalog>,
}

impl CatalogReader {
    /// A reader over `catalog`.
    #[must_use]
    pub fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self { catalog }
    }

    /// Every table in every namespace, one row each, sorted by identifier.
    ///
    /// A table whose metadata cannot be loaded or summarized is a row of its own, an
    /// [`UnreadableTable`] with the reason; the other rows are unaffected. Every table the
    /// listing names has a row, so the list is complete even when a row is an error.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::Catalog`] when the namespaces, or the tables of a namespace, cannot be
    /// listed: without the listing there is no complete set of rows to show.
    pub async fn list_tables(&self) -> Result<Vec<TableRow>, ConsoleError> {
        let namespaces = self.list_namespaces().await?;
        let idents = join_all(namespaces.iter().map(|namespace| self.catalog.list_tables(namespace)))
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten();
        Ok(self.read_table_rows(idents).await)
    }

    /// The properties of `namespace` and one row per table of it, the two read concurrently.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] when the namespace does not exist, [`ConsoleError::Catalog`]
    /// when it or its tables cannot be read.
    pub async fn read_namespace(&self, namespace: &NamespaceIdent) -> Result<NamespaceDetail, ConsoleError> {
        let (described, idents) = futures::join!(
            self.catalog.get_namespace(namespace),
            self.catalog.list_tables(namespace)
        );
        let classify = |error: iceberg::Error| match error.kind() {
            ErrorKind::NamespaceNotFound => ConsoleError::NotFound {
                what: format!("namespace {}", format_namespace(&namespace.to_url_string())),
            },
            _ => ConsoleError::Catalog(error),
        };
        let described = described.map_err(classify)?;
        let rows = self.read_table_rows(idents.map_err(classify)?).await;
        let mut properties: Vec<_> = described
            .properties()
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        properties.sort();
        Ok(NamespaceDetail { properties, rows })
    }

    /// The entry of `table`'s metadata log whose metadata file is at exactly `metadata_file`,
    /// and the metadata that file holds.
    ///
    /// An entry is addressed by its file's whole location, not its place in the log nor its
    /// name alone: the log drops its oldest entries as it grows, which shifts every place, and
    /// two directories can hold files of one name. Once the log drops an entry, its location
    /// finds nothing, never another file.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] when the log retains no entry at that location,
    /// [`ConsoleError::Catalog`] when the file cannot be read or parsed, for example because it
    /// was deleted since.
    pub async fn load_metadata_version(
        &self,
        table: &Table,
        metadata_file: &str,
    ) -> Result<MetadataVersion, ConsoleError> {
        let log = table.metadata().metadata_log();
        let position = log
            .iter()
            .position(|entry| entry.metadata_file == metadata_file)
            .ok_or_else(|| ConsoleError::NotFound {
                what: format!(
                    "metadata file {metadata_file} in the metadata log of {}",
                    describe_table(table.identifier())
                ),
            })?;
        let entry = log[position].clone();
        let metadata = TableMetadata::read_from(table.file_io(), &entry.metadata_file).await?;
        Ok(MetadataVersion {
            entry,
            position,
            metadata,
        })
    }

    /// Read a row for each of `idents`, concurrently, sorted by identifier.
    async fn read_table_rows(&self, idents: impl IntoIterator<Item = TableIdent>) -> Vec<TableRow> {
        let mut rows = join_all(idents.into_iter().map(|ident| self.read_table_row(ident))).await;
        rows.sort_by(|left, right| identify_row(left).cmp(identify_row(right)));
        rows
    }

    /// Load the table `ident` and summarize it, or say why that failed.
    async fn read_table_row(&self, ident: TableIdent) -> TableRow {
        let listing = match self.catalog.load_table(&ident).await {
            Ok(table) => TableListing::from_table(&table),
            Err(error) => Err(ConsoleError::Catalog(error)),
        };
        listing.map_err(|error| UnreadableTable {
            ident,
            reason: error.to_string(),
        })
    }

    /// Load the table `ident` fresh from the catalog.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] when the table or its namespace does not exist,
    /// [`ConsoleError::Catalog`] for any other failure.
    pub async fn load_table(&self, ident: &TableIdent) -> Result<Table, ConsoleError> {
        self.catalog.load_table(ident).await.map_err(|error| match error.kind() {
            ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound => ConsoleError::NotFound {
                what: describe_table(ident),
            },
            _ => ConsoleError::Catalog(error),
        })
    }

    /// The snapshot `snapshot_id` of `table` and the manifests it lists.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] when the table holds no such snapshot,
    /// [`ConsoleError::Catalog`] when the manifest list cannot be read.
    pub async fn load_snapshot_manifests(
        &self,
        table: &Table,
        snapshot_id: i64,
    ) -> Result<(SnapshotRef, ManifestList), ConsoleError> {
        let snapshot = table
            .metadata()
            .snapshot_by_id(snapshot_id)
            .cloned()
            .ok_or_else(|| ConsoleError::NotFound {
                what: format!("snapshot {snapshot_id}"),
            })?;
        let manifests = table.manifest_list_reader(&snapshot).load().await?;
        Ok((snapshot, manifests))
    }

    /// The manifest at `manifest_index` in the snapshot's manifest list, with its entries.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] for an unknown snapshot or an index past the list,
    /// [`ConsoleError::Catalog`] when a file cannot be read.
    pub async fn load_manifest(
        &self,
        table: &Table,
        snapshot_id: i64,
        manifest_index: usize,
    ) -> Result<(ManifestFile, Manifest), ConsoleError> {
        let (_, manifests) = self.load_snapshot_manifests(table, snapshot_id).await?;
        let manifest_file = manifests
            .entries()
            .get(manifest_index)
            .cloned()
            .ok_or_else(|| ConsoleError::NotFound {
                what: format!("manifest {manifest_index}"),
            })?;
        let manifest = manifest_file.load_manifest(table.file_io()).await?;
        Ok((manifest_file, manifest))
    }

    /// The entry at `entry_index` of the manifest at `manifest_index`, with the footer of the
    /// data file it points at.
    ///
    /// A data file that cannot be read fails only [`DataFileDetail::footer`]: the manifest's
    /// record of it is returned all the same.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] for an unknown snapshot, manifest or entry,
    /// [`ConsoleError::Catalog`] when the manifest list or the manifest cannot be read.
    pub async fn load_data_file(
        &self,
        table: &Table,
        snapshot_id: i64,
        manifest_index: usize,
        entry_index: usize,
    ) -> Result<DataFileDetail, ConsoleError> {
        let (_, manifest) = self.load_manifest(table, snapshot_id, manifest_index).await?;
        let entry = manifest
            .entries()
            .get(entry_index)
            .cloned()
            .ok_or_else(|| ConsoleError::NotFound {
                what: format!("data file entry {entry_index}"),
            })?;

        let footer = read_data_file_footer(table, &entry).await;

        let metadata = manifest.metadata();
        Ok(DataFileDetail {
            entry,
            partition_spec: metadata.partition_spec().clone(),
            schema: Arc::clone(&metadata.schema),
            footer,
        })
    }

    /// Every namespace, nested ones included, found by walking down from the root.
    async fn list_namespaces(&self) -> Result<Vec<NamespaceIdent>, ConsoleError> {
        let mut found = Vec::new();
        let mut parents = vec![None];
        while let Some(parent) = parents.pop() {
            let children = self.catalog.list_namespaces(parent.as_ref()).await?;
            parents.extend(children.iter().cloned().map(Some));
            found.extend(children);
        }
        Ok(found)
    }
}
