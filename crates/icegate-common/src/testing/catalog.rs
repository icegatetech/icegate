//! A catalog wrapper that lets another writer commit between a commit and whatever its caller
//! reads next.
//!
//! A real catalog answers `update_table` with the table exactly as that commit left it, and
//! another writer may commit right after it, before the caller loads anything. A caller that takes
//! the id of the snapshot it wrote from a table loaded afterwards then names the other writer's
//! snapshot. The wrapper makes that interleaving deterministic, so a test can tell the two reads
//! apart.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
};

use async_trait::async_trait;
use iceberg::{
    Catalog, Namespace, NamespaceIdent, Result, TableCommit, TableCreation, TableIdent,
    spec::DataFile,
    table::Table,
    transaction::{ApplyTransactionAction, Transaction},
};

/// Delegates every call to the wrapped catalog, with another writer's commit after the first one.
///
/// The first `update_table` is followed, before it returns, by a fast append of the data file given at construction into the same table, and the
/// table it returns is the one the delegated commit answered with: the state right after that
/// commit, which is no longer the table's current state.
#[derive(Debug)]
pub struct CatalogWithInterleavedAppend {
    inner: Arc<dyn Catalog>,
    /// The file the other writer appends; taken by the first commit, so later commits interleave
    /// nothing.
    interleaved_data_file: Mutex<Option<DataFile>>,
}

impl CatalogWithInterleavedAppend {
    /// Wrap `inner`; the first commit through the wrapper is followed by an append of
    /// `interleaved_data_file`.
    pub fn new(inner: Arc<dyn Catalog>, interleaved_data_file: DataFile) -> Self {
        Self {
            inner,
            interleaved_data_file: Mutex::new(Some(interleaved_data_file)),
        }
    }

    /// Commit `data_file` to the table `ident` through the wrapped catalog, as another writer.
    async fn append_interleaved_file(&self, ident: &TableIdent, data_file: DataFile) -> Result<()> {
        let table = self.inner.load_table(ident).await?;
        let transaction = Transaction::new(&table);
        let transaction = transaction.fast_append().add_data_files(vec![data_file]).apply(transaction)?;
        transaction.commit(self.inner.as_ref()).await?;
        Ok(())
    }
}

#[async_trait]
impl Catalog for CatalogWithInterleavedAppend {
    async fn list_namespaces(&self, parent: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(&self, namespace: &NamespaceIdent, properties: HashMap<String, String>) -> Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(&self, namespace: &NamespaceIdent, creation: TableCreation) -> Result<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        self.inner.load_table(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        self.inner.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        self.inner.purge_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table> {
        self.inner.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        let ident = commit.identifier().clone();
        let committed_table = self.inner.update_table(commit).await?;
        // The guard is a std mutex, so it is released before the append awaits.
        let interleaved_data_file = self.interleaved_data_file.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(data_file) = interleaved_data_file {
            self.append_interleaved_file(&ident, data_file).await?;
        }
        Ok(committed_table)
    }
}
