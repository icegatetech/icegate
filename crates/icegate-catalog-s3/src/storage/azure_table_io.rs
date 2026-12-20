//! Iceberg table `FileIO` over the Azure Blob Storage container of a catalog root.
//!
//! Tables of an Azure root are located at `abfss://` URIs (see
//! [`crate::format_azure_warehouse_uri`]). Their files are reached through the
//! same `object_store` client and the same location rule as the catalog root
//! itself ([`build_azure_store`], [`parse_object_location`]), so a location the
//! root accepts is one the table `FileIO` can read, and the reverse.

use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt as _, TryStreamExt as _};
use iceberg::io::{FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig, StorageFactory};
use iceberg::{ErrorKind, Result};
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt as _;

use crate::config::AzureBlobCatalogConfig;
use crate::error::{Error, StorageError};
use crate::storage::s3::{build_azure_store, parse_object_location};

/// Most paths [`AzureBlobTableStorage::delete_stream`] resolves before
/// handing them to the store, which batches deletions in groups of this size.
const DELETE_BATCH_SIZE: usize = 256;

/// Iceberg [`Storage`] over one blob container of an Azure account.
///
/// Accepts the `abfss://` and `s3://` forms of a location in its container
/// and refuses any other location before a request is sent. Deleting an
/// absent object succeeds, so a retried cleanup is idempotent.
///
/// Serialization keeps only the container: the client holds the account key,
/// so a storage deserialized in another process refuses every operation
/// rather than reaching the account without credentials.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct AzureBlobTableStorage {
    #[serde(skip)]
    store: Option<Arc<dyn ObjectStore>>,
    container: String,
}

impl AzureBlobTableStorage {
    /// Build a storage over `container` of the account `azure` describes.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Storage`] when the account settings cannot form a client.
    pub(crate) fn new(azure: &AzureBlobCatalogConfig, container: &str) -> crate::Result<Self> {
        Ok(Self::from_store(
            Arc::new(build_azure_store(azure, container)?),
            container,
        ))
    }

    /// Build a storage that reaches the objects of `container` through `store`.
    pub(crate) fn from_store(store: Arc<dyn ObjectStore>, container: &str) -> Self {
        Self {
            store: Some(store),
            container: container.to_string(),
        }
    }

    fn resolve_store(&self) -> Result<&Arc<dyn ObjectStore>> {
        self.store.as_ref().ok_or_else(|| {
            iceberg::Error::new(
                ErrorKind::Unexpected,
                "Azure table storage was deserialized without its client",
            )
        })
    }

    fn resolve_object_path(&self, location: &str) -> Result<Path> {
        Ok(parse_object_location(location, &self.container, true)?)
    }
}

impl std::fmt::Debug for AzureBlobTableStorage {
    // The client's own `Debug` output carries the account key.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AzureBlobTableStorage")
            .field("container", &self.container)
            .finish_non_exhaustive()
    }
}

/// Classify a store failure with the crate's storage error rules.
fn convert_store_error(error: object_store::Error) -> iceberg::Error {
    Error::Storage(StorageError::from(error)).into()
}

#[async_trait]
#[typetag::serde(name = "IcegateCatalogAzureBlobTableStorage")]
impl Storage for AzureBlobTableStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let object_path = self.resolve_object_path(path)?;
        match self.resolve_store()?.head(&object_path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(error) => Err(convert_store_error(error)),
        }
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let object_path = self.resolve_object_path(path)?;
        let meta = self.resolve_store()?.head(&object_path).await.map_err(convert_store_error)?;
        Ok(FileMetadata { size: meta.size })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let object_path = self.resolve_object_path(path)?;
        let result = self.resolve_store()?.get(&object_path).await.map_err(convert_store_error)?;
        result.bytes().await.map_err(convert_store_error)
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        Ok(Box::new(AzureBlobFileRead {
            store: Arc::clone(self.resolve_store()?),
            path: self.resolve_object_path(path)?,
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        let object_path = self.resolve_object_path(path)?;
        self.resolve_store()?
            .put(&object_path, PutPayload::from(bs))
            .await
            .map_err(convert_store_error)?;
        Ok(())
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let object_path = self.resolve_object_path(path)?;
        Ok(Box::new(AzureBlobFileWrite(BufWriter::new(
            Arc::clone(self.resolve_store()?),
            object_path,
        ))))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let object_path = self.resolve_object_path(path)?;
        match self.resolve_store()?.delete(&object_path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(convert_store_error(error)),
        }
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let prefix = self.resolve_object_path(path)?;
        let store = self.resolve_store()?;
        // A listing prefix matches whole path segments, so `a/b` never removes `a/bc`.
        let locations = store.list(Some(&prefix)).map_ok(|meta| meta.location).boxed();
        drain_deletions(store.delete_stream(locations)).await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
        let store = self.resolve_store()?;
        let mut batches = paths.ready_chunks(DELETE_BATCH_SIZE);
        while let Some(batch) = batches.next().await {
            // Resolved before any deletion of the batch is sent, so a foreign
            // location fails the call as invalid rather than as a store fault.
            let object_paths = batch
                .iter()
                .map(|path| self.resolve_object_path(path).map(Ok))
                .collect::<Result<Vec<_>>>()?;
            drain_deletions(store.delete_stream(futures::stream::iter(object_paths).boxed())).await?;
        }
        Ok(())
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

/// Await every outcome of a store deletion stream, treating an absent object as deleted.
async fn drain_deletions(outcomes: BoxStream<'static, object_store::Result<Path>>) -> Result<()> {
    outcomes
        .map(|outcome| match outcome {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(convert_store_error(error)),
        })
        .try_collect()
        .await
}

/// Ranged reads of one blob.
struct AzureBlobFileRead {
    store: Arc<dyn ObjectStore>,
    path: Path,
}

#[async_trait]
impl FileRead for AzureBlobFileRead {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        self.store.get_range(&self.path, range).await.map_err(convert_store_error)
    }
}

/// Buffered write of one blob: a single upload when it fits the buffer, a
/// multipart upload otherwise. Nothing is visible until [`FileWrite::close`].
struct AzureBlobFileWrite(BufWriter);

#[async_trait]
impl FileWrite for AzureBlobFileWrite {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        self.0.put(bs).await.map_err(convert_store_error)
    }

    async fn close(&mut self) -> Result<()> {
        self.0.shutdown().await.map_err(|error| {
            iceberg::Error::new(ErrorKind::Unexpected, "failed to close Azure blob").with_source(error)
        })
    }
}

/// Iceberg [`StorageFactory`] handing every `FileIO` the one
/// [`AzureBlobTableStorage`] it was built with, so all tables of a catalog
/// share a single client. The `FileIO` properties are not consulted.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AzureBlobTableStorageFactory {
    storage: AzureBlobTableStorage,
}

impl AzureBlobTableStorageFactory {
    /// Build a factory over `storage`.
    pub(crate) const fn new(storage: AzureBlobTableStorage) -> Self {
        Self { storage }
    }
}

#[typetag::serde(name = "IcegateCatalogAzureBlobTableStorageFactory")]
impl StorageFactory for AzureBlobTableStorageFactory {
    fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(self.storage.clone()))
    }
}

#[cfg(test)]
mod tests {
    use iceberg::io::FileIOBuilder;
    use object_store::memory::InMemory;

    use super::*;

    const CONTAINER: &str = "icegate";
    const LOCATION_ROOT: &str = "abfss://icegate@account.dfs.core.windows.net";

    fn location(key: &str) -> String {
        format!("{LOCATION_ROOT}/{key}")
    }

    fn storage_over(store: &Arc<InMemory>) -> AzureBlobTableStorage {
        let store: Arc<dyn ObjectStore> = store.clone();
        AzureBlobTableStorage::from_store(store, CONTAINER)
    }

    async fn read_object(store: &InMemory, key: &str) -> Option<Bytes> {
        match store.get(&Path::from(key)).await {
            Ok(result) => Some(result.bytes().await.expect("object body")),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(error) => panic!("unexpected store error: {error}"),
        }
    }

    #[tokio::test]
    async fn a_written_file_is_read_back_whole_by_range_and_by_metadata() {
        let store = Arc::new(InMemory::new());
        let storage = storage_over(&store);
        let path = location("t/metadata/00001.json");

        storage.write(&path, Bytes::from_static(b"0123456789")).await.expect("write");

        assert_eq!(
            read_object(&store, "t/metadata/00001.json").await,
            Some(Bytes::from_static(b"0123456789")),
            "the abfss location must name the key inside the container",
        );
        assert!(storage.exists(&path).await.expect("exists"));
        assert_eq!(storage.metadata(&path).await.expect("metadata").size, 10);
        assert_eq!(
            storage.read(&path).await.expect("read"),
            Bytes::from_static(b"0123456789")
        );
        let reader = storage.reader(&path).await.expect("reader");
        assert_eq!(reader.read(2..5).await.expect("range"), Bytes::from_static(b"234"));
    }

    #[tokio::test]
    async fn a_writer_publishes_its_chunks_only_on_close() {
        let store = Arc::new(InMemory::new());
        let storage = storage_over(&store);
        let path = location("t/data/part.parquet");

        let mut writer = storage.writer(&path).await.expect("writer");
        writer.write(Bytes::from_static(b"abc")).await.expect("first chunk");
        writer.write(Bytes::from_static(b"def")).await.expect("second chunk");
        assert_eq!(read_object(&store, "t/data/part.parquet").await, None);
        writer.close().await.expect("close");

        assert_eq!(
            read_object(&store, "t/data/part.parquet").await,
            Some(Bytes::from_static(b"abcdef"))
        );
    }

    #[tokio::test]
    async fn an_absent_file_does_not_exist_and_has_no_metadata() {
        let storage = storage_over(&Arc::new(InMemory::new()));
        let path = location("t/metadata/absent.json");

        assert!(!storage.exists(&path).await.expect("exists"));
        assert!(storage.metadata(&path).await.is_err());
        assert!(storage.read(&path).await.is_err());
    }

    #[tokio::test]
    async fn deleting_removes_the_file_and_tolerates_an_absent_one() {
        let store = Arc::new(InMemory::new());
        let storage = storage_over(&store);
        let path = location("t/metadata/00001.json");
        storage.write(&path, Bytes::from_static(b"x")).await.expect("write");

        storage.delete(&path).await.expect("delete");
        storage.delete(&path).await.expect("delete of an absent file");

        assert_eq!(read_object(&store, "t/metadata/00001.json").await, None);
    }

    #[tokio::test]
    async fn deleting_a_prefix_removes_only_whole_segments_under_it() {
        let store = Arc::new(InMemory::new());
        let storage = storage_over(&store);
        for key in ["t/a/1.json", "t/a/b/2.json", "t/ab/3.json"] {
            storage.write(&location(key), Bytes::from_static(b"x")).await.expect("write");
        }

        storage.delete_prefix(&location("t/a")).await.expect("delete prefix");

        assert_eq!(read_object(&store, "t/a/1.json").await, None);
        assert_eq!(read_object(&store, "t/a/b/2.json").await, None);
        assert_eq!(
            read_object(&store, "t/ab/3.json").await,
            Some(Bytes::from_static(b"x")),
            "a sibling sharing the prefix text must survive",
        );
    }

    #[tokio::test]
    async fn deleting_a_stream_removes_every_listed_file_across_batches() {
        let store = Arc::new(InMemory::new());
        let storage = storage_over(&store);
        let count = DELETE_BATCH_SIZE + 1;
        let paths: Vec<String> = (0..count).map(|index| location(&format!("t/f{index}.json"))).collect();
        for path in &paths {
            storage.write(path, Bytes::from_static(b"x")).await.expect("write");
        }
        storage
            .write(&location("t/kept.json"), Bytes::from_static(b"x"))
            .await
            .expect("write");

        storage
            .delete_stream(futures::stream::iter(paths).boxed())
            .await
            .expect("delete stream");

        let remaining: Vec<String> = store
            .list(None)
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .expect("list");
        assert_eq!(remaining, vec!["t/kept.json".to_string()]);
    }

    #[tokio::test]
    async fn a_location_outside_the_container_is_refused_as_invalid() {
        let storage = storage_over(&Arc::new(InMemory::new()));

        for path in [
            "abfss://other@account.dfs.core.windows.net/t/a.json",
            "s3://other/t/a.json",
            "gs://icegate/t/a.json",
            "abfss://icegate@account.dfs.core.windows.net/",
        ] {
            let error = storage
                .write(path, Bytes::from_static(b"x"))
                .await
                .expect_err("foreign location must fail");
            assert_eq!(error.kind(), ErrorKind::DataInvalid, "{path}");
        }
        let error = storage
            .delete_stream(futures::stream::iter(vec!["s3://other/t/a.json".to_string()]).boxed())
            .await
            .expect_err("foreign location in a delete stream must fail");
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
    }

    /// The client carries the account key, so it never crosses a
    /// serialization boundary, and a storage rebuilt from the serialized form
    /// must refuse to act rather than run without credentials.
    #[tokio::test]
    async fn a_deserialized_storage_keeps_its_container_and_refuses_io() {
        let storage = storage_over(&Arc::new(InMemory::new()));

        let serialized = serde_json::to_string(&storage).expect("serialize");
        let restored: AzureBlobTableStorage = serde_json::from_str(&serialized).expect("deserialize");

        assert_eq!(serialized, r#"{"container":"icegate"}"#);
        let error = restored
            .exists(&location("t/a.json"))
            .await
            .expect_err("a storage without a client must refuse I/O");
        assert_eq!(error.kind(), ErrorKind::Unexpected);
    }

    #[tokio::test]
    async fn a_file_io_from_the_factory_reaches_the_shared_store() {
        let store = Arc::new(InMemory::new());
        let file_io = FileIOBuilder::new(Arc::new(AzureBlobTableStorageFactory::new(storage_over(&store))))
            .with_prop("warehouse", LOCATION_ROOT)
            .build();

        file_io
            .new_output(location("t/metadata/00001.json"))
            .expect("output")
            .write(Bytes::from_static(b"{}"))
            .await
            .expect("write");

        assert_eq!(
            read_object(&store, "t/metadata/00001.json").await,
            Some(Bytes::from_static(b"{}"))
        );
    }
}
