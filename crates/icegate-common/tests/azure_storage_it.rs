//! Object stores and the Iceberg catalog over Azure Blob Storage, against the
//! Azurite emulator.
//!
//! What only this layer covers is the Blob service's own behaviour behind the
//! stores IceGate builds for an Azure backend: the conditional create the WAL
//! and the catalog root depend on, and an `abfss://` location reaching the same
//! objects as the `s3://` form of the same container.
//!
//! Requires Docker:
//!
//! ```text
//! cargo test -p icegate-common --test azure_storage_it
//! ```
#![allow(clippy::expect_used)]

use std::collections::HashMap;

use bytes::Bytes;
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use icegate_common::catalog::{CatalogBackend, CatalogBuilder, CatalogConfig, IoHandle};
use icegate_common::schema::{logs_partition_spec, logs_schema, logs_sort_order};
use icegate_common::storage::{OperatorRegistry, StorageBackend, StorageLayersConfig};
use icegate_common::testing::{AZURITE_ACCOUNT_KEY, AZURITE_ACCOUNT_NAME, AzuriteTestContainer};
use object_store::path::Path;
use object_store::{ObjectStore as _, ObjectStoreExt as _, PutMode, PutOptions, PutPayload};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Start Azurite and create a container unique to the calling test.
async fn start_container() -> (AzuriteTestContainer, String) {
    let azurite = AzuriteTestContainer::start().await.expect("start Azurite");
    let container_name = format!("c{}", Uuid::new_v4().simple());
    azurite.create_container(&container_name).await.expect("create blob container");
    (azurite, container_name)
}

fn registry(azurite: &AzuriteTestContainer) -> OperatorRegistry {
    OperatorRegistry::new(
        &StorageLayersConfig::default(),
        Some(&StorageBackend::Azure(azurite.backend_config())),
    )
}

/// A key written through the `s3://` form of a container is read back through
/// its `abfss://` form: both name the same container of the configured account,
/// whatever host the `abfss://` URI carries.
#[tokio::test]
async fn an_abfss_location_reads_what_the_s3_location_of_the_container_wrote() {
    let (azurite, container_name) = start_container().await;
    let registry = registry(&azurite);
    let (s3_store, s3_prefix) = registry
        .resolve_object_store(&format!("s3://{container_name}/wal"))
        .expect("store of the s3 location");
    let (abfss_store, abfss_prefix) = registry
        .resolve_object_store(&format!(
            "abfss://{container_name}@{AZURITE_ACCOUNT_NAME}.dfs.core.windows.net/wal"
        ))
        .expect("store of the abfss location");
    assert_eq!(s3_prefix, "wal");
    assert_eq!(abfss_prefix, "wal");

    let key = Path::from("wal/logs/00000000000000000000.parquet");
    s3_store
        .put(&key, PutPayload::from_static(b"segment"))
        .await
        .expect("write through the s3 location");
    let read_back = abfss_store
        .get(&key)
        .await
        .expect("read through the abfss location")
        .bytes()
        .await
        .expect("object body");

    assert_eq!(read_back, Bytes::from_static(b"segment"));
}

/// The WAL claims an offset by creating its segment only if absent, so a second
/// create of the same key must fail as already existing and keep the first body.
#[tokio::test]
async fn a_second_conditional_create_of_one_key_is_refused_and_keeps_the_first_body() {
    let (azurite, container_name) = start_container().await;
    let (store, _) = registry(&azurite)
        .resolve_object_store(&format!("s3://{container_name}/wal"))
        .expect("store");
    let key = Path::from("wal/logs/00000000000000000000.parquet");
    let create = PutOptions::from(PutMode::Create);

    store
        .put_opts(&key, PutPayload::from_static(b"first"), create.clone())
        .await
        .expect("first create");
    let second = store.put_opts(&key, PutPayload::from_static(b"second"), create).await;

    assert!(
        matches!(second, Err(object_store::Error::AlreadyExists { .. })),
        "the second create must be refused as already existing, got {second:?}"
    );
    let body = store.get(&key).await.expect("read the key").bytes().await.expect("object body");
    assert_eq!(body, Bytes::from_static(b"first"));
}

/// The catalog config of an S3 catalog whose root and table files live in
/// `container_name` of the emulator's account.
fn azure_catalog_config(azurite: &AzuriteTestContainer, container_name: &str) -> CatalogConfig {
    CatalogConfig {
        backend: CatalogBackend::S3 {
            warehouse: "catalog".to_string(),
        },
        warehouse: container_name.to_string(),
        properties: HashMap::from([
            ("bucket".to_string(), container_name.to_string()),
            ("azure.endpoint".to_string(), azurite.endpoint().to_string()),
            ("azure.account-name".to_string(), AZURITE_ACCOUNT_NAME.to_string()),
            ("azure.account-key".to_string(), AZURITE_ACCOUNT_KEY.to_string()),
        ]),
        cache: None,
    }
}

async fn build_azure_catalog(azurite: &AzuriteTestContainer, container_name: &str) -> std::sync::Arc<dyn Catalog> {
    let backend = StorageBackend::Azure(azurite.backend_config());
    let io = IoHandle::from_config(None, Some(&backend)).await.expect("io handle");
    CatalogBuilder::from_config(
        &azure_catalog_config(azurite, container_name),
        &io,
        CancellationToken::new(),
    )
    .await
    .expect("catalog over Azure")
}

/// A table created through one catalog is loaded by a second catalog built over
/// the same container: the root and the table metadata are persisted in the
/// Blob service, not held by the catalog that wrote them.
#[tokio::test]
async fn a_table_created_in_an_azure_catalog_is_loaded_by_another_catalog_over_it() {
    let (azurite, container_name) = start_container().await;
    let writer = build_azure_catalog(&azurite, &container_name).await;
    let namespace = NamespaceIdent::new("icegate".to_string());
    writer
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("create namespace");
    let schema = logs_schema().expect("logs schema");
    let partition_spec = logs_partition_spec(&schema).expect("logs partition spec");
    let sort_order = logs_sort_order(&schema).expect("logs sort order");
    writer
        .create_table(
            &namespace,
            TableCreation::builder()
                .name("logs".to_string())
                .schema(schema)
                .partition_spec(partition_spec.into_unbound())
                .sort_order(sort_order)
                .build(),
        )
        .await
        .expect("create logs table");

    let reader = build_azure_catalog(&azurite, &container_name).await;
    let table = reader
        .load_table(&TableIdent::new(namespace, "logs".to_string()))
        .await
        .expect("load the table through another catalog");

    assert!(
        table
            .metadata_location()
            .is_some_and(|location| location.contains(&container_name)),
        "the table metadata must live in the container, got {:?}",
        table.metadata_location()
    );
}

/// Two catalogs creating one namespace at once both go through the root's
/// conditional write: exactly one create succeeds, and the namespace exists
/// once afterwards.
#[tokio::test]
async fn concurrent_creates_of_one_namespace_over_azure_admit_exactly_one() {
    let (azurite, container_name) = start_container().await;
    let first = build_azure_catalog(&azurite, &container_name).await;
    let second = build_azure_catalog(&azurite, &container_name).await;
    let namespace = NamespaceIdent::new("icegate".to_string());

    let (first_create, second_create) = tokio::join!(
        first.create_namespace(&namespace, HashMap::new()),
        second.create_namespace(&namespace, HashMap::new()),
    );

    assert_eq!(
        usize::from(first_create.is_ok()) + usize::from(second_create.is_ok()),
        1,
        "exactly one create must win: {first_create:?} / {second_create:?}"
    );
    let namespaces = build_azure_catalog(&azurite, &container_name)
        .await
        .list_namespaces(None)
        .await
        .expect("list namespaces");
    assert_eq!(namespaces, vec![namespace]);
}
