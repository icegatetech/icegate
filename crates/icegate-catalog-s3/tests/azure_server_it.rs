//! The `CatalogServer` over a catalog root in Azure Blob Storage, against the
//! Azurite emulator: a server configured with an `azure` section serves the
//! tables written to that root over REST, at `abfss://` locations its table
//! `FileIO` reads back.
//!
//! Requires Docker:
//!
//! ```text
//! cargo test -p icegate-catalog-s3 --features rest --test azure_server_it
//! ```
#![allow(clippy::expect_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use iceberg::io::MemoryStorageFactory;
use iceberg::spec::TableMetadata;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder};
use icegate_catalog_s3::api::router;
use icegate_catalog_s3::{
    CatalogServerAzureConfig, CatalogServerConfig, CatalogServerHttpConfig, CatalogServerStorageConfig, S3Catalog,
};
use icegate_common::schema::{logs_partition_spec, logs_schema, logs_sort_order};
use icegate_common::testing::{AZURITE_ACCOUNT_KEY, AZURITE_ACCOUNT_NAME, AzuriteTestContainer};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn server_config(azurite: &AzuriteTestContainer, container: &str) -> CatalogServerConfig {
    CatalogServerConfig {
        http: CatalogServerHttpConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            prefix: None,
            default_page_size: 10,
            max_page_size: 100,
        },
        storage: CatalogServerStorageConfig::Azure(CatalogServerAzureConfig {
            container: container.to_string(),
            endpoint: azurite.endpoint().to_string(),
            account_name: AZURITE_ACCOUNT_NAME.to_string(),
            account_key: AZURITE_ACCOUNT_KEY.to_string(),
            warehouse: "catalog".to_string(),
            codec: "json".to_string(),
        }),
    }
}

/// Serves `app` on an ephemeral port until dropped or stopped.
struct ServerTask {
    base_uri: String,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl ServerTask {
    async fn start(app: axum::Router) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind catalog server");
        let address = listener.local_addr().expect("catalog server address");
        let (shutdown, shutdown_received) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_received.await;
                })
                .await
        });
        tokio::net::TcpStream::connect(address).await.expect("catalog server readiness");
        Self {
            base_uri: format!("http://{address}"),
            shutdown: Some(shutdown),
            task: Some(task),
        }
    }

    async fn stop(mut self) {
        self.shutdown
            .take()
            .expect("shutdown sender")
            .send(())
            .expect("shutdown receiver");
        tokio::time::timeout(Duration::from_secs(5), self.task.take().expect("server task"))
            .await
            .expect("server shutdown timeout")
            .expect("server task")
            .expect("server result");
    }
}

impl Drop for ServerTask {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }
}

#[tokio::test]
async fn an_azure_server_serves_a_table_whose_metadata_its_file_io_reads_back() {
    let azurite = AzuriteTestContainer::start().await.expect("start Azurite");
    let container = format!("c{}", Uuid::new_v4().simple());
    azurite.create_container(&container).await.expect("create blob container");
    let config = server_config(&azurite, &container);
    config.validate().expect("valid azure server config");
    let warehouse_uri = config.warehouse_uri().expect("warehouse uri");
    assert_eq!(
        warehouse_uri,
        format!("abfss://{container}@{AZURITE_ACCOUNT_NAME}.dfs.core.windows.net/catalog")
    );

    let catalog = Arc::new(
        S3Catalog::new(
            &config.to_s3_catalog_config().expect("catalog config"),
            config.build_file_io().expect("table file io"),
            CancellationToken::new(),
        )
        .expect("azure catalog"),
    );
    let namespace = NamespaceIdent::new("icegate".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("create namespace");
    let schema = logs_schema().expect("logs schema");
    let partition_spec = logs_partition_spec(&schema).expect("logs partition spec");
    let sort_order = logs_sort_order(&schema).expect("logs sort order");
    let created = catalog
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
        .expect("create table");
    let metadata_location = created.metadata_location().expect("metadata location").to_string();
    assert!(
        metadata_location.starts_with(&format!("{warehouse_uri}/")),
        "{metadata_location} must lie under the announced warehouse"
    );

    let server = ServerTask::start(router(catalog, config.to_api_config().expect("api config"))).await;
    let client = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(MemoryStorageFactory))
        .load(
            "catalog",
            HashMap::from([
                (REST_CATALOG_PROP_URI.to_string(), server.base_uri.clone()),
                (REST_CATALOG_PROP_WAREHOUSE.to_string(), warehouse_uri.clone()),
            ]),
        )
        .await
        .expect("REST client");

    let table_ident = TableIdent::new(namespace.clone(), "logs".to_string());
    assert_eq!(
        client.list_tables(&namespace).await.expect("list tables"),
        vec![table_ident.clone()]
    );
    let loaded = client.load_table(&table_ident).await.expect("load table over REST");
    assert_eq!(loaded.metadata_location(), Some(metadata_location.as_str()));
    assert_eq!(loaded.metadata().uuid(), created.metadata().uuid());

    let file_io = config.build_file_io().expect("table file io");
    assert!(file_io.exists(&metadata_location).await.expect("metadata exists"));
    let metadata_bytes = file_io
        .new_input(&metadata_location)
        .expect("metadata input")
        .read()
        .await
        .expect("read metadata through the azure file io");
    let metadata: TableMetadata = serde_json::from_slice(&metadata_bytes).expect("table metadata json");
    assert_eq!(metadata.uuid(), created.metadata().uuid());

    server.stop().await;
}
