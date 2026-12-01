//! The catalog reader over a memory catalog holding one committed logs snapshot.

// Test setup `expect`s on steps that cannot fail in a healthy run.
#![allow(clippy::expect_used)]

mod support;

use std::sync::Arc;

use iceberg::spec::Literal;
use iceberg::table::Table;
use iceberg::{NamespaceIdent, TableIdent};
use icegate_common::{ICEGATE_NAMESPACE, LOGS_TABLE, OPERATIONS_TABLE, WAL_SIGNALS, icegate_table_ident};
use icegate_console::catalog::{CatalogReader, TableRow};
use icegate_console::error::ConsoleError;
use support::{TENANT_A_ROWS, TENANT_B_ROWS};

/// A catalog with one commit of both tenants' rows to `logs`.
struct World {
    reader: CatalogReader,
    table: Table,
    snapshot_id: i64,
    file_count: usize,
    catalog: support::CatalogFixture,
}

impl World {
    async fn start() -> Self {
        let fixture = support::build_catalog().await.expect("catalog fixture");
        let committed = support::commit_two_tenant_logs(&fixture.catalog)
            .await
            .expect("commit logs rows");
        let reader = CatalogReader::new(Arc::clone(&fixture.catalog));
        let table = reader
            .load_table(&icegate_table_ident(LOGS_TABLE))
            .await
            .expect("load logs table");
        Self {
            reader,
            table,
            snapshot_id: committed.snapshot_id,
            file_count: committed.file_count,
            catalog: fixture,
        }
    }
}

/// The table a listing row names, whichever way its read went.
const fn identify_row(row: &TableRow) -> &TableIdent {
    match row {
        Ok(listing) => &listing.ident,
        Err(table) => &table.ident,
    }
}

#[tokio::test]
async fn catalog_lists_the_table_with_its_snapshot() {
    let world = World::start().await;

    let rows = world.reader.list_tables().await.expect("list tables");

    let logs = rows
        .iter()
        .find_map(|row| {
            row.as_ref()
                .ok()
                .filter(|listing| listing.ident == icegate_table_ident(LOGS_TABLE))
        })
        .expect("logs is listed");
    assert_eq!(logs.ident.namespace.to_url_string(), ICEGATE_NAMESPACE);
    assert_eq!(logs.snapshot_count, 1);
    assert_eq!(logs.current_snapshot_id, Some(world.snapshot_id));
    let idents: Vec<_> = rows.iter().map(identify_row).collect();
    assert!(idents.is_sorted(), "listing is sorted by ident: {idents:?}");
}

#[tokio::test]
async fn catalog_lists_a_table_that_cannot_be_loaded_as_its_own_error_row() {
    let world = World::start().await;
    let broken = icegate_table_ident(OPERATIONS_TABLE);
    support::delete_table_metadata(&world.catalog.catalog, &broken)
        .await
        .expect("delete operations metadata");

    let rows = world
        .reader
        .list_tables()
        .await
        .expect("one broken table does not fail the list");

    // Every signal table still has its row; only the broken one is an error.
    assert_eq!(rows.len(), WAL_SIGNALS.len());
    let failed: Vec<_> = rows.iter().filter_map(|row| row.as_ref().err()).collect();
    assert_eq!(failed.len(), 1, "{rows:?}");
    assert_eq!(failed[0].ident, broken);
    assert!(!failed[0].reason.is_empty());
    let mut readable: Vec<_> = rows
        .iter()
        .filter_map(|row| row.as_ref().ok())
        .map(|listing| listing.ident.name.clone())
        .collect();
    readable.sort();
    let mut expected: Vec<_> = WAL_SIGNALS
        .iter()
        .filter(|signal| signal.table != OPERATIONS_TABLE)
        .map(|signal| signal.table.to_string())
        .collect();
    expected.sort();
    assert_eq!(readable, expected);
}

#[tokio::test]
async fn catalog_walks_into_a_nested_namespace() {
    let world = World::start().await;
    let nested = support::create_nested_table(&world.catalog.catalog)
        .await
        .expect("nested table");

    let rows = world.reader.list_tables().await.expect("list tables");

    let listed = rows
        .iter()
        .find_map(|row| row.as_ref().ok().filter(|listing| listing.ident == nested))
        .expect("the nested table is listed");
    assert_eq!(
        listed.ident.namespace,
        NamespaceIdent::from_strs([ICEGATE_NAMESPACE, "sub"]).expect("namespace")
    );
    assert_eq!(listed.ident.name, "50%41 x");
}

#[tokio::test]
async fn snapshot_manifest_list_counts_added_files() {
    let world = World::start().await;

    let (snapshot, manifests) = world
        .reader
        .load_snapshot_manifests(&world.table, world.snapshot_id)
        .await
        .expect("load manifest list");

    assert_eq!(snapshot.snapshot_id(), world.snapshot_id);
    let [manifest] = manifests.entries() else {
        panic!("one data manifest expected, got {}", manifests.entries().len());
    };
    assert!(world.file_count >= 2, "one file per tenant partition");
    assert_eq!(manifest.added_files_count, u32::try_from(world.file_count).ok());
}

#[tokio::test]
async fn manifest_entries_split_tenants_into_partitions() {
    let world = World::start().await;

    let (_, manifest) = world
        .reader
        .load_manifest(&world.table, world.snapshot_id, 0)
        .await
        .expect("load manifest");

    let mut tenants_by_rows: Vec<(u64, Option<Literal>)> = manifest
        .entries()
        .iter()
        .map(|entry| {
            // The tenant is the first partition field: `tenant_id` identity.
            (
                entry.record_count(),
                entry.data_file().partition().fields().first().cloned().flatten(),
            )
        })
        .collect();
    tenants_by_rows.sort_by_key(|(rows, _)| std::cmp::Reverse(*rows));
    assert_eq!(
        tenants_by_rows,
        vec![
            (u64::from(TENANT_A_ROWS), Some(Literal::string("tenant-a"))),
            (u64::from(TENANT_B_ROWS), Some(Literal::string("tenant-b"))),
        ]
    );
}

#[tokio::test]
async fn data_file_footer_matches_its_entry() {
    let world = World::start().await;
    let (_, manifest) = world
        .reader
        .load_manifest(&world.table, world.snapshot_id, 0)
        .await
        .expect("load manifest");

    let mut rows_by_tenant = Vec::new();
    for entry_index in 0..manifest.entries().len() {
        let detail = world
            .reader
            .load_data_file(&world.table, world.snapshot_id, 0, entry_index)
            .await
            .expect("load data file");
        let footer = detail
            .footer
            .expect("the data file's footer reads")
            .expect("a Parquet file has a footer");
        let tenant = detail.entry.data_file().partition().fields().first().cloned().flatten();
        rows_by_tenant.push((tenant, footer.num_rows));
        assert_eq!(detail.schema, *world.table.metadata().current_schema());
        assert_eq!(
            detail.partition_spec.spec_id(),
            world.table.metadata().default_partition_spec().spec_id()
        );
    }

    rows_by_tenant.sort_by_key(|(_, rows)| std::cmp::Reverse(*rows));
    assert_eq!(
        rows_by_tenant,
        vec![
            (Some(Literal::string("tenant-a")), i64::from(TENANT_A_ROWS)),
            (Some(Literal::string("tenant-b")), i64::from(TENANT_B_ROWS)),
        ]
    );
}

#[tokio::test]
async fn unknown_snapshot_and_indexes_are_not_found() {
    let world = World::start().await;
    let missing_table = iceberg::TableIdent::from_strs([ICEGATE_NAMESPACE, "absent"]).expect("ident");

    let snapshot = world.reader.load_snapshot_manifests(&world.table, 1).await;
    let manifest = world.reader.load_manifest(&world.table, world.snapshot_id, 9).await;
    let entry = world.reader.load_data_file(&world.table, world.snapshot_id, 0, 99).await;
    let table = world.reader.load_table(&missing_table).await;

    assert!(matches!(snapshot, Err(ConsoleError::NotFound { .. })));
    assert!(matches!(manifest, Err(ConsoleError::NotFound { .. })));
    assert!(matches!(entry, Err(ConsoleError::NotFound { .. })));
    assert!(matches!(table, Err(ConsoleError::NotFound { .. })));
}
