//! The drill-down from a snapshot through its manifest list and a manifest to a data file.

use std::collections::BTreeSet;
use std::ops::Range;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::Utc;
use iceberg::spec::{
    DataContentType, Datum, FieldSummary, Manifest, ManifestContentType, ManifestEntryRef, ManifestFile,
    ManifestStatus, PartitionSpec, Schema, SnapshotRef, Struct, StructType, TableMetadata, Type,
};
use iceberg::table::Table;
use iceberg::{ErrorKind, TableIdent};
use icegate_common::WAL_OFFSET_PROPERTY;
use icegate_common::job_baggage::TaskIdentity;
use maud::{Markup, html};

use super::{
    SnapshotRoles, Tab, build_metadata_version_url, build_namespace_ancestor, build_page, build_snapshot_url,
    build_tab_url, build_table_url, display_ident, find_feeding_topic, format_millis, parse_table_ident,
    render_column_reference, render_definition_reference, render_recorded_number, render_recorded_wal_offset,
    render_snapshot_link, render_snapshot_reference,
};
use crate::catalog::read::{DataFileDetail, MetadataVersion, load_manifests};
use crate::catalog::summary::{SummaryMetric, classify_summary_property};
use crate::error::ConsoleError;
use crate::jobs::web::{build_run_resolver_url, format_run_number, render_id};
use crate::parquet_footer::render_footer;
use crate::queue::WalReader;
use crate::queue::read::LINK_CHECK_TIMEOUT;
use crate::queue::web::{build_segment_url, build_topic_url};
use crate::server::AppState;
use crate::shift::{ShiftCommit, ShiftHistory};
use crate::web::format::{
    ABSENT_VALUE, OptionalValue, extract_file_name, format_bytes, format_count, format_hex, format_offset,
    format_signed_bytes, format_timestamp, render_copy_button, render_file_link, render_long_value, render_raw_badge,
};
use crate::web::pagination::{PageQuery, Pager, paginate, render_pager, render_pager_to_anchor};
use crate::web::panel::{
    Ancestor, FIELD_LIST_CLASS, PanelSpec, SECTION_HEADING_CLASS, render_alert, render_empty, render_panel,
};
use crate::web::shell::{Area, respond, respond_error};

/// Answer `GET /catalog/{namespace}/{table}/snapshots/{snapshot_id}?page=N`: the snapshot's
/// whole summary, its manifest list, then the data files of all its manifests, paginated.
pub async fn show_snapshot(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((namespace, name, snapshot_id)): Path<(String, String, i64)>,
    Query(query): Query<PageQuery>,
) -> Response {
    let mut spec = PanelSpec {
        title: format!("Snapshot {snapshot_id} of {}", display_ident(&namespace, &name)),
        read_at: Utc::now(),
        refresh_url: None,
        ancestors: vec![Area::Catalog.to_ancestor()],
    };
    let page = build_page(&state, spec.title.clone());
    let (ident, table_url) = match resolve_table_route(&namespace, &name, &mut spec) {
        Ok(resolved) => resolved,
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };
    let result = async {
        let table = state.catalog.load_table(&ident).await?;
        let (snapshot, manifest_list) = state.catalog.load_snapshot_manifests(&table, snapshot_id).await?;
        // The WAL checks and the manifest reads are independent, so they run concurrently.
        let (wal, data_file_page) = futures::join!(
            read_snapshot_wal(&state.wal, &ident, table.metadata(), &snapshot),
            load_data_file_page(&table, manifest_list.entries(), query.page)
        );
        let snapshot_url = build_snapshot_url(&table_url, snapshot_id);
        let data_files = DataFileListing {
            table_metadata: table.metadata(),
            table_url: &table_url,
            snapshot_url: &snapshot_url,
        };
        Ok::<_, ConsoleError>(html! {
            (render_snapshot_summary(&snapshot, table.metadata(), &table_url, wal.as_ref(), state.jobs.is_some()))
            h2 class=(SECTION_HEADING_CLASS) { "Manifests" }
            (render_manifest_list(manifest_list.entries(), &table, &table_url, &snapshot_url))
            (render_extracted_data_files(&data_file_page, &data_files))
        })
    }
    .await;
    match result {
        Ok(body) => respond(&headers, StatusCode::OK, &page, render_panel(&spec, body)),
        Err(error) => respond_error(&headers, &page, &spec, &error),
    }
}

/// Parses the route's table identifier and adds the namespace's and the table's pages to
/// `spec`'s breadcrumb.
///
/// Returns the identifier and the table page's URL.
///
/// # Errors
///
/// [`ConsoleError::NotFound`] when the namespace segment names no namespace; the breadcrumb
/// then ends at the catalog.
fn resolve_table_route(
    namespace: &str,
    name: &str,
    spec: &mut PanelSpec,
) -> Result<(TableIdent, String), ConsoleError> {
    let ident = parse_table_ident(namespace, name)?;
    let table_url = build_table_url(&ident);
    spec.ancestors.extend([
        build_namespace_ancestor(&ident.namespace),
        Ancestor {
            label: name.to_string(),
            href: table_url.clone(),
        },
    ]);
    Ok((ident, table_url))
}

/// Answer `GET /catalog/{namespace}/{table}/metadata-log/{metadata_file}`: what an earlier
/// metadata file of the table, the one at `metadata_file` in its metadata log, held.
///
/// Its snapshot and definitions are compared with the table as it is now: each links while the
/// table still holds it.
pub async fn show_metadata_version(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((namespace, name, metadata_file)): Path<(String, String, String)>,
) -> Response {
    let mut spec = PanelSpec {
        // The name reads better than the whole location, which the page shows in full.
        title: format!(
            "Metadata file {} of {}",
            extract_file_name(&metadata_file),
            display_ident(&namespace, &name)
        ),
        read_at: Utc::now(),
        refresh_url: None,
        ancestors: vec![Area::Catalog.to_ancestor()],
    };
    let page = build_page(&state, spec.title.clone());
    let (ident, table_url) = match resolve_table_route(&namespace, &name, &mut spec) {
        Ok(resolved) => resolved,
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };
    spec.ancestors.push(Ancestor {
        label: "Metadata log".to_string(),
        href: build_tab_url(&table_url, Tab::MetadataLog),
    });
    let result = async {
        let table = state.catalog.load_table(&ident).await?;
        let version = state.catalog.load_metadata_version(&table, &metadata_file).await?;
        render_metadata_version(&version, table.metadata(), &table_url)
    }
    .await;
    match result {
        Ok(body) => respond(&headers, StatusCode::OK, &page, render_panel(&spec, body)),
        Err(error) => respond_error(&headers, &page, &spec, &error),
    }
}

/// Renders what the earlier metadata file `version` held, against the table's `current`
/// metadata, with links to the files written just before and after it, each by its location.
///
/// # Errors
///
/// [`ConsoleError::Catalog`] when the file's last-updated time is out of range.
fn render_metadata_version(
    version: &MetadataVersion,
    current: &TableMetadata,
    table_url: &str,
) -> Result<Markup, ConsoleError> {
    let held = &version.metadata;
    let last_updated = held.last_updated_timestamp()?;
    let log = current.metadata_log();
    let previous = version.position.checked_sub(1).and_then(|position| log.get(position));
    let next = log.get(version.position + 1);
    Ok(html! {
        dl class=(FIELD_LIST_CLASS) {
            dt { "Metadata file" }
            dd class="font-mono break-all" {
                (version.entry.metadata_file) (render_copy_button(&version.entry.metadata_file, "metadata file path"))
            }
            dt { "Written" }
            dd { (format_millis(version.entry.timestamp_ms)) }
            dt { "Format version" }
            dd { (held.format_version().to_string()) }
            dt { "Last updated" }
            dd { (format_timestamp(last_updated)) }
            dt { "Current snapshot" }
            dd {
                @if let Some(snapshot_id) = held.current_snapshot_id() {
                    (render_snapshot_reference(current, table_url, snapshot_id))
                } @else {
                    "no snapshot"
                }
            }
            dt { "Snapshots" }
            dd { (format_count(held.snapshots().len() as u64)) }
            dt { "Last sequence number" }
            dd { (held.last_sequence_number()) }
            dt { "Current schema" }
            dd {
                (render_definition_reference(
                    table_url,
                    Tab::Schema,
                    held.current_schema_id().into(),
                    current.schema_by_id(held.current_schema_id()).is_some(),
                ))
            }
            dt { "Default partition spec" }
            dd {
                (render_spec_reference(current, table_url, held.default_partition_spec_id()))
            }
            dt { "Default sort order" }
            dd {
                (render_definition_reference(
                    table_url,
                    Tab::SortOrder,
                    held.default_sort_order_id(),
                    current.sort_order_by_id(held.default_sort_order_id()).is_some(),
                ))
            }
            dt { "Previous entry" }
            dd {
                @if let Some(previous) = previous {
                    (render_file_link(
                        &build_metadata_version_url(table_url, &previous.metadata_file),
                        &previous.metadata_file,
                        "metadata file path",
                    ))
                } @else {
                    span class="text-muted-foreground" { "none: the oldest the log keeps" }
                }
            }
            dt { "Next entry" }
            dd {
                @if let Some(next) = next {
                    (render_file_link(
                        &build_metadata_version_url(table_url, &next.metadata_file),
                        &next.metadata_file,
                        "metadata file path",
                    ))
                } @else {
                    a href=(table_url) { "the table's current metadata" }
                }
            }
        }
    })
}

/// What a snapshot page shows of the WAL topic that feeds its table.
struct SnapshotWal {
    /// The topic that feeds the table.
    topic: &'static str,
    /// The run of offsets the snapshot shifted, when it is a shift commit the history bounds.
    run: Option<ShiftCommit>,
    /// Whether the WAL is known to still hold the segment at the offset the snapshot recorded,
    /// the last of its run.
    is_recorded_segment_held: bool,
    /// Whether the WAL is known to still hold the first segment of the run.
    is_first_segment_held: bool,
}

/// Read what the snapshot page shows of the WAL feeding the table `ident`: `None` when no WAL
/// topic feeds it.
///
/// The segments a snapshot names were shifted, so WAL cleanup may have removed them; one `HEAD`
/// for each end of the run, concurrently, says which the page can link. Both are bounded by
/// [`LINK_CHECK_TIMEOUT`], so a stalled store cannot hold the page. A failed check, or one
/// that runs out, counts as not held, which only leaves the offset unlinked.
async fn read_snapshot_wal(
    wal: &WalReader,
    ident: &TableIdent,
    metadata: &TableMetadata,
    snapshot: &SnapshotRef,
) -> Option<SnapshotWal> {
    let topic = find_feeding_topic(ident)?;
    let recorded_offset = snapshot
        .summary()
        .additional_properties
        .get(WAL_OFFSET_PROPERTY)
        .and_then(|recorded| recorded.parse::<u64>().ok());
    let run = ShiftHistory::from_metadata(metadata)
        .find_commit(snapshot.snapshot_id())
        .copied();
    let is_held = |offset: Option<u64>| async move {
        match offset {
            Some(offset) => wal.is_segment_known_held(topic, offset).await,
            None => false,
        }
    };
    let checks = futures::future::join(is_held(recorded_offset), is_held(run.and_then(|run| run.first_offset)));
    let (is_recorded_segment_held, is_first_segment_held) =
        tokio::time::timeout(LINK_CHECK_TIMEOUT, checks).await.unwrap_or((false, false));
    Some(SnapshotWal {
        topic,
        run,
        is_recorded_segment_held,
        is_first_segment_held,
    })
}

/// Renders the run of WAL offsets a shift commit moved, each end linking to its segment while
/// the WAL holds it, and the topic they belong to.
fn render_shifted_run(wal: &SnapshotWal, run: &ShiftCommit) -> Markup {
    let render_end = |offset: u64, is_held: bool| {
        html! {
            @if is_held {
                a class="font-mono" href=(build_segment_url(wal.topic, offset)) { (format_offset(offset)) }
            } @else {
                span class="font-mono" { (format_offset(offset)) }
            }
        }
    };
    html! {
        @if let Some(first_offset) = run.first_offset {
            (render_end(first_offset, wal.is_first_segment_held)) "–"
        } @else {
            "up to "
        }
        (render_end(run.last_offset, wal.is_recorded_segment_held))
        " of " a href=(build_topic_url(wal.topic)) { (wal.topic) }
        @if run.first_offset.is_none() {
            " " span class="text-muted-foreground" { "(where the run began is no longer recorded)" }
        }
    }
}

/// The URL of a manifest's page.
fn build_manifest_url(snapshot_url: &str, manifest_index: usize) -> String {
    format!("{snapshot_url}/manifests/{manifest_index}")
}

/// Renders the snapshot's own fields followed by every summary property, sorted by key.
///
/// The parent and the children link both ways along the table's history, and the schema to its
/// definition, each while the table's `metadata` still holds it. For a table a WAL topic feeds
/// (`wal`), a shift commit shows the run of segments it moved, and the recorded queue offset
/// links to its segment while the WAL holds it and names its topic. A snapshot that names the job
/// task that wrote it links that task's row on its run's page, through a resolver so this page
/// reads no job store; with no jobs section (`has_jobs_section` false) there is no run page to
/// reach, so the task is named as text. A standard count or size is written as every screen writes
/// one, and any other property is shown as recorded.
fn render_snapshot_summary(
    snapshot: &SnapshotRef,
    metadata: &TableMetadata,
    table_url: &str,
    wal: Option<&SnapshotWal>,
    has_jobs_section: bool,
) -> Markup {
    let mut properties: Vec<_> = snapshot.summary().additional_properties.iter().collect();
    properties.sort();
    let mut children: Vec<_> = metadata
        .snapshots()
        .filter(|child| child.parent_snapshot_id() == Some(snapshot.snapshot_id()))
        .collect();
    children.sort_by_key(|child| child.sequence_number());
    html! {
        dl class=(FIELD_LIST_CLASS) {
            dt { "Snapshot" }
            dd {
                span class="font-mono" { (snapshot.snapshot_id()) }
                (render_copy_button(&snapshot.snapshot_id().to_string(), "snapshot id"))
                (SnapshotRoles::from_metadata(metadata).render_badges(snapshot.snapshot_id()))
            }
            dt { "Parent" }
            dd {
                (OptionalValue(snapshot.parent_snapshot_id().map(|parent| render_snapshot_reference(metadata, table_url, parent))))
            }
            dt { "Children" }
            dd {
                @for (position, child) in children.iter().enumerate() {
                    @if position > 0 { ", " }
                    (render_snapshot_link(table_url, child.snapshot_id()))
                }
                @if children.is_empty() { "none" }
            }
            dt { "Sequence number" }
            dd { (snapshot.sequence_number()) }
            dt { "Committed" }
            dd { (format_millis(snapshot.timestamp_ms())) }
            dt { "Operation" }
            dd { (snapshot.summary().operation.as_str()) }
            // A partial or malformed identity names no task; the raw properties below still show it.
            @if let Ok(Some(writer)) = TaskIdentity::read_summary_properties(&snapshot.summary().additional_properties) {
                dt { "Written by" }
                dd class="break-all" {
                    @if has_jobs_section {
                        a href=(build_run_resolver_url(writer.job_code(), writer.iter_num(), writer.task_id())) {
                            (writer.job_code()) " run " (format_run_number(writer.iter_num()))
                        }
                    } @else {
                        (writer.job_code()) " run " (format_run_number(writer.iter_num()))
                    }
                    ", task " (render_id(writer.task_id(), "task id"))
                }
            }
            @if let Some((wal, run)) = wal.and_then(|wal| wal.run.as_ref().map(|run| (wal, run))) {
                dt { "WAL segments" }
                dd { (render_shifted_run(wal, run)) }
            }
            dt { "Schema" }
            dd {
                (OptionalValue(snapshot.schema_id().map(|schema_id| render_definition_reference(
                    table_url,
                    Tab::Schema,
                    schema_id.into(),
                    metadata.schema_by_id(schema_id).is_some(),
                ))))
            }
            dt { "Manifest list" }
            dd class="font-mono break-all" {
                (snapshot.manifest_list()) (render_copy_button(snapshot.manifest_list(), "manifest list path"))
            }
            @for (key, value) in properties {
                dt class="font-mono" { (key) }
                @if key == WAL_OFFSET_PROPERTY {
                    dd class="font-mono break-all" {
                        @if let Some(wal) = wal {
                            (render_recorded_wal_offset(value, wal.topic, |_| wal.is_recorded_segment_held))
                            " in " a href=(build_topic_url(wal.topic)) { (wal.topic) }
                        } @else {
                            (render_recorded_number(value, format_offset))
                        }
                    }
                } @else if let Some(metric) = classify_summary_property(key) {
                    // Written as every screen writes a count or a size; as recorded on hover.
                    dd {
                        span title=(value) {
                            (render_recorded_number(value, match metric {
                                SummaryMetric::Count => format_count,
                                SummaryMetric::Size => format_bytes,
                            }))
                        }
                    }
                } @else {
                    dd class="font-mono break-all" { (value) }
                }
            }
        }
    }
}

/// Renders the manifests of a snapshot, each path linking to the manifest's entries, its spec to
/// the spec's definition and the snapshot that added it to that snapshot's page.
fn render_manifest_list(manifests: &[ManifestFile], table: &Table, table_url: &str, snapshot_url: &str) -> Markup {
    let metadata = table.metadata();
    if manifests.is_empty() {
        return render_empty("no manifests");
    }
    html! {
        div class="table-container" {
            table class="table" {
                thead {
                    tr {
                        th { "#" }
                        th { "File" }
                        th { "Content" }
                        th { "Spec" }
                        th { "Added by" }
                        // Short values under long headings: the headings may take two lines.
                        th class="whitespace-normal" { "Sequence (min)" }
                        th class="whitespace-normal" { "Files +/=/-" }
                        th class="whitespace-normal" { "Rows +/=/-" }
                        th { "Partition summaries" }
                    }
                }
                tbody {
                    @for (index, manifest) in manifests.iter().enumerate() {
                        tr {
                            td { (index) }
                            td class="font-mono" {
                                (render_file_link(
                                    &build_manifest_url(snapshot_url, index),
                                    &manifest.manifest_path,
                                    "manifest path",
                                ))
                            }
                            td { (describe_content(manifest.content)) }
                            td { (render_spec_reference(metadata, table_url, manifest.partition_spec_id)) }
                            td { (render_snapshot_reference(metadata, table_url, manifest.added_snapshot_id)) }
                            td { (manifest.sequence_number) " (" (manifest.min_sequence_number) ")" }
                            td {
                                (OptionalValue(manifest.added_files_count.map(|count| format_count(count.into())))) " / "
                                (OptionalValue(manifest.existing_files_count.map(|count| format_count(count.into())))) " / "
                                (OptionalValue(manifest.deleted_files_count.map(|count| format_count(count.into()))))
                            }
                            td {
                                (OptionalValue(manifest.added_rows_count.map(format_count))) " / "
                                (OptionalValue(manifest.existing_rows_count.map(format_count))) " / "
                                (OptionalValue(manifest.deleted_rows_count.map(format_count)))
                            }
                            td class="whitespace-normal" { (render_partition_summaries(manifest, table)) }
                        }
                    }
                }
            }
        }
    }
}

/// Renders a reference to partition spec `spec_id`, linked while the table's `metadata` holds it.
fn render_spec_reference(metadata: &TableMetadata, table_url: &str, spec_id: i32) -> Markup {
    render_definition_reference(
        table_url,
        Tab::Partitioning,
        spec_id.into(),
        metadata.partition_spec_by_id(spec_id).is_some(),
    )
}

const fn describe_content(content: ManifestContentType) -> &'static str {
    match content {
        ManifestContentType::Data => "data",
        ManifestContentType::Deletes => "deletes",
    }
}

/// Renders a manifest's per-partition-field bounds, decoded with the field's type.
///
/// A spec the table no longer resolves leaves every bound raw: without the type there is nothing
/// to decode against.
fn render_partition_summaries(manifest: &ManifestFile, table: &Table) -> Markup {
    let metadata = table.metadata();
    let spec = metadata.partition_spec_by_id(manifest.partition_spec_id);
    let partition_type = spec.and_then(|spec| spec.partition_type(metadata.current_schema()).ok());
    html! {
        @for (index, summary) in manifest.partitions.iter().flatten().enumerate() {
            @let field = spec.and_then(|spec| spec.fields().get(index));
            @let field_type = partition_type
                .as_ref()
                .and_then(|partition_type| partition_type.fields().get(index))
                .map(|field| field.field_type.as_ref());
            div class="text-sm" {
                span class="font-mono" { (field.map_or_else(|| format!("field {index}"), |field| field.name.clone())) }
                ": "
                (render_bound(summary.lower_bound.as_ref().map(|bound| bound.as_slice()), field_type))
                " .. "
                (render_bound(summary.upper_bound.as_ref().map(|bound| bound.as_slice()), field_type))
                (render_summary_flags(summary))
            }
        }
    }
}

/// Renders whether a field's partitions hold null or not-a-number values.
fn render_summary_flags(summary: &FieldSummary) -> Markup {
    html! {
        @if summary.contains_null { " " span class="badge" data-variant="outline" { "null" } }
        @if summary.contains_nan == Some(true) { " " span class="badge" data-variant="outline" { "NaN" } }
    }
}

/// Renders a serialized bound decoded against `field_type`.
///
/// A bound that does not decode, or has no type to decode against, shows as hex with a `raw`
/// badge, so a wrong decoding is never presented as a value.
fn render_bound(bytes: Option<&[u8]>, field_type: Option<&Type>) -> Markup {
    let Some(bytes) = bytes else {
        return html! { (ABSENT_VALUE) };
    };
    let decoded = field_type
        .and_then(Type::as_primitive_type)
        .and_then(|primitive| Datum::try_from_bytes(bytes, primitive.clone()).ok());
    html! {
        @if let Some(datum) = decoded {
            span class="font-mono" { (render_long_value(&datum.to_human_string())) }
        } @else {
            span class="font-mono" { (render_long_value(&format_hex(bytes))) }
            (render_raw_badge())
        }
    }
}

/// Answer `GET .../snapshots/{snapshot_id}/manifests/{manifest_index}?page=N`: the manifest's
/// entries, paginated.
pub async fn show_manifest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((namespace, name, snapshot_id, manifest_index)): Path<(String, String, i64, usize)>,
    Query(query): Query<PageQuery>,
) -> Response {
    let mut spec = PanelSpec {
        title: format!(
            "Manifest {manifest_index} of snapshot {snapshot_id} of {}",
            display_ident(&namespace, &name)
        ),
        read_at: Utc::now(),
        refresh_url: None,
        ancestors: vec![Area::Catalog.to_ancestor()],
    };
    let page = build_page(&state, spec.title.clone());
    let (ident, table_url) = match resolve_table_route(&namespace, &name, &mut spec) {
        Ok(resolved) => resolved,
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };
    let snapshot_url = build_snapshot_url(&table_url, snapshot_id);
    let manifest_url = build_manifest_url(&snapshot_url, manifest_index);
    spec.ancestors.push(Ancestor {
        label: format!("Snapshot {snapshot_id}"),
        href: snapshot_url,
    });
    let result = async {
        let table = state.catalog.load_table(&ident).await?;
        let (manifest_file, manifest) = state.catalog.load_manifest(&table, snapshot_id, manifest_index).await?;

        let metadata = manifest.metadata();
        let partition_type = metadata.partition_spec().partition_type(metadata.schema())?;
        let (pager, range) = paginate(manifest.entries().len(), query.page);
        let row_context = EntryRowContext {
            table_metadata: table.metadata(),
            table_url: &table_url,
            spec: metadata.partition_spec(),
            partition_type: &partition_type,
            manifest_url: &manifest_url,
        };
        Ok::<_, ConsoleError>(html! {
            dl class=(FIELD_LIST_CLASS) {
                dt { "Path" }
                dd class="font-mono break-all" {
                    (manifest_file.manifest_path) (render_copy_button(&manifest_file.manifest_path, "manifest path"))
                }
                dt { "Content" }
                dd { (describe_content(manifest_file.content)) }
                dt { "Added by snapshot" }
                dd { (render_snapshot_reference(table.metadata(), &table_url, manifest_file.added_snapshot_id)) }
                dt { "Partition spec" }
                dd { (render_spec_reference(table.metadata(), &table_url, manifest_file.partition_spec_id)) }
                dt { "Schema" }
                dd {
                    (render_definition_reference(
                        &table_url,
                        Tab::Schema,
                        metadata.schema_id().into(),
                        table.metadata().schema_by_id(metadata.schema_id()).is_some(),
                    ))
                }
                dt { "Size" }
                dd { (format_signed_bytes(manifest_file.manifest_length)) }
                dt { "Entries" }
                dd { (format_count(manifest.entries().len() as u64)) }
            }
            h2 class=(SECTION_HEADING_CLASS) { "Entries" }
            @if manifest.entries().is_empty() {
                (render_empty("no entries"))
            } @else {
                div class="table-container" {
                    table class="table" {
                        thead {
                            tr { (render_entry_headings()) }
                        }
                        tbody {
                            @for (offset, entry) in manifest.entries()[range.clone()].iter().enumerate() {
                                tr { (render_entry_cells(range.start + offset, entry, &row_context)) }
                            }
                        }
                    }
                }
                (render_pager(&pager, &manifest_url))
            }
        })
    }
    .await;
    match result {
        Ok(body) => respond(&headers, StatusCode::OK, &page, render_panel(&spec, body)),
        Err(error) => respond_error(&headers, &page, &spec, &error),
    }
}

const fn describe_data_content(content: DataContentType) -> &'static str {
    match content {
        DataContentType::Data => "data",
        DataContentType::PositionDeletes => "position deletes",
        DataContentType::EqualityDeletes => "equality deletes",
    }
}

const fn describe_status(status: ManifestStatus) -> &'static str {
    match status {
        ManifestStatus::Added => "added",
        ManifestStatus::Existing => "existing",
        ManifestStatus::Deleted => "deleted",
    }
}

/// The label of the snapshot an entry of `status` names: "Deleted by" for a deleted entry,
/// "Added by" for an added or existing one.
const fn describe_entry_snapshot(status: ManifestStatus) -> &'static str {
    match status {
        ManifestStatus::Added | ManifestStatus::Existing => "Added by snapshot",
        ManifestStatus::Deleted => "Deleted by snapshot",
    }
}

/// Describes the partition tuple as one `name=value` pair per field, each value shown by its
/// transform.
///
/// # Errors
///
/// The mismatch, as text, when the tuple, the spec and the partition type do not hold the same
/// number of fields: pairing them anyway would drop values or name them wrongly.
fn describe_partition(
    partition: &Struct,
    spec: &PartitionSpec,
    partition_type: &StructType,
) -> Result<Vec<String>, String> {
    let (fields, types, values) = (spec.fields(), partition_type.fields(), partition.fields());
    if types.len() != fields.len() || values.len() != fields.len() {
        return Err(format!(
            "{} values and {} types for {} spec fields",
            values.len(),
            types.len(),
            fields.len()
        ));
    }
    Ok(fields
        .iter()
        .zip(types)
        .zip(values)
        .map(|((field, type_field), value)| {
            format!(
                "{}={}",
                field.name,
                field.transform.to_human_string(&type_field.field_type, value.as_ref())
            )
        })
        .collect())
}

/// Renders the partition tuple one pair per line, so a narrow column breaks between pairs before
/// it breaks inside one, or renders why the tuple does not match its spec.
fn render_partition(partition: &Struct, spec: &PartitionSpec, partition_type: &StructType) -> Markup {
    html! {
        @match describe_partition(partition, spec, partition_type) {
            Ok(pairs) => {
                @for pair in &pairs {
                    div { (render_long_value(pair)) }
                }
            }
            Err(mismatch) => {
                span class="badge" data-variant="destructive" { "invalid partition" }
                " " (mismatch)
            }
        }
    }
}

/// Renders one data file's partition tuple under the `spec` its manifest was written with, or
/// says the file is unpartitioned when that spec partitions nothing.
///
/// # Errors
///
/// The spec's error when it does not resolve against `schema`, the table schema the manifest
/// was written with: without a type per field the tuple cannot be described.
fn render_file_partition(partition: &Struct, spec: &PartitionSpec, schema: &Schema) -> Result<Markup, iceberg::Error> {
    if spec.is_unpartitioned() {
        return Ok(html! { "unpartitioned" });
    }
    let partition_type = spec.partition_type(schema)?;
    Ok(render_partition(partition, spec, &partition_type))
}

/// What every entry row of one manifest shares.
struct EntryRowContext<'a> {
    /// The table's metadata, which says whether an entry's snapshot can still be linked.
    table_metadata: &'a TableMetadata,
    /// The table's page URL.
    table_url: &'a str,
    /// The spec the manifest was written with.
    spec: &'a PartitionSpec,
    /// The partition type of `spec`.
    partition_type: &'a StructType,
    /// The manifest's page URL, which each entry's page URL extends.
    manifest_url: &'a str,
}

/// Renders the headings of the cells [`render_entry_cells`] renders, in the same order.
fn render_entry_headings() -> Markup {
    html! {
        th { "#" }
        th { "Status" }
        // An entry's snapshot added the file, or deleted it for a deleted entry: the status
        // beside it says which.
        th { "By snapshot" }
        th class="whitespace-normal" { "Sequence (file)" }
        th { "File" }
        th { "Content" }
        th { "Format" }
        th { "Partition" }
        th { "Records" }
        th { "Size" }
    }
}

/// Renders the cells of one manifest entry, for a row of the manifest's page or of the snapshot's
/// data files; `index` is its position in the manifest, which its page URL uses.
fn render_entry_cells(index: usize, entry: &ManifestEntryRef, context: &EntryRowContext<'_>) -> Markup {
    let EntryRowContext {
        table_metadata,
        table_url,
        spec,
        partition_type,
        manifest_url,
    } = context;
    html! {
        td { (index) }
        td { (describe_status(entry.status())) }
        td {
            (OptionalValue(entry.snapshot_id().map(|id| render_snapshot_reference(table_metadata, table_url, id))))
        }
        td { (OptionalValue(entry.sequence_number())) " (" (OptionalValue(entry.file_sequence_number)) ")" }
        td class="font-mono" {
            (render_file_link(&format!("{manifest_url}/entries/{index}"), entry.file_path(), "data file path"))
        }
        td { (describe_data_content(entry.content_type())) }
        td { (entry.file_format().to_string()) }
        td class="font-mono" { (render_partition(entry.data_file().partition(), spec, partition_type)) }
        td { (format_count(entry.record_count())) }
        td { (format_bytes(entry.file_size_in_bytes())) }
    }
}

/// The fragment id of the snapshot page's data-file list, where its pager's links land.
const DATA_FILES_ANCHOR: &str = "data-files";

/// What the snapshot page's data-file list is rendered with besides its page of entries.
struct DataFileListing<'a> {
    /// The table's metadata, which says whether an entry's snapshot can still be linked.
    table_metadata: &'a TableMetadata,
    /// The table's page URL.
    table_url: &'a str,
    /// The snapshot's page URL, which each manifest's page URL and the pager extend.
    snapshot_url: &'a str,
}

/// One page of the snapshot's data-file list: where it sits in the list, and the manifests it
/// reaches.
struct DataFilePage {
    /// The page's position among the list's pages.
    pager: Pager,
    /// Entries across every manifest of the snapshot.
    total_entries: usize,
    /// Each manifest the page reaches, in list order: its index in the manifest list, the range
    /// of its own entries on the page, and the manifest as read.
    sections: Vec<(usize, Range<usize>, Manifest)>,
}

/// Each manifest's entry count as `manifest_files`, a manifest list, records it: its added,
/// existing and deleted files. `None` when any manifest leaves a count out, so the caller falls
/// back to reading every manifest.
fn count_listed_entries(manifest_files: &[ManifestFile]) -> Option<Vec<usize>> {
    manifest_files
        .iter()
        .map(|manifest| {
            let files = u64::from(manifest.added_files_count?)
                + u64::from(manifest.existing_files_count?)
                + u64::from(manifest.deleted_files_count?);
            usize::try_from(files).ok()
        })
        .collect()
}

/// Where page `requested_page` falls in a list of manifests holding `entry_counts` entries each:
/// the page's position, the list's total, and the manifests the page reaches with their ranges,
/// as [`locate_page_entries`] gives them.
fn locate_data_file_page(
    entry_counts: &[usize],
    requested_page: Option<usize>,
) -> (Pager, usize, Vec<(usize, Range<usize>)>) {
    let total_entries = entry_counts.iter().sum();
    let (pager, range) = paginate(total_entries, requested_page);
    (
        pager,
        total_entries,
        locate_page_entries(entry_counts.iter().copied(), range),
    )
}

/// The `manifests` that `located`, ascending by index as [`locate_page_entries`] gives it,
/// names, each with its index and the range of its entries on the page.
fn select_located_manifests<M>(
    manifests: impl IntoIterator<Item = M>,
    located: Vec<(usize, Range<usize>)>,
) -> Vec<(usize, Range<usize>, M)> {
    // Both run in list order, so each located manifest is met in turn.
    let mut located = located.into_iter().peekable();
    manifests
        .into_iter()
        .enumerate()
        .filter_map(|(index, manifest)| {
            located
                .next_if(|(located_index, _)| *located_index == index)
                .map(|(_, range)| (index, range, manifest))
        })
        .collect()
}

/// Read page `requested_page` of the entries of `manifest_files`, taken in list order.
///
/// When the list counts every manifest's entries, the page is located from those counts and
/// only the manifests it reaches are read, so a page costs its own manifests, not the
/// snapshot's. When any count is absent, every manifest is read to count its entries.
///
/// # Errors
///
/// [`ConsoleError::Catalog`] when a manifest the page needs cannot be read, or holds another
/// number of entries than the list counts for it: a page located by a wrong count would show
/// the wrong entries.
async fn load_data_file_page(
    table: &Table,
    manifest_files: &[ManifestFile],
    requested_page: Option<usize>,
) -> Result<DataFilePage, ConsoleError> {
    let Some(entry_counts) = count_listed_entries(manifest_files) else {
        let manifests = load_manifests(table, manifest_files).await?;
        let entry_counts: Vec<usize> = manifests.iter().map(|manifest| manifest.entries().len()).collect();
        let (pager, total_entries, located) = locate_data_file_page(&entry_counts, requested_page);
        return Ok(DataFilePage {
            pager,
            total_entries,
            sections: select_located_manifests(manifests, located),
        });
    };
    let (pager, total_entries, located) = locate_data_file_page(&entry_counts, requested_page);
    let manifests = load_manifests(table, located.iter().map(|(index, _)| &manifest_files[*index])).await?;
    let sections = located
        .into_iter()
        .zip(manifests)
        .map(|((index, range), manifest)| {
            let listed = entry_counts[index];
            if manifest.entries().len() == listed {
                Ok((index, range, manifest))
            } else {
                Err(ConsoleError::Catalog(iceberg::Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "manifest {index} holds {} entries, the manifest list counts {listed}",
                        manifest.entries().len()
                    ),
                )))
            }
        })
        .collect::<Result<_, _>>()?;
    Ok(DataFilePage {
        pager,
        total_entries,
        sections,
    })
}

/// Renders the snapshot's data-file list, one page of every entry of every manifest, manifest
/// by manifest and each in its own order, under a heading marked `extracted`.
///
/// The snapshot stores no such list: the console gathers it from the manifests, so the mark
/// keeps it from being taken for a field of the snapshot. When a manifest the page needs could
/// not be read the list is replaced by why, and the rest of the page stands.
fn render_extracted_data_files(page: &Result<DataFilePage, ConsoleError>, listing: &DataFileListing<'_>) -> Markup {
    let list = page
        .as_ref()
        .map_err(ToString::to_string)
        .and_then(|page| render_data_file_list(page, listing).map_err(|error| error.to_string()));
    html! {
        h2 class=(SECTION_HEADING_CLASS) id=(DATA_FILES_ANCHOR) {
            "Data files "
            span class="badge" data-variant="outline" data-tooltip="Gathered by the console, not stored in the snapshot" {
                "extracted"
            }
        }
        @match list {
            Ok(list) => (list),
            Err(reason) => (render_alert(&format!("the data files could not be gathered: {reason}"))),
        }
    }
}

/// Renders `page` of the snapshot's data-file list, each row led by its manifest.
///
/// # Errors
///
/// [`iceberg::Error`] when a manifest on the page names a partition spec its own schema cannot
/// type, as the manifest's page reports it.
fn render_data_file_list(page: &DataFilePage, listing: &DataFileListing<'_>) -> Result<Markup, iceberg::Error> {
    let mut sections = Vec::with_capacity(page.sections.len());
    for (manifest_index, entry_range, manifest) in &page.sections {
        let metadata = manifest.metadata();
        let partition_type = metadata.partition_spec().partition_type(metadata.schema())?;
        sections.push((*manifest_index, entry_range, manifest, partition_type));
    }
    Ok(html! {
        p class="mb-2 text-sm text-muted-foreground" {
            "Entries gathered from every manifest above: " (format_count(page.total_entries as u64)) "."
        }
        @if page.total_entries == 0 {
            (render_empty("no entries"))
        } @else {
            div class="table-container" data-pin-first-column {
                table class="table" {
                    thead {
                        tr { th { "Manifest" } (render_entry_headings()) }
                    }
                    tbody {
                        @for (manifest_index, entry_range, manifest, partition_type) in &sections {
                            @let manifest_url = build_manifest_url(listing.snapshot_url, *manifest_index);
                            @let context = EntryRowContext {
                                table_metadata: listing.table_metadata,
                                table_url: listing.table_url,
                                spec: manifest.metadata().partition_spec(),
                                partition_type,
                                manifest_url: &manifest_url,
                            };
                            @for index in (*entry_range).clone() {
                                tr {
                                    td { a href=(manifest_url) { (manifest_index) } }
                                    (render_entry_cells(index, &manifest.entries()[index], &context))
                                }
                            }
                        }
                    }
                }
            }
            (render_pager_to_anchor(&page.pager, listing.snapshot_url, DATA_FILES_ANCHOR))
        }
    })
}

/// Where `page`, a range over the entries of several manifests taken in order, falls: for each
/// manifest it reaches, the manifest's index and the range of its own entries on the page.
/// `entry_counts` gives each manifest's number of entries.
///
/// Walks the manifests, not the entries, so a late page costs no more than the first.
fn locate_page_entries(entry_counts: impl Iterator<Item = usize>, page: Range<usize>) -> Vec<(usize, Range<usize>)> {
    let mut first_entry = 0;
    let mut located = Vec::new();
    for (manifest_index, count) in entry_counts.enumerate() {
        if first_entry >= page.end {
            break;
        }
        let start = page.start.saturating_sub(first_entry).min(count);
        let end = page.end.saturating_sub(first_entry).min(count);
        if start < end {
            located.push((manifest_index, start..end));
        }
        first_entry += count;
    }
    located
}

/// Answer `GET .../manifests/{manifest_index}/entries/{entry_index}`: the data file as the
/// manifest records it, then the file's own Parquet footer, or why it could not be read.
pub async fn show_data_file(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((namespace, name, snapshot_id, manifest_index, entry_index)): Path<(String, String, i64, usize, usize)>,
) -> Response {
    let mut spec = PanelSpec {
        title: format!("Data file {entry_index} of {}", display_ident(&namespace, &name)),
        read_at: Utc::now(),
        refresh_url: None,
        ancestors: vec![Area::Catalog.to_ancestor()],
    };
    let page = build_page(&state, spec.title.clone());
    let (ident, table_url) = match resolve_table_route(&namespace, &name, &mut spec) {
        Ok(resolved) => resolved,
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };
    let snapshot_url = build_snapshot_url(&table_url, snapshot_id);
    let manifest_url = build_manifest_url(&snapshot_url, manifest_index);
    spec.ancestors.extend([
        Ancestor {
            label: format!("Snapshot {snapshot_id}"),
            href: snapshot_url,
        },
        Ancestor {
            label: format!("Manifest {manifest_index}"),
            href: manifest_url,
        },
    ]);
    let result = async {
        let table = state.catalog.load_table(&ident).await?;
        let detail = state
            .catalog
            .load_data_file(&table, snapshot_id, manifest_index, entry_index)
            .await?;
        let iceberg_view = render_iceberg_view(&detail, table.metadata(), &table_url)?;
        Ok::<_, ConsoleError>(html! {
            (iceberg_view)
            h2 class=(SECTION_HEADING_CLASS) { "Parquet footer" }
            @match &detail.footer {
                Ok(Some(footer)) => (render_footer(footer)),
                Ok(None) => p class="text-sm text-muted-foreground" { "not a Parquet file: no footer to show" },
                // The file is read apart from the manifest that records it, so the record above
                // stands when the file is gone or unreadable.
                Err(error) => (render_alert(&format!("footer unavailable: {error}"))),
            }
        })
    }
    .await;
    match result {
        Ok(body) => respond(&headers, StatusCode::OK, &page, render_panel(&spec, body)),
        Err(error) => respond_error(&headers, &page, &spec, &error),
    }
}

/// Renders what the manifest records about the file: its facts and per-column metrics.
///
/// The snapshot the entry names (the one that added the file, or deleted it for a deleted
/// entry), its partition spec and its sort order link to their pages while the table's
/// `metadata` still holds them.
///
/// # Errors
///
/// The error of [`render_file_partition`] when the file's partition spec does not resolve
/// against the schema its manifest was written with.
fn render_iceberg_view(
    detail: &DataFileDetail,
    metadata: &TableMetadata,
    table_url: &str,
) -> Result<Markup, iceberg::Error> {
    let file = detail.entry.data_file();
    let partition = render_file_partition(file.partition(), &detail.partition_spec, &detail.schema)?;
    let column_ids: BTreeSet<i32> = file
        .column_sizes()
        .keys()
        .chain(file.value_counts().keys())
        .chain(file.null_value_counts().keys())
        .chain(file.nan_value_counts().keys())
        .chain(file.lower_bounds().keys())
        .chain(file.upper_bounds().keys())
        .copied()
        .collect();
    let describe_bound =
        |bound: Option<&Datum>| OptionalValue(bound.map(|datum| render_long_value(&datum.to_human_string())));
    Ok(html! {
        h2 class=(SECTION_HEADING_CLASS) { "Iceberg's view" }
        dl class=(FIELD_LIST_CLASS) {
            dt { "Path" }
            dd class="font-mono break-all" {
                (detail.entry.file_path()) (render_copy_button(detail.entry.file_path(), "data file path"))
            }
            dt { "Status" }
            dd { (describe_status(detail.entry.status())) }
            dt { (describe_entry_snapshot(detail.entry.status())) }
            dd {
                (OptionalValue(detail.entry.snapshot_id().map(|id| render_snapshot_reference(metadata, table_url, id))))
            }
            dt { "Partition spec" }
            dd { (render_spec_reference(metadata, table_url, detail.partition_spec.spec_id())) }
            dt { "Partition" }
            dd class="font-mono" { (partition) }
            dt { "Format" }
            dd { (detail.entry.file_format().to_string()) }
            dt { "Records" }
            dd { (format_count(detail.entry.record_count())) }
            dt { "Size" }
            dd { (format_bytes(detail.entry.file_size_in_bytes())) }
            dt { "Split offsets" }
            dd { (OptionalValue(file.split_offsets().map(|offsets| {
                offsets.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
            }))) }
            dt { "Sort order" }
            dd {
                (OptionalValue(file.sort_order_id().map(|order_id| render_definition_reference(
                    table_url,
                    Tab::SortOrder,
                    order_id.into(),
                    metadata.sort_order_by_id(order_id.into()).is_some(),
                ))))
            }
        }
        div class="table-container" data-pin-first-column {
            table class="table" {
                thead {
                    tr {
                        th { "Column" }
                        th { "Size" }
                        th { "Values" }
                        th { "Nulls" }
                        th { "NaNs" }
                        th { "Lower bound" }
                        th { "Upper bound" }
                    }
                }
                tbody {
                    @for id in column_ids {
                        tr {
                            td class="font-mono" { (render_column_reference(metadata, table_url, &detail.schema, id)) }
                            td { (OptionalValue(file.column_sizes().get(&id).map(|size| format_bytes(*size)))) }
                            td { (OptionalValue(file.value_counts().get(&id).map(|count| format_count(*count)))) }
                            td { (OptionalValue(file.null_value_counts().get(&id).map(|count| format_count(*count)))) }
                            td { (OptionalValue(file.nan_value_counts().get(&id).map(|count| format_count(*count)))) }
                            td class="font-mono" { (describe_bound(file.lower_bounds().get(&id))) }
                            td class="font-mono" { (describe_bound(file.upper_bounds().get(&id))) }
                        }
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use iceberg::spec::{Literal, NestedField, PrimitiveType, Transform};

    use super::*;

    fn render_bound_text(bytes: Option<&[u8]>, field_type: Option<&Type>) -> String {
        render_bound(bytes, field_type).into_string()
    }

    #[test]
    fn entry_snapshot_is_named_by_what_it_did_to_the_file() {
        // A deleted entry's snapshot is labelled as the one that deleted the file; an added or
        // existing entry's, as the one that added it.
        let labels =
            [ManifestStatus::Added, ManifestStatus::Existing, ManifestStatus::Deleted].map(describe_entry_snapshot);

        assert_eq!(
            labels,
            ["Added by snapshot", "Added by snapshot", "Deleted by snapshot"]
        );
    }

    #[test]
    fn entry_headings_leave_the_snapshot_s_role_to_the_status_beside_it() {
        let headings = render_entry_headings().into_string();

        assert!(headings.contains("<th>Status</th><th>By snapshot</th>"), "{headings}");
    }

    #[test]
    fn page_of_entries_is_located_across_manifests() {
        // Manifests of 3, 0 and 4 entries; a page of entries 2..6 takes the last of the first
        // manifest and the first three of the third, and skips the empty one.
        let located = locate_page_entries([3, 0, 4].into_iter(), 2..6);

        assert_eq!(located, vec![(0, 2..3), (2, 0..3)]);
    }

    fn build_manifest_file(counts: (Option<u32>, Option<u32>, Option<u32>)) -> ManifestFile {
        let (added_files_count, existing_files_count, deleted_files_count) = counts;
        ManifestFile {
            manifest_path: "s3://warehouse/logs/metadata/m0.avro".to_string(),
            manifest_length: 0,
            partition_spec_id: 0,
            content: ManifestContentType::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 1,
            added_files_count,
            existing_files_count,
            deleted_files_count,
            added_rows_count: None,
            existing_rows_count: None,
            deleted_rows_count: None,
            partitions: None,
            key_metadata: None,
            first_row_id: None,
        }
    }

    #[test]
    fn listed_entries_count_every_status_of_file() {
        let manifests = [
            build_manifest_file((Some(3), Some(4), Some(5))),
            build_manifest_file((Some(0), Some(0), Some(0))),
        ];

        assert_eq!(count_listed_entries(&manifests), Some(vec![12, 0]));
    }

    #[test]
    fn listed_entries_are_not_counted_when_any_count_is_absent() {
        // Each count left out on its own: any one of them leaves the list uncounted.
        for counts in [
            (None, Some(0), Some(0)),
            (Some(0), None, Some(0)),
            (Some(0), Some(0), None),
        ] {
            let manifests = [
                build_manifest_file((Some(1), Some(1), Some(1))),
                build_manifest_file(counts),
            ];

            assert_eq!(count_listed_entries(&manifests), None, "{counts:?}");
        }
    }

    #[test]
    fn located_manifests_are_kept_with_their_ranges_and_the_rest_dropped() {
        let selected = select_located_manifests(["a", "b", "c", "d"], vec![(1, 2..3), (3, 0..4)]);

        assert_eq!(selected, vec![(1, 2..3, "b"), (3, 0..4, "d")]);
    }

    #[test]
    fn page_past_every_manifest_locates_nothing() {
        assert!(locate_page_entries([2, 2].into_iter(), 4..4).is_empty());
    }

    #[test]
    fn bound_decodes_against_its_type() {
        let int = render_bound_text(Some(&7_i32.to_le_bytes()), Some(&Type::Primitive(PrimitiveType::Int)));
        let string = render_bound_text(Some(b"tenant-a"), Some(&Type::Primitive(PrimitiveType::String)));

        assert!(int.contains(">7<") && !int.contains("raw"), "{int}");
        assert!(string.contains("tenant-a") && !string.contains("raw"), "{string}");
    }

    #[test]
    fn bound_that_cannot_be_decoded_shows_raw_hex() {
        // Three bytes are not a valid little-endian int.
        let undecodable = render_bound_text(Some(&[0xab, 0xcd, 0xef]), Some(&Type::Primitive(PrimitiveType::Int)));
        let untyped = render_bound_text(Some(&[0xab, 0xcd, 0xef]), None);

        for rendered in [undecodable, untyped] {
            assert!(rendered.contains("abcdef"), "{rendered}");
            assert!(rendered.contains("raw"), "{rendered}");
        }
    }

    #[test]
    fn long_bound_is_truncated_with_its_whole_value_in_title() {
        let long = "x".repeat(200);

        let rendered = render_bound_text(Some(long.as_bytes()), Some(&Type::Primitive(PrimitiveType::String)));

        assert!(rendered.contains(&format!(r#"title="{long}""#)), "{rendered}");
        assert!(rendered.contains('…'), "{rendered}");
        assert!(rendered.contains("wrap-anywhere"), "{rendered}");
        assert!(!rendered.contains(&format!(">{long}<")), "{rendered}");
    }

    #[test]
    fn identity_partition_renders_its_value() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "tenant_id", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .expect("schema builds");
        let spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .add_partition_field("tenant_id", "tenant_id", Transform::Identity)
            .expect("field adds")
            .build()
            .expect("spec builds");
        let partition_type = spec.partition_type(&schema).expect("partition type");
        let partition = Struct::from_iter([Some(Literal::string("tenant-a"))]);

        assert_eq!(
            describe_partition(&partition, &spec, &partition_type),
            Ok(vec!["tenant_id=tenant-a".to_string()])
        );
    }

    #[test]
    fn partition_that_does_not_match_its_spec_is_an_error() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "tenant_id", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .expect("schema builds");
        let spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .add_partition_field("tenant_id", "tenant_id", Transform::Identity)
            .expect("field adds")
            .build()
            .expect("spec builds");
        let partition_type = spec.partition_type(&schema).expect("partition type");
        // One spec field, two values: a zip would silently drop the second.
        let partition = Struct::from_iter([Some(Literal::string("tenant-a")), Some(Literal::string("extra"))]);

        let described = describe_partition(&partition, &spec, &partition_type);
        let rendered = render_partition(&partition, &spec, &partition_type).into_string();

        assert_eq!(described, Err("2 values and 1 types for 1 spec fields".to_string()));
        assert!(rendered.contains(r#"data-variant="destructive""#), "{rendered}");
        assert!(rendered.contains("invalid partition"), "{rendered}");
        assert!(!rendered.contains("tenant_id=tenant-a"), "{rendered}");
    }

    /// A schema holding only `tenant_id`, field id 1.
    fn build_tenant_schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "tenant_id", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .expect("schema builds")
    }

    #[test]
    fn data_file_partition_renders_its_tuple_under_its_spec() {
        let schema = build_tenant_schema();
        let spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .add_partition_field("tenant_id", "tenant_id", Transform::Identity)
            .expect("field adds")
            .build()
            .expect("spec builds");
        let partition = Struct::from_iter([Some(Literal::string("tenant-a"))]);

        let rendered = render_file_partition(&partition, &spec, &schema)
            .expect("the spec resolves against its schema")
            .into_string();

        assert!(rendered.contains("tenant_id=tenant-a"), "{rendered}");
    }

    #[test]
    fn data_file_of_an_unpartitioned_spec_says_so() {
        let schema = build_tenant_schema();
        let spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .expect("spec builds");

        let rendered = render_file_partition(&Struct::empty(), &spec, &schema)
            .expect("an unpartitioned spec needs no partition type")
            .into_string();

        assert_eq!(rendered, "unpartitioned");
    }

    #[test]
    fn data_file_partition_whose_spec_does_not_resolve_is_an_error() {
        let spec = PartitionSpec::builder(build_tenant_schema())
            .with_spec_id(0)
            .add_partition_field("tenant_id", "tenant_id", Transform::Identity)
            .expect("field adds")
            .build()
            .expect("spec builds");
        // The manifest's schema lacks the spec's source field: no type describes its value.
        let schema_without_source = Schema::builder()
            .with_fields(vec![
                NestedField::required(2, "service_name", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .expect("schema builds");
        let partition = Struct::from_iter([Some(Literal::string("tenant-a"))]);

        assert!(render_file_partition(&partition, &spec, &schema_without_source).is_err());
    }
}
