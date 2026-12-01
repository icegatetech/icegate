//! The tab renderers of a table page.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use iceberg::spec::{SnapshotRef, SortOrder, TableMetadata};
use iceberg::table::Table;
use icegate_common::WAL_OFFSET_PROPERTY;
use icegate_queue::ListedSegment;
use maud::{Markup, html};

use super::{
    SnapshotRoles, Tab, build_definition_anchor, build_field_anchor, build_metadata_version_url, build_snapshot_url,
    build_tab_url, find_feeding_topic, format_millis, render_breakable_millis, render_column_reference,
    render_definition_reference, render_recorded_number, render_recorded_wal_offset, render_snapshot_link,
    render_snapshot_reference,
};
use crate::catalog::summary::{
    ADDED_DATA_FILES_PROPERTY, ADDED_RECORDS_PROPERTY, DELETED_DATA_FILES_PROPERTY, DELETED_RECORDS_PROPERTY,
    TOTAL_DATA_FILES_PROPERTY, TOTAL_FILES_SIZE_PROPERTY, TOTAL_RECORDS_PROPERTY,
};
use crate::error::ConsoleError;
use crate::queue::web::build_topic_url;
use crate::shift::find_last_shift_commit;
use crate::web::format::{
    ABSENT_VALUE, OptionalValue, format_bytes, format_count, format_offset, format_timestamp, render_copy_button,
    render_file_link, render_time_and_age,
};
use crate::web::pagination::{paginate, render_pager};
use crate::web::panel::{FIELD_LIST_CLASS, PANEL_ID, SECTION_HEADING_CLASS, render_empty};

/// Renders a table's tabs as Basecoat's Tabs component, `current` selected and showing `body`.
///
/// Each tab is a link to its own URL, so a tab can be linked, reloaded and opened without
/// scripts. With them, htmx loads the chosen tab into the panel and puts its URL in the address
/// bar, so the panel's Refresh and the Back button follow the tab. Basecoat's `tabs.js` moves
/// between tabs with the arrow keys by selecting and focusing the next one, so focus loads a tab
/// too; the shown tab is marked `data-shown`, so focusing it, as Tab into the list does, loads
/// nothing. A tab load syncs on the panel, as the panel's Refresh does (`render_panel`), and
/// `replace`s any load in flight there, so the tab chosen last is the one shown. Only the shown
/// tab's panel has content: the others fill when their tab loads.
pub(super) fn render_tabs(current: Tab, table_url: &str, body: &Markup) -> Markup {
    html! {
        div class="tabs" {
            // Seven tabs outgrow a phone, so the list scrolls inside itself rather than the page.
            // Basecoat centres the list; centred content that overflows spills past the start of
            // its scroll area too, where no scrolling reaches, so it starts at the left instead.
            nav role="tablist" aria-orientation="horizontal" aria-label="Table tabs"
                class="max-w-full justify-start overflow-x-auto" {
                @for tab in Tab::ALL {
                    @let url = build_tab_url(table_url, tab);
                    @let is_current = tab == current;
                    a role="tab" id={ "tab-" (tab.slug()) } href=(url) aria-controls={ "tab-panel-" (tab.slug()) }
                        aria-selected=(is_current) tabindex=(if is_current { "0" } else { "-1" }) data-shown[is_current]
                        hx-get=(url) hx-target={ "#" (PANEL_ID) } hx-swap="outerHTML" hx-push-url="true"
                        hx-trigger="click, focus[!this.hasAttribute('data-shown')]"
                        hx-sync={ "#" (PANEL_ID) ":replace" } {
                        (tab.label())
                    }
                }
            }
            @for tab in Tab::ALL {
                @if tab == current {
                    div role="tabpanel" id={ "tab-panel-" (tab.slug()) } aria-labelledby={ "tab-" (tab.slug()) } {
                        (body)
                    }
                } @else {
                    div role="tabpanel" id={ "tab-panel-" (tab.slug()) } aria-labelledby={ "tab-" (tab.slug()) } hidden {}
                }
            }
        }
    }
}

/// What a tab is rendered with besides the table.
pub(super) struct TabContext<'a> {
    /// The table's page URL.
    pub table_url: &'a str,
    /// The page of a paginated tab the request asked for.
    pub requested_page: Option<usize>,
    /// The request's single clock reading, which ages are measured against.
    pub now: DateTime<Utc>,
    /// The WAL topic feeding the table with the segments it still holds, for the tab that links
    /// recorded offsets; `None` for every other tab and for a table no topic feeds.
    pub wal: Option<WalListing<'a>>,
}

/// A WAL topic and every segment of it the WAL still holds.
pub(super) struct WalListing<'a> {
    /// The topic.
    pub topic: &'static str,
    /// Its segments, ascending by offset.
    pub segments: &'a [ListedSegment],
}

impl WalListing<'_> {
    /// Whether the listing holds the segment at `offset`.
    fn holds(&self, offset: u64) -> bool {
        self.segments.binary_search_by_key(&offset, |segment| segment.id.offset).is_ok()
    }
}

/// Renders the body of `tab`.
///
/// # Errors
///
/// [`ConsoleError::Catalog`] when the metadata holds a value the page cannot interpret.
pub(super) fn render_tab(table: &Table, tab: Tab, context: &TabContext<'_>) -> Result<Markup, ConsoleError> {
    let metadata = table.metadata();
    let table_url = context.table_url;
    Ok(match tab {
        Tab::Overview => render_overview(table, table_url, context.now)?,
        Tab::Schema => {
            let mut schemas: Vec<_> = metadata.schemas_iter().collect();
            sort_definitions(&mut schemas, metadata.current_schema_id().into(), |schema| {
                schema.schema_id().into()
            });
            render_schemas(&schemas, metadata.current_schema_id())
        }
        Tab::Partitioning => {
            let mut specs: Vec<_> = metadata.partition_specs_iter().collect();
            sort_definitions(&mut specs, metadata.default_partition_spec_id().into(), |spec| {
                spec.spec_id().into()
            });
            render_partition_specs(&specs, metadata, table_url)
        }
        Tab::SortOrder => {
            let mut orders: Vec<_> = metadata.sort_orders_iter().collect();
            sort_definitions(&mut orders, metadata.default_sort_order_id(), |order| order.order_id);
            render_sort_orders(&orders, metadata, table_url)
        }
        Tab::Properties => {
            let mut properties: Vec<_> = metadata.properties().iter().collect();
            properties.sort();
            render_properties(&properties)
        }
        Tab::Snapshots => {
            let mut snapshots: Vec<_> = metadata.snapshots().collect();
            sort_snapshots_newest_first(&mut snapshots);
            render_snapshots(&snapshots, metadata, context)
        }
        Tab::MetadataLog => render_metadata_log(metadata.metadata_log(), table_url),
    })
}

/// Orders `snapshots` newest first: by sequence number, then by commit time, which alone orders
/// a v1 table's snapshots, all numbered alike.
fn sort_snapshots_newest_first(snapshots: &mut [&SnapshotRef]) {
    snapshots.sort_by_key(|snapshot| std::cmp::Reverse((snapshot.sequence_number(), snapshot.timestamp_ms())));
}

/// Orders a table's schemas, partition specs or sort orders for their tab: the one in use, whose
/// id is `in_use_id`, first, as it is the one a reader looks for, then the rest newest first.
/// `id_of` reads a definition's id.
fn sort_definitions<T>(definitions: &mut [T], in_use_id: i64, id_of: impl Fn(&T) -> i64) {
    definitions.sort_by_key(|definition| {
        let id = id_of(definition);
        (id != in_use_id, std::cmp::Reverse(id))
    });
}

/// Renders what an operator asks of a table first, then the identity its metadata file records.
///
/// First the current snapshot, the head of `main`. For a table a WAL topic feeds, that topic
/// and the last shift commit follow: the commit's age tells a table still receiving data from
/// one whose ingest stopped. Then the table's records, data files and size as the current
/// snapshot's summary records them, a dash where it records none.
///
/// # Errors
///
/// [`ConsoleError::Catalog`] when a timestamp the page shows is out of range.
fn render_overview(table: &Table, table_url: &str, now: DateTime<Utc>) -> Result<Markup, ConsoleError> {
    let metadata = table.metadata();
    let current = metadata.current_snapshot();
    let current_line = current
        .map(|snapshot| render_snapshot_line(snapshot, table_url, now))
        .transpose()?;
    let feeding_topic = find_feeding_topic(table.identifier());
    let last_shift_commit_line = find_last_shift_commit(metadata.snapshots())
        .map(|snapshot| render_snapshot_line(snapshot, table_url, now))
        .transpose()?;
    Ok(html! {
        dl class=(FIELD_LIST_CLASS) {
            dt { "Current snapshot" }
            dd {
                @if let Some(line) = current_line { (line) } @else { "no snapshot" }
            }
            @if let Some(topic) = feeding_topic {
                dt { "WAL topic" }
                dd { a href=(build_topic_url(topic)) { (topic) } }
                dt { "Last shift commit" }
                dd {
                    @if let Some(line) = last_shift_commit_line { (line) } @else { "no shift commit" }
                }
            }
            @if let Some(snapshot) = current {
                @let summary = &snapshot.summary().additional_properties;
                dt { "Records" }
                dd { (render_summary_number(summary, TOTAL_RECORDS_PROPERTY, format_count)) }
                dt { "Data files" }
                dd { (render_summary_number(summary, TOTAL_DATA_FILES_PROPERTY, format_count)) }
                dt { "Size" }
                dd { (render_summary_number(summary, TOTAL_FILES_SIZE_PROPERTY, format_bytes)) }
            }
        }
        h2 class=(SECTION_HEADING_CLASS) { "Metadata" }
        dl class=(FIELD_LIST_CLASS) {
            dt { "Location" }
            dd class="font-mono break-all" { (metadata.location()) (render_copy_button(metadata.location(), "location")) }
            dt { "UUID" }
            dd class="font-mono" {
                @let uuid = metadata.uuid().to_string();
                (uuid) (render_copy_button(&uuid, "UUID"))
            }
            dt { "Format version" }
            dd { (metadata.format_version().to_string()) }
            dt { "Last updated" }
            dd { (format_timestamp(metadata.last_updated_timestamp()?)) }
            // The metadata holds its current schema and its defaults by definition, so these
            // references always resolve.
            dt { "Current schema" }
            dd { (render_definition_reference(table_url, Tab::Schema, metadata.current_schema_id().into(), true)) }
            dt { "Default partition spec" }
            dd {
                (render_definition_reference(table_url, Tab::Partitioning, metadata.default_partition_spec_id().into(), true))
            }
            dt { "Default sort order" }
            dd { (render_definition_reference(table_url, Tab::SortOrder, metadata.default_sort_order_id(), true)) }
        }
    })
}

/// Renders `snapshot` on one line: its id linking to its page, its operation, and when it was
/// committed with the age against `now`.
///
/// # Errors
///
/// [`ConsoleError::Catalog`] when the snapshot's timestamp is out of range.
fn render_snapshot_line(snapshot: &SnapshotRef, table_url: &str, now: DateTime<Utc>) -> Result<Markup, ConsoleError> {
    let committed_at = snapshot.timestamp()?;
    Ok(html! {
        (render_snapshot_link(table_url, snapshot.snapshot_id()))
        " " (snapshot.summary().operation.as_str()) " " (render_time_and_age(committed_at, now))
    })
}

/// Renders the number a snapshot `summary` records under `key` as [`render_recorded_number`]
/// writes it with `format`, or a dash when the summary does not record it.
fn render_summary_number(summary: &HashMap<String, String>, key: &str, format: fn(u64) -> String) -> Markup {
    html! {
        (OptionalValue(summary.get(key).map(|recorded| render_recorded_number(recorded, format))))
    }
}

/// Renders what a snapshot `summary` records as added under `added_key` and as deleted under
/// `deleted_key`, as `added / deleted` counts the way the manifest list writes its `+/=/-`, a
/// dash for a count the summary does not record.
fn render_summary_change(summary: &HashMap<String, String>, added_key: &str, deleted_key: &str) -> Markup {
    html! {
        (render_summary_number(summary, added_key, format_count)) " / "
        (render_summary_number(summary, deleted_key, format_count))
    }
}

/// Renders every schema with its fields, in the order given; `current_id` marks the one in use.
fn render_schemas(schemas: &[&iceberg::spec::SchemaRef], current_id: i32) -> Markup {
    html! {
        @for schema in schemas {
            h2 class=(SECTION_HEADING_CLASS) id=(build_definition_anchor(Tab::Schema, schema.schema_id().into())) {
                "Schema " (schema.schema_id())
                @if schema.schema_id() == current_id {
                    " " span class="badge" data-variant="secondary" { "current" }
                }
            }
            div class="table-container" {
                table class="table" {
                    thead {
                        tr { th { "Id" } th { "Name" } th { "Type" } th { "Required" } th { "Doc" } }
                    }
                    tbody {
                        @for field in schema.as_struct().fields() {
                            tr id=(build_field_anchor(schema.schema_id(), field.id)) {
                                td { (field.id) }
                                td class="font-mono" { (field.name) }
                                td class="font-mono" { (field.field_type.to_string()) }
                                td { (if field.required { "yes" } else { "no" }) }
                                td { (OptionalValue(field.doc.as_deref())) }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Renders every partition spec in the order given, marking the default one new files are written
/// with. Each source column links to its row on the Schema tab.
fn render_partition_specs(
    specs: &[&iceberg::spec::PartitionSpecRef],
    metadata: &TableMetadata,
    table_url: &str,
) -> Markup {
    let default_id = metadata.default_partition_spec_id();
    let schema = metadata.current_schema();
    html! {
        @for spec in specs {
            h2 class=(SECTION_HEADING_CLASS) id=(build_definition_anchor(Tab::Partitioning, spec.spec_id().into())) {
                "Spec " (spec.spec_id())
                @if spec.spec_id() == default_id {
                    " " span class="badge" data-variant="secondary" { "default" }
                }
            }
            @if spec.fields().is_empty() {
                p class="text-sm text-muted-foreground" { "unpartitioned" }
            } @else {
                div class="table-container" {
                    table class="table" {
                        thead {
                            tr { th { "Field id" } th { "Name" } th { "Source column" } th { "Transform" } }
                        }
                        tbody {
                            @for field in spec.fields() {
                                tr {
                                    td { (field.field_id) }
                                    td class="font-mono" { (field.name) }
                                    td class="font-mono" {
                                        (render_column_reference(metadata, table_url, schema, field.source_id))
                                    }
                                    td { (field.transform.to_string()) }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Renders every sort order in the order given, marking the default one new files are written
/// with.
fn render_sort_orders(orders: &[&iceberg::spec::SortOrderRef], metadata: &TableMetadata, table_url: &str) -> Markup {
    let default_id = metadata.default_sort_order_id();
    html! {
        @for order in orders {
            h2 class=(SECTION_HEADING_CLASS) id=(build_definition_anchor(Tab::SortOrder, order.order_id)) {
                "Order " (order.order_id)
                @if order.order_id == default_id {
                    " " span class="badge" data-variant="secondary" { "default" }
                }
            }
            (render_sort_fields(order, metadata, table_url))
        }
    }
}

/// Renders one sort order's fields, or that it sorts nothing. Each source column links to its
/// row on the Schema tab.
fn render_sort_fields(order: &SortOrder, metadata: &TableMetadata, table_url: &str) -> Markup {
    let schema = metadata.current_schema();
    html! {
        @if order.fields.is_empty() {
            p class="text-sm text-muted-foreground" { "unsorted" }
        } @else {
            div class="table-container" {
                table class="table" {
                    thead {
                        tr { th { "Source column" } th { "Transform" } th { "Direction" } th { "Nulls" } }
                    }
                    tbody {
                        @for field in &order.fields {
                            tr {
                                td class="font-mono" {
                                    (render_column_reference(metadata, table_url, schema, field.source_id))
                                }
                                td { (field.transform.to_string()) }
                                td { (field.direction.to_string()) }
                                td { (field.null_order.to_string()) }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Renders the table properties sorted by key.
fn render_properties(properties: &[(&String, &String)]) -> Markup {
    html! {
        @if properties.is_empty() {
            (render_empty("no properties"))
        } @else {
            div class="table-container" {
                table class="table" {
                    thead { tr { th { "Key" } th { "Value" } } }
                    tbody {
                        @for (key, value) in properties {
                            tr { td class="font-mono" { (key) } td class="font-mono break-all" { (value) } }
                        }
                    }
                }
            }
        }
    }
}

/// Renders the metadata files the table has had, newest first.
fn render_metadata_log(entries: &[iceberg::spec::MetadataLog], table_url: &str) -> Markup {
    html! {
        @if entries.is_empty() {
            (render_empty("no earlier metadata files"))
        } @else {
            div class="table-container" {
                table class="table" {
                    thead { tr { th { "Written" } th { "Metadata file" } } }
                    tbody {
                        // Newest first; each links to its page by its place in the log, oldest
                        // first, which is what the page's URL counts.
                        @for (index, entry) in entries.iter().enumerate().rev() {
                            tr {
                                td { (format_millis(entry.timestamp_ms)) }
                                td class="font-mono" {
                                    (render_file_link(
                                        &build_metadata_version_url(table_url, index),
                                        &entry.metadata_file,
                                        "metadata file path",
                                    ))
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Renders the page the request asked for of `snapshots`, which the caller sorted newest first.
///
/// The current snapshot and the last shift commit are marked. A parent links to its snapshot
/// while the table's `metadata` still holds it, and a recorded queue offset to its segment while
/// the context's WAL listing holds it.
///
/// Ten columns of ids, times and counts outgrow a laptop's panel, so the table gives way where
/// a value has room to: role badges sit under the id, parents are shortened, each added count
/// shares a column with its deleted one, the count headings and the commit time may take two
/// lines. It wraps only when short of width, and scrolls inside its container only
/// once nothing more can wrap.
fn render_snapshots(snapshots: &[&SnapshotRef], metadata: &TableMetadata, context: &TabContext<'_>) -> Markup {
    if snapshots.is_empty() {
        return render_empty("no snapshot");
    }
    let table_url = context.table_url;
    let roles = SnapshotRoles::from_metadata(metadata);
    let (pager, range) = paginate(snapshots.len(), context.requested_page);
    html! {
        div class="table-container" data-pin-first-column {
            table class="table" {
                thead {
                    tr {
                        th { "Snapshot" }
                        th { "Parent" }
                        th { "Sequence" }
                        th { "Committed" }
                        th { "Operation" }
                        th class="whitespace-normal" { "Files +/-" }
                        th class="whitespace-normal" { "Records +/-" }
                        th class="whitespace-normal" { "Queue offset" }
                    }
                }
                tbody {
                    @for snapshot in &snapshots[range] {
                        @let summary = &snapshot.summary().additional_properties;
                        tr {
                            // The row's own id, shown whole: it is what the row is.
                            td class="font-mono" {
                                a href=(build_snapshot_url(table_url, snapshot.snapshot_id())) {
                                    (snapshot.snapshot_id())
                                }
                                (roles.render_badges_below(snapshot.snapshot_id()))
                            }
                            td {
                                @if let Some(parent) = snapshot.parent_snapshot_id() {
                                    (render_snapshot_reference(metadata, table_url, parent))
                                } @else {
                                    (ABSENT_VALUE)
                                }
                            }
                            td { (snapshot.sequence_number()) }
                            td class="whitespace-normal" { (render_breakable_millis(snapshot.timestamp_ms())) }
                            td { (snapshot.summary().operation.as_str()) }
                            td { (render_summary_change(summary, ADDED_DATA_FILES_PROPERTY, DELETED_DATA_FILES_PROPERTY)) }
                            td { (render_summary_change(summary, ADDED_RECORDS_PROPERTY, DELETED_RECORDS_PROPERTY)) }
                            td data-column="queue-offset" {
                                @match (summary.get(WAL_OFFSET_PROPERTY), &context.wal) {
                                    (Some(recorded), Some(wal)) => {
                                        (render_recorded_wal_offset(recorded, wal.topic, |offset| wal.holds(offset)))
                                    }
                                    (Some(recorded), None) => (render_recorded_number(recorded, format_offset)),
                                    (None, _) => (ABSENT_VALUE),
                                }
                            }
                        }
                    }
                }
            }
        }
        (render_pager(&pager, &build_tab_url(table_url, Tab::Snapshots)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summary_change_pairs_added_with_deleted() {
        let summary = HashMap::from([("added".to_string(), "1200".to_string())]);

        let rendered = render_summary_change(&summary, "added", "deleted").into_string();

        assert_eq!(rendered, "1,200 / —");
    }

    #[test]
    fn snapshots_of_one_sequence_number_list_the_latest_committed_first() {
        // A v1 table numbers every snapshot 0, so only the commit time orders them.
        let build = |snapshot_id: i64, sequence_number: i64, timestamp_ms: i64| {
            std::sync::Arc::new(
                iceberg::spec::Snapshot::builder()
                    .with_snapshot_id(snapshot_id)
                    .with_sequence_number(sequence_number)
                    .with_timestamp_ms(timestamp_ms)
                    .with_manifest_list(format!("s3://warehouse/snap-{snapshot_id}.avro"))
                    .with_summary(iceberg::spec::Summary {
                        operation: iceberg::spec::Operation::Append,
                        additional_properties: HashMap::new(),
                    })
                    .build(),
            )
        };
        let (older, newer, newest) = (build(1, 0, 1_000), build(2, 0, 2_000), build(3, 1, 500));
        let mut snapshots = vec![&older, &newer, &newest];

        sort_snapshots_newest_first(&mut snapshots);

        let listed_ids: Vec<i64> = snapshots.iter().map(|snapshot| snapshot.snapshot_id()).collect();
        assert_eq!(listed_ids, [3, 2, 1]);
    }

    #[test]
    fn definitions_list_the_one_in_use_first_then_the_newest() {
        let mut ids = [0_i64, 3, 1, 2];

        sort_definitions(&mut ids, 1, |id| *id);

        assert_eq!(ids, [1, 3, 2, 0]);
    }

    #[test]
    fn tab_list_starts_at_the_left_so_every_tab_scrolls_into_reach() {
        let rendered = render_tabs(Tab::Overview, "/catalog/icegate/logs", &html! { "body" }).into_string();

        assert!(
            rendered.contains(r#"class="max-w-full justify-start overflow-x-auto""#),
            "{rendered}"
        );
    }

    #[test]
    fn tabs_select_and_fill_only_the_current_tab() {
        let rendered = render_tabs(Tab::Snapshots, "/catalog/icegate/logs", &html! { "body" }).into_string();

        assert_eq!(rendered.matches(r#"aria-selected="true""#).count(), 1, "{rendered}");
        assert!(
            rendered.contains(
                r#"<a role="tab" id="tab-snapshots" href="/catalog/icegate/logs?tab=snapshots" aria-controls="tab-panel-snapshots" aria-selected="true" tabindex="0" data-shown"#
            ),
            "{rendered}"
        );
        // Every tab loads its own URL into the panel and keeps it in the address bar.
        assert_eq!(
            rendered
                .matches(r##"hx-target="#panel" hx-swap="outerHTML" hx-push-url="true""##)
                .count(),
            Tab::ALL.len(),
            "{rendered}"
        );
        // A tab shares the panel's sync point with Refresh and replaces whatever load the panel
        // is waiting for, so the last tab chosen is the one shown.
        assert_eq!(
            rendered.matches(r##"hx-sync="#panel:replace""##).count(),
            Tab::ALL.len(),
            "{rendered}"
        );
        assert!(
            rendered.contains(
                r#"<div role="tabpanel" id="tab-panel-snapshots" aria-labelledby="tab-snapshots">body</div>"#
            ),
            "{rendered}"
        );
        assert_eq!(
            rendered.matches("hidden></div>").count(),
            Tab::ALL.len() - 1,
            "{rendered}"
        );
    }
}
