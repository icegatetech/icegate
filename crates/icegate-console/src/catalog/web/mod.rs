//! The catalog screens: the table list, a table's tabs, and the drill-down from a snapshot
//! through its manifest list and a manifest to a data file's Parquet footer.

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, Utc};
use iceberg::spec::{Schema, TableMetadata};
use iceberg::{NamespaceIdent, TableIdent};
use icegate_common::{WAL_SIGNALS, icegate_table_ident};
use maud::{Markup, html};
use serde::Deserialize;

use self::tabs::{TabContext, WalListing, render_tab, render_tabs};
use super::ident::{decode_namespace, encode_location, encode_namespace, encode_table_name, format_namespace};
use super::read::{NamespaceDetail, TableListing, TableRow, UnreadableTable};
use crate::error::ConsoleError;
use crate::queue::read::LINK_CHECK_TIMEOUT;
use crate::queue::web::{build_segment_url, build_topic_url};
use crate::server::AppState;
use crate::shift::find_last_shift_commit;
use crate::web::format::{
    ABSENT_VALUE, SNAPSHOT_ID_MAX_CHARS, format_count, format_offset, format_timestamp, render_shortened,
};
use crate::web::pagination::build_page_url;
use crate::web::panel::{Ancestor, FIELD_LIST_CLASS, PanelSpec, SECTION_HEADING_CLASS, render_empty, render_panel};
use crate::web::shell::{Area, PageSpec, respond, respond_error};

/// Path of the catalog screen, and of its Refresh.
const CATALOG_PATH: &str = Area::Catalog.href();

mod drill;
mod tabs;

pub use drill::{show_data_file, show_manifest, show_metadata_version, show_snapshot};

/// The tabs of a table page, in the order they are offered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tab {
    Overview,
    Schema,
    Partitioning,
    SortOrder,
    Properties,
    Snapshots,
    MetadataLog,
}

impl Tab {
    const ALL: [Self; 7] = [
        Self::Overview,
        Self::Schema,
        Self::Partitioning,
        Self::SortOrder,
        Self::Properties,
        Self::Snapshots,
        Self::MetadataLog,
    ];

    /// The `tab` query value.
    const fn slug(self) -> &'static str {
        match self {
            Self::Overview => "overview",
            Self::Schema => "schema",
            Self::Partitioning => "partitioning",
            Self::SortOrder => "sort-order",
            Self::Properties => "properties",
            Self::Snapshots => "snapshots",
            Self::MetadataLog => "metadata-log",
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::Overview => "Overview",
            Self::Schema => "Schema",
            Self::Partitioning => "Partitioning",
            Self::SortOrder => "Sort order",
            Self::Properties => "Properties",
            Self::Snapshots => "Snapshots",
            Self::MetadataLog => "Metadata log",
        }
    }

    /// The tab a `tab` query value names.
    ///
    /// # Errors
    ///
    /// [`ConsoleError::NotFound`] for an unknown value: a mistyped tab is an error, not a silent
    /// fall back to the overview.
    fn parse(slug: &str) -> Result<Self, ConsoleError> {
        Self::ALL
            .into_iter()
            .find(|tab| tab.slug() == slug)
            .ok_or_else(|| ConsoleError::NotFound {
                what: format!("tab {slug}"),
            })
    }
}

/// The query of a table page.
#[derive(Debug, Deserialize)]
pub struct TableQuery {
    /// The tab to show; absent means the overview.
    tab: Option<String>,
    /// 1-based page of the snapshots tab; the other tabs ignore it.
    page: Option<usize>,
}

/// The page shell every catalog screen shares.
const fn build_page(state: &AppState, title: String) -> PageSpec {
    PageSpec {
        title,
        area: Some(Area::Catalog),
        sidebar_areas: state.list_sidebar_areas(),
    }
}

/// The table's page URL, with each part encoded as one path segment.
pub(crate) fn build_table_url(ident: &TableIdent) -> String {
    format!(
        "{CATALOG_PATH}/{}/{}",
        encode_namespace(&ident.namespace),
        encode_table_name(&ident.name)
    )
}

/// The namespace's page URL, the namespace encoded as one path segment.
fn build_namespace_url(namespace: &NamespaceIdent) -> String {
    format!("{CATALOG_PATH}/{}", encode_namespace(namespace))
}

/// The namespace's page as a breadcrumb link, between the catalog and its tables.
fn build_namespace_ancestor(namespace: &NamespaceIdent) -> Ancestor {
    Ancestor {
        label: format_namespace(&namespace.to_url_string()),
        href: build_namespace_url(namespace),
    }
}

/// Renders a link to the namespace's page, named as every page names it.
fn render_namespace_link(namespace: &NamespaceIdent) -> Markup {
    html! {
        a href=(build_namespace_url(namespace)) { (format_namespace(&namespace.to_url_string())) }
    }
}

/// The URL of the page of the metadata log entry for `metadata_file`, under the table's
/// `table_url`: addressed by the file's whole location as one path segment, which
/// `CatalogReader::load_metadata_version` resolves.
fn build_metadata_version_url(table_url: &str, metadata_file: &str) -> String {
    format!("{table_url}/metadata-log/{}", encode_location(metadata_file))
}

/// The URL of a snapshot's page, under its table's `table_url`.
pub(crate) fn build_snapshot_url(table_url: &str, snapshot_id: i64) -> String {
    format!("{table_url}/snapshots/{snapshot_id}")
}

/// The URL of `tab` of the table at `table_url`.
fn build_tab_url(table_url: &str, tab: Tab) -> String {
    format!("{table_url}?tab={}", tab.slug())
}

/// The fragment id of the heading of the schema, partition spec or sort order `id` on `tab`, the
/// target of every link to that definition.
fn build_definition_anchor(tab: Tab, id: i64) -> String {
    format!("{}-{id}", tab.slug())
}

/// Renders a link to snapshot `snapshot_id`'s page under `table_url`, the id shortened to
/// [`SNAPSHOT_ID_MAX_CHARS`] with a button that copies it whole.
///
/// This is how every page shows a snapshot it refers to. An id is shown whole only where it is
/// the subject: the snapshot's own page and its own row on the Snapshots tab.
pub(crate) fn render_snapshot_link(table_url: &str, snapshot_id: i64) -> Markup {
    html! {
        span class="font-mono" {
            (render_shortened(
                &snapshot_id.to_string(),
                SNAPSHOT_ID_MAX_CHARS,
                Some(&build_snapshot_url(table_url, snapshot_id)),
                "snapshot id",
            ))
        }
    }
}

/// Renders snapshot `snapshot_id` shortened as [`render_snapshot_link`] shortens it, unlinked:
/// for a reference to a snapshot no page was found for.
pub(crate) fn render_unlinked_snapshot_id(snapshot_id: i64) -> Markup {
    html! {
        span class="font-mono" {
            (render_shortened(&snapshot_id.to_string(), SNAPSHOT_ID_MAX_CHARS, None, "snapshot id"))
        }
    }
}

/// Renders a reference to snapshot `snapshot_id` of the table at `table_url`: a link, as
/// [`render_snapshot_link`] draws it, when the table's `metadata` still holds the snapshot,
/// otherwise the id shortened the same way and that the table no longer holds it, so a link
/// never leads to a snapshot that is gone.
pub(crate) fn render_snapshot_reference(metadata: &TableMetadata, table_url: &str, snapshot_id: i64) -> Markup {
    html! {
        @if metadata.snapshot_by_id(snapshot_id).is_some() {
            (render_snapshot_link(table_url, snapshot_id))
        } @else {
            (render_unlinked_snapshot_id(snapshot_id))
            (render_missing_mark())
        }
    }
}

/// Renders a reference to the schema, partition spec or sort order `id` as `id N`: a link to its
/// heading on `tab` when `is_defined` (the table's metadata holds it), otherwise the id and that
/// the table no longer holds it.
fn render_definition_reference(table_url: &str, tab: Tab, id: i64, is_defined: bool) -> Markup {
    html! {
        @if is_defined {
            a href={ (build_tab_url(table_url, tab)) "#" (build_definition_anchor(tab, id)) } { "id " (id) }
        } @else {
            "id " (id) (render_missing_mark())
        }
    }
}

/// The snapshots of one table that carry a role: the current one and the last shift commit,
/// whose badge reads `shifted`.
///
/// Read once per page, so marking every row of a snapshot list costs one comparison each.
struct SnapshotRoles {
    current: Option<i64>,
    last_shift_commit: Option<i64>,
}

impl SnapshotRoles {
    fn from_metadata(metadata: &TableMetadata) -> Self {
        Self {
            current: metadata.current_snapshot_id(),
            last_shift_commit: find_last_shift_commit(metadata.snapshots()).map(|snapshot| snapshot.snapshot_id()),
        }
    }

    /// The roles snapshot `snapshot_id` holds, in a fixed order, each as its badge's label and
    /// what the label means, which the badge's tooltip says.
    fn list_roles(&self, snapshot_id: i64) -> impl Iterator<Item = (&'static str, &'static str)> {
        [
            (self.current, ("current", "The table's current snapshot")),
            (self.last_shift_commit, ("shifted", "The last shift commit")),
        ]
        .into_iter()
        .filter(move |(holder, _)| *holder == Some(snapshot_id))
        .map(|(_, role)| role)
    }

    /// Renders the badge of one role.
    fn render_badge((label, meaning): (&str, &str)) -> Markup {
        html! { span class="badge" data-variant="secondary" data-tooltip=(meaning) { (label) } }
    }

    /// Renders the badges of the roles snapshot `snapshot_id` holds, each after a space, to follow
    /// the id on its line.
    fn render_badges(&self, snapshot_id: i64) -> Markup {
        html! {
            @for role in self.list_roles(snapshot_id) {
                " " (Self::render_badge(role))
            }
        }
    }

    /// Renders the badges of the roles snapshot `snapshot_id` holds on one line below the id: both
    /// together are narrower than an id, so a table column stays as wide as the ids it lists.
    fn render_badges_below(&self, snapshot_id: i64) -> Markup {
        let mut roles = self.list_roles(snapshot_id).peekable();
        html! {
            @if roles.peek().is_some() {
                div class="mt-1 flex flex-wrap gap-1 font-sans" {
                    @for role in roles {
                        (Self::render_badge(role))
                    }
                }
            }
        }
    }
}

/// Renders a WAL offset a snapshot recorded, linking to its segment of `topic` when `is_held`
/// says the WAL still holds it. The shift moved that segment, so WAL cleanup may have removed
/// it; the caller has to have seen it. A recorded value that is not an offset is shown as
/// recorded and marked `malformed`.
fn render_recorded_wal_offset(recorded: &str, topic: &str, is_held: impl Fn(u64) -> bool) -> Markup {
    html! {
        @match recorded.parse::<u64>() {
            Ok(offset) if is_held(offset) => {
                a href=(build_segment_url(topic, offset)) { (format_offset(offset)) }
            }
            Ok(offset) => (format_offset(offset)),
            Err(_) => (render_malformed_value(recorded)),
        }
    }
}

/// The fragment id of field `field_id`'s row in schema `schema_id` on the Schema tab.
fn build_field_anchor(schema_id: i32, field_id: i32) -> String {
    format!(
        "{}-field-{field_id}",
        build_definition_anchor(Tab::Schema, schema_id.into())
    )
}

/// Renders the column `field_id` of `schema` by name, linking to its row on the Schema tab when
/// the table's `metadata` still holds the schema and the field is one of its top-level columns,
/// the ones the tab lists.
fn render_column_reference(metadata: &TableMetadata, table_url: &str, schema: &Schema, field_id: i32) -> Markup {
    let name = describe_column(schema, field_id);
    let is_listed = metadata.schema_by_id(schema.schema_id()).is_some()
        && schema.as_struct().fields().iter().any(|field| field.id == field_id);
    html! {
        @if is_listed {
            a href={ (build_tab_url(table_url, Tab::Schema)) "#" (build_field_anchor(schema.schema_id(), field_id)) } {
                (name)
            }
        } @else {
            (name)
        }
    }
}

/// Renders the mark of a reference whose object the table's metadata no longer holds, to follow
/// the reference directly.
///
/// The mark brings its own leading space and may wrap there and between its words even in a
/// table cell that keeps its values on one line, so it never widens a column by itself.
fn render_missing_mark() -> Markup {
    html! { span class="whitespace-normal text-muted-foreground" { " (no longer in the table)" } }
}

/// The WAL topic that feeds the table `ident`, when the table is a WAL signal's.
///
/// Compares names first, so the table identifier the pairing is defined by is built only for a
/// candidate, not for every signal.
fn find_feeding_topic(ident: &TableIdent) -> Option<&'static str> {
    WAL_SIGNALS
        .iter()
        .find(|signal| ident.name == signal.table && *ident == icegate_table_ident(signal.table))
        .map(|signal| signal.topic)
}

/// The table a pair of router-decoded path segments names.
///
/// # Errors
///
/// [`ConsoleError::NotFound`] when the namespace segment cannot name a namespace.
fn parse_table_ident(namespace: &str, name: &str) -> Result<TableIdent, ConsoleError> {
    Ok(TableIdent::new(decode_namespace(namespace)?, name.to_string()))
}

/// A table name as the page shows it, from the router-decoded segments: namespace levels and
/// name joined by dots.
fn display_ident(namespace: &str, name: &str) -> String {
    format!("{}.{name}", format_namespace(namespace))
}

/// Renders a number a snapshot summary recorded, written by `format` the way every screen
/// writes that kind of number: `format_offset` for a queue offset, `format_count` for a count,
/// `format_bytes` for a size.
///
/// A recorded value that is not a non-negative integer is shown as recorded and marked
/// `malformed`, so it is never presented as a number.
fn render_recorded_number(recorded: &str, format: fn(u64) -> String) -> Markup {
    html! {
        @match recorded.parse::<u64>() {
            Ok(number) => (format(number)),
            Err(_) => (render_malformed_value(recorded)),
        }
    }
}

/// Renders a recorded value that is not what its property names, as recorded and marked
/// `malformed`, so it is never presented as one.
fn render_malformed_value(recorded: &str) -> Markup {
    html! {
        (recorded) " " span class="badge" data-variant="destructive" { "malformed" }
    }
}

/// A millisecond timestamp as UTC, or the raw number when it is out of range.
fn format_millis(timestamp_ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(timestamp_ms).map_or_else(|| format!("{timestamp_ms} ms"), format_timestamp)
}

/// Renders a millisecond timestamp as [`format_millis`] writes it, free to break between the
/// date and the time of day, each kept whole, so a table short of width can wrap it in two.
fn render_breakable_millis(timestamp_ms: i64) -> Markup {
    let formatted = format_millis(timestamp_ms);
    html! {
        @match formatted.split_once(' ') {
            Some((date, time)) => {
                span class="whitespace-nowrap" { (date) } " " span class="whitespace-nowrap" { (time) }
            }
            None => (formatted),
        }
    }
}

/// Answer `GET /catalog`: every namespace's tables.
///
/// A table whose metadata cannot be read shows why in its own row and the other tables render
/// as usual. A failure to list the namespaces or their tables leaves no complete list to show,
/// so the panel is then an error panel.
pub async fn show_catalog(State(state): State<AppState>, headers: HeaderMap) -> Response {
    // One clock reading per request: the "read at" stamp is taken before the read it labels.
    let now = Utc::now();
    let spec = PanelSpec {
        title: "Catalog".to_string(),
        read_at: now,
        refresh_url: Some(CATALOG_PATH.to_string()),
        ancestors: Vec::new(),
    };
    let page = build_page(&state, spec.title.clone());
    match state.catalog.list_tables().await {
        Ok(rows) => respond(
            &headers,
            StatusCode::OK,
            &page,
            render_panel(&spec, render_table_rows(&rows, TableListScope::Catalog)),
        ),
        Err(error) => respond_error(&headers, &page, &spec, &error),
    }
}

/// Answer `GET /catalog/{namespace}`: the namespace's properties and its tables.
pub async fn show_namespace(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(namespace): Path<String>,
) -> Response {
    // One clock reading per request: the "read at" stamp is taken before the read it labels.
    let now = Utc::now();
    let mut spec = PanelSpec {
        title: format!("Namespace {}", format_namespace(&namespace)),
        read_at: now,
        refresh_url: None,
        ancestors: vec![Area::Catalog.to_ancestor()],
    };
    let page = build_page(&state, spec.title.clone());
    let result = async {
        let namespace = decode_namespace(&namespace)?;
        spec.refresh_url = Some(build_namespace_url(&namespace));
        state.catalog.read_namespace(&namespace).await
    }
    .await;
    match result {
        Ok(detail) => respond(
            &headers,
            StatusCode::OK,
            &page,
            render_panel(&spec, render_namespace(&detail)),
        ),
        Err(error) => respond_error(&headers, &page, &spec, &error),
    }
}

/// Renders a namespace's properties, then its tables as the catalog lists them.
fn render_namespace(detail: &NamespaceDetail) -> Markup {
    html! {
        h2 class=(SECTION_HEADING_CLASS) { "Properties" }
        @if detail.properties.is_empty() {
            (render_empty("no properties"))
        } @else {
            dl class=(FIELD_LIST_CLASS) {
                @for (key, value) in &detail.properties {
                    dt class="font-mono" { (key) }
                    dd class="font-mono break-all" { (value) }
                }
            }
        }
        h2 class=(SECTION_HEADING_CLASS) { "Tables" }
        (render_table_rows(&detail.rows, TableListScope::Namespace))
    }
}

/// Which tables a table list holds, and so whether its rows name their namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableListScope {
    /// Every namespace's tables: each row names its namespace.
    Catalog,
    /// One namespace's tables, on that namespace's page: the rows do not repeat its name.
    Namespace,
}

/// Renders the table list, one row per table, an unreadable table included.
fn render_table_rows(rows: &[TableRow], scope: TableListScope) -> Markup {
    if rows.is_empty() {
        return render_empty("no tables");
    }
    html! {
        div class="table-container" {
            table class="table" {
                thead {
                    tr {
                        @if scope == TableListScope::Catalog {
                            th { "Namespace" }
                        }
                        th { "Table" }
                        th { "Format" }
                        th { "Current snapshot" }
                        th { "WAL topic" }
                        th { "Last updated" }
                        th { "Snapshots" }
                    }
                }
                tbody {
                    @for row in rows {
                        @match row {
                            Ok(listing) => (render_listing(listing, scope)),
                            Err(table) => (render_unreadable_table(table, scope)),
                        }
                    }
                }
            }
        }
    }
}

/// Renders one readable table, linking to its page, its current snapshot and the WAL topic that
/// feeds it.
fn render_listing(listing: &TableListing, scope: TableListScope) -> Markup {
    let table_url = build_table_url(&listing.ident);
    html! {
        tr {
            @if scope == TableListScope::Catalog {
                td { (render_namespace_link(&listing.ident.namespace)) }
            }
            td { a href=(table_url) { (listing.ident.name) } }
            td { (listing.format_version.to_string()) }
            td {
                @if let Some(snapshot_id) = listing.current_snapshot_id {
                    (render_snapshot_link(&table_url, snapshot_id))
                } @else {
                    "no snapshot"
                }
            }
            td {
                @if let Some(topic) = find_feeding_topic(&listing.ident) {
                    a href=(build_topic_url(topic)) { (topic) }
                } @else {
                    (ABSENT_VALUE)
                }
            }
            td { (format_timestamp(listing.last_updated)) }
            td { (format_count(listing.snapshot_count as u64)) }
        }
    }
}

/// Renders a table whose metadata could not be read: its name and why, in place of its facts.
///
/// The name does not link: the table's page would fail on the same read.
fn render_unreadable_table(table: &UnreadableTable, scope: TableListScope) -> Markup {
    html! {
        tr {
            @if scope == TableListScope::Catalog {
                td { (render_namespace_link(&table.ident.namespace)) }
            }
            td { (table.ident.name) }
            td colspan="5" class="whitespace-normal" {
                span class="badge" data-variant="destructive" { "unreadable" }
                " " (table.reason)
            }
        }
    }
}

/// Answer `GET /catalog/{namespace}/{table}?tab=<tab>&page=N`.
///
/// Only the snapshots tab paginates; the other tabs ignore `page`. Refresh keeps the tab and the
/// page the request carried.
pub async fn show_table(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((namespace, name)): Path<(String, String)>,
    Query(query): Query<TableQuery>,
) -> Response {
    let now = Utc::now();
    let mut spec = PanelSpec {
        title: format!("Table {}", display_ident(&namespace, &name)),
        read_at: now,
        refresh_url: None,
        ancestors: vec![Area::Catalog.to_ancestor()],
    };
    let page = build_page(&state, spec.title.clone());

    let ident = match parse_table_ident(&namespace, &name) {
        Ok(ident) => ident,
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };
    spec.ancestors.push(build_namespace_ancestor(&ident.namespace));
    let table_url = build_table_url(&ident);
    let tab = match query.tab.as_deref().map(Tab::parse).transpose() {
        Ok(tab) => tab.unwrap_or(Tab::Overview),
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };
    spec.refresh_url = Some(match (&query.tab, query.page) {
        (None, _) => table_url.clone(),
        (Some(_), Some(number)) if tab == Tab::Snapshots && number > 1 => {
            build_page_url(&build_tab_url(&table_url, tab), number)
        }
        (Some(_), _) => build_tab_url(&table_url, tab),
    });

    let result = async {
        // Only the Snapshots tab links recorded offsets, so only it lists the feeding topic: one
        // listing, the cost of opening the topic page, run beside the table load. The listing is
        // a link check bounded by `LINK_CHECK_TIMEOUT`: one that fails or runs out leaves the
        // offsets unlinked, and nothing else on the tab depends on the WAL.
        let topic = find_feeding_topic(&ident).filter(|_| tab == Tab::Snapshots);
        let listing = async {
            let segments = match topic {
                Some(topic) => tokio::time::timeout(LINK_CHECK_TIMEOUT, state.wal.list_topic(topic, &state.shutdown))
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .unwrap_or_default(),
                None => Vec::new(),
            };
            Ok::<_, ConsoleError>(segments)
        };
        // The table load decides the page, so a failed one answers at once, dropping the listing.
        let (table, segments) = futures::try_join!(state.catalog.load_table(&ident), listing)?;
        let context = TabContext {
            table_url: &table_url,
            requested_page: query.page,
            now,
            wal: topic.map(|topic| WalListing {
                topic,
                segments: &segments,
            }),
        };
        render_tab(&table, tab, &context)
    }
    .await;
    match result {
        Ok(tab_body) => respond(
            &headers,
            StatusCode::OK,
            &page,
            render_panel(&spec, render_tabs(tab, &table_url, &tab_body)),
        ),
        Err(error) => respond_error(&headers, &page, &spec, &error),
    }
}

/// The column a field id names in `schema`, or the id itself when the schema dropped it.
fn describe_column(schema: &Schema, field_id: i32) -> String {
    schema
        .name_by_field_id(field_id)
        .map_or_else(|| format!("field {field_id}"), str::to_string)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iceberg::NamespaceIdent;
    use iceberg::spec::{FormatVersion, Operation, PartitionSpec, Snapshot, SortOrder, Summary, TableMetadataBuilder};

    use super::*;

    const TABLE_URL: &str = "/catalog/icegate/logs";

    /// Metadata of an empty table whose only snapshot is `snapshot_id`.
    fn build_metadata_holding(snapshot_id: i64) -> TableMetadata {
        let snapshot = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_sequence_number(1)
            .with_timestamp_ms(0)
            .with_manifest_list("s3://warehouse/snap-1.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build();
        TableMetadataBuilder::new(
            Schema::builder().build().expect("schema"),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "s3://warehouse/logs".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .expect("builder")
        .add_snapshot(snapshot)
        .expect("snapshot")
        .build()
        .expect("metadata")
        .metadata
    }

    #[test]
    fn commit_time_may_break_only_between_date_and_time() {
        assert_eq!(
            render_breakable_millis(0).into_string(),
            r#"<span class="whitespace-nowrap">1970-01-01</span> <span class="whitespace-nowrap">00:00:00 UTC</span>"#
        );
    }

    #[test]
    fn snapshot_reference_links_only_a_snapshot_the_table_still_holds() {
        let metadata = build_metadata_holding(7);

        let held = render_snapshot_reference(&metadata, TABLE_URL, 7).into_string();
        let gone = render_snapshot_reference(&metadata, TABLE_URL, 6).into_string();

        assert_eq!(
            held,
            r#"<span class="font-mono"><a href="/catalog/icegate/logs/snapshots/7"><span class="wrap-anywhere" title="7">7</span></a></span>"#
        );
        assert!(!gone.contains("<a"), "{gone}");
        assert!(
            gone.contains(r#"<span class="whitespace-normal text-muted-foreground"> (no longer in the table)</span>"#),
            "{gone}"
        );
    }

    #[test]
    fn snapshot_link_shortens_the_id_and_copies_it_whole() {
        let rendered = render_snapshot_link(TABLE_URL, 8_446_042_101_245_488_147).into_string();

        assert!(
            rendered.contains(r#"<span class="wrap-anywhere" title="8446042101245488147">844604…88147</span>"#),
            "{rendered}"
        );
        assert!(rendered.contains(r#"data-copy="8446042101245488147""#), "{rendered}");
    }

    #[test]
    fn role_badges_sit_on_one_line_and_explain_themselves() {
        let roles = SnapshotRoles {
            current: Some(7),
            last_shift_commit: Some(7),
        };

        let rendered = roles.render_badges_below(7).into_string();

        assert_eq!(
            rendered,
            r#"<div class="mt-1 flex flex-wrap gap-1 font-sans"><span class="badge" data-variant="secondary" data-tooltip="The table's current snapshot">current</span><span class="badge" data-variant="secondary" data-tooltip="The last shift commit">shifted</span></div>"#
        );
    }

    #[test]
    fn definition_reference_links_to_its_heading_only_while_defined() {
        let defined = render_definition_reference(TABLE_URL, Tab::SortOrder, 1, true).into_string();
        let gone = render_definition_reference(TABLE_URL, Tab::SortOrder, 2, false).into_string();

        assert_eq!(
            defined,
            r#"<a href="/catalog/icegate/logs?tab=sort-order#sort-order-1">id 1</a>"#
        );
        assert!(!gone.contains("<a"), "{gone}");
        assert!(gone.contains("(no longer in the table)"), "{gone}");
    }

    #[test]
    fn feeding_topic_is_found_only_for_a_wal_signal_table() {
        let logs = icegate_table_ident(icegate_common::LOGS_TABLE);
        let other = TableIdent::new(
            NamespaceIdent::from_strs(["other"]).expect("namespace"),
            icegate_common::LOGS_TABLE.to_string(),
        );

        assert_eq!(find_feeding_topic(&logs), Some(icegate_common::LOGS_TOPIC));
        assert_eq!(find_feeding_topic(&other), None);
    }

    #[test]
    fn recorded_offset_is_written_as_an_offset() {
        assert_eq!(render_recorded_number("7", format_offset).into_string(), "#7");
    }

    #[test]
    fn recorded_value_that_is_not_an_offset_is_marked_malformed() {
        for recorded in ["-1", "7.5", "seven", ""] {
            let rendered = render_recorded_number(recorded, format_offset).into_string();

            assert!(
                rendered.contains(r#"<span class="badge" data-variant="destructive">malformed</span>"#),
                "{recorded:?}: {rendered}"
            );
            assert!(!rendered.contains('#'), "{recorded:?}: {rendered}");
        }
    }

    #[test]
    fn unreadable_table_row_names_the_table_and_why_linking_only_its_namespace() {
        let table = UnreadableTable {
            ident: TableIdent::new(
                NamespaceIdent::from_strs(["icegate", "sub"]).expect("namespace"),
                "logs".to_string(),
            ),
            reason: "metadata file is gone".to_string(),
        };

        let rendered = render_unreadable_table(&table, TableListScope::Catalog).into_string();

        // The listing named the namespace, so its page loads; the table's own page would not.
        assert!(
            rendered.contains(r#"<td><a href="/catalog/icegate%1Fsub">icegate.sub</a></td><td>logs</td>"#),
            "{rendered}"
        );
        assert!(
            rendered
                .contains(r#"<span class="badge" data-variant="destructive">unreadable</span> metadata file is gone"#),
            "{rendered}"
        );
        assert_eq!(rendered.matches("href").count(), 1, "{rendered}");
    }
}
