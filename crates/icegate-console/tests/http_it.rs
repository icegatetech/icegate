//! The pipeline, queue and catalog screens at their HTTP boundary.

// Test setup `expect`s on steps that cannot fail in a healthy run.
#![allow(clippy::expect_used)]

mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use icegate_common::{
    ICEGATE_NAMESPACE, LOGS_TABLE, LOGS_TOPIC, OPERATIONS_TABLE, SPANS_TABLE, WAL_OFFSET_PROPERTY, WAL_SIGNALS,
    icegate_table_ident,
};
use icegate_console::catalog::CatalogReader;
use icegate_console::queue::read::LINK_CHECK_TIMEOUT;
use icegate_console::server::{REQUEST_TIMEOUT, build_router};
use icegate_console::web::format::format_count;
use icegate_console::web::pagination::PAGE_SIZE;
use icegate_queue::PreparedWalRowGroup;
use object_store::{ObjectStore, memory::InMemory};
use percent_encoding::percent_decode_str;
use tower::ServiceExt;

/// Rows the `QueueWriter` segment holds; the segment page must show this count.
const WRITTEN_ROWS: usize = 5;

/// Longest a test waits for the router to answer; every screen here reads in-memory storage,
/// so only a hang reaches it.
const RESPONSE_WAIT: Duration = Duration::from_secs(30);

/// The request timeout of a world whose storage stalls; short, so the timeout test is quick.
const STALLED_REQUEST_TIMEOUT: Duration = Duration::from_millis(50);

/// The request timeout of a world whose optional WAL link checks stall: longer than such a
/// check may take, so a page that bounds its checks answers, and shorter than
/// [`RESPONSE_WAIT`], so a page that waits on them times out under its own status. Tests with
/// it run on a paused clock, which skips the wait.
const LINK_CHECK_REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

/// A router over a fresh catalog fixture and an empty in-memory WAL.
struct World {
    router: axum::Router,
    store: Arc<InMemory>,
    catalog: support::CatalogFixture,
    // Holds the static directory until the world drops.
    _static_dir: tempfile::TempDir,
}

impl World {
    async fn start() -> Self {
        let store = Arc::new(InMemory::new());
        let dyn_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        Self::start_over(store, dyn_store, REQUEST_TIMEOUT).await
    }

    /// A world whose console reads the WAL through a store that counts its listings.
    async fn start_counting_listings() -> (Self, Arc<support::ListingCountingStore>) {
        let store = Arc::new(InMemory::new());
        let counting = Arc::new(support::ListingCountingStore::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>
        ));
        let world = Self::start_over(store, Arc::clone(&counting) as Arc<dyn ObjectStore>, REQUEST_TIMEOUT).await;
        (world, counting)
    }

    /// A world whose WAL never answers the `stalled` calls and whose screens give up after
    /// `request_timeout`.
    async fn start_stalled(stalled: support::StalledCalls, request_timeout: Duration) -> Self {
        let store = Arc::new(InMemory::new());
        let stalling = Arc::new(support::StallingStore::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            stalled,
        ));
        Self::start_over(store, stalling, request_timeout).await
    }

    /// `store` is the in-memory store tests write segments to; `dyn_store` is what the console
    /// reads, which is `store` itself unless a test wraps it.
    async fn start_over(store: Arc<InMemory>, dyn_store: Arc<dyn ObjectStore>, request_timeout: Duration) -> Self {
        let catalog = support::build_catalog().await.expect("catalog fixture");
        let mut state = support::build_app_state(&catalog.catalog, dyn_store).expect("app state");
        state.request_timeout = request_timeout;
        let static_dir = tempfile::tempdir().expect("temp dir");
        let router = build_router(state, static_dir.path());
        Self {
            router,
            store,
            catalog,
            _static_dir: static_dir,
        }
    }

    async fn get(&self, path: &str, htmx: bool) -> (StatusCode, String) {
        let mut request = Request::get(path);
        if htmx {
            request = request.header("hx-request", "true");
        }
        let response = tokio::time::timeout(
            RESPONSE_WAIT,
            self.router
                .clone()
                .oneshot(request.body(Body::empty()).expect("request builds")),
        )
        .await
        .expect("the router answers within RESPONSE_WAIT")
        .expect("router is infallible");
        let status = response.status();
        let body = response.into_body().collect().await.expect("body collects").to_bytes();
        (status, String::from_utf8(body.to_vec()).expect("body is UTF-8"))
    }
}

/// The offsets the segment table of a topic page links to, in page order. The summary above the
/// table links segments too, so the search starts at the table's body.
fn collect_segment_offsets(body: &str, topic: &str) -> Vec<u64> {
    let prefix = format!(r#"href="/queue/{topic}/segments/"#);
    let Some(table_start) = body.find("<tbody>") else {
        return Vec::new();
    };
    let body = &body[table_start..];
    body.match_indices(&prefix)
        .map(|(start, _)| {
            let rest = &body[start + prefix.len()..];
            let end = rest.find('"').expect("href closes");
            rest[..end].parse().expect("offset is a number")
        })
        .collect()
}

#[tokio::test]
async fn pipeline_page_lists_every_signal() {
    let world = World::start().await;

    let (status, body) = world.get("/", false).await;

    assert_eq!(status, StatusCode::OK);
    for signal in WAL_SIGNALS {
        assert!(body.contains(signal.topic), "topic {} missing", signal.topic);
        assert!(
            body.contains(&format!(r#"href="/queue/{}""#, signal.topic)),
            "topic link {} missing",
            signal.topic
        );
        assert!(
            body.contains(&format!(r#"href="/catalog/{ICEGATE_NAMESPACE}/{}""#, signal.table)),
            "table link {} missing",
            signal.table
        );
    }
}

#[tokio::test]
async fn pipeline_refresh_returns_only_the_panel() {
    let world = World::start().await;

    let (status, body) = world.get("/", true).await;

    assert_eq!(status, StatusCode::OK);
    assert!(!body.contains("<html"));
    assert!(body.contains(r#"id="panel""#));
}

#[tokio::test]
async fn topic_page_paginates_a_long_listing() {
    let world = World::start().await;
    for offset in 0..250 {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }
    support::commit_logs_shift(&world.catalog.catalog, 240).await.expect("commit");

    let (status, first) = world.get(&format!("/queue/{LOGS_TOPIC}"), false).await;
    assert_eq!(status, StatusCode::OK);
    let first_offsets = collect_segment_offsets(&first, LOGS_TOPIC);
    assert_eq!(first_offsets.len(), 100);
    assert_eq!(first_offsets[0], 249);

    let (status, last) = world.get(&format!("/queue/{LOGS_TOPIC}?page=3"), false).await;
    assert_eq!(status, StatusCode::OK);
    let last_offsets = collect_segment_offsets(&last, LOGS_TOPIC);
    assert_eq!(last_offsets.len(), 50);
    assert_eq!(last_offsets.last().copied(), Some(0));

    // Page 1 holds offsets 249..=150: nine above the commit, the rest at or below it.
    assert_eq!(first.matches("data-state=\"pending\"").count(), 9);
    assert_eq!(first.matches("data-state=\"shifted\"").count(), 91);
    assert_eq!(last.matches("data-state=\"pending\"").count(), 0);
    // Whether a segment is shifted, and by what, follows its offset, ahead of size and time.
    assert!(
        first.contains("<th>Offset</th><th>State</th><th>Shifted by</th><th>Size</th><th>Written</th>"),
        "{first}"
    );
}

#[tokio::test]
async fn topic_page_marks_no_row_when_the_committed_offset_does_not_resolve() {
    let world = World::start().await;
    for offset in 0..3 {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }
    // A snapshot that carries no queue offset makes the committed offset unresolvable.
    support::commit_logs_without_offset(&world.catalog.catalog)
        .await
        .expect("commit");

    let (status, body) = world.get(&format!("/queue/{LOGS_TOPIC}"), false).await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(collect_segment_offsets(&body, LOGS_TOPIC).len(), 3);
    assert!(!body.contains("data-state=\"pending\""));
    assert!(!body.contains("data-state=\"shifted\""));
    assert!(body.contains("Committed offset"));
    assert!(body.contains("unresolved"));
}

#[tokio::test]
async fn topic_page_lists_the_wal_once() {
    let (world, counting) = World::start_counting_listings().await;
    for offset in 0..5 {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }
    let shifted_by = support::commit_logs_shift(&world.catalog.catalog, 2).await.expect("commit");

    let (status, body) = world.get(&format!("/queue/{LOGS_TOPIC}"), false).await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(collect_segment_offsets(&body, LOGS_TOPIC), [4, 3, 2, 1, 0]);
    // The table's only commit is a shift commit with nothing before it: it moved #0 to #2.
    assert_eq!(
        body.matches(&format!(
            r#"href="{}/snapshots/{shifted_by}"><span class="wrap-anywhere" title="{shifted_by}">"#,
            logs_url()
        ))
        .count(),
        3,
        "{body}"
    );
    // The committed offset classifies the listed rows; it takes no listing of its own.
    assert_eq!(body.matches("data-state=\"pending\"").count(), 2);
    assert_eq!(counting.count_listings(), 1);
    // The summary links the segments the listing found, the committed one among them.
    for (label, offset) in [("Oldest", 0), ("Newest", 4)] {
        assert!(
            body.contains(&format!(
                r#"<dt>{label}</dt><dd class="font-mono"><a href="/queue/{LOGS_TOPIC}/segments/{offset}">#{offset}</a></dd>"#
            )),
            "{body}"
        );
    }
    assert!(
        body.contains(&format!(
            r#"<dt>Committed offset</dt><dd><a class="font-mono" href="/queue/{LOGS_TOPIC}/segments/2">#2</a></dd>"#
        )),
        "{body}"
    );
}

#[tokio::test]
async fn topic_page_links_the_committed_offset_only_while_the_wal_holds_it() {
    let world = World::start().await;
    // WAL cleanup has removed the shifted segments 0..=2; 3 and 4 wait to be shifted.
    for offset in 3..5 {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }
    support::commit_logs_shift(&world.catalog.catalog, 2).await.expect("commit");

    let (status, body) = world.get(&format!("/queue/{LOGS_TOPIC}"), false).await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains(r#"<dt>Committed offset</dt><dd><span class="font-mono">#2</span></dd>"#),
        "{body}"
    );
    assert!(!body.contains("/segments/2\""), "{body}");
}

#[tokio::test]
async fn queue_page_stacks_like_the_pipeline_and_links_each_table() {
    let world = World::start().await;

    let (status, body) = world.get("/queue", false).await;

    assert_eq!(status, StatusCode::OK);
    // Below `sm` each topic is a block of labelled cells, as on the pipeline.
    assert!(
        body.contains(r#"<div class="table-container" data-stack-rows>"#),
        "{body}"
    );
    for signal in WAL_SIGNALS {
        assert!(
            body.contains(&format!(
                r#"<div class="text-xs font-medium text-muted-foreground sm:hidden">Table</div><a href="/catalog/{ICEGATE_NAMESPACE}/{table}">{table}</a>"#,
                table = signal.table
            )),
            "{} missing: {body}",
            signal.table
        );
    }
}

#[tokio::test]
async fn pipeline_links_the_last_shift_commit_and_the_current_snapshot() {
    let world = World::start().await;
    let committed = support::commit_two_tenant_logs(&world.catalog.catalog).await.expect("commit");

    let (status, body) = world.get("/", false).await;

    assert_eq!(status, StatusCode::OK);
    // The table's only commit is a shift commit: it is both the last shift commit and current.
    let snapshot_url = format!("{}/snapshots/{}", logs_url(), committed.snapshot_id);
    assert!(
        body.contains(&format!(r#"<a href="{snapshot_url}">last shift commit</a>"#)),
        "{body}"
    );
    assert!(
        body.contains(&format!(
            r#"<a href="{snapshot_url}"><span class="wrap-anywhere" title="{}">"#,
            committed.snapshot_id
        )),
        "{body}"
    );
}

#[tokio::test]
async fn topic_page_without_segments_says_so() {
    let world = World::start().await;

    let (status, body) = world.get(&format!("/queue/{LOGS_TOPIC}"), false).await;

    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("no segments in the WAL"), "{body}");
    assert!(
        body.contains(&format!(
            r#"<dt>Table</dt><dd><a href="/catalog/{ICEGATE_NAMESPACE}/{LOGS_TABLE}">{LOGS_TABLE}</a></dd>"#
        )),
        "{body}"
    );
    assert!(!body.contains("<table"), "{body}");
    assert!(!body.contains(r#"aria-label="Pagination""#), "{body}");
}

#[tokio::test]
async fn unknown_url_renders_a_not_found_page_inside_the_shell() {
    let world = World::start().await;

    let (status, body) = world.get("/nothing-here", false).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body.contains("<html"), "{body}");
    assert!(body.contains(r#"aria-label="Sections""#), "{body}");
    assert!(body.contains(r#"<section id="panel""#), "{body}");
    assert!(body.contains(r#"role="alert""#), "{body}");
    assert!(!body.contains(r#"hx-get=""#), "{body}");
}

#[tokio::test]
async fn unknown_topic_is_not_found() {
    let world = World::start().await;

    let (status, _) = world.get("/queue/nope", false).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn absent_segment_is_not_found() {
    let world = World::start().await;

    let (status, _) = world.get(&format!("/queue/{LOGS_TOPIC}/segments/999"), false).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// The part of a page from its first row group on: everything the Parquet footer's row groups
/// show, and nothing the page shows before them.
fn select_row_groups(body: &str) -> &str {
    let start = body.find("<details").expect("the page has a row group");
    &body[start..]
}

#[tokio::test]
async fn absent_segment_page_says_why_and_points_to_the_nearest() {
    let world = World::start().await;
    for offset in [0, 2] {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }

    let (beyond_status, beyond) = world.get(&format!("/queue/{LOGS_TOPIC}/segments/5"), false).await;
    let (hole_status, hole) = world.get(&format!("/queue/{LOGS_TOPIC}/segments/1"), false).await;

    assert_eq!(beyond_status, StatusCode::NOT_FOUND);
    assert!(
        beyond.contains("Segment #5 has not been written yet; the newest is #2."),
        "{beyond}"
    );
    assert!(
        beyond.contains(&format!(r#"href="/queue/{LOGS_TOPIC}/segments/2">Open segment #2</a>"#)),
        "{beyond}"
    );
    assert!(!beyond.contains(r#"role="alert""#), "{beyond}");
    // A segment missing from inside the WAL is a fault, and shown as one.
    assert_eq!(hole_status, StatusCode::NOT_FOUND);
    assert!(hole.contains(r#"role="alert""#), "{hole}");
}

#[tokio::test]
async fn segment_page_renders_its_footer() {
    let world = World::start().await;
    support::write_with_queue_writer(
        Arc::clone(&world.store) as Arc<dyn ObjectStore>,
        "",
        LOGS_TOPIC,
        vec![PreparedWalRowGroup::new(
            support::build_logs_batch("acme", WRITTEN_ROWS).expect("batch"),
        )],
    )
    .await
    .expect("segment written");

    let (status, body) = world.get(&format!("/queue/{LOGS_TOPIC}/segments/0"), false).await;

    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("Segment #0 of logs"), "{body}");
    // The segment's own facts end where its file's footer begins.
    assert!(body.contains(">Parquet footer</h2>"), "{body}");
    assert!(
        body.contains(&format!(
            r#"<dt>Table</dt><dd><a href="/catalog/{ICEGATE_NAMESPACE}/{LOGS_TABLE}">{LOGS_TABLE}</a></dd>"#
        )),
        "{body}"
    );
    assert!(
        body.contains(&format!("<dt>Rows</dt><dd>{WRITTEN_ROWS}</dd>")),
        "{body}"
    );
    let row_groups = select_row_groups(&body);
    assert!(
        row_groups.contains(&format!("Row group 0: {WRITTEN_ROWS} rows")),
        "{row_groups}"
    );
    // The `tenant_id` chunk's statistics name the only tenant written, as exact bounds.
    assert!(
        row_groups.contains(r#"<td class="font-mono">tenant_id</td><td>BYTE_ARRAY</td>"#),
        "{row_groups}"
    );
    assert_eq!(
        row_groups
            .matches(r#"<td class="font-mono"><span class="wrap-anywhere" title="acme">acme</span></td>"#)
            .count(),
        2,
        "{row_groups}"
    );
    assert!(!row_groups.contains("lower bound") && !row_groups.contains("upper bound"));
}

#[tokio::test]
async fn segment_page_of_bytes_that_are_not_parquet_is_a_bad_gateway() {
    let world = World::start().await;
    support::put_unreadable_segment(world.store.as_ref(), LOGS_TOPIC, 7)
        .await
        .expect("segment");

    let (status, body) = world.get(&format!("/queue/{LOGS_TOPIC}/segments/7"), true).await;

    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(body.contains(r#"id="panel""#), "{body}");
    assert!(!body.contains("<html"), "{body}");
    assert!(body.contains(r#"data-variant="destructive""#), "{body}");
}

#[tokio::test]
async fn pipeline_page_shows_a_missing_table_on_its_row_only() {
    let world = World::start().await;
    support::put_segment(world.store.as_ref(), LOGS_TOPIC, 0)
        .await
        .expect("segment");
    support::commit_logs_shift(&world.catalog.catalog, 0).await.expect("commit");
    world
        .catalog
        .catalog
        .drop_table(&icegate_table_ident(OPERATIONS_TABLE))
        .await
        .expect("drop operations");

    let (status, body) = world.get("/", false).await;

    assert_eq!(status, StatusCode::OK);
    let rows: Vec<&str> = body.split("<tr>").skip(2).collect();
    assert_eq!(rows.len(), WAL_SIGNALS.len(), "one row per signal");
    for (row, signal) in rows.iter().zip(WAL_SIGNALS) {
        assert!(row.contains(&format!(r#"href="/queue/{}""#, signal.topic)));
        // The unreadable-table text appears on the dropped table's row and no other.
        assert_eq!(
            row.contains("table unreadable:"),
            signal.table == OPERATIONS_TABLE,
            "row {}",
            signal.topic
        );
    }
    let logs = rows[0];
    assert!(logs.contains("Caught up"));
    // The WAL still holds the committed segment, so the offset links to it.
    assert!(
        logs.contains(&format!(r#"committed <a href="/queue/{LOGS_TOPIC}/segments/0">#0</a>"#)),
        "{logs}"
    );
    let operations = rows[WAL_SIGNALS.len() - 1];
    assert!(operations.contains("Error"));
    assert!(operations.contains(r#"data-variant="destructive""#));
}

#[tokio::test]
async fn refresh_of_a_failing_read_swaps_in_the_error_panel() {
    let world = World::start().await;
    let cases = [
        (
            &world,
            "/queue/nope".to_string(),
            StatusCode::NOT_FOUND,
            // A topic that does not exist is a failure, shown as an alert.
            r#"role="alert""#,
            // A page that does not exist cannot be fixed by a retry.
            false,
        ),
        (
            &world,
            format!("/queue/{LOGS_TOPIC}/segments/999"),
            StatusCode::NOT_FOUND,
            // The WAL is empty here, so the page says so instead of pointing to a segment.
            "The WAL of logs holds no segments.",
            // The segment page has no Refresh button.
            false,
        ),
    ];

    for (world, path, expected_status, expected_content, has_refresh) in cases {
        let (status, body) = world.get(&path, true).await;

        assert_eq!(status, expected_status, "{path}");
        assert!(body.contains(r#"id="panel""#), "{path}");
        assert!(!body.contains("<html"), "{path}");
        assert!(body.contains(expected_content), "{path}: {body}");
        assert_eq!(body.contains(r#"hx-get=""#), has_refresh, "{path}");
        // The breadcrumb leads back to the section either way.
        assert!(body.contains(r#"<a href="/queue">Queue</a>"#), "{path}: {body}");
    }
}

#[tokio::test]
async fn refresh_that_times_out_swaps_in_the_timeout_panel() {
    let world = World::start_stalled(support::StalledCalls::Listings, STALLED_REQUEST_TIMEOUT).await;
    let path = format!("/queue/{LOGS_TOPIC}?page=2");

    let (status, body) = world.get(&path, true).await;

    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
    assert!(body.contains(r#"id="panel""#), "{body}");
    assert!(!body.contains("<html"), "{body}");
    assert!(body.contains(r#"role="alert""#), "{body}");
    // The Refresh retries the very screen that timed out, page included.
    assert!(body.contains(&format!(r#"hx-get="{path}""#)), "{body}");
}

#[tokio::test]
async fn navigation_that_times_out_renders_the_timeout_panel_in_its_section() {
    let world = World::start_stalled(support::StalledCalls::Listings, STALLED_REQUEST_TIMEOUT).await;

    let (status, body) = world.get(&format!("/queue/{LOGS_TOPIC}"), false).await;

    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
    assert!(body.contains("<html"), "{body}");
    assert!(body.contains(r#"id="panel""#), "{body}");
    assert!(body.contains(r#"role="alert""#), "{body}");
    assert!(body.contains(r#"href="/queue" aria-current="page""#), "{body}");
}

#[tokio::test(start_paused = true)]
async fn snapshot_page_does_not_wait_on_a_stalled_wal_check() {
    assert!(LINK_CHECK_REQUEST_TIMEOUT > LINK_CHECK_TIMEOUT);
    let world = World::start_stalled(support::StalledCalls::Heads, LINK_CHECK_REQUEST_TIMEOUT).await;
    let committed = support::commit_two_tenant_logs(&world.catalog.catalog).await.expect("commit");
    for offset in [0, support::TWO_TENANT_OFFSET] {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }

    let (status, body) = world
        .get(&format!("{}/snapshots/{}", logs_url(), committed.snapshot_id), false)
        .await;

    assert_eq!(status, StatusCode::OK, "{body}");
    // The WAL holds both ends of the run, but the check never answered: nothing links.
    assert!(
        body.contains(&format!(
            r#"<dt>WAL segments</dt><dd><span class="font-mono">#0</span>–<span class="font-mono">#{}</span>"#,
            support::TWO_TENANT_OFFSET
        )),
        "{body}"
    );
    assert!(!body.contains(&format!("/queue/{LOGS_TOPIC}/segments/")), "{body}");
}

#[tokio::test(start_paused = true)]
async fn snapshots_tab_does_not_wait_on_a_stalled_wal_listing() {
    assert!(LINK_CHECK_REQUEST_TIMEOUT > LINK_CHECK_TIMEOUT);
    let world = World::start_stalled(support::StalledCalls::Listings, LINK_CHECK_REQUEST_TIMEOUT).await;
    support::put_segment(world.store.as_ref(), LOGS_TOPIC, 2)
        .await
        .expect("segment");
    support::commit_logs_shift(&world.catalog.catalog, 2).await.expect("commit");

    let (status, body) = world.get(&format!("{}?tab=snapshots", logs_url()), false).await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains(r#"<td data-column="queue-offset">#2</td>"#), "{body}");
}

#[tokio::test(start_paused = true)]
async fn snapshots_tab_of_a_missing_table_answers_without_waiting_on_the_wal_listing() {
    let world = World::start_stalled(support::StalledCalls::Listings, LINK_CHECK_REQUEST_TIMEOUT).await;
    world
        .catalog
        .catalog
        .drop_table(&icegate_table_ident(LOGS_TABLE))
        .await
        .expect("drop logs");
    let started = tokio::time::Instant::now();

    let (status, body) = world.get(&format!("{}?tab=snapshots", logs_url()), false).await;

    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    // On the paused clock, time passes only while something waits on a timer.
    assert_eq!(started.elapsed(), Duration::ZERO);
}

/// Every `tab` value the table page accepts.
const TABLE_TABS: [&str; 7] = [
    "overview",
    "schema",
    "partitioning",
    "sort-order",
    "properties",
    "snapshots",
    "metadata-log",
];

/// The `logs` table URL prefix the catalog tests address.
fn logs_url() -> String {
    format!("/catalog/{ICEGATE_NAMESPACE}/{LOGS_TABLE}")
}

/// The numbers the `<dt>{label}</dt>` fields of `body` show, in page order.
///
/// Iceberg's view of a data file labels its count `Records`; the Parquet footer labels its own
/// `Rows`. Both are counts, shown with their thousands grouped.
fn collect_field_numbers(body: &str, label: &str) -> Vec<u64> {
    let field = format!("<dt>{label}</dt><dd>");
    body.match_indices(&field)
        .map(|(start, _)| {
            let rest = &body[start + field.len()..];
            let end = rest.find('<').expect("field closes");
            rest[..end].replace(',', "").parse().expect("the field is a number")
        })
        .collect()
}

#[tokio::test]
async fn catalog_page_links_each_table() {
    let world = World::start().await;

    let (status, body) = world.get("/catalog", false).await;

    assert_eq!(status, StatusCode::OK);
    assert!(body.contains(&format!(r#"href="{}""#, logs_url())), "{body}");
    assert!(body.contains(&format!(r#"href="/catalog/{ICEGATE_NAMESPACE}/{SPANS_TABLE}""#)));
    // A table a WAL topic feeds links to that topic.
    assert!(
        body.contains(&format!(r#"<td><a href="/queue/{LOGS_TOPIC}">{LOGS_TOPIC}</a></td>"#)),
        "{body}"
    );
}

/// The `<tr>` rows of the catalog page's table list, in page order.
fn collect_table_rows(body: &str) -> Vec<&str> {
    let tbody = body.find("<tbody>").expect("the list has a body");
    body[tbody..]
        .split("<tr>")
        .skip(1)
        .map(|row| row.split("</tr>").next().expect("row closes"))
        .collect()
}

#[tokio::test]
async fn catalog_page_shows_a_table_that_cannot_be_loaded_in_its_own_row() {
    let world = World::start().await;
    support::delete_table_metadata(&world.catalog.catalog, &icegate_table_ident(OPERATIONS_TABLE))
        .await
        .expect("delete operations metadata");

    let (status, body) = world.get("/catalog", false).await;

    assert_eq!(status, StatusCode::OK);
    let rows = collect_table_rows(&body);
    assert_eq!(rows.len(), WAL_SIGNALS.len(), "{body}");
    for signal in WAL_SIGNALS {
        let row = rows
            .iter()
            .find(|row| {
                row.contains(&format!("<td>{}</td>", signal.table)) || row.contains(&format!(">{}</a>", signal.table))
            })
            .unwrap_or_else(|| panic!("no row for {}", signal.table));
        let is_broken = signal.table == OPERATIONS_TABLE;
        let link = format!(r#"href="/catalog/{ICEGATE_NAMESPACE}/{}""#, signal.table);
        assert_eq!(row.contains(&link), !is_broken, "link of {}: {row}", signal.table);
        assert_eq!(
            row.contains(r#"<span class="badge" data-variant="destructive">unreadable</span>"#),
            is_broken,
            "badge of {}: {row}",
            signal.table
        );
    }
}

#[tokio::test]
async fn nested_namespace_table_link_round_trips() {
    let world = World::start().await;
    let nested = support::create_nested_table(&world.catalog.catalog)
        .await
        .expect("nested table");

    let (status, catalog) = world.get("/catalog", false).await;
    assert_eq!(status, StatusCode::OK);
    // The namespace's levels are joined by U+001F and every reserved character is
    // percent-encoded: `%` as `%25`, the space as `%20`.
    let href = "/catalog/icegate%1Fsub/50%2541%20x";
    assert!(catalog.contains(&format!(r#"href="{href}""#)), "{catalog}");
    let namespace_href = "/catalog/icegate%1Fsub";
    assert!(
        catalog.contains(&format!(r#"<td><a href="{namespace_href}">icegate.sub</a></td>"#)),
        "{catalog}"
    );

    // The namespace's page lists its tables, the nested one with the same link.
    let (status, namespace) = world.get(namespace_href, false).await;
    assert_eq!(status, StatusCode::OK, "{namespace}");
    assert!(namespace.contains("Namespace icegate.sub"), "{namespace}");
    assert!(namespace.contains(">Properties</h2>"), "{namespace}");
    // The page names its namespace, so its table list does not repeat it on every row.
    assert!(!namespace.contains("<th>Namespace</th>"), "{namespace}");
    assert!(catalog.contains("<th>Namespace</th>"), "{catalog}");
    assert!(namespace.contains(&format!(r#"href="{href}""#)), "{namespace}");

    let (status, table) = world.get(href, false).await;

    assert_eq!(status, StatusCode::OK, "{table}");
    assert!(table.contains(&format!("Table icegate.sub.{}", nested.name)), "{table}");
    assert!(table.contains(&format!(r#"href="{href}?tab=schema""#)), "{table}");
}

#[tokio::test]
async fn table_tabs_render() {
    let world = World::start().await;
    let committed = support::commit_two_tenant_logs(&world.catalog.catalog).await.expect("commit");
    let table = world
        .catalog
        .catalog
        .load_table(&icegate_table_ident(LOGS_TABLE))
        .await
        .expect("load logs table");
    let metadata = table.metadata();
    // The definitions the fixture created the table from, not values read off the page.
    let schema = icegate_common::schema::logs_schema().expect("logs schema");
    let spec = icegate_common::schema::logs_partition_spec(&schema).expect("logs partition spec");
    let order = icegate_common::schema::logs_sort_order(&schema).expect("logs sort order");

    let mut expected: Vec<(&str, Vec<String>)> = vec![
        (
            "overview",
            vec![
                format!("<dt>Format version</dt><dd>{}</dd>", metadata.format_version()),
                format!("/snapshots/{}\"", committed.snapshot_id),
                format!(r#"<dt>WAL topic</dt><dd><a href="/queue/{LOGS_TOPIC}">{LOGS_TOPIC}</a></dd>"#),
                // The fixture's only commit is a shift commit, so it is also the last one.
                format!(
                    r#"<dt>Last shift commit</dt><dd><span class="font-mono"><a href="{}/snapshots/{id}"><span class="wrap-anywhere" title="{id}">"#,
                    logs_url(),
                    id = committed.snapshot_id
                ),
                format!(
                    r#"<dt>Current schema</dt><dd><a href="{}?tab=schema#schema-{id}">id {id}</a></dd>"#,
                    logs_url(),
                    id = metadata.current_schema_id()
                ),
                format!(
                    "<dt>Records</dt><dd>{}</dd>",
                    u64::from(support::TENANT_A_ROWS) + u64::from(support::TENANT_B_ROWS)
                ),
                format!("<dt>Data files</dt><dd>{}</dd>", committed.file_count),
            ],
        ),
        (
            "schema",
            schema
                .as_struct()
                .fields()
                .iter()
                .map(|field| format!(r#"<td class="font-mono">{}</td>"#, field.name))
                .collect(),
        ),
        (
            "partitioning",
            spec.fields()
                .iter()
                .flat_map(|field| {
                    [
                        format!(r#"<td class="font-mono">{}</td>"#, field.name),
                        format!("<td>{}</td>", field.transform),
                    ]
                })
                .collect(),
        ),
        (
            "sort-order",
            order
                .fields
                .iter()
                .flat_map(|field| {
                    let name = schema.name_by_field_id(field.source_id).expect("sort source column");
                    // The link targets the column's row by the id the table assigned it.
                    let table_field_id = metadata
                        .current_schema()
                        .field_id_by_name(name)
                        .expect("table column");
                    [
                        format!(
                            r#"<td class="font-mono"><a href="{}?tab=schema#schema-{}-field-{table_field_id}">{name}</a></td>"#,
                            logs_url(),
                            metadata.current_schema_id()
                        ),
                        format!("<td>{}</td>", field.direction),
                    ]
                })
                .collect(),
        ),
        (
            "snapshots",
            vec![format!(
                r#"<td data-column="queue-offset">#{}</td>"#,
                support::TWO_TENANT_OFFSET
            )],
        ),
    ];
    // A table created without properties shows the empty state instead of rows.
    expected.push((
        "properties",
        if metadata.properties().is_empty() {
            vec!["no properties".to_string()]
        } else {
            metadata
                .properties()
                .keys()
                .map(|key| format!(r#"<td class="font-mono">{key}</td>"#))
                .collect()
        },
    ));
    assert!(
        !metadata.metadata_log().is_empty(),
        "the commit left a previous metadata file"
    );
    expected.push((
        "metadata-log",
        metadata
            .metadata_log()
            .iter()
            .map(|entry| entry.metadata_file.clone())
            .collect(),
    ));

    // Each definition's heading is the target every reference to it links to.
    for (tab, contents) in &mut expected {
        let anchor = match *tab {
            "schema" => format!(
                r#"<tr id="schema-{}-field-{}">"#,
                metadata.current_schema_id(),
                metadata.current_schema().as_struct().fields()[0].id
            ),
            "partitioning" => format!(r#"id="partitioning-{}""#, metadata.default_partition_spec_id()),
            "sort-order" => format!(r#"id="sort-order-{}""#, metadata.default_sort_order_id()),
            _ => continue,
        };
        contents.push(anchor);
    }

    assert_eq!(expected.len(), TABLE_TABS.len());
    for (tab, contents) in expected {
        assert!(TABLE_TABS.contains(&tab), "unknown tab {tab}");
        let (status, body) = world.get(&format!("{}?tab={tab}", logs_url()), false).await;
        assert_eq!(status, StatusCode::OK, "tab {tab}");
        assert!(
            body.contains(&format!(r#"href="{}?tab={tab}""#, logs_url())),
            "tab {tab} link"
        );
        assert!(!contents.is_empty(), "tab {tab} expects some content");
        for content in contents {
            assert!(body.contains(&content), "tab {tab} lacks {content}");
        }
    }

    // No `tab` is the overview.
    let (status, overview) = world.get(&logs_url(), false).await;
    assert_eq!(status, StatusCode::OK);
    assert!(overview.contains(&format!("/snapshots/{}\"", committed.snapshot_id)));
}

#[tokio::test]
async fn snapshot_without_a_queue_offset_shows_a_dash() {
    let world = World::start().await;
    support::commit_logs_without_offset(&world.catalog.catalog)
        .await
        .expect("commit");

    let (status, body) = world.get(&format!("{}?tab=snapshots", logs_url()), false).await;

    assert_eq!(status, StatusCode::OK);
    assert!(body.contains(r#"<td data-column="queue-offset">—</td>"#), "{body}");
}

/// Commits one logs file whose snapshot carries `properties`; returns the snapshot's page URL.
async fn commit_logs_with_properties(world: &World, properties: &[(&str, &str)]) -> String {
    let properties = properties
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect();
    let committed = support::append_logs_rows(&world.catalog.catalog, &[("tenant-a", 1)], properties)
        .await
        .expect("commit");
    format!("{}/snapshots/{}", logs_url(), committed.snapshot_id)
}

#[tokio::test]
async fn snapshot_page_names_the_writer_as_text_without_a_jobs_section() {
    let world = World::start().await;
    let task = "0192f3a4-7b1c-7d2e-9a10-5c3b8e4f6a21";
    let snapshot_url = commit_logs_with_properties(
        &world,
        &[
            ("icegate.job.code", "shift_logs"),
            ("icegate.job.iteration", "12"),
            ("icegate.job.task", task),
        ],
    )
    .await;

    let (status, body) = world.get(&snapshot_url, false).await;

    assert_eq!(status, StatusCode::OK);
    let Some((written_by, _)) = body
        .split_once("<dt>Written by</dt>")
        .and_then(|(_, rest)| rest.split_once("</dd>"))
    else {
        panic!("the page names the task that wrote the snapshot: {body}");
    };
    // The task id is shortened like every id on the jobs screens, whole in its tooltip and its
    // copy button.
    assert!(
        written_by.starts_with(&format!(
            r#"<dd class="break-all">shift_logs run #12, task <span class="font-mono"><span class="wrap-anywhere" title="{task}">0192f3…4f6a21</span>"#
        )),
        "{written_by}"
    );
    assert!(
        written_by.contains(&format!(r#"data-copy="{task}" aria-label="Copy task id""#)),
        "{written_by}"
    );
    assert!(!body.contains("/jobs/run"), "{body}");
}

#[tokio::test]
async fn snapshot_without_a_task_identity_shows_no_writer() {
    let world = World::start().await;
    let snapshot_url = commit_logs_with_properties(&world, &[("icegate.queue.offset", "3")]).await;

    let (status, body) = world.get(&snapshot_url, false).await;

    assert_eq!(status, StatusCode::OK);
    assert!(!body.contains("Written by"), "{body}");
}

#[tokio::test]
async fn snapshot_with_a_malformed_task_identity_shows_no_writer() {
    let world = World::start().await;
    // A run that is not a number, and a task id the run resolver would refuse; each with the
    // property row that shows the malformed value as recorded.
    let cases = [
        (
            "abc",
            "0192f3a4-7b1c-7d2e-9a10-5c3b8e4f6a21",
            r#"<dt class="font-mono">icegate.job.iteration</dt><dd class="font-mono break-all">abc</dd>"#,
        ),
        (
            "12",
            "commit",
            r#"<dt class="font-mono">icegate.job.task</dt><dd class="font-mono break-all">commit</dd>"#,
        ),
    ];

    for (iteration, task, malformed_row) in cases {
        let snapshot_url = commit_logs_with_properties(
            &world,
            &[
                ("icegate.job.code", "shift_logs"),
                ("icegate.job.iteration", iteration),
                ("icegate.job.task", task),
            ],
        )
        .await;

        let (status, body) = world.get(&snapshot_url, false).await;

        assert_eq!(status, StatusCode::OK);
        assert!(!body.contains("Written by"), "{body}");
        // The raw properties stay listed.
        assert!(body.contains(malformed_row), "{body}");
    }
}

#[tokio::test]
async fn snapshots_tab_lists_the_newest_snapshot_first() {
    let world = World::start().await;
    let older = support::commit_logs_shift(&world.catalog.catalog, 1).await.expect("commit");
    let newer = support::commit_logs_shift(&world.catalog.catalog, 2).await.expect("commit");

    let (status, body) = world.get(&format!("{}?tab=snapshots", logs_url()), false).await;

    assert_eq!(status, StatusCode::OK);
    let newer_at = body.find(&format!("/snapshots/{newer}\"")).expect("newer listed");
    let older_at = body.find(&format!("/snapshots/{older}\"")).expect("older listed");
    assert!(newer_at < older_at, "newest snapshot comes first");
    // The newer snapshot's parent is the older one, which the table still holds: a reference,
    // so its id is shortened, unlike the row's own.
    assert!(
        body.contains(&format!(
            r#"<td><span class="font-mono"><a href="{}/snapshots/{older}"><span class="wrap-anywhere" title="{older}">"#,
            logs_url()
        )),
        "{body}"
    );
    assert!(body.contains(r#"<td data-column="queue-offset">#2</td>"#));
    assert!(body.contains(r#"<td data-column="queue-offset">#1</td>"#));
}

#[tokio::test]
async fn snapshots_tab_paginates_and_refresh_keeps_the_page() {
    let world = World::start().await;
    let total = PAGE_SIZE + 1;
    let mut snapshot_ids = Vec::new();
    for offset in 0..total {
        let offset = u64::try_from(offset).expect("offset fits");
        snapshot_ids.push(
            support::commit_logs_shift(&world.catalog.catalog, offset)
                .await
                .expect("commit"),
        );
    }
    let table_url = logs_url();

    let (_, first) = world.get(&format!("{table_url}?tab=snapshots"), false).await;
    let (status, second) = world.get(&format!("{table_url}?tab=snapshots&page=2"), true).await;

    assert_eq!(first.matches(r#"data-column="queue-offset""#).count(), PAGE_SIZE);
    // Maud escapes `&` in attribute values.
    assert!(first.contains(&format!(r#"href="{table_url}?tab=snapshots&amp;page=2""#)));
    assert_eq!(status, StatusCode::OK);
    assert_eq!(second.matches(r#"data-column="queue-offset""#).count(), 1);
    // The oldest snapshot is the only one past the first page.
    assert!(second.contains(&format!("/snapshots/{}\"", snapshot_ids[0])));
    assert!(second.contains(&format!(r#"hx-get="{table_url}?tab=snapshots&amp;page=2""#)));
}

#[tokio::test]
async fn table_page_without_snapshots_renders_empty_state() {
    let world = World::start().await;
    let spans = format!("/catalog/{ICEGATE_NAMESPACE}/{SPANS_TABLE}");

    let (overview_status, overview) = world.get(&spans, false).await;
    let (snapshots_status, snapshots) = world.get(&format!("{spans}?tab=snapshots"), false).await;

    assert_eq!(overview_status, StatusCode::OK);
    assert_eq!(snapshots_status, StatusCode::OK);
    assert!(overview.contains("no snapshot"));
    assert!(
        overview.contains("<dt>Last shift commit</dt><dd>no shift commit</dd>"),
        "{overview}"
    );
    // Without a snapshot there is no summary to take totals from, so the rows are left out.
    assert!(!overview.contains("<dt>Records</dt>"), "{overview}");
    assert!(snapshots.contains("no snapshot"));
}

#[tokio::test]
async fn snapshots_tab_refresh_keeps_its_tab_and_page() {
    let world = World::start().await;
    support::commit_two_tenant_logs(&world.catalog.catalog).await.expect("commit");

    let (status, body) = world.get(&format!("{}?tab=snapshots", logs_url()), true).await;

    assert_eq!(status, StatusCode::OK);
    assert!(!body.contains("<html"));
    assert!(body.contains(&format!(r#"hx-get="{}?tab=snapshots""#, logs_url())));
}

#[tokio::test]
async fn segment_page_shows_its_shift_and_its_neighbours() {
    let world = World::start().await;
    for offset in 0..3 {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }
    let shifted_by = support::commit_logs_shift(&world.catalog.catalog, 1).await.expect("commit");
    let segment_url = |offset: u64| format!("/queue/{LOGS_TOPIC}/segments/{offset}");

    let (status, shifted) = world.get(&segment_url(1), false).await;
    let (_, pending) = world.get(&segment_url(2), false).await;
    let (_, first) = world.get(&segment_url(0), false).await;

    assert_eq!(status, StatusCode::OK, "{shifted}");
    assert!(shifted.contains(r#"data-state="shifted""#), "{shifted}");
    assert!(
        shifted.contains(&format!(
            r#"<dt>Shifted by</dt><dd><span class="font-mono"><a href="{}/snapshots/{shifted_by}"><span class="wrap-anywhere" title="{shifted_by}">"#,
            logs_url()
        )),
        "{shifted}"
    );
    assert!(
        shifted.contains(&format!(
            r#"<dt>Previous</dt><dd><a href="{}">#0</a></dd>"#,
            segment_url(0)
        )),
        "{shifted}"
    );
    assert!(
        shifted.contains(&format!(r#"<dt>Next</dt><dd><a href="{}">#2</a></dd>"#, segment_url(2))),
        "{shifted}"
    );
    assert!(pending.contains(r#"data-state="pending""#), "{pending}");
    // The WAL has no segment after the newest; cleanup can leave holes too, so the page says
    // only that the WAL does not hold one, not that none was written yet.
    assert!(
        pending.contains(r#"<dt>Next</dt><dd><span class="text-muted-foreground">not in the WAL</span></dd>"#),
        "{pending}"
    );
    assert!(
        first.contains(
            r#"<dt>Previous</dt><dd><span class="text-muted-foreground">none: this is the first offset</span></dd>"#
        ),
        "{first}"
    );
}

#[tokio::test]
async fn snapshots_tab_links_an_offset_the_wal_still_holds_and_marks_roles() {
    let world = World::start().await;
    for offset in 0..3 {
        support::put_segment(world.store.as_ref(), LOGS_TOPIC, offset)
            .await
            .expect("segment");
    }
    support::commit_logs_shift(&world.catalog.catalog, 2).await.expect("commit");

    let (status, body) = world.get(&format!("{}?tab=snapshots", logs_url()), false).await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains(&format!(
            r#"<td data-column="queue-offset"><a href="/queue/{LOGS_TOPIC}/segments/2">#2</a></td>"#
        )),
        "{body}"
    );
    // Both badges share one line under the id, narrower than it, so the pinned column is no
    // wider than the ids it lists.
    assert!(
        body.contains(
            r#"<div class="mt-1 flex flex-wrap gap-1 font-sans"><span class="badge" data-variant="secondary" data-tooltip="The table's current snapshot">current</span><span class="badge" data-variant="secondary" data-tooltip="The last shift commit">shifted</span></div>"#
        ),
        "{body}"
    );
}

/// The entry links of a `logs` metadata log `body` shows, in page order, each as its URL and
/// the metadata file location its one path segment decodes to.
fn collect_metadata_log_links(body: &str) -> Vec<(String, String)> {
    let prefix = format!(r#"href="{}/metadata-log/"#, logs_url());
    body.match_indices(&prefix)
        .map(|(start, _)| {
            let rest = &body[start + prefix.len()..];
            let segment = &rest[..rest.find('"').expect("href closes")];
            assert!(!segment.contains('/'), "the location is one path segment: {segment}");
            let location = percent_decode_str(segment)
                .decode_utf8()
                .expect("the segment is UTF-8")
                .into_owned();
            (format!("{}/metadata-log/{segment}", logs_url()), location)
        })
        .collect()
}

/// The URL `links`, as [`collect_metadata_log_links`] read them, give the entry of `location`.
fn find_metadata_log_url<'a>(links: &'a [(String, String)], location: &str) -> &'a str {
    let (url, _) = links
        .iter()
        .find(|(_, linked)| linked == location)
        .unwrap_or_else(|| panic!("no link to {location} in {links:?}"));
    url
}

/// The value of the `<dt>{label}</dt>` field of `body`.
fn select_field(body: &str, label: &str) -> String {
    let (_, rest) = body
        .split_once(&format!("<dt>{label}</dt><dd>"))
        .unwrap_or_else(|| panic!("no {label} in {body}"));
    rest.split_once("</dd>").expect("the field closes").0.to_string()
}

#[tokio::test]
async fn metadata_log_links_each_earlier_metadata_file_by_its_location() {
    let world = World::start().await;
    let committed = support::commit_two_tenant_logs(&world.catalog.catalog).await.expect("commit");
    support::commit_logs_shift(&world.catalog.catalog, support::TWO_TENANT_OFFSET + 1)
        .await
        .expect("second commit");
    let table = world
        .catalog
        .catalog
        .load_table(&icegate_table_ident(LOGS_TABLE))
        .await
        .expect("load logs");
    let entry_paths: Vec<&str> = table
        .metadata()
        .metadata_log()
        .iter()
        .map(|entry| entry.metadata_file.as_str())
        .collect();
    // The table's creation and the first commit each left a metadata file behind.
    let [oldest_path, newer_path] = entry_paths[..] else {
        panic!("two earlier metadata files expected, got {entry_paths:?}");
    };

    let (status, log) = world.get(&format!("{}?tab=metadata-log", logs_url()), false).await;
    let links = collect_metadata_log_links(&log);
    let (oldest_url, newer_url) = (
        find_metadata_log_url(&links, oldest_path),
        find_metadata_log_url(&links, newer_path),
    );
    let (oldest_status, oldest) = world.get(oldest_url, false).await;
    let (newer_status, newer) = world.get(newer_url, false).await;
    let (missing_status, _) = world
        .get(
            &format!("{}/metadata-log/%2Fnowhere%2F00099-absent.metadata.json", logs_url()),
            false,
        )
        .await;

    assert_eq!(status, StatusCode::OK);
    // Newest first, one link each.
    let linked: Vec<&str> = links.iter().map(|(_, location)| location.as_str()).collect();
    assert_eq!(linked, [newer_path, oldest_path], "{log}");
    assert_eq!(oldest_status, StatusCode::OK, "{oldest}");
    // The link opens the file it names, whatever its place in the log.
    assert!(oldest.contains(&format!(r#"break-all">{oldest_path}<"#)), "{oldest}");
    // The oldest file predates the commit: it holds no snapshot, and the table now does.
    assert!(
        oldest.contains("<dt>Current snapshot</dt><dd>no snapshot</dd>"),
        "{oldest}"
    );
    assert!(!oldest.contains(&committed.snapshot_id.to_string()), "{oldest}");
    assert!(
        oldest.contains("<dt>Previous entry</dt><dd><span class=\"text-muted-foreground\">none"),
        "{oldest}"
    );
    // Its neighbours are linked as the tab links them: the next file, and for the newest entry
    // the table's current metadata.
    let link_to = |url: &str| format!(r#"<a href="{url}">"#);
    assert!(
        select_field(&oldest, "Next entry").contains(&link_to(newer_url)),
        "{oldest}"
    );
    assert_eq!(newer_status, StatusCode::OK, "{newer}");
    assert!(
        select_field(&newer, "Previous entry").contains(&link_to(oldest_url)),
        "{newer}"
    );
    assert_eq!(
        select_field(&newer, "Next entry"),
        format!("{}the table's current metadata</a>", link_to(&logs_url()))
    );
    assert_eq!(missing_status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn metadata_log_entries_sharing_a_file_name_each_open_their_own_file() {
    let world = World::start().await;
    let twins = support::write_twin_metadata_files(&world.catalog.catalog)
        .await
        .expect("twin metadata files");
    support::register_logs_with_metadata_log(&world.catalog.catalog, &twins.committed, &[&twins.older, &twins.newer])
        .await
        .expect("log both files");
    let file_name = |path: &str| path.rsplit_once('/').expect("the path has a directory").1.to_string();
    assert_ne!(twins.older, twins.newer);
    assert_eq!(file_name(&twins.older), file_name(&twins.newer));

    let (_, log) = world.get(&format!("{}?tab=metadata-log", logs_url()), false).await;
    let links = collect_metadata_log_links(&log);
    let older_url = find_metadata_log_url(&links, &twins.older).to_string();
    let newer_url = find_metadata_log_url(&links, &twins.newer).to_string();
    let (older_status, older) = world.get(&older_url, false).await;
    let (newer_status, newer) = world.get(&newer_url, false).await;

    assert_ne!(older_url, newer_url);
    assert_eq!(older_status, StatusCode::OK, "{older}");
    assert!(older.contains(&format!(r#"break-all">{}<"#, twins.older)), "{older}");
    assert_eq!(select_field(&older, "Snapshots"), "0", "{older}");
    assert_eq!(newer_status, StatusCode::OK, "{newer}");
    assert!(newer.contains(&format!(r#"break-all">{}<"#, twins.newer)), "{newer}");
    assert_eq!(select_field(&newer, "Snapshots"), "1", "{newer}");

    // The log drops its older entry: that entry's link must find nothing, not the file that
    // shares its name.
    support::register_logs_with_metadata_log(&world.catalog.catalog, &twins.committed, &[&twins.newer])
        .await
        .expect("prune the older entry");

    let (pruned_status, pruned) = world.get(&older_url, false).await;
    let (kept_status, _) = world.get(&newer_url, false).await;

    assert_eq!(pruned_status, StatusCode::NOT_FOUND, "{pruned}");
    assert_eq!(kept_status, StatusCode::OK);
}

#[tokio::test]
async fn snapshot_page_lists_every_data_file_marked_extracted() {
    let world = World::start().await;
    let committed = support::commit_two_tenant_logs(&world.catalog.catalog).await.expect("commit");
    let snapshot_url = format!("{}/snapshots/{}", logs_url(), committed.snapshot_id);
    let manifest_url = format!("{snapshot_url}/manifests/0");

    let (status, snapshot) = world.get(&snapshot_url, false).await;

    assert_eq!(status, StatusCode::OK);
    // Every data file of the snapshot is listed on its page, marked as gathered from the
    // manifests, each led by its manifest and linking to its own page.
    assert!(
        snapshot.contains(r#"id="data-files">Data files <span class="badge" data-variant="outline""#),
        "{snapshot}"
    );
    assert!(snapshot.contains(">extracted</span></h2>"), "{snapshot}");
    // The entry's snapshot follows its status, which says whether it added or deleted the file.
    assert!(
        snapshot.contains("<th>Manifest</th><th>#</th><th>Status</th><th>By snapshot</th>"),
        "{snapshot}"
    );
    // Files read by their names: the link shows the path's last segment, the path is the title.
    for entry_index in 0..committed.file_count {
        let link = format!(r#"href="{manifest_url}/entries/{entry_index}"><span class="wrap-anywhere" title=""#);
        let (path, rest) = snapshot
            .split_once(&link)
            .and_then(|(_, after)| after.split_once("\">"))
            .unwrap_or_else(|| panic!("entry {entry_index} link in {snapshot}"));
        let shown = rest.split_once('<').expect("link text").0;
        assert!(path.contains('/'), "{path}");
        assert!(!shown.contains('/'), "entry {entry_index} shows {shown}");
    }
    // A standard metric is written as a count, the recorded value on hover.
    assert!(
        snapshot.contains(r#"<dt class="font-mono">total-records</dt><dd><span title=""#),
        "{snapshot}"
    );
    assert!(
        snapshot.contains(&format!(
            "Entries gathered from every manifest above: {}.",
            committed.file_count
        )),
        "{snapshot}"
    );
    for entry_index in 0..committed.file_count {
        assert!(
            snapshot.contains(&format!(
                r#"<td><a href="{manifest_url}">0</a></td><td>{entry_index}</td>"#
            )),
            "entry {entry_index}: {snapshot}"
        );
        assert!(
            snapshot.contains(&format!(r#"href="{manifest_url}/entries/{entry_index}">"#)),
            "entry {entry_index}: {snapshot}"
        );
    }
}

/// Commits a full page of `logs` files, one partition each, then a single file, and returns
/// the second snapshot: it lists the first commit's manifest, then its own.
///
/// Asserts that the manifest list counts every manifest's entries, so a data-file page can be
/// located without reading a manifest, and that the first page holds the first manifest alone.
async fn commit_a_page_of_files_then_one(world: &World) -> i64 {
    let tenants: Vec<String> = (0..PAGE_SIZE).map(|tenant| format!("tenant-{tenant:03}")).collect();
    let rows: Vec<(&str, usize)> = tenants.iter().map(|tenant| (tenant.as_str(), 1)).collect();
    support::append_logs_rows(&world.catalog.catalog, &rows, HashMap::new())
        .await
        .expect("commit a page of files");
    let snapshot_id = support::commit_logs_without_offset(&world.catalog.catalog)
        .await
        .expect("commit one file");
    let reader = CatalogReader::new(Arc::clone(&world.catalog.catalog));
    let table = reader.load_table(&icegate_table_ident(LOGS_TABLE)).await.expect("load logs");
    let (_, manifest_list) = reader
        .load_snapshot_manifests(&table, snapshot_id)
        .await
        .expect("manifest list");
    let page_size = u32::try_from(PAGE_SIZE).expect("page size fits");
    assert_eq!(
        manifest_list
            .entries()
            .iter()
            .map(|manifest| (
                manifest.added_files_count,
                manifest.existing_files_count,
                manifest.deleted_files_count
            ))
            .collect::<Vec<_>>(),
        [(Some(page_size), Some(0), Some(0)), (Some(1), Some(0), Some(0))]
    );
    snapshot_id
}

/// The snapshot page's data-file list, from its heading on.
fn select_data_files(body: &str) -> &str {
    body.split_once(r#"id="data-files""#).expect("the data-file list stands").1
}

#[tokio::test]
async fn snapshot_page_reads_only_the_manifests_its_data_file_page_reaches() {
    let world = World::start().await;
    let snapshot_id = commit_a_page_of_files_then_one(&world).await;
    // A read of the second manifest would now fail, so a page that reads it shows why.
    support::delete_logs_manifest(&world.catalog.catalog, snapshot_id, 1)
        .await
        .expect("delete the second manifest");
    let snapshot_url = format!("{}/snapshots/{snapshot_id}", logs_url());

    let (first_status, first) = world.get(&snapshot_url, false).await;
    let (second_status, second) = world.get(&format!("{snapshot_url}?page=2"), false).await;

    assert_eq!(first_status, StatusCode::OK, "{first}");
    let first_files = select_data_files(&first);
    assert!(!first_files.contains(r#"role="alert""#), "{first_files}");
    assert!(
        first_files.contains(&format!(
            "Entries gathered from every manifest above: {}.",
            PAGE_SIZE + 1
        )),
        "{first_files}"
    );
    assert_eq!(
        first_files
            .matches(&format!(r#"<td><a href="{snapshot_url}/manifests/0">0</a></td>"#))
            .count(),
        PAGE_SIZE,
        "{first_files}"
    );
    assert_eq!(second_status, StatusCode::OK, "{second}");
    assert!(select_data_files(&second).contains(r#"role="alert""#), "{second}");
}

#[tokio::test]
async fn snapshot_page_refuses_a_manifest_that_holds_other_than_its_listed_count() {
    let world = World::start().await;
    let snapshot_id = commit_a_page_of_files_then_one(&world).await;
    // The first manifest's path now holds the second's single entry, while the list still
    // counts a full page there.
    support::copy_logs_manifest(&world.catalog.catalog, snapshot_id, 1, 0)
        .await
        .expect("overwrite the first manifest");

    let (status, body) = world.get(&format!("{}/snapshots/{snapshot_id}", logs_url()), false).await;

    assert_eq!(status, StatusCode::OK, "{body}");
    let data_files = select_data_files(&body);
    assert!(data_files.contains(r#"role="alert""#), "{data_files}");
    assert!(!data_files.contains("<tbody>"), "{data_files}");
}

#[tokio::test]
async fn drill_down_reaches_the_footer() {
    let world = World::start().await;
    let committed = support::commit_two_tenant_logs(&world.catalog.catalog).await.expect("commit");
    let snapshot_url = format!("{}/snapshots/{}", logs_url(), committed.snapshot_id);
    let manifest_url = format!("{snapshot_url}/manifests/0");

    let (status, snapshot) = world.get(&snapshot_url, false).await;
    assert_eq!(status, StatusCode::OK);
    // The manifest's path is the link, not its bare index.
    assert!(
        snapshot.contains(&format!(r#"href="{manifest_url}"><span class="wrap-anywhere" title="#)),
        "{snapshot}"
    );
    // The WAL holds no segment here, so the recorded offset names its topic but links nothing.
    let topic_link = format!(r#"<a href="/queue/{LOGS_TOPIC}">{LOGS_TOPIC}</a>"#);
    assert!(
        snapshot.contains(&format!(
            r#"<dt class="font-mono">{WAL_OFFSET_PROPERTY}</dt><dd class="font-mono break-all">#{} in {topic_link}</dd>"#,
            support::TWO_TENANT_OFFSET
        )),
        "{snapshot}"
    );
    // The table's first and only commit moved every offset up to the one it recorded.
    assert!(
        snapshot.contains(&format!(
            r#"<dt>WAL segments</dt><dd><span class="font-mono">#0</span>–<span class="font-mono">#{}</span> of {topic_link}</dd>"#,
            support::TWO_TENANT_OFFSET
        )),
        "{snapshot}"
    );
    for (meaning, role) in [
        ("The table's current snapshot", "current"),
        ("The last shift commit", "shifted"),
    ] {
        assert!(
            snapshot.contains(&format!(
                r#"<span class="badge" data-variant="secondary" data-tooltip="{meaning}">{role}</span>"#
            )),
            "{role}: {snapshot}"
        );
    }

    // A reference to the snapshot: its id shortened, linking to its page.
    let snapshot_link = format!(
        r#"<span class="font-mono"><a href="{snapshot_url}"><span class="wrap-anywhere" title="{}">"#,
        committed.snapshot_id
    );
    let spec_link = format!(r#"<a href="{}?tab=partitioning#partitioning-"#, logs_url());
    // The table's only snapshot has no children, and it added the manifest it lists.
    assert!(snapshot.contains("<dt>Children</dt><dd>none</dd>"), "{snapshot}");
    assert!(snapshot.contains(&format!("<td>{snapshot_link}")), "{snapshot}");
    assert!(
        snapshot.contains(&format!(
            r#"<dt>Schema</dt><dd><a href="{}?tab=schema#schema-"#,
            logs_url()
        )),
        "{snapshot}"
    );

    let (status, manifest) = world.get(&manifest_url, false).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        manifest.contains(&format!("<dt>Added by snapshot</dt><dd>{snapshot_link}")),
        "{manifest}"
    );
    assert!(manifest.contains(">Entries</h2>"), "{manifest}");
    assert!(
        manifest.contains(&format!("<dt>Partition spec</dt><dd>{spec_link}")),
        "{manifest}"
    );
    assert!(
        manifest.contains(&format!(
            r#"<dt>Schema</dt><dd><a href="{}?tab=schema#schema-"#,
            logs_url()
        )),
        "{manifest}"
    );
    // Every entry was added by the one snapshot.
    assert_eq!(
        manifest.matches(&format!("<td>{snapshot_link}")).count(),
        committed.file_count,
        "{manifest}"
    );
    let mut record_counts = Vec::new();
    let mut footer_tenants = Vec::new();
    for entry_index in 0..committed.file_count {
        let entry_url = format!("{manifest_url}/entries/{entry_index}");
        // The data file's path is the link, not its bare index.
        assert!(
            manifest.contains(&format!(r#"href="{entry_url}"><span class="wrap-anywhere" title="#)),
            "{manifest}"
        );
        let (status, entry) = world.get(&entry_url, false).await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            entry.contains(&format!("<dt>Added by snapshot</dt><dd>{snapshot_link}")),
            "{entry}"
        );
        // The data file's path is whole on its own page, and copyable.
        assert!(entry.contains(r#"aria-label="Copy data file path""#), "{entry}");
        assert!(
            entry.contains(&format!("<dt>Partition spec</dt><dd>{spec_link}")),
            "{entry}"
        );
        // The file's own partition tuple, named by the logs spec's fields.
        let (partition, _) = entry
            .split_once("<dt>Partition</dt>")
            .and_then(|(_, rest)| rest.split_once("<dt>"))
            .unwrap_or_else(|| panic!("a Partition field in {entry}"));
        assert!(partition.contains("tenant_id=tenant-"), "{partition}");
        assert!(partition.contains("timestamp_day="), "{partition}");
        // The breadcrumb walks back up the drill-down, outermost first.
        let breadcrumb = [
            r#"<a href="/catalog">Catalog</a>"#.to_string(),
            format!(r#"<a href="/catalog/{ICEGATE_NAMESPACE}">{ICEGATE_NAMESPACE}</a>"#),
            format!(r#"<a href="{}">{LOGS_TABLE}</a>"#, logs_url()),
            format!(r#"<a href="{snapshot_url}">Snapshot {}</a>"#, committed.snapshot_id),
            format!(r#"<a href="{manifest_url}">Manifest 0</a>"#),
        ];
        let positions: Vec<usize> = breadcrumb
            .iter()
            .map(|link| entry.find(link.as_str()).unwrap_or_else(|| panic!("{link} in {entry}")))
            .collect();
        assert!(positions.is_sorted(), "{positions:?}");
        let iceberg_records = collect_field_numbers(&entry, "Records");
        let footer_rows = collect_field_numbers(&entry, "Rows");
        assert_eq!(footer_rows.len(), 1, "one footer per data file page: {entry}");
        // The footer's own row count, read from the file, agrees with the manifest's.
        assert_eq!(iceberg_records, footer_rows, "{entry}");
        let row_groups = select_row_groups(&entry);
        assert!(
            row_groups.contains(&format!("Row group 0: {} rows", format_count(footer_rows[0]))),
            "{row_groups}"
        );
        footer_tenants.extend(
            ["tenant-a", "tenant-b"]
                .into_iter()
                .filter(|tenant| row_groups.contains(&format!(r#"title="{tenant}""#))),
        );
        record_counts.extend(iceberg_records);
    }

    record_counts.sort_unstable();
    assert_eq!(
        record_counts,
        vec![u64::from(support::TENANT_B_ROWS), u64::from(support::TENANT_A_ROWS)]
    );
    // Each file's column chunk statistics name its one tenant.
    footer_tenants.sort_unstable();
    assert_eq!(footer_tenants, ["tenant-a", "tenant-b"]);
}

#[tokio::test]
async fn data_file_page_keeps_the_manifest_record_of_a_file_that_is_gone() {
    let world = World::start().await;
    let committed = support::commit_two_tenant_logs(&world.catalog.catalog).await.expect("commit");
    let deleted_path = support::delete_logs_data_file(&world.catalog.catalog, committed.snapshot_id, 0, 0)
        .await
        .expect("delete the data file");
    let entry_url = format!(
        "{}/snapshots/{}/manifests/0/entries/0",
        logs_url(),
        committed.snapshot_id
    );

    let (status, body) = world.get(&entry_url, false).await;

    assert_eq!(status, StatusCode::OK, "{body}");
    // The manifest's record of the file renders as usual.
    assert!(body.contains(&deleted_path), "{body}");
    assert_eq!(collect_field_numbers(&body, "Records").len(), 1, "{body}");
    // In place of the footer, its section says why there is none; no footer field renders.
    let (_, footer_section) = body.split_once(">Parquet footer</h2>").expect("the footer section stands");
    assert!(footer_section.contains(r#"role="alert""#), "{footer_section}");
    assert!(footer_section.contains("footer unavailable"), "{footer_section}");
    assert!(collect_field_numbers(&body, "Rows").is_empty(), "{body}");
}

#[tokio::test]
async fn refresh_of_a_failing_catalog_read_swaps_in_the_error_panel() {
    let world = World::start().await;

    let (status, body) = world.get(&format!("/catalog/{ICEGATE_NAMESPACE}/nope"), true).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body.contains(r#"id="panel""#));
    assert!(!body.contains("<html"));
    assert!(body.contains(r#"role="alert""#), "{body}");
}

#[tokio::test]
async fn unknown_catalog_paths_are_not_found() {
    let world = World::start().await;
    let committed = support::commit_two_tenant_logs(&world.catalog.catalog).await.expect("commit");
    let snapshot_url = format!("{}/snapshots/{}", logs_url(), committed.snapshot_id);
    let paths = [
        format!("/catalog/{ICEGATE_NAMESPACE}/nope"),
        format!("/catalog/nope/{LOGS_TABLE}"),
        format!("{}?tab=nope", logs_url()),
        format!("{}/snapshots/1", logs_url()),
        format!("{snapshot_url}/manifests/9"),
        format!("{snapshot_url}/manifests/0/entries/99"),
    ];

    for path in paths {
        let (status, body) = world.get(&path, false).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        // No Refresh to retry a page that does not exist; the breadcrumb leads back instead.
        assert!(!body.contains(r#"hx-get=""#), "{path}: {body}");
        assert!(body.contains(r#"<a href="/catalog">Catalog</a>"#), "{path}: {body}");
    }
}
