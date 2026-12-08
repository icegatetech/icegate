//! The queue screens: every topic's summary, one topic's listing, and one segment's footer.

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, Utc};
use icegate_common::{WAL_SIGNALS, WalSignal, icegate_table_ident};
use icegate_queue::ListedSegment;
use maud::{Markup, html};

use crate::catalog::web::{build_table_url, render_snapshot_link};
use crate::error::ConsoleError;
use crate::parquet_footer::render_footer;
use crate::pipeline::{ShiftRecord, SignalReading};
use crate::server::AppState;
use crate::shift::view::{render_pending_segments, render_shift_state};
use crate::web::format::{
    ABSENT_VALUE, format_age, format_bytes, format_count, format_offset, format_timestamp, render_cell_label,
    render_copy_button,
};
use crate::web::pagination::{PageQuery, build_page_url, paginate, render_pager};
use crate::web::panel::{
    Ancestor, FIELD_LIST_CLASS, PanelSpec, SECTION_HEADING_CLASS, render_empty, render_empty_with_link, render_panel,
};
use crate::web::shell::{Area, PageSpec, respond, respond_error};

/// Path of the queue overview, and of its Refresh.
const QUEUE_PATH: &str = Area::Queue.href();

/// The URL of `topic`'s page.
pub(crate) fn build_topic_url(topic: &str) -> String {
    format!("{QUEUE_PATH}/{topic}")
}

/// The URL of the page of the segment at `offset` of `topic`.
pub(crate) fn build_segment_url(topic: &str, offset: u64) -> String {
    format!("{QUEUE_PATH}/{topic}/segments/{offset}")
}

/// Renders a link to the page of `table`, the table a topic shifts into.
fn render_table_link(table: &str) -> Markup {
    html! { a href=(build_table_url(&icegate_table_ident(table))) { (table) } }
}

/// Finds the WAL signal named `topic`.
///
/// # Errors
///
/// [`ConsoleError::NotFound`] when `topic` is not in [`WAL_SIGNALS`], so a path typed by hand
/// never reaches the object store.
fn find_signal(topic: &str) -> Result<WalSignal, ConsoleError> {
    WAL_SIGNALS
        .iter()
        .find(|signal| signal.topic == topic)
        .copied()
        .ok_or_else(|| ConsoleError::NotFound {
            what: format!("WAL topic {topic}"),
        })
}

/// The page shell every queue screen shares.
const fn build_page(state: &AppState, title: String) -> PageSpec {
    PageSpec {
        title,
        area: Some(Area::Queue),
        sidebar_areas: state.list_sidebar_areas(),
    }
}

/// Renders a committed offset, or why it does not resolve; an unresolved offset is never a
/// number.
///
/// The offset links to its segment only when `is_segment_held`: the shift moved that segment,
/// and WAL cleanup may have removed it since, so the caller must have seen it to link it.
fn render_committed_offset(
    committed_offset: &Result<Option<u64>, String>,
    topic: &str,
    is_segment_held: bool,
) -> Markup {
    html! {
        @match committed_offset {
            Ok(Some(offset)) => {
                @if is_segment_held {
                    a class="font-mono" href=(build_segment_url(topic, *offset)) { (format_offset(*offset)) }
                } @else {
                    span class="font-mono" { (format_offset(*offset)) }
                }
            }
            Ok(None) => span class="text-muted-foreground" { "nothing committed" }
            Err(reason) => {
                span class="badge" data-variant="destructive" { "unresolved" }
                " " (reason)
            }
        }
    }
}

/// Answer `GET /queue`: one summary per signal, from the same reading as the pipeline's WAL
/// column.
pub async fn show_queue(State(state): State<AppState>, headers: HeaderMap) -> Response {
    // One clock reading per request: every age and the "read at" stamp agree.
    let now = Utc::now();
    let readings = state.pipeline.read_signals(&state.shutdown).await;
    let panel = render_panel(
        &PanelSpec {
            title: "Queue".to_string(),
            read_at: now,
            refresh_url: Some(QUEUE_PATH.to_string()),
            ancestors: Vec::new(),
        },
        render_topic_summaries(&readings, now),
    );
    respond(
        &headers,
        StatusCode::OK,
        &build_page(&state, "Queue".to_string()),
        panel,
    )
}

/// Head of the summary table's first column, and that cell's label on a phone.
const TOPIC_COLUMN: &str = "Topic";

/// Head of the summary table's second column, and that cell's label on a phone.
const TABLE_COLUMN: &str = "Table";

/// Head of the summary table's third column, and that cell's label on a phone.
const PENDING_COLUMN: &str = "Pending";

/// Head of the summary table's fourth column, and that cell's label on a phone.
const SHIFT_COLUMN: &str = "Shift";

/// Renders the summary table, one row per topic.
///
/// The facts are grouped as the pipeline groups them: what waits in the WAL under Pending, the
/// shift's state and what it committed under Shift. Below `sm` each row is a block of stacked
/// cells (`data-stack-rows` in `assets/app.css`) and every cell opens with its column's label.
fn render_topic_summaries(readings: &[SignalReading], now: DateTime<Utc>) -> Markup {
    html! {
        div class="table-container" data-stack-rows {
            table class="table" {
                thead {
                    tr {
                        th { (TOPIC_COLUMN) }
                        th { (TABLE_COLUMN) }
                        th { (PENDING_COLUMN) }
                        th { (SHIFT_COLUMN) }
                    }
                }
                tbody {
                    @for reading in readings {
                        // Every cell may wrap, as on the pipeline, so the row fits the panel
                        // beside the sidebar.
                        tr {
                            td class="align-top whitespace-normal" {
                                (render_cell_label(TOPIC_COLUMN))
                                a href=(build_topic_url(reading.signal.topic)) { (reading.signal.topic) }
                            }
                            td class="align-top whitespace-normal" {
                                (render_cell_label(TABLE_COLUMN))
                                (render_table_link(reading.signal.table))
                            }
                            td class="align-top whitespace-normal" {
                                (render_cell_label(PENDING_COLUMN))
                                (render_pending_segments(reading.signal.topic, &reading.shift, now))
                            }
                            td class="align-top whitespace-normal" {
                                (render_cell_label(SHIFT_COLUMN))
                                (render_shift_state(
                                    reading.signal.topic,
                                    &reading.shift,
                                    reading.is_committed_segment_held,
                                ))
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Answer `GET /queue/{topic}?page=N`: the whole listing summarized, then its segments newest
/// first.
///
/// Each segment is `shifted` at or below the committed offset and `pending` above it, and a
/// shifted one links to the snapshot that shifted it while the table still records that. When
/// the committed offset does not resolve, no row is classified and the summary says why.
pub async fn show_topic(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(topic): Path<String>,
    Query(query): Query<PageQuery>,
) -> Response {
    // One clock reading per request: every age and the "read at" stamp agree.
    let now = Utc::now();
    let topic_url = build_topic_url(&topic);
    let mut spec = PanelSpec {
        title: format!("Queue: {topic}"),
        read_at: now,
        refresh_url: Some(topic_url.clone()),
        ancestors: vec![Area::Queue.to_ancestor()],
    };
    let page = build_page(&state, spec.title.clone());

    let signal = match find_signal(&topic) {
        Ok(signal) => signal,
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };
    // The listing is the topic page's whole point; the shift record only classifies its rows.
    // The two reads are independent, so they run concurrently and the page waits for the slower
    // one, not for both in turn.
    let (shift_record, listing) = futures::join!(
        state.pipeline.read_shift_record(signal),
        state.wal.list_topic(signal.topic, &state.shutdown)
    );
    let committed_offset = shift_record
        .as_ref()
        .map(|record| record.committed_offset)
        .map_err(Clone::clone);
    let segments = match listing {
        Ok(segments) => segments,
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };

    let (pager, range) = paginate(segments.len(), query.page);
    // A refresh must stay on the page being read, or it would jump back to the first page.
    if pager.number > 1 {
        spec.refresh_url = Some(build_page_url(&topic_url, pager.number));
    }
    let rows = segments.iter().rev().skip(range.start).take(range.len());
    let body = html! {
        (render_listing_summary(&segments, signal, &committed_offset, now))
        @if segments.is_empty() {
            (render_empty("no segments in the WAL"))
        } @else {
            (render_segment_table(signal, rows, &shift_record, now))
            (render_pager(&pager, &topic_url))
        }
    };
    respond(&headers, StatusCode::OK, &page, render_panel(&spec, body))
}

/// Renders the listing's extent, the table `signal`'s topic shifts into, and the committed offset
/// the rows are classified against. The oldest and newest offsets link to their segments, which
/// the listing just found.
fn render_listing_summary(
    segments: &[ListedSegment],
    signal: WalSignal,
    committed_offset: &Result<Option<u64>, String>,
    now: DateTime<Utc>,
) -> Markup {
    // The listing is ascending, so its ends are the oldest and newest offsets.
    let oldest = segments.first();
    let newest = segments.last();
    let total_bytes = segments.iter().fold(0_u64, |sum, segment| sum.saturating_add(segment.size));
    html! {
        dl class=(FIELD_LIST_CLASS) {
            dt { "Oldest" }
            dd class="font-mono" { (render_segment_link(signal.topic, oldest)) }
            dt { "Newest" }
            dd class="font-mono" { (render_segment_link(signal.topic, newest)) }
            dt { "Segments" }
            dd { (format_count(segments.len() as u64)) }
            dt { "Total size" }
            dd { (format_bytes(total_bytes)) }
            dt { "Table" }
            dd { (render_table_link(signal.table)) }
            dt { "Committed offset" }
            dd {
                (render_committed_offset(
                    committed_offset,
                    signal.topic,
                    // The listing is ascending by offset, so the search is a binary one.
                    committed_offset.as_ref().is_ok_and(|committed| committed.is_some_and(|offset| {
                        segments.binary_search_by_key(&offset, |segment| segment.id.offset).is_ok()
                    })),
                ))
            }
            @if let Some(oldest) = oldest {
                dt { "Oldest written" }
                dd { (format_age(oldest.last_modified, now)) " ago" }
            }
        }
    }
}

/// Renders a link to `segment` of `topic` by its offset, or a dash when there is none.
fn render_segment_link(topic: &str, segment: Option<&ListedSegment>) -> Markup {
    html! {
        @if let Some(segment) = segment {
            a href=(build_segment_url(topic, segment.id.offset)) { (format_offset(segment.id.offset)) }
        } @else {
            (ABSENT_VALUE)
        }
    }
}

/// Renders `segments` of `signal`'s topic in the order given, each linking to its footer.
///
/// Rows are classified against the committed offset only when `shift_record` resolved. Whether
/// a segment is shifted, and by which snapshot, follow its offset: on a phone the table scrolls
/// sideways, and those are what stays in view. The offset column stays put while the rest
/// scrolls.
fn render_segment_table<'a>(
    signal: WalSignal,
    segments: impl Iterator<Item = &'a ListedSegment>,
    shift_record: &Result<ShiftRecord, String>,
    now: DateTime<Utc>,
) -> Markup {
    let topic = signal.topic;
    let table_url = build_table_url(&icegate_table_ident(signal.table));
    html! {
        div class="table-container" data-pin-first-column {
            table class="table" {
                thead {
                    tr {
                        th { "Offset" }
                        th { "State" }
                        th { "Shifted by" }
                        th { "Size" }
                        th { "Written" }
                    }
                }
                tbody {
                    @for segment in segments {
                        tr {
                            td class="font-mono" {
                                a href=(build_segment_url(topic, segment.id.offset)) {
                                    (format_offset(segment.id.offset))
                                }
                            }
                            td { (render_segment_state(segment.id.offset, shift_record)) }
                            td { (render_shifting_snapshot(segment.id.offset, shift_record, &table_url)) }
                            td { (format_bytes(segment.size)) }
                            td {
                                (format_timestamp(segment.last_modified))
                                span class="text-muted-foreground" {
                                    " (" (format_age(segment.last_modified, now)) " ago)"
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Whether the segment at `offset` is shifted: at or below the committed offset.
const fn is_shifted(offset: u64, record: &ShiftRecord) -> bool {
    match record.committed_offset {
        Some(committed) => offset <= committed,
        None => false,
    }
}

/// Renders whether the segment at `offset` is shifted or pending.
///
/// Nothing is classified when the committed offset is unresolved, since a classification against
/// an unknown offset would be a guess.
fn render_segment_state(offset: u64, shift_record: &Result<ShiftRecord, String>) -> Markup {
    html! {
        @match shift_record {
            Ok(record) => {
                @if is_shifted(offset, record) {
                    span class="badge" data-variant="outline" data-state="shifted" { "shifted" }
                } @else {
                    span class="badge" data-variant="secondary" data-state="pending" { "pending" }
                }
            }
            Err(_) => span class="text-muted-foreground" { (ABSENT_VALUE) }
        }
    }
}

/// Renders the snapshot of the table at `table_url` that shifted the segment at `offset`: a link
/// while the table's history records it, a dash for a segment not shifted or not classified.
fn render_shifting_snapshot(offset: u64, shift_record: &Result<ShiftRecord, String>, table_url: &str) -> Markup {
    html! {
        @match shift_record {
            Ok(record) if is_shifted(offset, record) => {
                @if let Some(commit) = record.history.find_commit_of(offset) {
                    // A long topic repeats one commit's id down many rows: shortened, it reads as
                    // a repeat rather than as a column of distinct numbers.
                    (render_snapshot_link(table_url, commit.snapshot_id))
                } @else {
                    span class="text-muted-foreground" { "(no longer recorded)" }
                }
            }
            _ => span class="text-muted-foreground" { (ABSENT_VALUE) }
        }
    }
}

/// One segment beside the one shown: its offset and whether the WAL holds it, as one `HEAD`
/// answered.
type NeighbourCheck = (u64, Result<bool, ConsoleError>);

/// Renders the segment of `topic` beside the one shown, as `neighbour`'s check found it: a link
/// while the WAL holds it, and otherwise only what the check established. WAL cleanup can leave
/// holes, so an absent neighbour is "not in the WAL" on either side, never "not written yet";
/// a failed check claims nothing about the segment. `edge` says why there is no neighbour when
/// the offset shown is the first or the last there can be.
fn render_neighbour_segment(topic: &str, neighbour: Option<&NeighbourCheck>, edge: &str) -> Markup {
    html! {
        @match neighbour {
            Some((offset, Ok(true))) => {
                a href=(build_segment_url(topic, *offset)) { (format_offset(*offset)) }
            }
            Some((_, Ok(false))) => span class="text-muted-foreground" { "not in the WAL" }
            Some((_, Err(error))) => span class="text-muted-foreground" title=(error) { "could not be checked" }
            None => span class="text-muted-foreground" { (edge) }
        }
    }
}

/// Renders why the WAL holds no segment at `offset` of `topic`, given the `segments` it holds,
/// ascending, when the reason is an ordinary one: an offset below the oldest segment was
/// removed from the WAL, one above the newest is not written yet, and an empty WAL holds none.
/// Each points to the segment nearest to the one asked for.
///
/// `None` for an offset between the oldest and the newest: a segment missing from inside the
/// WAL is a fault, which the caller reports as one.
fn render_absent_segment(topic: &str, offset: u64, segments: &[ListedSegment]) -> Option<Markup> {
    let (Some(oldest), Some(newest)) = (segments.first(), segments.last()) else {
        return Some(render_empty(&format!("The WAL of {topic} holds no segments.")));
    };
    let (message, nearest) = if offset < oldest.id.offset {
        (
            format!(
                "Segment {} is no longer in the WAL, which now starts at {}.",
                format_offset(offset),
                format_offset(oldest.id.offset)
            ),
            oldest.id.offset,
        )
    } else if offset > newest.id.offset {
        (
            format!(
                "Segment {} has not been written yet; the newest is {}.",
                format_offset(offset),
                format_offset(newest.id.offset)
            ),
            newest.id.offset,
        )
    } else {
        return None;
    };
    Some(render_empty_with_link(
        &message,
        &build_segment_url(topic, nearest),
        &format!("Open segment {}", format_offset(nearest)),
    ))
}

/// Answer `GET /queue/{topic}/segments/{offset}`: the segment's object facts and Parquet footer.
///
/// A segment the WAL does not hold answers 404 with the reason when it is an ordinary one, as
/// [`render_absent_segment`] tells it, and as a failure otherwise.
pub async fn show_segment(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((topic, offset)): Path<(String, u64)>,
) -> Response {
    // One clock reading per request: the age and the "read at" stamp agree.
    let now = Utc::now();
    let spec = PanelSpec {
        title: format!("Segment {} of {topic}", format_offset(offset)),
        read_at: now,
        refresh_url: None,
        ancestors: vec![
            Area::Queue.to_ancestor(),
            Ancestor {
                label: topic.clone(),
                href: build_topic_url(&topic),
            },
        ],
    };
    let page = build_page(&state, spec.title.clone());

    let signal = match find_signal(&topic) {
        Ok(signal) => signal,
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };
    // WAL offsets are consecutive, so the neighbours are one below and one above; one `HEAD`
    // each says whether the WAL still holds them. Every read is independent of the others.
    let wal = &state.wal;
    let check_neighbour = |neighbour: Option<u64>| async move {
        match neighbour {
            Some(neighbour) => Some((neighbour, wal.has_segment(signal.topic, neighbour).await)),
            None => None,
        }
    };
    let (footer, shift_record, previous, next) = futures::join!(
        wal.read_segment_footer(signal.topic, offset),
        state.pipeline.read_shift_record(signal),
        check_neighbour(offset.checked_sub(1)),
        check_neighbour(offset.checked_add(1)),
    );
    let segment = match footer {
        Ok(segment) => segment,
        Err(error @ ConsoleError::NotFound { .. }) => {
            // Listed only on this path: where the WAL now starts or ends tells a stale link from
            // a fault, and the listing is what says it.
            let absence = wal
                .list_topic(signal.topic, &state.shutdown)
                .await
                .ok()
                .and_then(|segments| render_absent_segment(signal.topic, offset, &segments));
            return absence.map_or_else(
                || respond_error(&headers, &page, &spec, &error),
                |body| respond(&headers, StatusCode::NOT_FOUND, &page, render_panel(&spec, body)),
            );
        }
        Err(error) => return respond_error(&headers, &page, &spec, &error),
    };
    let table_url = build_table_url(&icegate_table_ident(signal.table));
    let body = html! {
        dl class=(FIELD_LIST_CLASS) {
            dt { "Path" }
            dd class="font-mono break-all" { (segment.path) (render_copy_button(&segment.path, "segment path")) }
            dt { "Table" }
            dd { (render_table_link(signal.table)) }
            dt { "State" }
            dd {
                (render_segment_state(offset, &shift_record))
                @if let Err(reason) = &shift_record {
                    " " span class="text-muted-foreground" { "committed offset unresolved: " (reason) }
                }
            }
            dt { "Shifted by" }
            dd { (render_shifting_snapshot(offset, &shift_record, &table_url)) }
            dt { "Previous" }
            dd { (render_neighbour_segment(signal.topic, previous.as_ref(), "none: this is the first offset")) }
            dt { "Next" }
            dd { (render_neighbour_segment(signal.topic, next.as_ref(), "none: this is the last offset")) }
            dt { "Size" }
            dd { (format_bytes(segment.size)) }
            dt { "Written" }
            dd {
                (format_timestamp(segment.last_modified))
                " (" (format_age(segment.last_modified, now)) " ago)"
            }
        }
        h2 class=(SECTION_HEADING_CLASS) { "Parquet footer" }
        (render_footer(&segment.footer))
    };
    respond(&headers, StatusCode::OK, &page, render_panel(&spec, body))
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use icegate_queue::SegmentId;

    use super::*;

    fn listed(offsets: &[u64]) -> Vec<ListedSegment> {
        offsets
            .iter()
            .map(|&offset| ListedSegment {
                id: SegmentId {
                    topic: "logs".into(),
                    offset,
                },
                size: 1,
                last_modified: Utc.timestamp_opt(0, 0).single().expect("time"),
            })
            .collect()
    }

    #[test]
    fn segment_below_the_oldest_points_to_where_the_wal_starts() {
        let rendered = render_absent_segment("logs", 3, &listed(&[10, 11]))
            .expect("ordinary absence")
            .into_string();

        assert!(
            rendered.contains("Segment #3 is no longer in the WAL, which now starts at #10."),
            "{rendered}"
        );
        assert!(
            rendered.contains(
                r#"<a class="btn" data-variant="outline" href="/queue/logs/segments/10">Open segment #10</a>"#
            ),
            "{rendered}"
        );
    }

    #[test]
    fn segment_above_the_newest_is_not_written_yet() {
        let rendered = render_absent_segment("logs", 12, &listed(&[10, 11]))
            .expect("ordinary absence")
            .into_string();

        assert!(
            rendered.contains("Segment #12 has not been written yet; the newest is #11."),
            "{rendered}"
        );
        assert!(rendered.contains(r#"href="/queue/logs/segments/11""#), "{rendered}");
    }

    #[test]
    fn empty_wal_says_it_holds_nothing() {
        let rendered = render_absent_segment("logs", 0, &[]).expect("ordinary absence").into_string();

        assert!(rendered.contains("The WAL of logs holds no segments."), "{rendered}");
    }

    #[test]
    fn segment_missing_inside_the_wal_is_left_to_be_reported_as_a_fault() {
        assert!(render_absent_segment("logs", 11, &listed(&[10, 12])).is_none());
    }

    #[test]
    fn neighbour_says_only_what_its_check_established() {
        let held = (6, Ok(true));
        let absent = (6, Ok(false));
        let unchecked = (6, Err(ConsoleError::Io(std::io::Error::other("store unavailable"))));

        let render =
            |neighbour: Option<&NeighbourCheck>| render_neighbour_segment("logs", neighbour, "edge").into_string();

        assert_eq!(render(Some(&held)), r#"<a href="/queue/logs/segments/6">#6</a>"#);
        assert_eq!(
            render(Some(&absent)),
            r#"<span class="text-muted-foreground">not in the WAL</span>"#
        );
        let failed = render(Some(&unchecked));
        assert!(
            failed.starts_with(r#"<span class="text-muted-foreground" title=""#)
                && failed.ends_with(">could not be checked</span>"),
            "{failed}"
        );
        assert_eq!(render(None), r#"<span class="text-muted-foreground">edge</span>"#);
    }
}
