//! The pipeline screen (`/`): one row per signal, from WAL topic through shift to table.

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, Utc};
use icegate_common::icegate_table_ident;
use maud::{Markup, html};

use super::{SignalReading, SnapshotHead, TableHeads};
use crate::catalog::web::{build_snapshot_url, build_table_url, render_snapshot_link};
use crate::jobs::web::build_newest_run_url;
use crate::queue::web::build_topic_url;
use crate::server::AppState;
use crate::shift::view::{render_pending_segments, render_shift_arrow};
use crate::web::format::{format_age, format_timestamp, render_cell_label, render_time_and_age};
use crate::web::panel::{PanelSpec, render_panel};
use crate::web::shell::{Area, PageSpec, respond};

/// Path of this screen, and of its Refresh.
const PIPELINE_PATH: &str = Area::Pipeline.href();

/// Answer `GET /`: every WAL signal read afresh and laid out left to right as the data flows.
///
/// A signal whose read fails shows its failure in its own row; the others are unaffected.
pub async fn show_pipeline(State(state): State<AppState>, headers: HeaderMap) -> Response {
    // One clock reading per request: every age and the "read at" stamp agree.
    let now = Utc::now();
    let readings = state.pipeline.read_signals(&state.shutdown).await;
    let page = PageSpec {
        title: "Pipeline".to_string(),
        area: Some(Area::Pipeline),
        sidebar_areas: state.list_sidebar_areas(),
    };
    let panel = render_panel(
        &PanelSpec {
            title: "Pipeline".to_string(),
            read_at: now,
            refresh_url: Some(PIPELINE_PATH.to_string()),
            ancestors: Vec::new(),
        },
        render_signals(
            &readings,
            state.jobs.as_ref().is_some_and(|section| section.has_shift_service),
            now,
        ),
    );
    respond(&headers, StatusCode::OK, &page, panel)
}

/// Head of the signal table's first column, and that cell's label on a phone.
const TOPIC_COLUMN: &str = "WAL topic";

/// Head of the signal table's second column, and that cell's label on a phone.
const SHIFT_COLUMN: &str = "Shift";

/// Head of the signal table's third column, and that cell's label on a phone.
const TABLE_COLUMN: &str = "Table";

/// Renders the signal table.
///
/// Each fact sits in the stage it describes: what waits in the WAL under the topic, the shift's
/// state as the arrow between topic and table, and when data last reached the table under the
/// table. Below `sm` each signal is a block of stacked cells (`data-stack-rows` in
/// `assets/app.css`) and the table head is hidden, so every cell opens with its column's label.
///
/// When `is_shift_job_linked`, the shift's state links to the newest run of the signal's shift
/// job, found when the link is followed: the pipeline reads no job state itself.
fn render_signals(readings: &[SignalReading], is_shift_job_linked: bool, now: DateTime<Utc>) -> Markup {
    html! {
        div class="table-container" data-stack-rows {
            table class="table" {
                thead {
                    tr {
                        th { (TOPIC_COLUMN) }
                        th class="text-center" { (SHIFT_COLUMN) }
                        th { (TABLE_COLUMN) }
                    }
                }
                tbody {
                    @for reading in readings {
                        @let table_url = build_table_url(&icegate_table_ident(reading.signal.table));
                        tr {
                            // Every cell may wrap: their lines of offsets, sizes and ages, with the
                            // arrow between them, would otherwise push the table past the panel
                            // beside the sidebar on a tablet or a laptop.
                            td class="align-top whitespace-normal" {
                                (render_cell_label(TOPIC_COLUMN))
                                a href=(build_topic_url(reading.signal.topic)) { (reading.signal.topic) }
                                (render_pending_segments(reading.signal.topic, &reading.shift, now))
                            }
                            td class="align-top whitespace-normal" {
                                (render_cell_label(SHIFT_COLUMN))
                                (render_shift_arrow(
                                    reading.signal.topic,
                                    &reading.shift,
                                    reading.is_committed_segment_held,
                                ))
                                @if is_shift_job_linked {
                                    p class="text-sm sm:text-center" {
                                        a href=(build_newest_run_url(reading.signal.shift_job)) {
                                            "newest run of " (reading.signal.shift_job)
                                        }
                                    }
                                }
                            }
                            td class="align-top whitespace-normal" {
                                (render_cell_label(TABLE_COLUMN))
                                a href=(table_url) { (reading.signal.table) }
                                (render_table_heads(&reading.table, &table_url, now))
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Renders when data last reached the table, then its current snapshot, or why the table could
/// not be read.
///
/// The age of the last shift commit leads and is the one value set in the text colour: a
/// `Caught up` badge says only that nothing waits in the WAL, and this age is what tells a
/// table still receiving data from one whose ingest stopped. Both snapshots link to their pages
/// under `table_url`; the read that found them is the one the page shows.
fn render_table_heads(heads: &Result<TableHeads, String>, table_url: &str, now: DateTime<Utc>) -> Markup {
    html! {
        div class="text-sm text-muted-foreground" {
            @match heads {
                Ok(heads) => {
                    @if let Some(shift_commit) = &heads.last_shift_commit {
                        p {
                            a href=(build_snapshot_url(table_url, shift_commit.snapshot_id)) { "last shift commit" }
                            " "
                            span class="whitespace-nowrap font-medium text-foreground" {
                                (format_age(shift_commit.committed_at, now)) " ago"
                            }
                        }
                        p { (format_timestamp(shift_commit.committed_at)) }
                    } @else {
                        p { "no shift commit" }
                    }
                    @if let Some(current) = &heads.current {
                        p { "snapshot " (render_snapshot_head(current, table_url, now)) }
                    } @else {
                        p { "no snapshot" }
                    }
                }
                Err(reason) => {
                    p { "table unreadable: " (reason) }
                }
            }
        }
    }
}

/// Renders a snapshot as its id, shortened and linking to its page under `table_url`, its
/// operation and its commit time.
fn render_snapshot_head(head: &SnapshotHead, table_url: &str, now: DateTime<Utc>) -> Markup {
    html! {
        (render_snapshot_link(table_url, head.snapshot_id))
        " " (head.operation.as_str()) " " (render_time_and_age(head.committed_at, now))
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use iceberg::spec::Operation;
    use icegate_common::WalSignal;

    use super::*;
    use crate::shift::ShiftState;

    fn at(seconds: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(seconds, 0).single().expect("valid timestamp")
    }

    #[test]
    fn signal_rows_label_every_cell_for_the_stacked_phone_layout() {
        let reading = SignalReading {
            signal: WalSignal {
                topic: "logs",
                table: "logs",
                shift_job: "shift_logs",
            },
            committed_offset: Ok(None),
            is_committed_segment_held: false,
            shift: ShiftState::Empty,
            table: Err("unreachable".to_string()),
        };

        let rendered = render_signals(&[reading], false, at(0)).into_string();

        assert!(
            rendered.starts_with(r#"<div class="table-container" data-stack-rows>"#),
            "{rendered}"
        );
        for column in ["WAL topic", "Shift", "Table"] {
            assert!(rendered.contains(&format!(">{column}</th>")), "{rendered}");
            assert!(
                rendered.contains(&format!(
                    r#"<div class="text-xs font-medium text-muted-foreground sm:hidden">{column}</div>"#
                )),
                "{rendered}"
            );
        }
    }

    #[test]
    fn table_heads_lead_with_the_age_of_the_last_shift_commit() {
        let heads = TableHeads {
            current: Some(SnapshotHead {
                snapshot_id: 7,
                operation: Operation::Replace,
                committed_at: at(90_000),
            }),
            last_shift_commit: Some(SnapshotHead {
                snapshot_id: 6,
                operation: Operation::Append,
                committed_at: at(0),
            }),
        };

        let rendered = render_table_heads(&Ok(heads), "/catalog/icegate/logs", at(97_200)).into_string();

        let shift_commit = r#"<p><a href="/catalog/icegate/logs/snapshots/6">last shift commit</a> <span class="whitespace-nowrap font-medium text-foreground">1 d 3 h ago</span></p><p>1970-01-01 00:00:00 UTC</p>"#;
        // The time and the age are kept whole when the cell wraps.
        let snapshot = r#"<a href="/catalog/icegate/logs/snapshots/7"><span class="wrap-anywhere" title="7">7</span></a></span> replace <span class="whitespace-nowrap">1970-01-02 01:00:00 UTC</span>, <span class="whitespace-nowrap">2 h 0 min ago</span>"#;
        let shift_commit_at = rendered.find(shift_commit);
        let snapshot_at = rendered.find(snapshot);
        assert!(shift_commit_at.is_some(), "{rendered}");
        assert!(snapshot_at.is_some(), "{rendered}");
        assert!(shift_commit_at < snapshot_at, "the shift commit leads: {rendered}");
    }
}
