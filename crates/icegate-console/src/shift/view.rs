//! How a [`ShiftState`] reads on screen, shared by the pipeline and queue overviews.

use chrono::{DateTime, Utc};
use maud::{Markup, html};

use super::{GapKind, PendingRun, ShiftState};
use crate::queue::web::build_segment_url;
use crate::web::format::{ABSENT_VALUE, format_age, format_bytes, format_count, format_offset};

/// The badge text naming `state`.
const fn label_state(state: &ShiftState) -> &'static str {
    match state {
        ShiftState::Empty => "Empty",
        ShiftState::NotStarted { .. } => "Not started",
        ShiftState::CaughtUp { .. } => "Caught up",
        ShiftState::Behind { .. } => "Behind",
        ShiftState::Gap { .. } => "Gap",
        ShiftState::Error { .. } => "Error",
    }
}

/// How much a state asks of an operator: the three answers to "is anything stuck?". The badge
/// and the pipeline's arrow both show it, so the two never disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Severity {
    /// Nothing waits and nothing is wrong.
    Settled,
    /// Segments wait in the WAL to be shifted ([`ShiftState::pending_run`]).
    Waiting,
    /// The shift cannot proceed, or its state could not be established
    /// ([`ShiftState::is_fault`]).
    Fault,
}

impl Severity {
    const fn from_state(state: &ShiftState) -> Self {
        if state.is_fault() {
            Self::Fault
        } else if state.pending_run().is_some() {
            Self::Waiting
        } else {
            Self::Settled
        }
    }

    /// The badge variant: destructive for a fault, solid while segments wait, quiet otherwise.
    const fn to_badge_variant(self) -> &'static str {
        match self {
            Self::Settled => "secondary",
            Self::Waiting => "primary",
            Self::Fault => "destructive",
        }
    }

    /// The `data-severity` value `.shift-arrow` in `assets/app.css` styles its line by.
    const fn to_attribute(self) -> &'static str {
        match self {
            Self::Settled => "settled",
            Self::Waiting => "waiting",
            Self::Fault => "fault",
        }
    }
}

/// Renders the badge naming `state`, in its severity's variant.
fn render_state_badge(state: &ShiftState) -> Markup {
    html! {
        span class="badge" data-variant=(Severity::from_state(state).to_badge_variant()) { (label_state(state)) }
    }
}

/// Renders what `state` says about the shift itself: what it committed and, for a gap or an
/// error, what stops it. A pending run's backlog is the caller's to place.
///
/// The first segment `topic`'s WAL still holds links to its page, since the listing that
/// derived the state found it. The committed offset links to its segment only when
/// `is_committed_segment_held`: the shift moved that segment, and WAL cleanup may have removed
/// it since.
fn render_shift_findings(topic: &str, state: &ShiftState, is_committed_segment_held: bool) -> Markup {
    let render_committed = |offset: u64| {
        html! {
            p {
                "committed "
                @if is_committed_segment_held {
                    a href=(build_segment_url(topic, offset)) { (format_offset(offset)) }
                } @else {
                    (format_offset(offset))
                }
            }
        }
    };
    html! {
        @match state {
            ShiftState::Empty => p { "nothing to shift" }
            ShiftState::NotStarted { .. } => p { "nothing committed yet" }
            ShiftState::CaughtUp { committed_offset } | ShiftState::Behind { committed_offset, .. } => {
                (render_committed(*committed_offset))
            }
            ShiftState::Gap { committed_offset, expected_offset, kind } => {
                @if let Some(committed_offset) = committed_offset {
                    (render_committed(*committed_offset))
                } @else {
                    p { "nothing committed yet" }
                }
                p { "the shift needs " (format_offset(*expected_offset)) " next" }
                @match kind {
                    GapKind::Gone { lowest_offset } => {
                        p {
                            "the WAL starts at "
                            a href=(build_segment_url(topic, *lowest_offset)) { (format_offset(*lowest_offset)) }
                        }
                    }
                    GapKind::Missing { missing_offset } => {
                        p { "segment " (format_offset(*missing_offset)) " is missing" }
                    }
                }
            }
            ShiftState::Error { reason } => p { (reason) }
        }
    }
}

/// Renders the pending run's offsets, for example `#331–334`, `nothing pending` when the state
/// carries no run, or a dash for a fault, whose listing did not succeed.
///
/// Each end of the run links to its segment of `topic`, which the listing that derived the state
/// found.
#[must_use]
pub fn render_pending_run(topic: &str, state: &ShiftState) -> Markup {
    html! {
        @if let Some(run) = state.pending_run() {
            span class="font-mono" {
                "pending "
                a href=(build_segment_url(topic, run.first_offset)) { (format_offset(run.first_offset)) }
                "–"
                a href=(build_segment_url(topic, run.last_offset)) { (run.last_offset) }
            }
        } @else if matches!(state, ShiftState::Gap { .. } | ShiftState::Error { .. }) {
            span class="text-muted-foreground" { (ABSENT_VALUE) }
        } @else {
            span class="text-muted-foreground" { "nothing pending" }
        }
    }
}

/// Renders what waits in the WAL for the shift.
///
/// That is the pending run as [`render_pending_run`] writes it and, when there is one, its
/// backlog. Ages are measured against `now`, which the caller took once for the whole request.
#[must_use]
pub fn render_pending_segments(topic: &str, state: &ShiftState, now: DateTime<Utc>) -> Markup {
    html! {
        div class="text-sm" {
            (render_pending_run(topic, state))
            @if let Some(run) = state.pending_run() {
                div class="text-muted-foreground" { (render_backlog(run, now)) }
            }
        }
    }
}

/// Renders the state badge and, under it, what the state says about the shift itself. The
/// backlog belongs to the WAL side ([`render_pending_segments`]), as on the pipeline's arrow.
///
/// The badge is destructive exactly when [`ShiftState::is_fault`], and solid but not alarming
/// while segments wait to be shifted ([`ShiftState::pending_run`]). `is_committed_segment_held`
/// decides whether the committed offset links to its segment.
#[must_use]
pub fn render_shift_state(topic: &str, state: &ShiftState, is_committed_segment_held: bool) -> Markup {
    html! {
        (render_state_badge(state))
        div class="text-sm text-muted-foreground" {
            (render_shift_findings(topic, state, is_committed_segment_held))
        }
    }
}

/// Renders `state` as the arrow from a WAL topic to its table.
///
/// The badge sits on the line, and under it goes what the state says about the shift itself.
/// The backlog belongs to the WAL side ([`render_pending_segments`]).
///
/// The line repeats the badge's severity, drawn by `.shift-arrow` in `assets/app.css` from
/// `data-severity`. It is decoration: assistive technology reads the badge, which says the same.
#[must_use]
pub fn render_shift_arrow(topic: &str, state: &ShiftState, is_committed_segment_held: bool) -> Markup {
    html! {
        div class="shift-arrow" data-severity=(Severity::from_state(state).to_attribute()) {
            (render_state_badge(state))
        }
        div class="mt-1 text-sm text-muted-foreground sm:text-center" {
            (render_shift_findings(topic, state, is_committed_segment_held))
        }
    }
}

/// Renders how much the pending run holds and how long its oldest segment has waited.
fn render_backlog(pending: &PendingRun, now: DateTime<Utc>) -> Markup {
    html! {
        p { (format_count(pending.segment_count as u64)) " segments, " (format_bytes(pending.total_bytes)) }
        p { "oldest pending written " (format_age(pending.oldest_written_at, now)) " ago" }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn now() -> DateTime<Utc> {
        Utc.timestamp_opt(1_000, 0).single().expect("valid timestamp")
    }

    fn pending() -> PendingRun {
        PendingRun {
            first_offset: 331,
            last_offset: 334,
            segment_count: 4,
            total_bytes: 2048,
            oldest_written_at: Utc.timestamp_opt(997, 0).single().expect("valid timestamp"),
        }
    }

    /// One state of each kind, with the badge variant and arrow severity it must render with.
    fn states_with_severity() -> [(ShiftState, &'static str, &'static str); 6] {
        [
            (ShiftState::Empty, "secondary", "settled"),
            (ShiftState::NotStarted { pending: pending() }, "primary", "waiting"),
            (ShiftState::CaughtUp { committed_offset: 1 }, "secondary", "settled"),
            (
                ShiftState::Behind {
                    committed_offset: 1,
                    pending: pending(),
                },
                "primary",
                "waiting",
            ),
            (
                ShiftState::Gap {
                    committed_offset: None,
                    expected_offset: 0,
                    kind: GapKind::Gone { lowest_offset: 5 },
                },
                "destructive",
                "fault",
            ),
            (
                ShiftState::Error {
                    reason: "boom".to_string(),
                },
                "destructive",
                "fault",
            ),
        ]
    }

    #[test]
    fn badge_tells_faults_backlogs_and_settled_states_apart() {
        for (state, variant, _) in states_with_severity() {
            let rendered = render_shift_state("logs", &state, false).into_string();

            assert!(
                rendered.starts_with(&format!(r#"<span class="badge" data-variant="{variant}">"#)),
                "{state:?}: {rendered}"
            );
        }
    }

    #[test]
    fn arrow_line_repeats_the_badge_severity() {
        for (state, variant, severity) in states_with_severity() {
            let rendered = render_shift_arrow("logs", &state, false).into_string();

            assert!(
                rendered.starts_with(&format!(
                    r#"<div class="shift-arrow" data-severity="{severity}"><span class="badge" data-variant="{variant}">"#
                )),
                "{state:?}: {rendered}"
            );
        }
    }

    #[test]
    fn arrow_leaves_the_backlog_to_the_wal_side() {
        let state = ShiftState::Behind {
            committed_offset: 330,
            pending: pending(),
        };

        let arrow = render_shift_arrow("logs", &state, false).into_string();
        let wal_side = render_pending_segments("logs", &state, now()).into_string();

        assert!(arrow.contains("committed #330"), "{arrow}");
        assert!(!arrow.contains("segments"), "{arrow}");
        assert!(
            wal_side.contains(
                r#"pending <a href="/queue/logs/segments/331">#331</a>–<a href="/queue/logs/segments/334">334</a>"#
            ),
            "{wal_side}"
        );
        assert!(wal_side.contains("4 segments, 2.0 KiB"), "{wal_side}");
        assert!(wal_side.contains("oldest pending written 3 s ago"), "{wal_side}");
    }

    #[test]
    fn shift_state_leaves_the_backlog_to_the_pending_side() {
        let state = ShiftState::Behind {
            committed_offset: 330,
            pending: pending(),
        };

        let rendered = render_shift_state("logs", &state, false).into_string();

        assert!(rendered.contains("committed #330"), "{rendered}");
        assert!(!rendered.contains("segments"), "{rendered}");
        assert!(render_pending_run("logs", &state).into_string().contains(
            r#"pending <a href="/queue/logs/segments/331">#331</a>–<a href="/queue/logs/segments/334">334</a>"#
        ));
    }

    #[test]
    fn gap_links_the_first_segment_the_wal_still_holds() {
        let state = ShiftState::Gap {
            committed_offset: Some(330),
            expected_offset: 331,
            kind: GapKind::Gone { lowest_offset: 500 },
        };

        let rendered = render_shift_arrow("logs", &state, false).into_string();

        assert!(
            rendered.contains(r#"the WAL starts at <a href="/queue/logs/segments/500">#500</a>"#),
            "{rendered}"
        );
        // The offset the shift needs next is the one the WAL no longer holds: nothing to link.
        assert!(rendered.contains("the shift needs #331 next"), "{rendered}");
        assert!(!rendered.contains("segments/331"), "{rendered}");
    }

    #[test]
    fn committed_offset_links_only_a_segment_known_to_be_held() {
        let state = ShiftState::CaughtUp { committed_offset: 330 };

        let held = render_shift_arrow("logs", &state, true).into_string();
        let gone = render_shift_arrow("logs", &state, false).into_string();

        assert!(
            held.contains(r#"committed <a href="/queue/logs/segments/330">#330</a>"#),
            "{held}"
        );
        assert!(gone.contains("<p>committed #330</p>"), "{gone}");
    }

    #[test]
    fn pending_run_is_dashed_for_a_fault() {
        let state = ShiftState::Error {
            reason: "x".to_string(),
        };

        assert!(render_pending_run("logs", &state).into_string().contains('—'));
        assert!(
            render_pending_run("logs", &ShiftState::Empty)
                .into_string()
                .contains("nothing pending")
        );
    }
}
