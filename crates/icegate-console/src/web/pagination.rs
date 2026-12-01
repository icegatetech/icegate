//! Page numbering for long tables.

use std::ops::Range;

use maud::{Markup, html};
use serde::Deserialize;

/// Rows per page on every paginated table.
pub const PAGE_SIZE: usize = 100;

/// The `?page=N` query of a paginated screen.
#[derive(Debug, Deserialize)]
pub struct PageQuery {
    /// 1-based page requested; absent means the first.
    pub page: Option<usize>,
}

/// A resolved page position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pager {
    /// The 1-based page being shown.
    pub number: usize,
    /// How many pages exist; at least 1, even with no items.
    pub total_pages: usize,
}

/// Resolves a requested page against `total_items`.
///
/// Returns the clamped [`Pager`] and the item index range of that page. A missing or `0`
/// request gives the first page and one past the end gives the last, so a stale link
/// never renders an empty page.
#[must_use]
pub fn paginate(total_items: usize, requested: Option<usize>) -> (Pager, Range<usize>) {
    let total_pages = total_items.div_ceil(PAGE_SIZE).max(1);
    let number = requested.unwrap_or(1).clamp(1, total_pages);
    let start = (number - 1) * PAGE_SIZE;
    let end = (start + PAGE_SIZE).min(total_items);
    (Pager { number, total_pages }, start..end)
}

/// The URL of page `number` of the screen at `base_url`.
///
/// `base_url` may already carry a query, such as a table's `?tab=snapshots`: the page is then
/// appended with `&`. A `?` in `base_url` always starts its query, because every path segment
/// the console builds is percent-encoded.
#[must_use]
pub fn build_page_url(base_url: &str, number: usize) -> String {
    let separator = if base_url.contains('?') { '&' } else { '?' };
    format!("{base_url}{separator}page={number}")
}

/// Renders the previous and next links of `pager` relative to `base_url`, built by
/// [`build_page_url`].
///
/// A link that would leave the range is rendered as disabled text, not omitted, so the
/// layout does not jump between pages. A single page renders nothing: there is nowhere to go.
#[must_use]
pub fn render_pager(pager: &Pager, base_url: &str) -> Markup {
    render_anchored_pager(pager, base_url, None)
}

/// Renders the pager of a list that does not open its page, as [`render_pager`] does, with each
/// link ending in `#anchor`, so the next page opens scrolled to the list rather than to the top.
#[must_use]
pub fn render_pager_to_anchor(pager: &Pager, base_url: &str, anchor: &str) -> Markup {
    render_anchored_pager(pager, base_url, Some(anchor))
}

/// Renders the pager of [`render_pager`], each link ending in `#anchor` when there is one.
fn render_anchored_pager(pager: &Pager, base_url: &str, anchor: Option<&str>) -> Markup {
    if pager.total_pages <= 1 {
        return html! {};
    }
    let build_step_url = |number: usize| {
        let url = build_page_url(base_url, number);
        match anchor {
            Some(anchor) => format!("{url}#{anchor}"),
            None => url,
        }
    };
    let previous = (pager.number > 1).then(|| build_step_url(pager.number - 1));
    let next = (pager.number < pager.total_pages).then(|| build_step_url(pager.number + 1));
    // Basecoat's Pagination. An end with nowhere to go is a disabled button, which Basecoat styles
    // as disabled; a link cannot be disabled.
    html! {
        nav role="navigation" aria-label="Pagination" class="mt-4 flex w-full justify-center" {
            ul class="flex flex-row items-center gap-1" {
                li { (render_page_step(previous.as_deref(), PageStep::Previous)) }
                li {
                    span class="px-2 text-sm text-muted-foreground" { "Page " (pager.number) " of " (pager.total_pages) }
                }
                li { (render_page_step(next.as_deref(), PageStep::Next)) }
            }
        }
    }
}

/// Which way a pager button moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageStep {
    Previous,
    Next,
}

/// Renders the pager button that moves one page in `step`'s direction: a link to `url`, or a
/// disabled button when there is no page that way.
fn render_page_step(url: Option<&str>, step: PageStep) -> Markup {
    // Lucide's chevrons, pointing the way the button moves.
    let chevron = html! {
        svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"
            stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" {
            path d=(if step == PageStep::Previous { "m15 18-6-6 6-6" } else { "m9 18 6-6-6-6" }) {}
        }
    };
    let content = html! {
        @if step == PageStep::Previous {
            (chevron) span { "Previous" }
        } @else {
            span { "Next" } (chevron)
        }
    };
    html! {
        @if let Some(url) = url {
            a class="btn" data-variant="ghost" href=(url) { (content) }
        } @else {
            button type="button" class="btn" data-variant="ghost" disabled { (content) }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paginate_clamps_requests() {
        let cases = [
            (250, None, 1, 3, 0..100),
            (250, Some(3), 3, 3, 200..250),
            (250, Some(9), 3, 3, 200..250),
            (250, Some(0), 1, 3, 0..100),
            (0, Some(2), 1, 1, 0..0),
            (100, Some(1), 1, 1, 0..100),
        ];
        for (total, requested, number, total_pages, range) in cases {
            let (pager, got) = paginate(total, requested);
            assert_eq!(pager.number, number);
            assert_eq!(pager.total_pages, total_pages);
            assert_eq!(got, range);
        }
    }

    #[test]
    fn render_pager_links_neighbours_only() {
        let middle = render_pager(
            &Pager {
                number: 2,
                total_pages: 3,
            },
            "/queue",
        )
        .into_string();
        let first = render_pager(
            &Pager {
                number: 1,
                total_pages: 3,
            },
            "/queue",
        )
        .into_string();

        assert!(middle.contains(r#"href="/queue?page=1""#));
        assert!(middle.contains(r#"href="/queue?page=3""#));
        assert!(!middle.contains("disabled"));
        assert!(!first.contains("page=0"));
        assert!(first.contains(r#"href="/queue?page=2""#));
        assert!(first.contains(r#"<button type="button" class="btn" data-variant="ghost" disabled>"#));
        assert!(first.contains("<span>Previous</span></button>"), "{first}");
    }

    #[test]
    fn render_pager_is_absent_for_a_single_page() {
        let single = render_pager(
            &Pager {
                number: 1,
                total_pages: 1,
            },
            "/queue",
        )
        .into_string();

        assert!(single.is_empty(), "{single}");
    }

    #[test]
    fn render_pager_extends_a_base_url_that_carries_a_query() {
        let last = render_pager(
            &Pager {
                number: 2,
                total_pages: 2,
            },
            "/catalog/icegate/logs?tab=snapshots",
        )
        .into_string();

        // Maud escapes `&` in attribute values.
        assert!(last.contains(r#"href="/catalog/icegate/logs?tab=snapshots&amp;page=1""#));
        assert!(
            last.contains(r#"<button type="button" class="btn" data-variant="ghost" disabled><span>Next</span>"#),
            "{last}"
        );
    }

    #[test]
    fn anchored_pager_returns_to_its_list() {
        let middle = render_pager_to_anchor(
            &Pager {
                number: 2,
                total_pages: 3,
            },
            "/catalog/icegate/logs/snapshots/7",
            "data-files",
        )
        .into_string();

        assert!(
            middle.contains(r#"href="/catalog/icegate/logs/snapshots/7?page=1#data-files""#),
            "{middle}"
        );
        assert!(
            middle.contains(r#"href="/catalog/icegate/logs/snapshots/7?page=3#data-files""#),
            "{middle}"
        );
    }

    #[test]
    fn build_page_url_picks_the_query_separator() {
        assert_eq!(build_page_url("/queue/logs", 3), "/queue/logs?page=3");
        assert_eq!(build_page_url("/t?tab=snapshots", 3), "/t?tab=snapshots&page=3");
    }
}
