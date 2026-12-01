//! The one refreshable panel every screen renders.

use chrono::{DateTime, Utc};
use maud::{Markup, html};

use crate::error::ConsoleError;

/// The element id the refresh button targets; the shell and the panel must agree on it.
pub const PANEL_ID: &str = "panel";

/// The Refresh button's id, the same in every panel: after a swap htmx moves focus to the
/// element carrying the id the focused one had, so a Refresh run from the keyboard leaves
/// focus on the new button instead of the page.
const REFRESH_BUTTON_ID: &str = "panel-refresh";

/// Layout of a field list inside a panel: labels beside their values, or above them on a phone.
/// The rules live in `assets/app.css`, which says why the layout changes with the width.
pub const FIELD_LIST_CLASS: &str = "field-list";

/// Look of a section heading inside a panel: an `h2`, one level under the panel's `h1` title.
/// A heading that opens the panel's body drops its top margin, which only separates sections.
pub const SECTION_HEADING_CLASS: &str = "mt-6 mb-2 text-base font-semibold first:mt-0";

/// Renders Basecoat's Empty component saying `message`: what a list or a section shows when it
/// holds nothing.
#[must_use]
pub fn render_empty(message: &str) -> Markup {
    html! {
        div class="empty" { header { p { (message) } } }
    }
}

/// Renders Basecoat's Empty component saying `message`, with a button that leads to `href` and
/// reads `label`: for a page whose object is gone when another one stands in for it.
#[must_use]
pub fn render_empty_with_link(message: &str, href: &str, label: &str) -> Markup {
    html! {
        div class="empty" {
            header { p { (message) } }
            section { a class="btn" data-variant="outline" href=(href) { (label) } }
        }
    }
}

/// Renders Basecoat's destructive Alert saying `message`: a failure shown inside a panel, in
/// place of what could not be read.
#[must_use]
pub fn render_alert(message: &str) -> Markup {
    html! {
        div class="alert" data-variant="destructive" role="alert" {
            section { (message) }
        }
    }
}

/// A screen above the current one, linked from the panel's breadcrumb.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ancestor {
    /// What the link reads.
    pub label: String,
    /// Where the link leads.
    pub href: String,
}

/// What a panel needs besides its body.
#[derive(Debug, Clone)]
pub struct PanelSpec {
    /// Heading shown at the top of the panel, the page's `h1`.
    pub title: String,
    /// When the data was read, shown so a stale tab is recognizable.
    pub read_at: DateTime<Utc>,
    /// URL a Refresh button re-fetches; no button when absent.
    pub refresh_url: Option<String>,
    /// The screens above this one, outermost first, shown as a breadcrumb over the title; empty
    /// for a section's own screen, which the sidebar already links.
    pub ancestors: Vec<Ancestor>,
}

/// Renders `body` inside the panel card with its breadcrumb, title, read time, and Refresh
/// button.
///
/// Refresh re-fetches `refresh_url` with `HX-Request: true` and swaps the whole panel
/// (`outerHTML`), so the same handler serves both the page and the refresh. While the request
/// runs the button reads "Refreshing…" (styled off htmx's `htmx-request` class).
///
/// Every request that loads the panel, Refresh and a table tab alike, syncs on the panel
/// itself, so two loads never race to swap it. Refresh `drop`s: a click while the panel loads
/// is ignored. The button is not disabled: disabling it would drop its focus before the swap
/// could hand focus to its successor.
#[must_use]
pub fn render_panel(spec: &PanelSpec, body: Markup) -> Markup {
    render_card(spec, spec.refresh_url.as_deref(), body)
}

/// Renders the panel with `error`'s message in place of a body.
///
/// A server error (5xx) keeps the Refresh button, so a transient failure can be retried in
/// place. A client error (4xx) names something that does not exist, which a retry cannot
/// change, so its panel has no Refresh and the breadcrumb is the way back.
#[must_use]
pub fn render_error_panel(spec: &PanelSpec, error: &ConsoleError) -> Markup {
    let refresh_url = if error.status().is_client_error() {
        None
    } else {
        spec.refresh_url.as_deref()
    };
    render_card(spec, refresh_url, render_alert(&error.to_string()))
}

/// Renders the panel card around `body`, with a Refresh button for `refresh_url` when present.
#[allow(
    clippy::needless_pass_by_value,
    reason = "callers hand over a freshly built body; the signature mirrors `respond`"
)]
fn render_card(spec: &PanelSpec, refresh_url: Option<&str>, body: Markup) -> Markup {
    html! {
        section id=(PANEL_ID) class="card" {
            header class="gap-2" {
                @if !spec.ancestors.is_empty() {
                    (render_breadcrumb(&spec.ancestors))
                }
                div class="flex flex-wrap items-center justify-between gap-4" {
                    h1 class="text-lg leading-normal font-semibold" { (spec.title) }
                    div class="flex items-center gap-3 text-sm text-muted-foreground" {
                        span { "read " (spec.read_at.format("%H:%M:%S UTC")) }
                        @if let Some(url) = refresh_url {
                            // The text colour, not the read time's muted one beside it: a muted
                            // label reads as a disabled control.
                            button id=(REFRESH_BUTTON_ID) type="button" class="btn text-foreground" data-size="sm"
                                data-variant="outline" hx-get=(url) hx-target={ "#" (PANEL_ID) }
                                hx-swap="outerHTML" hx-sync={ "#" (PANEL_ID) ":drop" } {
                                span class="refresh-idle" { "Refresh" }
                                span class="refresh-busy" { "Refreshing…" }
                            }
                        }
                    }
                }
            }
            section { (body) }
        }
    }
}

/// Renders the links to `ancestors`, outermost first, separated by chevrons that assistive
/// technology skips.
fn render_breadcrumb(ancestors: &[Ancestor]) -> Markup {
    html! {
        nav class="breadcrumb" aria-label="Breadcrumb" {
            ol {
                @for (position, ancestor) in ancestors.iter().enumerate() {
                    @if position > 0 {
                        li class="inline-flex items-center" aria-hidden="true" {
                            svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none"
                                stroke="currentColor" stroke-width="2" stroke-linecap="round"
                                stroke-linejoin="round" {
                                path d="m9 18 6-6-6-6" {}
                            }
                        }
                    }
                    li class="inline-flex items-center" { a href=(ancestor.href) { (ancestor.label) } }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use maud::html;

    use super::*;

    fn spec(refresh_url: Option<&str>) -> PanelSpec {
        PanelSpec {
            title: "Queue".to_string(),
            read_at: Utc.with_ymd_and_hms(2026, 11, 30, 9, 5, 7).unwrap(),
            refresh_url: refresh_url.map(str::to_string),
            ancestors: Vec::new(),
        }
    }

    #[test]
    fn panel_refresh_targets_its_own_url() {
        let with = render_panel(&spec(Some("/queue")), html! { "body" }).into_string();
        let without = render_panel(&spec(None), html! { "body" }).into_string();

        assert!(with.contains(r#"hx-get="/queue""#));
        assert!(with.contains(r##"hx-target="#panel""##));
        assert!(with.contains(r#"hx-swap="outerHTML""#));
        assert!(with.contains("read 09:05:07 UTC"));
        assert!(with.contains(r#"<h1 class="text-lg leading-normal font-semibold">Queue</h1>"#));
        // A stable id lets htmx return keyboard focus to the new button after the swap. The
        // panel is the sync point Refresh shares with the table tabs: a click while the panel
        // loads is dropped instead of queued.
        assert!(with.contains(r#"<button id="panel-refresh""#));
        assert!(with.contains(r##"hx-sync="#panel:drop""##));
        assert!(!with.contains("disabled"));
        assert!(with.contains(r#"<span class="refresh-busy">Refreshing…</span>"#));
        assert!(!without.contains("hx-get"));
        assert!(without.contains(r#"id="panel""#));
    }

    #[test]
    fn error_panel_shows_the_error_text() {
        let error = ConsoleError::NotFound {
            what: "table <x>".to_string(),
        };

        let rendered = render_error_panel(&spec(Some("/catalog")), &error).into_string();

        assert!(rendered.contains("table &lt;x&gt; not found"));
    }

    #[test]
    fn error_panel_offers_refresh_only_for_a_server_error() {
        let missing = ConsoleError::NotFound {
            what: "table x".to_string(),
        };
        let timed_out = ConsoleError::TimedOut {
            after: std::time::Duration::from_secs(60),
        };

        let not_found = render_error_panel(&spec(Some("/catalog")), &missing).into_string();
        let server_error = render_error_panel(&spec(Some("/catalog")), &timed_out).into_string();

        assert!(!not_found.contains("hx-get"), "{not_found}");
        assert!(server_error.contains(r#"hx-get="/catalog""#), "{server_error}");
    }

    #[test]
    fn breadcrumb_links_each_ancestor_in_order() {
        let mut nested = spec(None);
        nested.ancestors = vec![
            Ancestor {
                label: "Catalog".to_string(),
                href: "/catalog".to_string(),
            },
            Ancestor {
                label: "icegate.logs".to_string(),
                href: "/catalog/icegate/logs".to_string(),
            },
        ];

        let rendered = render_panel(&nested, html! { "body" }).into_string();
        let top_level = render_panel(&spec(None), html! { "body" }).into_string();

        let catalog = rendered.find(r#"<a href="/catalog">Catalog</a>"#).expect("catalog link");
        let table = rendered
            .find(r#"<a href="/catalog/icegate/logs">icegate.logs</a>"#)
            .expect("table link");
        assert!(catalog < table, "{rendered}");
        // One separator between two links, hidden from assistive technology.
        assert_eq!(rendered.matches(r#"aria-hidden="true""#).count(), 1, "{rendered}");
        assert!(rendered.contains(r#"<nav class="breadcrumb" aria-label="Breadcrumb">"#));
        assert!(!top_level.contains("breadcrumb"), "{top_level}");
    }
}
