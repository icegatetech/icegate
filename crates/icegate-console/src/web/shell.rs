//! The full-document shell and the htmx-aware responder.

use std::time::Duration;

use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use maud::{DOCTYPE, Markup, PreEscaped, html};

use super::panel::{Ancestor, PanelSpec, render_error_panel};
use crate::error::ConsoleError;

/// The sidebar sections of the console.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Area {
    /// Shift pipeline status (`/`).
    Pipeline,
    /// WAL queue topics (`/queue`).
    Queue,
    /// Iceberg catalog tables (`/catalog`).
    Catalog,
    /// The services' jobs (`/jobs`), listed only when the console reads job state.
    Jobs,
}

impl Area {
    /// Every section, in the order the sidebar lists them.
    const ALL: [Self; 4] = [Self::Pipeline, Self::Queue, Self::Catalog, Self::Jobs];

    /// Every section but Jobs, for a console that reads no job state.
    const ALL_BUT_JOBS: [Self; 3] = [Self::Pipeline, Self::Queue, Self::Catalog];

    /// The sections the sidebar lists, in order: Jobs only when `is_jobs_shown`, as a console
    /// without a `jobs` block serves no jobs screen to lead to.
    #[must_use]
    pub const fn list_sidebar_areas(is_jobs_shown: bool) -> &'static [Self] {
        if is_jobs_shown { &Self::ALL } else { &Self::ALL_BUT_JOBS }
    }

    /// The path of the section's screen; each screen module takes its own path from here.
    pub(crate) const fn href(self) -> &'static str {
        match self {
            Self::Pipeline => "/",
            Self::Queue => "/queue",
            Self::Catalog => "/catalog",
            Self::Jobs => "/jobs",
        }
    }

    /// The section a request `path` belongs to, its query ignored: the pipeline for `/` alone,
    /// otherwise the section whose screen path is the path or a whole-segment prefix of it.
    /// `None` for a path under no section, such as `/pipeline`, so its page marks none current.
    pub(crate) fn from_path(path: &str) -> Option<Self> {
        let path = path.split_once('?').map_or(path, |(path, _)| path);
        if path == Self::Pipeline.href() {
            return Some(Self::Pipeline);
        }
        [Self::Queue, Self::Catalog, Self::Jobs].into_iter().find(|area| {
            path.strip_prefix(area.href())
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        })
    }

    const fn label(self) -> &'static str {
        match self {
            Self::Pipeline => "Pipeline",
            Self::Queue => "Queue",
            Self::Catalog => "Catalog",
            Self::Jobs => "Jobs",
        }
    }

    /// Renders the section's sidebar icon (Lucide's workflow, layers, database and list-checks).
    fn render_icon(self) -> Markup {
        html! {
            svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"
                stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" {
                @match self {
                    Self::Pipeline => {
                        rect width="8" height="8" x="3" y="3" rx="2" {}
                        path d="M7 11v4a2 2 0 0 0 2 2h4" {}
                        rect width="8" height="8" x="13" y="13" rx="2" {}
                    }
                    Self::Queue => {
                        path d="m12.83 2.18a2 2 0 0 0-1.66 0L2.6 6.08a1 1 0 0 0 0 1.83l8.58 3.91a2 2 0 0 0 1.66 0l8.58-3.9a1 1 0 0 0 0-1.83Z" {}
                        path d="m22 17.65-9.17 4.16a2 2 0 0 1-1.66 0L2 17.65" {}
                        path d="m22 12.65-9.17 4.16a2 2 0 0 1-1.66 0L2 12.65" {}
                    }
                    Self::Catalog => {
                        ellipse cx="12" cy="5" rx="9" ry="3" {}
                        path d="M3 5V19A9 3 0 0 0 21 19V5" {}
                        path d="M3 12A9 3 0 0 0 21 12" {}
                    }
                    Self::Jobs => {
                        path d="m3 17 2 2 4-4" {}
                        path d="m3 7 2 2 4-4" {}
                        path d="M13 6h8" {}
                        path d="M13 12h8" {}
                        path d="M13 18h8" {}
                    }
                }
            }
        }
    }

    /// The section's screen as the first link of a breadcrumb.
    pub(crate) fn to_ancestor(self) -> Ancestor {
        Ancestor {
            label: self.label().to_string(),
            href: self.href().to_string(),
        }
    }
}

/// What the shell needs to render around a panel.
#[derive(Debug, Clone)]
pub struct PageSpec {
    /// The document title.
    pub title: String,
    /// The sidebar entry marked current; `None` for a page under no section.
    pub area: Option<Area>,
    /// The sections the sidebar lists ([`Area::list_sidebar_areas`]).
    pub sidebar_areas: &'static [Area],
}

/// How htmx behaves on every page.
///
/// Which responses it swaps: every failed read, a timed-out one included ([`respond_timeout`]),
/// is answered with an error panel under its failure status, so every status swaps except 204,
/// which has no content. A Refresh that fails therefore replaces the panel with the failure,
/// never leaves the old data standing.
///
/// No history cache, and a miss reloads: with nothing cached every Back is a miss, so going
/// Back to a URL a table tab pushed is a full page load. The console never shows stored data,
/// as it never does, and a read that fails there shows its error panel under its status, as
/// any navigation does. A cached copy would also be wrong: it is taken after Basecoat's
/// `tabs.js` has already selected the clicked tab, and it carries the components' set-up
/// marks, which stop Basecoat setting them up again.
const HTMX_CONFIG: &str = r#"{"responseHandling":[{"code":"204","swap":false},{"code":"...","swap":true}],"historyCacheSize":0,"refreshOnHistoryMiss":true}"#;

/// The id of the sidebar, which the menu button opens below `md`.
const SIDEBAR_ID: &str = "sidebar";

/// The id of the page's main content, which the skip link leads to.
const MAIN_ID: &str = "main";

/// Renders the full document around `panel`.
#[must_use]
#[allow(
    clippy::needless_pass_by_value,
    reason = "callers hand over a freshly built body; the signature mirrors `respond`"
)]
pub fn render_page(page: &PageSpec, panel: Markup) -> Markup {
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                // Single-quoted so the JSON's double quotes need no escaping.
                (PreEscaped(format!("<meta name=\"htmx-config\" content='{HTMX_CONFIG}'>")))
                title { (page.title) " - IceGate Console" }
                link rel="stylesheet" href="/static/app.css";
                // Blocking on purpose: it sets the `dark` class before first paint.
                script src="/static/theme.js" {}
                script src="/static/htmx.min.js" defer {}
                // Basecoat's runtime first: each component script registers with it.
                script src="/static/basecoat.min.js" defer {}
                script src="/static/basecoat-sidebar.min.js" defer {}
                script src="/static/basecoat-tabs.min.js" defer {}
                script src="/static/basecoat-accordion.min.js" defer {}
                script src="/static/copy.js" defer {}
            }
            body class="min-h-screen bg-background text-foreground" {
                // Out of view above the page until focused, so a keyboard user's first Tab can
                // jump past the sidebar; stacked over Basecoat's sidebar, which sits above content.
                a href={ "#" (MAIN_ID) } class="btn fixed top-2 left-2 z-60 -translate-y-16 focus:translate-y-0"
                    data-variant="outline" { "Skip to content" }
                // Basecoat's Sidebar: beside the content from `md` up; below it, closed and
                // opened over the page by the menu button.
                aside id=(SIDEBAR_ID) class="sidebar" {
                    nav aria-label="Sections" {
                        header {
                            a href="/" class="px-2 py-1.5 text-lg font-semibold" { "IceGate Console" }
                        }
                        section {
                            div role="group" {
                                ul {
                                    @for area in page.sidebar_areas.iter().copied() {
                                        li {
                                            a href=(area.href()) aria-current=[(Some(area) == page.area).then_some("page")] {
                                                (area.render_icon())
                                                span { (area.label()) }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        footer {
                            // No `aria-label`: the visible text is the name, so assistive
                            // technology reads the current mode and voice control can say what it
                            // sees.
                            button type="button" class="btn" data-size="sm" data-variant="outline" data-theme-toggle {
                                "Theme: " span data-theme-label { "system" }
                            }
                        }
                    }
                }
                // The sidebar makes room for the element right after it, so the content follows
                // it directly.
                div class="min-w-0" {
                    header class="flex items-center gap-2 border-b p-2 md:hidden" {
                        button type="button" class="btn" data-variant="ghost" data-size="icon"
                            aria-label="Open navigation" aria-controls=(SIDEBAR_ID)
                            onclick={ "document.getElementById('" (SIDEBAR_ID) "').toggle()" } {
                            svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor"
                                stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" {
                                rect width="18" height="18" x="3" y="3" rx="2" {}
                                path d="M9 3v18" {}
                            }
                        }
                        span class="font-semibold" { "IceGate Console" }
                    }
                    main id=(MAIN_ID) class="min-w-0 p-4 md:p-6" { (panel) }
                }
                // Where `copy.js` announces a copy's outcome to assistive technology; outside the
                // panel, so a Refresh swap does not replace it.
                div id="copy-status" class="sr-only" role="status" aria-live="polite" {}
            }
        }
    }
}

/// Builds the response for a screen: the panel alone for an htmx request, the full page
/// otherwise.
///
/// htmx never asks to restore history here: the page's htmx config (`HTMX_CONFIG`) reloads the
/// page instead, so every htmx request is for a panel. `Vary` names the header so a shared cache never serves a
/// fragment to a browser navigation, or the reverse.
#[must_use]
pub fn respond(headers: &HeaderMap, status: StatusCode, page: &PageSpec, panel: Markup) -> Response {
    let is_fragment = headers.get("hx-request").is_some_and(|value| value.as_bytes() == b"true");
    let body = if is_fragment { panel } else { render_page(page, panel) };
    (status, [(header::VARY, HeaderValue::from_static("HX-Request"))], body).into_response()
}

/// Builds the response for a screen whose read failed: `error`'s own status, with the failure
/// shown inside the panel `spec` describes.
///
/// A server-side failure (5xx) is logged here, once, with the error; a 4xx names a page that
/// does not exist and is not logged.
#[must_use]
pub fn respond_error(headers: &HeaderMap, page: &PageSpec, spec: &PanelSpec, error: &ConsoleError) -> Response {
    let status = error.status();
    if status.is_server_error() {
        tracing::warn!(%status, panel = %spec.title, %error, "Console read failed");
    }
    respond(headers, status, page, render_error_panel(spec, error))
}

/// Builds the response for a screen whose reads were abandoned after `after`: a
/// [`ConsoleError::TimedOut`] error panel, logged like any other 5xx by [`respond_error`].
///
/// The panel's Refresh re-requests `path_and_query`, the screen that timed out, so the retry
/// is one click. The sidebar lists `sidebar_areas` and marks the section `path_and_query`
/// belongs to.
#[must_use]
pub fn respond_timeout(
    headers: &HeaderMap,
    path_and_query: &str,
    after: Duration,
    sidebar_areas: &'static [Area],
) -> Response {
    let title = "Request timed out".to_string();
    let page = PageSpec {
        title: title.clone(),
        area: Area::from_path(path_and_query),
        sidebar_areas,
    };
    let spec = PanelSpec {
        title,
        read_at: Utc::now(),
        refresh_url: Some(path_and_query.to_string()),
        ancestors: Vec::new(),
    };
    respond_error(headers, &page, &spec, &ConsoleError::TimedOut { after })
}

/// Builds the response for a request no screen serves: a not-found panel inside the full page.
///
/// The sidebar, listing `sidebar_areas`, still leads somewhere, and marks the section the path
/// falls under, or none.
#[must_use]
pub fn respond_missing_page(headers: &HeaderMap, uri: &Uri, sidebar_areas: &'static [Area]) -> Response {
    let path = uri.path();
    let title = "Page not found".to_string();
    let page = PageSpec {
        title: title.clone(),
        area: Area::from_path(path),
        sidebar_areas,
    };
    let spec = PanelSpec {
        title,
        read_at: Utc::now(),
        refresh_url: None,
        ancestors: Vec::new(),
    };
    let error = ConsoleError::NotFound {
        what: format!("page {path}"),
    };
    respond_error(headers, &page, &spec, &error)
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use axum::http::HeaderName;
    use maud::html;

    use super::*;

    fn page() -> PageSpec {
        PageSpec {
            title: "Queue".to_string(),
            area: Some(Area::Queue),
            sidebar_areas: Area::list_sidebar_areas(false),
        }
    }

    async fn body_text(response: Response) -> String {
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[test]
    fn page_configures_htmx_to_swap_error_responses_and_reload_on_back() {
        let rendered = render_page(&page(), html! { "x" }).into_string();

        assert!(rendered.contains(
            r#"<meta name="htmx-config" content='{"responseHandling":[{"code":"204","swap":false},{"code":"...","swap":true}],"historyCacheSize":0,"refreshOnHistoryMiss":true}'>"#
        ));
    }

    #[test]
    fn page_loads_the_copy_script_and_its_status_region() {
        let rendered = render_page(&page(), html! { "x" }).into_string();

        assert!(
            rendered.contains(r#"<script src="/static/copy.js" defer></script>"#),
            "{rendered}"
        );
        assert!(
            rendered.contains(r#"<div id="copy-status" class="sr-only" role="status" aria-live="polite"></div>"#),
            "{rendered}"
        );
    }

    #[test]
    fn theme_button_is_named_by_its_visible_text() {
        let rendered = render_page(&page(), html! { "x" }).into_string();

        assert!(
            rendered.contains("data-theme-toggle>Theme: <span data-theme-label>system</span></button>"),
            "{rendered}"
        );
        assert!(!rendered.contains("aria-label=\"Switch theme\""), "{rendered}");
    }

    #[test]
    fn area_follows_the_request_path() {
        assert_eq!(Area::from_path("/"), Some(Area::Pipeline));
        assert_eq!(Area::from_path("/queue"), Some(Area::Queue));
        assert_eq!(Area::from_path("/queue/logs?page=2"), Some(Area::Queue));
        assert_eq!(Area::from_path("/catalog/icegate/logs?tab=schema"), Some(Area::Catalog));
        assert_eq!(Area::from_path("/jobs/shift/shift_logs/runs/7"), Some(Area::Jobs));
    }

    #[test]
    fn path_under_no_section_has_no_area() {
        assert_eq!(Area::from_path("/pipeline"), None);
        assert_eq!(Area::from_path("/queues"), None);
        assert_eq!(Area::from_path("/catalogue/x"), None);
        assert_eq!(Area::from_path("/jobsx"), None);
    }

    #[test]
    fn sidebar_lists_jobs_only_when_the_console_reads_job_state() {
        let jobs_page_spec = PageSpec {
            sidebar_areas: Area::list_sidebar_areas(true),
            ..page()
        };

        let page_without_jobs = render_page(&page(), html! { "x" }).into_string();
        let page_with_jobs = render_page(&jobs_page_spec, html! { "x" }).into_string();

        assert!(!page_without_jobs.contains(r#"href="/jobs""#), "{page_without_jobs}");
        assert!(page_with_jobs.contains(r#"<a href="/jobs"><svg"#), "{page_with_jobs}");
        // Jobs comes last, after the three sections every console has.
        assert!(
            page_with_jobs.find(r#"href="/catalog""#) < page_with_jobs.find(r#"href="/jobs""#),
            "{page_with_jobs}"
        );
    }

    #[tokio::test]
    async fn missing_page_under_no_section_marks_no_area_current() {
        let response = respond_missing_page(
            &HeaderMap::new(),
            &Uri::from_static("/pipeline"),
            Area::list_sidebar_areas(false),
        );

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert!(!body_text(response).await.contains("aria-current"));
    }

    #[test]
    fn skip_link_leads_to_the_main_content() {
        let rendered = render_page(&page(), html! { "x" }).into_string();

        let skip_link = rendered.find(r##"<a href="#main""##).expect("skip link");
        assert!(skip_link < rendered.find("<aside").expect("sidebar"), "{rendered}");
        assert!(rendered.contains(r#"<main id="main""#), "{rendered}");
    }

    #[tokio::test]
    async fn timeout_answers_with_an_error_panel_that_refreshes_the_same_screen() {
        let mut htmx = HeaderMap::new();
        htmx.insert(HeaderName::from_static("hx-request"), HeaderValue::from_static("true"));

        let sidebar_areas = Area::list_sidebar_areas(false);
        let fragment = respond_timeout(&htmx, "/queue/logs?page=2", Duration::from_secs(60), sidebar_areas);
        let document = respond_timeout(&HeaderMap::new(), "/catalog", Duration::from_secs(60), sidebar_areas);

        assert_eq!(fragment.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(document.status(), StatusCode::GATEWAY_TIMEOUT);
        let fragment = body_text(fragment).await;
        let document = body_text(document).await;
        assert!(!fragment.contains("<html"));
        assert!(fragment.contains(r#"id="panel""#));
        assert!(fragment.contains("did not finish within 60 s"));
        assert!(fragment.contains(r#"hx-get="/queue/logs?page=2""#));
        assert!(document.contains("<html"));
        assert!(document.contains(r#"href="/catalog" aria-current="page""#));
    }

    #[test]
    fn page_is_a_basecoat_sidebar_that_a_menu_button_opens_on_a_phone() {
        let rendered = render_page(&page(), html! { "x" }).into_string();

        assert!(
            rendered.contains(r#"<aside id="sidebar" class="sidebar"><nav aria-label="Sections">"#),
            "{rendered}"
        );
        // The content follows the sidebar directly: Basecoat makes room for that element.
        assert!(rendered.contains(r#"</aside><div class="min-w-0">"#), "{rendered}");
        assert!(
            rendered.contains(r#"aria-controls="sidebar" onclick="document.getElementById('sidebar').toggle()""#),
            "{rendered}"
        );
        for script in ["basecoat", "basecoat-sidebar", "basecoat-tabs", "basecoat-accordion"] {
            assert!(
                rendered.contains(&format!(r#"<script src="/static/{script}.min.js" defer></script>"#)),
                "{script}: {rendered}"
            );
        }
    }

    #[test]
    fn page_marks_only_the_active_area() {
        let rendered = render_page(&page(), html! { "x" }).into_string();

        assert_eq!(rendered.matches(r#"aria-current="page""#).count(), 1);
        assert!(rendered.contains(r#"href="/queue" aria-current="page""#));
    }

    #[tokio::test]
    async fn respond_returns_only_the_panel_to_htmx() {
        let mut htmx = HeaderMap::new();
        htmx.insert(HeaderName::from_static("hx-request"), HeaderValue::from_static("true"));

        let fragment = respond(&htmx, StatusCode::OK, &page(), html! { section id="panel" {} });
        let document = respond(
            &HeaderMap::new(),
            StatusCode::BAD_GATEWAY,
            &page(),
            html! { section id="panel" {} },
        );

        assert_eq!(fragment.headers()[header::VARY], "HX-Request");
        assert_eq!(document.headers()[header::VARY], "HX-Request");
        assert_eq!(document.status(), StatusCode::BAD_GATEWAY);
        let fragment = body_text(fragment).await;
        let document = body_text(document).await;
        assert!(!fragment.contains("<html"));
        assert!(fragment.contains(r#"id="panel""#));
        assert!(document.contains("<html"));
    }
}
