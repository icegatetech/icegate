//! HTTP router, shared state, and the listener.

use std::path::Path;
use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, Uri};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::get;
use icegate_common::{ApplicationProtocol, CancellationToken, HEALTH_PATH, ListenerRuntime, ServerListener};
use tower_http::classify::ServerErrorsFailureClass;
use tower_http::services::ServeDir;
use tower_http::trace::TraceLayer;

use crate::catalog::CatalogReader;
use crate::catalog::web::{
    show_catalog, show_data_file, show_manifest, show_metadata_version, show_namespace, show_snapshot, show_table,
};
use crate::config::HttpConfig;
use crate::error::ConsoleError;
use crate::jobs::web::{JobsSection, show_job, show_jobs, show_newest_run, show_run, show_run_resolver};
use crate::pipeline::PipelineReader;
use crate::pipeline::web::show_pipeline;
use crate::queue::WalReader;
use crate::queue::web::{show_queue, show_segment, show_topic};
use crate::web::shell::{Area, respond_missing_page, respond_timeout};

/// Path prefix the stylesheet and script assets are served under.
const STATIC_PATH: &str = "/static";

/// Longest a screen's reads may take before they are abandoned and the screen answers with a
/// timeout error panel.
///
/// Bounds a read that hangs on the catalog or the object store, so it frees its connection
/// instead of holding it forever. Generous because the slowest legitimate read, the topic
/// page's full listing, grows with the retained WAL.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// State every handler shares.
///
/// `Router::with_state` requires `Clone`; every field is a shared handle, so a clone copies
/// pointers, never a reader's state.
#[derive(Clone)]
pub struct AppState {
    /// Cancelled when the process is asked to stop.
    pub shutdown: CancellationToken,
    /// Lists WAL segments and reads their footers.
    pub wal: WalReader,
    /// Reads each signal's table and WAL into one status.
    pub pipeline: PipelineReader,
    /// Reads tables, snapshots, manifests, and data files.
    pub catalog: CatalogReader,
    /// Reads the services' job state and links their traces; `None` when the configuration has
    /// no `jobs` block.
    pub jobs: Option<JobsSection>,
    /// How long a screen's reads may take; [`REQUEST_TIMEOUT`] outside tests.
    pub request_timeout: Duration,
}

impl AppState {
    /// The sections the sidebar of every page lists: Jobs only when there is a jobs section.
    #[must_use]
    pub const fn list_sidebar_areas(&self) -> &'static [Area] {
        Area::list_sidebar_areas(self.jobs.is_some())
    }
}

/// Build the console router: the pipeline, queue, catalog and jobs screens, `/health`, the
/// static assets, and a not-found page for every other path.
///
/// The jobs screens answer like any screen; without a jobs section each answers not found
/// (`crate::jobs::web`).
///
/// Every request is traced. A screen whose reads outlast `state.request_timeout` answers with a
/// timeout error panel, like any other failed read; `/health`, the static assets and the
/// not-found page read no storage and are not bounded. A failed read is logged where its panel
/// is rendered (`respond_error`); the trace layer logs only the failures no screen rendered.
pub fn build_router(state: AppState, static_dir: &Path) -> Router {
    let sidebar_areas = state.list_sidebar_areas();
    Router::new()
        .route("/", get(show_pipeline))
        .route("/queue", get(show_queue))
        .route("/queue/{topic}", get(show_topic))
        .route("/queue/{topic}/segments/{offset}", get(show_segment))
        .route("/catalog", get(show_catalog))
        .route("/catalog/{namespace}", get(show_namespace))
        .route("/catalog/{namespace}/{table}", get(show_table))
        .route(
            "/catalog/{namespace}/{table}/metadata-log/{metadata_file}",
            get(show_metadata_version),
        )
        .route(
            "/catalog/{namespace}/{table}/snapshots/{snapshot_id}",
            get(show_snapshot),
        )
        .route(
            "/catalog/{namespace}/{table}/snapshots/{snapshot_id}/manifests/{manifest_index}",
            get(show_manifest),
        )
        .route(
            "/catalog/{namespace}/{table}/snapshots/{snapshot_id}/manifests/{manifest_index}/entries/{entry_index}",
            get(show_data_file),
        )
        .route("/jobs", get(show_jobs))
        // One segment after `/jobs`, where no job or run page sits, so it shadows none of them
        // whatever a service is labelled.
        .route("/jobs/newest-run", get(show_newest_run))
        .route("/jobs/run", get(show_run_resolver))
        .route("/jobs/{service}/{job}", get(show_job))
        .route("/jobs/{service}/{job}/runs/{iteration}", get(show_run))
        // `route_layer` bounds only the screens above; the routes added below stay unbounded.
        .route_layer(middleware::from_fn_with_state(state.clone(), bound_screen_reads))
        .route(HEALTH_PATH, get(answer_health))
        .nest_service(STATIC_PATH, ServeDir::new(static_dir))
        .fallback(
            move |headers: HeaderMap, uri: Uri| async move { respond_missing_page(&headers, &uri, sidebar_areas) },
        )
        .layer(TraceLayer::new_for_http().on_failure(log_unhandled_failure))
        .with_state(state)
}

/// Run a screen's handler for at most `state.request_timeout`.
///
/// When the time runs out the handler, and every read it started, is dropped, and the screen
/// answers with [`respond_timeout`]: an error panel under 504 whose Refresh retries the same
/// URL, so a timed-out Refresh replaces the panel instead of leaving the old data standing.
async fn bound_screen_reads(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
    request: Request,
    next: Next,
) -> Response {
    match tokio::time::timeout(state.request_timeout, next.run(request)).await {
        Ok(response) => response,
        Err(_elapsed) => {
            let path_and_query = uri.path_and_query().map_or_else(|| uri.path(), |target| target.as_str());
            respond_timeout(
                &headers,
                path_and_query,
                state.request_timeout,
                state.list_sidebar_areas(),
            )
        }
    }
}

/// Log a failed response that no screen logged.
///
/// `respond_error` logs every 5xx a screen answers with, a timeout included, so status failures
/// are skipped here rather than logged twice. What remains is a service error, which the router
/// never produces but would otherwise go unseen.
fn log_unhandled_failure(failure: ServerErrorsFailureClass, latency: Duration, _span: &tracing::Span) {
    if let ServerErrorsFailureClass::Error(error) = failure {
        tracing::error!(?latency, %error, "Console request failed");
    }
}

/// Liveness only: it answers as soon as the listener is bound and reads no storage, so a slow
/// catalog never has the kubelet kill the pod.
async fn answer_health() -> &'static str {
    "ok"
}

/// Serve `router` on `http.host:http.port` until the runtime's token is cancelled.
///
/// Returns once the open connections have drained. TLS is on when `runtime` carries a
/// certificate.
///
/// # Errors
///
/// [`ConsoleError::Common`] when the address cannot be bound or the TLS configuration cannot be
/// built, [`ConsoleError::Io`] when the server stops with a fatal error.
pub async fn serve(http: &HttpConfig, router: Router, runtime: ListenerRuntime) -> Result<(), ConsoleError> {
    let listener = ServerListener::bind(&http.host, http.port, ApplicationProtocol::Http1, &runtime).await?;
    tracing::info!(addr = %listener.local_addr(), "Console listening");

    let cancel_token = runtime.cancel_token().clone();
    axum::serve(listener, router)
        .with_graceful_shutdown(async move { cancel_token.cancelled().await })
        .await?;

    tracing::info!("Console stopped");
    Ok(())
}
