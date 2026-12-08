//! The console router at its HTTP boundary.

// Helpers below `expect` on setup that cannot fail in a healthy test run; clippy exempts only
// `#[test]` bodies themselves.
#![allow(clippy::expect_used)]

mod support;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use icegate_console::server::build_router;
use object_store::{ObjectStore, memory::InMemory};
use tower::ServiceExt;

/// A router over an empty catalog and an empty WAL; the routes under test read neither.
///
/// The catalog fixture is returned too: its warehouse directory is deleted when it drops.
async fn build_test_router(static_dir: &std::path::Path) -> (axum::Router, support::CatalogFixture) {
    let fixture = support::build_catalog().await.expect("catalog fixture");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let state = support::build_app_state(&fixture.catalog, store).expect("app state");
    let router = build_router(state, static_dir);
    (router, fixture)
}

async fn get_path(router: axum::Router, path: &str) -> (StatusCode, Vec<u8>) {
    let response = router
        .oneshot(Request::get(path).body(Body::empty()).expect("request builds"))
        .await
        .expect("router is infallible");
    let status = response.status();
    let body = response.into_body().collect().await.expect("body collects").to_bytes();
    (status, body.to_vec())
}

#[tokio::test]
async fn health_answers_ok() {
    let static_dir = tempfile::tempdir().expect("temp dir");

    let (router, _fixture) = build_test_router(static_dir.path()).await;
    let (status, body) = get_path(router, "/health").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"ok");
}

#[tokio::test]
async fn static_files_are_served() {
    let static_dir = tempfile::tempdir().expect("temp dir");
    std::fs::write(static_dir.path().join("app.css"), "body{}").expect("write asset");

    let (router, _fixture) = build_test_router(static_dir.path()).await;
    let (status, body) = get_path(router, "/static/app.css").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"body{}");
}

#[tokio::test]
async fn missing_static_file_is_not_found() {
    let static_dir = tempfile::tempdir().expect("temp dir");

    let (router, _fixture) = build_test_router(static_dir.path()).await;
    let (status, _) = get_path(router, "/static/absent.css").await;

    assert_eq!(status, StatusCode::NOT_FOUND);
}
