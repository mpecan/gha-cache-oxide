//! The per-request tracing span, without credentials.
//!
//! `tower_http`'s default span records the full request URI. The
//! `eventemper` profile's transfer addresses carry the transfer's only
//! credential in the path (the upload token, the entry id; Eventemper
//! spec, `TransferAddresses`), so at `RUST_LOG=debug` every one would
//! land in the logs, replayable by anyone who can read them while the
//! address works. The span records the matched route template instead
//! (`/devstoreaccount1/upload/{token}`), and for a path no route
//! matched, the path without its query string.

use axum::extract::MatchedPath;
use axum::http::Request;
use tracing::Span;

/// `make_span_with` for the app's `TraceLayer`: a DEBUG span, as the
/// default one is, carrying the method, [`logged_path`] and version.
pub fn request_span<B>(req: &Request<B>) -> Span {
    tracing::debug_span!(
        "request",
        method = %req.method(),
        path = logged_path(req),
        version = ?req.version(),
    )
}

/// The path a request's span records: the route template when a route
/// matched, else the bare path (no query).
pub fn logged_path<B>(req: &Request<B>) -> &str {
    req.extensions()
        .get::<MatchedPath>()
        .map_or_else(|| req.uri().path(), MatchedPath::as_str)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::body::Body;
    use axum::routing::put;
    use tower::ServiceExt;
    use tower_http::trace::TraceLayer;

    use super::*;

    /// Routes `req` through a router built like the app's (the trace
    /// layer over every route) and returns the path the span recorded.
    async fn recorded_path(uri: &str) -> String {
        let seen = Arc::new(Mutex::new(String::new()));
        let sink = seen.clone();
        let app = Router::new()
            .route("/devstoreaccount1/upload/{token}", put(|| async { "ok" }))
            .fallback(|| async { "fallback" })
            .layer(
                TraceLayer::new_for_http().make_span_with(move |req: &Request<Body>| {
                    logged_path(req).clone_into(&mut sink.lock().unwrap());
                    request_span(req)
                }),
            );
        let req = Request::put(uri).body(Body::empty()).unwrap();
        app.oneshot(req).await.unwrap();
        seen.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn a_transfer_path_logs_its_template_not_its_token() {
        let path = recorded_path(
            "/devstoreaccount1/upload/0123456789abcdef0123456789abcdef?comp=block&blockid=AA",
        )
        .await;
        assert_eq!(path, "/devstoreaccount1/upload/{token}");
    }

    #[tokio::test]
    async fn an_unmatched_path_logs_without_its_query() {
        let path = recorded_path("/elsewhere/x?sig=secret").await;
        assert_eq!(path, "/elsewhere/x");
    }
}
