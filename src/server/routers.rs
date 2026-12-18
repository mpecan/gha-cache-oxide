//! The routers each listener serves.
//!
//! - One listener (no `TRANSFER_PORT`): [`build_app`](crate::build_app),
//!   every path, as before the transfer listener existed.
//! - Two listeners: [`build_protocol_app`] on `PORT` (twirp, v1,
//!   management, health, metrics) and [`build_transfer_app`] on
//!   `TRANSFER_PORT` (the transfer paths, `routes::blob`, plus
//!   `/health`). Each answers the other's paths 404, so a transfer
//!   address only works on the listener `API_BASE_URL` names.
//!
//! The Forgejo dialect's `/_apis/artifactcache/artifacts/{id}` stays on
//! the protocol listener: the runner's cache proxy fetches it with the
//! runner's MAC, like every other call of that dialect.

use axum::Router;
use axum::extract::State;
use axum::response::Response;
use axum::routing::{any, get};
use tower_http::trace::TraceLayer;

use crate::routes::errors::{Refusal, Surface, refuse};
use crate::state::AppState;
use crate::{metrics, routes};

/// Where the transfer paths are served from, seen from the protocol
/// listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransferPaths {
    /// On this listener (no `TRANSFER_PORT`).
    Here,
    /// On the transfer listener: this one answers them 404.
    Elsewhere,
}

/// The protocol listener's router when `TRANSFER_PORT` is set: every
/// path [`build_app`](crate::build_app) serves except the transfer
/// paths, which answer 404 (`access.not_found` in the `eventemper`
/// profile).
pub fn build_protocol_app(state: AppState) -> Router {
    build(state, TransferPaths::Elsewhere)
}

/// The transfer listener's router.
///
/// It serves the transfer paths (upload `PUT`, download `GET`, also the
/// first version's archive address) and `/health`. Every other path answers 404 (`access.not_found` in the
/// `eventemper` profile); nothing is proxied.
pub fn build_transfer_app(state: AppState) -> Router {
    let mut app = Router::new()
        .route("/health", get(routes::health::handler))
        .merge(routes::blob::router(state.config.service_profile))
        .fallback(listener_not_found);
    if state.config.is_eventemper() {
        app = app.method_not_allowed_fallback(routes::proxy::method_not_allowed_fallback);
    }
    traced(app).with_state(state)
}

/// The protocol router, with the transfer paths [`TransferPaths::Here`]
/// or answered 404 when they live on the transfer listener.
pub(crate) fn build(state: AppState, transfer: TransferPaths) -> Router {
    let mut app = Router::new()
        .route("/health", get(routes::health::handler))
        .nest(
            "/twirp/github.actions.results.api.v1.CacheService",
            routes::twirp::router(state.clone()),
        )
        .nest("/management", routes::management::router(state.clone()))
        // oRPC `_rpc` wire-format adapter (issue #77 part 2), at
        // upstream's base path so the TypeScript SDK works unchanged.
        .nest(
            "/management-api/_rpc",
            routes::management::rpc::router(state.clone()),
        );
    app = match transfer {
        // Blob routes (upload PUT / download GET) deliberately skip the
        // OIDC middleware: the id in the URL is the capability,
        // matching upstream's routing topology.
        TransferPaths::Here => app.merge(routes::blob::router(state.config.service_profile)),
        // Explicit routes rather than the fallback, so the github
        // profile does not proxy them and the span logs the template,
        // not the credential in the path (`routes::trace_span`).
        TransferPaths::Elsewhere => routes::blob::TRANSFER_PATHS
            .into_iter()
            .fold(app, |app, path| app.route(path, any(listener_not_found))),
    };
    traced(with_dialects(app, &state)).with_state(state)
}

/// Mounts the first-version surfaces and the profile's fallbacks.
fn with_dialects(mut app: Router<AppState>, state: &AppState) -> Router<AppState> {
    if state.config.is_eventemper() {
        app = app.nest(
            routes::cache_v1::BASE_PATH,
            routes::cache_v1::router(state.clone()),
        );
    }
    // Forgejo runner v1 cache dialect: mounted only when its shared
    // secret is configured, so v2-only deployments expose nothing new.
    // The `eventemper` profile refuses the secret at startup and serves
    // the same paths on the cache token instead (`routes::cache_v1`).
    if state.config.forgejo_cache_secret.is_some() && !state.config.is_eventemper() {
        // `/metrics` only exports Forgejo counters today, so it is
        // mounted with the dialect. Unauthenticated, like most scrape
        // endpoints: expose the port to the cluster, not the internet.
        app = app
            .nest(
                routes::forgejo::BASE_PATH,
                routes::forgejo::router(state.clone()),
            )
            .route("/metrics", get(metrics::handler));
    }
    // Catch-all proxy to `DEFAULT_ACTIONS_RESULTS_URL` (issue #24,
    // ports upstream `routes/[...path].ts`) for requests no route
    // above matched. The `eventemper` profile exposes no proxy to
    // another service (Eventemper spec, `TransferAddresses`): unmatched
    // paths answer 404 there, and so does a wrong HTTP method on a
    // served path; set last so it reaches every nested and merged route
    // (the twirp routes carry their own, inside their auth layer).
    if state.config.is_eventemper() {
        app.fallback(routes::proxy::not_found_fallback)
            .method_not_allowed_fallback(routes::proxy::method_not_allowed_fallback)
    } else {
        app.fallback(routes::proxy::fallback)
    }
}

/// The span names the route template, not the URI: transfer paths
/// carry credentials (see `routes::trace_span`).
fn traced(app: Router<AppState>) -> Router<AppState> {
    app.layer(TraceLayer::new_for_http().make_span_with(routes::trace_span::request_span))
}

/// 404 for a path this listener does not serve, in the profile's body
/// shape (`{code, message}` with `access.not_found` in `eventemper`).
async fn listener_not_found(State(state): State<AppState>) -> Response {
    refuse(
        state.config.service_profile,
        Surface::Rest,
        Refusal::NotFound,
        "This listener does not serve this path.",
    )
}
