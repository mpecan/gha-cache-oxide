//! Catch-all fallback proxy for unmatched paths (issue #24).
//!
//! Mirrors upstream `routes/[...path].ts`:
//!
//! ```ts
//! return proxyRequest(event, `${env.DEFAULT_ACTIONS_RESULTS_URL}${event.path}`)
//! ```
//!
//! `actions/cache` clients reach for several endpoints beyond the cache
//! protocol surface (artifact summaries, session telemetry, etc.). Rather
//! than 404'ing them, upstream forwards the request to the receiver and
//! returns whatever the receiver answered. We do the same.
//!
//! # Behaviour
//!
//! - Method, path-and-query, body and most request headers are forwarded
//!   verbatim.
//! - Hop-by-hop headers (`Connection`, `Keep-Alive`, `Proxy-Authenticate`,
//!   `Proxy-Authorization`, `Te`, `Trailers`, `Transfer-Encoding`,
//!   `Upgrade`, `Host`) are stripped from both directions per RFC 7230 §6.1.
//! - Request bodies above
//!   [`AppConfig::proxy_max_request_body_bytes`](crate::config::AppConfig::proxy_max_request_body_bytes)
//!   are rejected with `413 Payload Too Large` — guards against
//!   accidental denial of service through the proxy. **Deliberate
//!   divergence from upstream** (which forwards bodies without a
//!   cap); see the audit summary below.
//! - Upstream responses are streamed straight back via
//!   `axum::body::Body::from_stream` (reqwest `bytes_stream`).
//! - Reqwest transport errors map to `502 Bad Gateway` and are logged.
//!
//! The reqwest client is the shared [`AppState::http_client`] so the
//! connection pool / DNS cache is amortised across all outbound HTTP
//! the server makes.
//!
//! # Audit (issue #76): why we keep the body cap
//!
//! The catch-all only fields requests that aren't covered by an
//! explicit route — i.e. anything outside the Twirp cache surface,
//! the Azure-blob upload routes (`/devstoreaccount1/upload/...` and
//! `/upload/...`), and `/download/...`. In current GA tooling that
//! means small JSON telemetry / summaries / attestation metadata
//! against the results-receiver. The audit found no current
//! `actions/cache` v2 / `tonistiigi/go-actions-cache` flow that
//! legitimately POSTs >16 MiB through this proxy.
//!
//! The 16 MiB cap is therefore kept as a deliberate divergence from
//! upstream (`DoS` mitigation, no upstream counterpart). For operators
//! who need full upstream parity — or who hit a future flow that
//! exceeds the cap — `PROXY_MAX_REQUEST_BODY_BYTES=0` is the
//! unlimited / full-parity escape hatch (parser normalises `0` to
//! `usize::MAX`; pinned by `body_cap_zero_lets_oversized_through`
//! in `tests/proxy.rs`).

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, StatusCode};
use axum::response::Response;
use futures::TryStreamExt;

use crate::config::ServiceProfile;
use crate::routes::errors::{Refusal, Surface, error_response, refuse};
use crate::state::AppState;

/// Fallback of the `eventemper` profile, where the proxy is off: every
/// unmatched path answers 404 `access.not_found` and nothing is
/// forwarded anywhere.
pub async fn not_found_fallback() -> Response {
    refuse(
        ServiceProfile::Eventemper,
        Surface::Rest,
        Refusal::NotFound,
        "The service does not serve this path.",
    )
}

/// Fallbacks of the twirp sub-router, attached before its auth layer
/// so an unauthenticated caller still gets 401 first.
///
/// In the `eventemper` profile an unknown method name or a wrong HTTP
/// method answers twirp's coded 404 (`access.not_found`), not the REST
/// body of [`not_found_fallback`]. The `github` profile adds none: a
/// wrong method keeps axum's bare 405 and an unknown name reaches the
/// catch-all proxy, as before profiles existed.
pub fn twirp_fallbacks(router: Router<AppState>, profile: ServiceProfile) -> Router<AppState> {
    match profile {
        ServiceProfile::Github => router,
        ServiceProfile::Eventemper => router
            .method_not_allowed_fallback(twirp_not_found_fallback)
            .fallback(twirp_not_found_fallback),
    }
}

async fn twirp_not_found_fallback() -> Response {
    refuse(
        ServiceProfile::Eventemper,
        Surface::Twirp,
        Refusal::NotFound,
        "The service does not serve this method.",
    )
}

/// Wrong HTTP method on a served path in the `eventemper` profile.
/// The spec names no code for it, so it answers like a path the
/// service does not serve, never axum's bare 405 with no code.
pub async fn method_not_allowed_fallback() -> Response {
    refuse(
        ServiceProfile::Eventemper,
        Surface::Rest,
        Refusal::NotFound,
        "The service does not serve this method on this path.",
    )
}

pub async fn fallback(State(state): State<AppState>, req: Request<Body>) -> Response {
    let target_url = build_target_url(&state, &req);
    let max_body = state.config.proxy_max_request_body_bytes;

    let (parts, body) = req.into_parts();

    let Ok(body_bytes) = axum::body::to_bytes(body, max_body).await else {
        return error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "request body exceeds proxy size limit",
        );
    };

    // Pass `Bytes` straight through to reqwest — `body_bytes` already
    // owns one cheap reference; copying to a `Vec<u8>` would double
    // the peak allocation up to the configured cap.
    let mut request_builder = state
        .http_client
        .request(parts.method.clone(), &target_url)
        .body(body_bytes);
    for (name, value) in &parts.headers {
        if !is_hop_by_hop(name) {
            request_builder = request_builder.header(name, value);
        }
    }

    let upstream = match request_builder.send().await {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(
                error = %e,
                target = %target_url,
                "proxy: upstream request failed",
            );
            return error_response(StatusCode::BAD_GATEWAY, "upstream unreachable");
        }
    };

    proxy_response(upstream)
}

fn build_target_url(state: &AppState, req: &Request<Body>) -> String {
    let base = state
        .config
        .default_actions_results_url
        .as_str()
        .trim_end_matches('/');
    let path_and_query = req
        .uri()
        .path_and_query()
        .map_or_else(|| req.uri().path().to_string(), ToString::to_string);
    format!("{base}{path_and_query}")
}

fn proxy_response(upstream: reqwest::Response) -> Response {
    let status = upstream.status();
    let mut response_headers = HeaderMap::new();
    for (name, value) in upstream.headers() {
        if !is_hop_by_hop(name) && name != reqwest::header::CONTENT_LENGTH {
            // axum recomputes Content-Length from the streamed body when
            // it has a fixed size; copying upstream's value can desync if
            // we ever decode/transform the body. Drop it for safety.
            response_headers.insert(name, value.clone());
        }
    }

    let mapped = upstream.bytes_stream().map_err(std::io::Error::other);
    let body = Body::from_stream(mapped);

    let mut builder = Response::builder().status(map_status(status));
    if let Some(headers) = builder.headers_mut() {
        *headers = response_headers;
    }
    builder.body(body).unwrap_or_else(|_| {
        tracing::error!("proxy: failed to assemble axum response");
        error_response(StatusCode::BAD_GATEWAY, "proxy response assembly failed")
    })
}

fn map_status(status: reqwest::StatusCode) -> StatusCode {
    StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY)
}

/// Returns true for hop-by-hop headers per RFC 7230 §6.1, plus
/// `Host` (we set the URL ourselves; forwarding the inbound `Host`
/// would point reqwest at the wrong virtual host on the upstream
/// server).
fn is_hop_by_hop(name: &HeaderName) -> bool {
    static HOP_BY_HOP: &[&str] = &[
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
        "host",
    ];
    HOP_BY_HOP
        .iter()
        .any(|h| h.eq_ignore_ascii_case(name.as_str()))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::is_hop_by_hop;
    use axum::http::HeaderName;

    #[test]
    fn hop_by_hop_recognises_rfc7230_set() {
        for h in [
            "Connection",
            "keep-alive",
            "Proxy-Authenticate",
            "TE",
            "Trailers",
            "Transfer-Encoding",
            "Upgrade",
            "Host",
        ] {
            let n = HeaderName::from_bytes(h.as_bytes()).unwrap();
            assert!(is_hop_by_hop(&n), "{h} must be classified hop-by-hop");
        }
    }

    #[test]
    fn end_to_end_headers_pass_through() {
        for h in [
            "content-type",
            "content-length",
            "user-agent",
            "x-custom-thing",
            "authorization",
        ] {
            let n = HeaderName::from_bytes(h.as_bytes()).unwrap();
            assert!(!is_hop_by_hop(&n), "{h} must NOT be hop-by-hop");
        }
    }
}
