//! JSON error-response helpers shared across route modules.
//!
//! Body shape is `{statusCode, message}` — the same shape upstream's
//! h3 `createError({ message: ... })` emits for auth, scope, not-found
//! and internal failures. The Twirp body-parse variant
//! (`{statusCode, statusMessage}`) lives in
//! [`crate::routes::twirp::bad_request_body`] because it's specific to
//! zod-rejection bodies and nothing else uses it.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde_json::json;
use utoipa::ToSchema;

/// Error response body shape — matches `error_response`'s emitted JSON.
/// Exposed as a typed struct (rather than purely `json!`) so `OpenAPI`
/// can document it; the response builders in this module stay on the
/// macro path so the diff is small.
#[derive(Debug, Serialize, ToSchema)]
pub struct ErrorBody {
    /// HTTP status code, repeated in the body for clients that read
    /// it from JSON (matches upstream h3 `createError`).
    #[serde(rename = "statusCode")]
    pub status_code: u16,
    /// Human-readable error message.
    pub message: String,
}

/// Builds a response with the `{statusCode, message}` body.
pub fn error_response(status: StatusCode, message: &str) -> Response {
    let body = Json(json!({
        "statusCode": status.as_u16(),
        "message": message,
    }));
    (status, body).into_response()
}

pub fn bad_request(msg: &str) -> Response {
    error_response(StatusCode::BAD_REQUEST, msg)
}

pub fn forbidden(msg: &str) -> Response {
    error_response(StatusCode::FORBIDDEN, msg)
}

pub fn not_found(msg: &str) -> Response {
    error_response(StatusCode::NOT_FOUND, msg)
}

/// 500 Internal Server Error. The caller's `msg` is logged as an error
/// event; the client sees only a generic "Internal error" string so we
/// don't leak diagnostics.
pub fn internal_error(msg: &str) -> Response {
    tracing::error!(message = msg, "route internal error");
    error_response(StatusCode::INTERNAL_SERVER_ERROR, "Internal error")
}

/// 503 Service Unavailable with `Retry-After: 1`. Used by the
/// loser-wait path (issue #51) when the in-flight merge times out
/// or the merger reset its flags — both transient conditions where
/// the cache client's retry will succeed.
pub fn service_unavailable_retry(msg: &str) -> Response {
    tracing::warn!(message = msg, "loser-wait surfacing 503");
    let body = Json(json!({
        "statusCode": 503,
        "message": msg,
    }));
    let mut resp = (StatusCode::SERVICE_UNAVAILABLE, body).into_response();
    // `axum::http::HeaderValue::from_static` is infallible at compile
    // time for ASCII-only `&'static str`, so this is panic-free.
    resp.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        axum::http::HeaderValue::from_static("1"),
    );
    resp
}

/// Stable refusal codes of the `eventemper` profile (Eventemper
/// spec, `CacheService`). Each names one refusal across every surface
/// so a client or operator can match on it rather than on the
/// sentence.
pub mod codes {
    pub const SIGN_IN_REQUIRED: &str = "access.sign_in_required";
    pub const NOT_FOUND: &str = "access.not_found";
}

/// JSON field a twirp refusal carries its stable code in, beside
/// twirp's own `code` and `msg`, in the `eventemper` profile.
pub const STABLE_CODE_FIELD: &str = "error_code";

/// `eventemper`-profile refusal on a v1 or transfer path, or on a path
/// the service does not serve: `{"code": <stable code>, "message": ...}`.
pub fn stable_error(status: StatusCode, code: &str, message: &str) -> Response {
    let body = Json(json!({ "code": code, "message": message }));
    (status, body).into_response()
}

/// `eventemper`-profile refusal on a twirp path: twirp's own
/// `{"code": <twirp code>, "msg": ...}` plus the stable code under
/// [`STABLE_CODE_FIELD`].
pub fn twirp_stable_error(
    status: StatusCode,
    twirp_code: &str,
    stable_code: &str,
    message: &str,
) -> Response {
    let body = Json(json!({
        "code": twirp_code,
        "msg": message,
        STABLE_CODE_FIELD: stable_code,
    }));
    (status, body).into_response()
}
