//! JSON error-response helpers shared across route modules.
//!
//! Two families:
//!
//! - [`refuse`]: the one entry point for refusals (401, 403, 404, 400,
//!   409, and the `eventemper` profile's 503 for an unreachable key set) on the twirp, first-version and transfer paths. The body
//!   depends on the service profile: upstream's h3 `createError` shapes
//!   in the `github` profile (`{statusCode, message}`, or
//!   `{statusCode, statusMessage}` for a twirp body that does not
//!   parse), and a stable code beside the sentence in the `eventemper`
//!   profile (see [`Refusal`]).
//! - The `{statusCode, message}` helpers below ([`error_response`],
//!   [`internal_error`], ...), used for failures that are not refusals
//!   (500, 502, 503, 413) and by the Forgejo dialect and management
//!   routes, which have no `eventemper` shape.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde_json::json;
use utoipa::ToSchema;

use crate::config::ServiceProfile;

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

// -- Refusals ----------------------------------------------------------

/// A refusal the service emits, named once for every surface.
///
/// The `eventemper` profile answers each with its stable code (Eventemper
/// spec, `CacheService`; AGENTS.md §14 there: "every refusal carries a
/// stable code beside its sentence"). The `github` profile answers the
/// same refusal with upstream's h3 `createError` body, unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// 401: no cache token, or one that fails verification.
    SignInRequired,
    /// 404: no such upload / entry / path, or one the caller may not see.
    NotFound,
    /// 400: a body, query or header the call cannot read.
    Malformed,
    /// 400: finalize of an upload whose blocks are missing.
    UploadIncomplete,
    /// 409: a reservation while an upload of that key is under way.
    /// Answered only by the first version's `POST caches` (spec
    /// `V1Calls`); the second version answers `{ok: false}` instead.
    UploadInProgress,
    /// 403: a save by a token with no write scope.
    ScopeReadOnly,
    /// 503: the forge's key set could not be fetched (unreachable,
    /// non-2xx, unparseable), so no cache token can be verified.
    /// Answered by the `eventemper` profile only.
    KeySetUnavailable,
}

impl Refusal {
    /// The stable code the `eventemper` profile carries.
    pub const fn code(self) -> &'static str {
        match self {
            Self::SignInRequired => "access.sign_in_required",
            Self::NotFound => "access.not_found",
            Self::Malformed => "request.malformed",
            Self::UploadIncomplete => "actions.cache_upload_incomplete",
            Self::UploadInProgress => "actions.cache_upload_in_progress",
            Self::ScopeReadOnly => "actions.cache_scope_read_only",
            Self::KeySetUnavailable => "actions.cache_key_set_unavailable",
        }
    }

    pub const fn status(self) -> StatusCode {
        match self {
            Self::SignInRequired => StatusCode::UNAUTHORIZED,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::Malformed | Self::UploadIncomplete => StatusCode::BAD_REQUEST,
            Self::UploadInProgress => StatusCode::CONFLICT,
            Self::ScopeReadOnly => StatusCode::FORBIDDEN,
            Self::KeySetUnavailable => StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    /// Twirp's own error code for the refusal, chosen so twirp's
    /// code-to-status table agrees with [`Self::status`].
    const fn twirp_code(self) -> &'static str {
        match self {
            Self::SignInRequired => "unauthenticated",
            Self::NotFound => "not_found",
            Self::Malformed => "malformed",
            Self::UploadIncomplete => "invalid_argument",
            Self::UploadInProgress => "already_exists",
            Self::ScopeReadOnly => "permission_denied",
            Self::KeySetUnavailable => "unavailable",
        }
    }
}

/// Which family of paths a refusal is answered on; the `eventemper`
/// body shape depends on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Surface {
    /// `/twirp/...CacheService/*`.
    Twirp,
    /// First-version (`_apis/artifactcache`) and transfer paths, and
    /// any path the service does not serve.
    Rest,
}

/// JSON field a twirp refusal carries its stable code in, beside
/// twirp's own `code` and `msg`, in the `eventemper` profile.
pub const STABLE_CODE_FIELD: &str = "error_code";

/// The one entry point for refusals: picks the body by profile.
///
/// - `eventemper`, [`Surface::Twirp`]: `{"code": <twirp code>, "msg":
///   message, "error_code": <stable code>}`.
/// - `eventemper`, [`Surface::Rest`]: `{"code": <stable code>,
///   "message": message}`.
/// - `github`: upstream's bodies, byte for byte as before profiles
///   existed: `{statusCode, statusMessage}` for a twirp body that does
///   not parse (zod rejection upstream), `{statusCode, message}` for
///   every other refusal.
pub fn refuse(
    profile: ServiceProfile,
    surface: Surface,
    refusal: Refusal,
    message: &str,
) -> Response {
    let status = refusal.status();
    let body = match (profile, surface) {
        (ServiceProfile::Eventemper, Surface::Twirp) => json!({
            "code": refusal.twirp_code(),
            "msg": message,
            STABLE_CODE_FIELD: refusal.code(),
        }),
        (ServiceProfile::Eventemper, Surface::Rest) => json!({
            "code": refusal.code(),
            "message": message,
        }),
        (ServiceProfile::Github, Surface::Twirp) if refusal == Refusal::Malformed => json!({
            "statusCode": status.as_u16(),
            "statusMessage": message,
        }),
        (ServiceProfile::Github, _) => json!({
            "statusCode": status.as_u16(),
            "message": message,
        }),
    };
    (status, Json(body)).into_response()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const ALL: [Refusal; 7] = [
        Refusal::SignInRequired,
        Refusal::NotFound,
        Refusal::Malformed,
        Refusal::UploadIncomplete,
        Refusal::UploadInProgress,
        Refusal::ScopeReadOnly,
        Refusal::KeySetUnavailable,
    ];

    async fn body_of(resp: Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[test]
    fn codes_and_statuses_match_the_spec() {
        let table: Vec<(&str, u16)> = ALL
            .iter()
            .map(|r| (r.code(), r.status().as_u16()))
            .collect();
        assert_eq!(
            table,
            vec![
                ("access.sign_in_required", 401),
                ("access.not_found", 404),
                ("request.malformed", 400),
                ("actions.cache_upload_incomplete", 400),
                ("actions.cache_upload_in_progress", 409),
                ("actions.cache_scope_read_only", 403),
                ("actions.cache_key_set_unavailable", 503),
            ]
        );
    }

    #[tokio::test]
    async fn eventemper_twirp_body_keeps_twirp_code_and_adds_stable_code() {
        for r in ALL {
            let resp = refuse(ServiceProfile::Eventemper, Surface::Twirp, r, "why");
            assert_eq!(resp.status(), r.status());
            let body = body_of(resp).await;
            assert_eq!(
                body,
                json!({"code": r.twirp_code(), "msg": "why", "error_code": r.code()})
            );
        }
    }

    #[tokio::test]
    async fn eventemper_rest_body_carries_stable_code() {
        for r in ALL {
            let resp = refuse(ServiceProfile::Eventemper, Surface::Rest, r, "why");
            assert_eq!(resp.status(), r.status());
            assert_eq!(
                body_of(resp).await,
                json!({"code": r.code(), "message": "why"})
            );
        }
    }

    #[tokio::test]
    async fn github_bodies_are_upstreams() {
        let resp = refuse(
            ServiceProfile::Github,
            Surface::Twirp,
            Refusal::Malformed,
            "m",
        );
        assert_eq!(
            body_of(resp).await,
            json!({"statusCode": 400, "statusMessage": "m"})
        );
        for surface in [Surface::Twirp, Surface::Rest] {
            for r in ALL {
                if surface == Surface::Twirp && r == Refusal::Malformed {
                    continue;
                }
                let resp = refuse(ServiceProfile::Github, surface, r, "m");
                assert_eq!(resp.status(), r.status());
                assert_eq!(
                    body_of(resp).await,
                    json!({"statusCode": r.status().as_u16(), "message": "m"})
                );
            }
        }
    }
}
