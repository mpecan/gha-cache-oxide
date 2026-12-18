//! `require_github_token` axum middleware.
//!
//! Extracts the `Authorization: Bearer` header, verifies the JWT against
//! the cached JWKS (unless `skip_token_validation` is on), parses the
//! `ac` claim (JSON-encoded array of scopes per upstream) and
//! `repository_id`, and attaches a [`CacheScope`] to the request
//! extensions for downstream handlers.

use std::sync::Once;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Request, header};
use axum::middleware::Next;
use axum::response::Response;
use jsonwebtoken::{Algorithm, Validation, dangerous::insecure_decode, decode, decode_header};

use super::{AuthError, CacheScope, Claims, ScopeEntry};
use crate::config::{AppConfig, GITHUB_ISSUER, TokenConfig};
use crate::routes::errors::{Refusal, Surface, refuse};
use crate::state::AppState;

/// Axum middleware enforcing a valid GitHub Actions bearer token.
///
/// On success attaches [`CacheScope`] to the request extensions. On
/// failure responds with 401 and a JSON body matching upstream's
/// h3 `createError` shape (`{ "statusCode": 401, "message": "..." }`).
///
/// # Errors
/// The function signature is `Result`-shaped only to match axum's
/// middleware contract; failures are always conveyed as a 401 response,
/// never as a propagated error type.
pub async fn require_github_token(
    State(state): State<AppState>,
    req: Request<Body>,
    next: Next,
) -> Response {
    guard(&state, Surface::Twirp, req, next).await
}

/// [`require_github_token`] for the first-version paths.
///
/// Guards `_apis/artifactcache` in the `eventemper` profile: the same
/// token checks and [`CacheScope`], with the 401 in the first version's
/// body shape (`{code: "access.sign_in_required", message}`).
pub async fn require_cache_token_v1(
    State(state): State<AppState>,
    req: Request<Body>,
    next: Next,
) -> Response {
    guard(&state, Surface::Rest, req, next).await
}

async fn guard(state: &AppState, surface: Surface, mut req: Request<Body>, next: Next) -> Response {
    match authenticate(state, req.headers()).await {
        Ok(scope) => {
            req.extensions_mut().insert(scope);
            next.run(req).await
        }
        Err(err) => unauthorized_response(&state.config, surface, &err),
    }
}

async fn authenticate(state: &AppState, headers: &HeaderMap) -> Result<CacheScope, AuthError> {
    let token = extract_bearer(headers)?;
    let claims = if state.config.skip_token_validation {
        log_skip_warning_once();
        decode_unverified(token)?
    } else {
        verify_signed(state, token).await?
    };
    build_cache_scope(claims, state.config.is_eventemper())
}

/// Pulls the token out of the Authorization header. Matches upstream's
/// `Bearer ` prefix convention literally.
fn extract_bearer(headers: &HeaderMap) -> Result<&str, AuthError> {
    let header_value = headers
        .get(header::AUTHORIZATION)
        .ok_or(AuthError::MissingBearer)?
        .to_str()
        .map_err(|_| AuthError::MissingBearer)?;
    header_value
        .strip_prefix("Bearer ")
        .ok_or(AuthError::MissingBearer)
}

/// Decodes the payload without any signature check, and **also skips
/// expiry / not-before / audience / required-claims enforcement** —
/// used only when `skip_token_validation` is true, to pull the
/// scope/repo-id claims out of the payload. Do not use outside that
/// code path.
fn decode_unverified(token: &str) -> Result<Claims, AuthError> {
    let token_data = insecure_decode::<Claims>(token).map_err(|_| AuthError::InvalidToken)?;
    Ok(token_data.claims)
}

/// Decodes and verifies a signed RS256 JWT. Resolves the key from the
/// JWKS cache via the `kid` header.
async fn verify_signed(state: &AppState, token: &str) -> Result<Claims, AuthError> {
    let header = decode_header(token).map_err(|_| AuthError::InvalidToken)?;
    let kid = header.kid.ok_or(AuthError::InvalidToken)?;
    let key = state.jwks.get(&kid).await?;
    let validation = validation_for(&state.config.token, state.config.is_eventemper());
    let token_data =
        decode::<Claims>(token, &key, &validation).map_err(|_| AuthError::InvalidToken)?;
    Ok(token_data.claims)
}

/// The JWT checks for the configured issuer / audience.
///
/// Both profiles: RS256 only, `iss` must equal the configured issuer,
/// `exp` and (when present) `nbf` are enforced with the library's
/// default 60 s leeway — upstream's `jose.jwtVerify` enforces `nbf`
/// per RFC 7519 when present.
///
/// `aud` is checked only when an audience is configured: upstream does
/// not check it (every GitHub deployment mints with its own audience),
/// so the `github` profile leaves it off unless `TOKEN_AUDIENCE` is set.
/// When an audience is configured the claim must be present: the
/// library otherwise skips the check for a token without `aud`.
/// Likewise `iss` must be present when `TOKEN_ISSUER` overrides
/// GitHub's issuer; with GitHub's issuer the required set stays as it
/// was before profiles existed (`exp` only).
///
/// The `eventemper` profile requires `iss`, `aud`, `exp` and `nbf` to
/// be present, so the job's runtime token — signed with the same key
/// but carrying no `iss` and no `aud` — is refused (Eventemper spec,
/// `TwoTokens`).
fn validation_for(token: &TokenConfig, eventemper: bool) -> Validation {
    let mut validation = Validation::new(Algorithm::RS256);
    validation.set_issuer(&[&token.issuer]);
    validation.validate_nbf = true;
    let mut required = vec!["exp"];
    if let Some(aud) = &token.audience {
        validation.set_audience(&[aud]);
        validation.validate_aud = true;
        required.push("aud");
    } else {
        validation.validate_aud = false;
    }
    if token.issuer != GITHUB_ISSUER {
        required.push("iss");
    }
    if eventemper {
        required.extend(["nbf", "iss", "aud"]);
    }
    validation.set_required_spec_claims(&required);
    validation
}

/// Turns a `Claims` payload into the runtime `CacheScope` used by handlers.
///
/// The `eventemper` profile also requires `repository_id` and `task_id`
/// as positive decimal text fitting an `i64`
/// (`TheCacheTokenCarriesTheScope`); the `github`
/// profile keeps upstream's checks and ignores `task_id`.
fn build_cache_scope(claims: Claims, eventemper: bool) -> Result<CacheScope, AuthError> {
    let ac = claims.ac.ok_or(AuthError::MissingScopes)?;
    let scopes: Vec<ScopeEntry> =
        serde_json::from_str(&ac).map_err(|_| AuthError::InvalidScopesJson)?;
    if scopes.is_empty() {
        return Err(AuthError::EmptyScopes);
    }
    let repo_id = claims.repository_id.ok_or(AuthError::MissingRepoId)?;
    if repo_id.is_empty() {
        return Err(AuthError::MissingRepoId);
    }
    if !eventemper {
        return Ok(CacheScope {
            scopes,
            repo_id,
            task_id: None,
        });
    }
    if parse_decimal(&repo_id).is_none() {
        return Err(AuthError::InvalidRepoId);
    }
    let task_id = match claims.task_id {
        None | Some(serde_json::Value::Null) => return Err(AuthError::MissingTaskId),
        Some(serde_json::Value::String(raw)) => {
            parse_decimal(&raw).ok_or(AuthError::InvalidTaskId)?
        }
        Some(_) => return Err(AuthError::InvalidTaskId),
    };
    Ok(CacheScope {
        scopes,
        repo_id,
        task_id: Some(task_id),
    })
}

/// Parses an id claim: ASCII decimal digits only (no sign, no
/// whitespace), fitting an `i64` so it stores in every DB driver's
/// integer column, and positive: `0` names no task or repository.
fn parse_decimal(raw: &str) -> Option<i64> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<i64>().ok().filter(|id| *id > 0)
}

/// Builds the refusal for a token that was not accepted.
///
/// `github` profile: 401 with a body shaped like upstream's h3
/// `createError` output (`{statusCode, message}`) so mixed-deployment
/// operators see consistent error payloads, a key-set outage included.
///
/// `eventemper` profile, in the guarded surface's shape (on twirp,
/// twirp's own `{code, msg}` plus the stable code; on the first-version
/// paths, `{code, message}`):
///
/// - the forge's key set could not be fetched ([`AuthError::JwksFetch`]):
///   503 `actions.cache_key_set_unavailable`, the sentence naming the
///   key set's address, as no token can be verified until it is back;
/// - any other failure: 401 `access.sign_in_required`. The reason is
///   logged, not sent, so a caller learns nothing about why its token
///   failed.
fn unauthorized_response(config: &AppConfig, surface: Surface, err: &AuthError) -> Response {
    let profile = config.service_profile;
    if !config.is_eventemper() {
        return refuse(profile, surface, Refusal::SignInRequired, &err.to_string());
    }
    if let AuthError::JwksFetch(reason) = err {
        let address = redacted_address(&config.token.jwks_url);
        tracing::warn!(
            reason = %reason,
            jwks_url = %address,
            "refused cache token: the key set is unavailable"
        );
        let message = format!(
            "The cache service could not reach the forge's key set at {address}, \
             so it cannot verify the cache token."
        );
        return refuse(profile, surface, Refusal::KeySetUnavailable, &message);
    }
    tracing::info!(reason = %err, "refused cache token");
    refuse(
        profile,
        surface,
        Refusal::SignInRequired,
        "A valid cache token is required.",
    )
}

/// `url` as it may be shown to any caller: without user name, password,
/// query or fragment, any of which may carry a credential. The 503 for
/// an unavailable key set is answered before the token's signature is
/// checked, so it must not reveal more than scheme, host, port and path.
fn redacted_address(url: &url::Url) -> String {
    let mut shown = url.clone();
    // Both fail only for URLs that cannot carry userinfo at all
    // (`cannot-be-a-base` or host-less), which then have none to strip.
    let _ = shown.set_username("");
    let _ = shown.set_password(None);
    shown.set_query(None);
    shown.set_fragment(None);
    shown.to_string()
}

/// `std::sync::Once` plus a probe counter the tests read to assert the
/// warning emits exactly once per process lifetime.
static SKIP_WARNING: Once = Once::new();
static SKIP_WARNING_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn log_skip_warning_once() {
    SKIP_WARNING.call_once(|| {
        SKIP_WARNING_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tracing::warn!(
            "SKIP_TOKEN_VALIDATION=true — tokens are decoded without signature \
             verification. Do not use in production."
        );
    });
}

#[cfg(test)]
fn skip_warning_count() -> usize {
    SKIP_WARNING_COUNT.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(test)]
#[path = "middleware_tests.rs"]
mod tests;

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod redaction_tests {
    use super::redacted_address;

    #[test]
    fn userinfo_query_and_fragment_are_dropped() {
        let url = "https://svc:s3cret@forge.internal:8443/jwks?token=abc#k"
            .parse()
            .unwrap();
        assert_eq!(redacted_address(&url), "https://forge.internal:8443/jwks");
    }

    #[test]
    fn a_plain_address_is_unchanged() {
        let url = "https://forge.example/api/v1/actions/cache/jwks"
            .parse()
            .unwrap();
        assert_eq!(redacted_address(&url), url.as_str());
    }
}
