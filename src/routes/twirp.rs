//! Twirp-style cache service v2 routes.
//!
//! Three POST endpoints under
//! `/twirp/github.actions.results.api.v1.CacheService/{Method}` —
//! path is hard-coded by the `actions/cache` SDK and MUST NOT change.
//! Each handler consumes the [`CacheScope`] extension attached by the
//! auth middleware and returns a body shaped to mirror upstream
//! `routes/twirp/.../CacheService/*.post.ts` exactly.
//!
//! # Error body shape
//!
//! Upstream's h3 `createError` produces two distinct body shapes
//! depending on which key the caller supplied:
//! - body-validation failures (zod parse errors) carry `statusMessage`
//!   (e.g. `CreateCacheEntry.post.ts:18-20`)
//! - auth, scope and not-found failures carry `message` (e.g.
//!   `CreateCacheEntry.post.ts:27`, `FinalizeCacheEntryUpload.ts:30-32`)
//!
//! The port mirrors that split in the `github` profile. Every refusal
//! goes through `routes::errors::refuse`, which emits
//! `{statusCode, statusMessage}` for body-parse failures and
//! `{statusCode, message}` for the rest. In the `eventemper` profile
//! the same call emits twirp's own `{code, msg}` plus the stable code
//! under `error_code`. Internal (500) failures keep the
//! `{statusCode, message}` body in both profiles.
//!
//! # Deviations from upstream
//!
//! - Validation-class failures in `FinalizeCacheEntryUpload`
//!   (`NoPartsUploaded`, `PartsCountMismatch`, `DiskCountMismatch`)
//!   return 400 instead of upstream's implicit 500 via `throw new
//!   Error`. The upload row has already been purged at that point, so
//!   400 "client must re-reserve" is the truthful semantic.
//! - `GetCacheEntryDownloadURL` eagerly probes the matched entry's
//!   storage and purges the row when the blob is gone (#72) — an
//!   enhancement over upstream, which serves the URL unconditionally
//!   and lets the `actions/cache` client 404 on the subsequent fetch.
//!   When the probe sees an empty parts folder (not-yet-merged path)
//!   or an empty location root (merged + `ENABLE_DIRECT_DOWNLOADS`
//!   on), the entry's `storage_locations` row is deleted (FK CASCADE
//!   removes `cache_entries`), `match_cache_entry` reruns, and the
//!   next-best candidate is returned in the same response. Capped at
//!   three probes per request to bound work on a misconfigured
//!   backend.

use axum::Router;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Extension, State};
use axum::middleware as axum_mw;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::post;
use serde::{Deserialize, Serialize};

use crate::auth::{CacheScope, ScopeEntry, require_github_token};
use crate::cache::{
    CompleteUploadError, CompleteUploadParams, complete_upload, match_servable_entry,
    upload_under_way,
};
use crate::config::ServiceProfile;
use crate::db::entities::{
    CacheEntry, CacheEntryCoord, MatchRequest, MatchRules, NewUpload, Upload,
};
use crate::db::id::{new_upload_id, now_ms};
use crate::routes::errors::{Refusal, Surface, internal_error, refuse};
use crate::routes::proxy::twirp_fallbacks;
use crate::state::AppState;

/// Builds the Twirp sub-router with the auth middleware applied.
/// Expected to be `nest`ed under the full `CacheService` path in `lib.rs`.
/// The profile's fallbacks go on before the auth layer, so it wraps them.
pub fn router(state: AppState) -> Router<AppState> {
    let router = Router::new()
        .route("/CreateCacheEntry", post(create_cache_entry))
        .route(
            "/FinalizeCacheEntryUpload",
            post(finalize_cache_entry_upload),
        )
        .route(
            "/GetCacheEntryDownloadURL",
            post(get_cache_entry_download_url),
        );
    twirp_fallbacks(router, state.config.service_profile)
        .layer(axum_mw::from_fn_with_state(state, require_github_token))
}

// -- Request / response shapes -------------------------------------------

#[derive(Debug, Deserialize)]
struct KeyVersionBody {
    key: String,
    version: String,
}

/// `FinalizeCacheEntryUpload`'s body. `size_bytes` is kept raw: only
/// the `eventemper` profile reads it ([`declared_size`]); the `github`
/// profile ignores it as upstream does, whatever it holds.
#[derive(Debug, Deserialize)]
struct FinalizeBody {
    key: String,
    version: String,
    #[serde(default, alias = "sizeBytes")]
    size_bytes: Option<serde_json::Value>,
}

/// The size the finalize must make: the declared `size_bytes` in the
/// `eventemper` profile (spec `V2Calls`), none in the `github` profile.
/// An unreadable `size_bytes` is refused as `request.malformed`.
fn expected_size(profile: ServiceProfile, body: &FinalizeBody) -> Result<Option<u64>, Response> {
    if profile != ServiceProfile::Eventemper {
        return Ok(None);
    }
    declared_size(body.size_bytes.as_ref())
        .map_err(|()| refuse_twirp(profile, Refusal::Malformed, "size_bytes is not an int64"))
}

/// The declared `size_bytes`, a protobuf `int64`: protobuf JSON writes
/// it as a decimal string, Go clients may send a number; both are
/// accepted. `Ok(None)` when absent; `Err` when it is neither.
fn declared_size(raw: Option<&serde_json::Value>) -> Result<Option<u64>, ()> {
    match raw {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(n)) => n.as_u64().map(Some).ok_or(()),
        Some(serde_json::Value::String(t)) => t.parse().map(Some).map_err(|_| ()),
        Some(_) => Err(()),
    }
}

#[derive(Debug, Deserialize)]
struct DownloadBody {
    key: String,
    version: String,
    #[serde(default)]
    restore_keys: Option<Vec<String>>,
}

#[derive(Debug, Serialize)]
struct CreateEntryOk {
    ok: bool,
    signed_upload_url: String,
}

#[derive(Debug, Serialize)]
struct FinalizeOk {
    ok: bool,
    entry_id: String,
}

#[derive(Debug, Serialize)]
struct DownloadOk {
    ok: bool,
    signed_download_url: String,
    matched_key: String,
}

#[derive(Debug, Serialize)]
struct OkFalse {
    ok: bool,
}

// -- Handlers ------------------------------------------------------------

async fn create_cache_entry(
    State(state): State<AppState>,
    Extension(scope): Extension<CacheScope>,
    body: Result<Json<KeyVersionBody>, JsonRejection>,
) -> Response {
    let profile = state.config.service_profile;
    let body = match parse_body(profile, body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let Some(write_scope) = find_write_scope(profile, &scope) else {
        return refuse_twirp(
            profile,
            Refusal::ScopeReadOnly,
            "No scope with write permission found",
        );
    };

    let coord = CacheEntryCoord {
        key: &body.key,
        version: &body.version,
        scope: write_scope,
        repo_id: &scope.repo_id,
    };

    let case_sensitive = match_rules(profile).case_sensitive();
    match upload_under_way(
        &*state.db,
        state.storage.as_ref(),
        coord,
        case_sensitive,
        state.config.upload_bound(),
    )
    .await
    {
        Ok(true) => return Json(OkFalse { ok: false }).into_response(),
        Ok(false) => {}
        Err(e) => return internal_error(&e.to_string()),
    }

    let id = new_upload_id();
    let folder = id.to_string();
    let new_upload = NewUpload {
        id,
        coord,
        folder_name: &folder,
        created_at_ms: now_ms(),
        // `None` in the `github` profile, which has no task.
        task_id: scope.task_id,
        cache_size: None,
    };
    let upload = match state.db.create_upload(new_upload).await {
        Ok(u) => u,
        Err(e) => return internal_error(&e.to_string()),
    };

    let Some(address_id) = upload_address_id(profile, &upload) else {
        return internal_error("upload row has no transfer token");
    };
    let url = format!(
        "{}/devstoreaccount1/upload/{address_id}",
        trim_slash(state.config.api_base_url.as_str()),
    );
    Json(CreateEntryOk {
        ok: true,
        signed_upload_url: url,
    })
    .into_response()
}

async fn finalize_cache_entry_upload(
    State(state): State<AppState>,
    Extension(scope): Extension<CacheScope>,
    body: Result<Json<FinalizeBody>, JsonRejection>,
) -> Response {
    let profile = state.config.service_profile;
    let body = match parse_body(profile, body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let Some(write_scope) = find_write_scope(profile, &scope) else {
        return refuse_twirp(
            profile,
            Refusal::ScopeReadOnly,
            "No scope with write permission found",
        );
    };

    let expected_size = match expected_size(profile, &body) {
        Ok(size) => size,
        Err(resp) => return resp,
    };
    let coord = CacheEntryCoord {
        key: &body.key,
        version: &body.version,
        scope: write_scope,
        repo_id: &scope.repo_id,
    };

    match complete_upload(
        &*state.db,
        state.storage.as_ref(),
        CompleteUploadParams {
            coord,
            now_ms: now_ms(),
            case_sensitive: match_rules(profile).case_sensitive(),
            // Only the reserving task finalises (`eventemper`); the
            // `github` profile carries no task, so checks none.
            bound_task: scope.task_id,
            upload_ttl: state.config.upload_bound(),
            expected_size,
        },
    )
    .await
    {
        Ok(upload) => Json(FinalizeOk {
            ok: true,
            entry_id: upload.id.to_string(),
        })
        .into_response(),
        Err(CompleteUploadError::UploadNotFound) => {
            refuse_twirp(profile, Refusal::NotFound, "Upload not found")
        }
        Err(
            e @ (CompleteUploadError::NoPartsUploaded
            | CompleteUploadError::PartsCountMismatch { .. }
            | CompleteUploadError::DiskCountMismatch { .. }
            | CompleteUploadError::SizeMismatch { .. }),
        ) => refuse_twirp(profile, Refusal::UploadIncomplete, &e.to_string()),
        Err(CompleteUploadError::Db(e)) => internal_error(&e.to_string()),
        Err(CompleteUploadError::Storage(e)) => internal_error(&e.to_string()),
    }
}

async fn get_cache_entry_download_url(
    State(state): State<AppState>,
    Extension(scope): Extension<CacheScope>,
    body: Result<Json<DownloadBody>, JsonRejection>,
) -> Response {
    let profile = state.config.service_profile;
    let body = match parse_body(profile, body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };

    let lookup_scopes = lookup_scopes(profile, &scope.scopes);
    let scope_slice: Vec<&str> = lookup_scopes.iter().map(String::as_str).collect();
    let restore_owned = body.restore_keys.clone().unwrap_or_default();
    let restore_slice: Vec<&str> = restore_owned.iter().map(String::as_str).collect();

    let req = MatchRequest {
        primary_key: &body.key,
        restore_keys: &restore_slice,
        version: &body.version,
        scopes: &scope_slice,
        repo_id: &scope.repo_id,
        rules: match_rules(profile),
    };

    purge_and_retry_loop(&state, req).await
}

/// Answers the lookup with the best match whose storage is still
/// there ([`match_servable_entry`], issue #72): the download URL on a
/// hit, `{ok:false}` on a miss (or once the probe cap is hit), 500 on
/// DB / storage errors.
async fn purge_and_retry_loop(state: &AppState, req: MatchRequest<'_>) -> Response {
    let matched = match_servable_entry(
        &*state.db,
        state.storage.as_ref(),
        state.config.enable_direct_downloads,
        req,
    )
    .await;
    let entry = match matched {
        Ok(Some(entry)) => entry,
        Ok(None) => return Json(OkFalse { ok: false }).into_response(),
        Err(e) => return internal_error(&e.to_string()),
    };
    match resolve_download_url(state, &entry).await {
        Ok(url) => Json(DownloadOk {
            ok: true,
            signed_download_url: url,
            matched_key: entry.key,
        })
        .into_response(),
        Err(e) => internal_error(&e.to_string()),
    }
}

/// Picks the URL to return for a matched cache entry. Ports
/// `lib/storage.ts:509-519`:
///
/// - Default URL is the server-proxied `/download/{entry_id}` that the
///   blob route serves (and that the lazy-merge path (#15) still needs
///   to mint the merged blob on the first download).
/// - When `ENABLE_DIRECT_DOWNLOADS` is on AND the adapter can sign URLs
///   AND the location's `mergedAt` is set, return a presigned URL so the
///   client streams direct from the object store (10-minute TTL, set
///   inside the adapter).
/// - Every other combination falls back to the default server URL so
///   the first-download / non-signing / flag-off paths all keep working.
///
/// Called from `purge_and_retry_loop` after the matched entry's
/// storage has been confirmed healthy by `probe_storage_for_entry`.
async fn resolve_download_url(state: &AppState, entry: &CacheEntry) -> Result<String, sqlx::Error> {
    let default_url = format!(
        "{}/download/{}",
        trim_slash(state.config.api_base_url.as_str()),
        entry.id
    );
    if !state.config.enable_direct_downloads {
        return Ok(default_url);
    }
    // `cache_entries.locationId` is `NOT NULL` with `ON DELETE CASCADE`
    // in both dialects (`migrations/*/0001_initial_schema.sql`), so a
    // matched entry always has a location. This arm is defensive — a
    // schema-invariant violation would be the only way to reach it.
    let Some(location) = state.db.find_location_for_entry(&entry.id).await? else {
        return Ok(default_url);
    };
    if location.merged_at.is_none() {
        return Ok(default_url);
    }
    let merged_name = format!("{}/merged", location.folder_name);
    match state.storage.signed_url(&merged_name).await {
        Ok(Some(url)) => Ok(url.to_string()),
        Ok(None) => Ok(default_url),
        Err(e) => {
            // Signing failures for an otherwise-valid location are
            // observability-grade — fall back to the server URL so the
            // client still gets a working download rather than a 500.
            tracing::warn!(
                error = %e,
                location_id = %location.id,
                "signed_url failed; falling back to server-proxied download URL",
            );
            Ok(default_url)
        }
    }
}

// -- Helpers -------------------------------------------------------------

/// The scope a save writes to. No sorting — the order matches
/// whatever the token carries.
///
/// - `github`: first scope with `Permission >= 2`, mirroring upstream's
///   `scopes.find(s => s.Permission >= 2)`.
/// - `eventemper`: the scope with `Permission == 3` (spec `Scopes`: "a
///   save writes in the one scope with permission 3"). The forge mints
///   at most one; should a token carry several, the first is used.
pub(crate) fn find_write_scope(profile: ServiceProfile, scope: &CacheScope) -> Option<&str> {
    let writable = |s: &&ScopeEntry| match profile {
        ServiceProfile::Github => s.permission >= 2,
        ServiceProfile::Eventemper => s.permission == 3,
    };
    scope.scopes.iter().find(writable).map(|s| s.scope.as_str())
}

/// The scopes a lookup searches, in order.
///
/// - `github`: by permission, highest first (upstream's sort).
/// - `eventemper`: as the token's `ac` lists them, unsorted (spec
///   `Scopes`: "a lookup searches the scopes in that order").
pub(crate) fn lookup_scopes(profile: ServiceProfile, scopes: &[ScopeEntry]) -> Vec<String> {
    match profile {
        ServiceProfile::Github => scopes_by_permission_desc(scopes),
        ServiceProfile::Eventemper => scopes.iter().map(|s| s.scope.clone()).collect(),
    }
}

/// The key-matching rules for a profile: upstream's for `github`, the
/// spec's `KeyMatching` for `eventemper`.
pub(crate) const fn match_rules(profile: ServiceProfile) -> MatchRules {
    match profile {
        ServiceProfile::Github => MatchRules::Upstream,
        ServiceProfile::Eventemper => MatchRules::Strict,
    }
}

/// Stable sort of scopes by `permission` descending, mirroring
/// upstream's `sortBy([prop('Permission'), 'desc'])` used by
/// `GetCacheEntryDownloadURL`. Equal permissions retain input order.
fn scopes_by_permission_desc(scopes: &[ScopeEntry]) -> Vec<String> {
    let mut out: Vec<&ScopeEntry> = scopes.iter().collect();
    out.sort_by_key(|s| std::cmp::Reverse(s.permission));
    out.into_iter().map(|s| s.scope.clone()).collect()
}

/// The id `signed_upload_url` names (Eventemper spec,
/// `TransferAddresses`):
///
/// - `github`: the numeric upload id, as upstream does.
/// - `eventemper`: the row's 128-bit transfer token, since the address
///   is the transfer's only credential and the numeric id has about 33
///   bits. `None` if the row has none, which `create_upload` rules out.
fn upload_address_id(profile: ServiceProfile, upload: &Upload) -> Option<String> {
    match profile {
        ServiceProfile::Github => Some(upload.id.to_string()),
        ServiceProfile::Eventemper => upload.transfer_token.clone(),
    }
}

pub(crate) fn trim_slash(url: &str) -> &str {
    url.trim_end_matches('/')
}

/// Extracts the body, turning a rejection into a 400
/// [`Refusal::Malformed`] (upstream's `{statusCode, statusMessage}` in
/// the `github` profile, per `CreateCacheEntry.post.ts:18-20`).
///
/// `Response` (~128 bytes) trips `result_large_err`; boxing it would
/// trade an allocation for nothing on a once-per-handler call.
#[allow(clippy::result_large_err)]
fn parse_body<T>(
    profile: ServiceProfile,
    body: Result<Json<T>, JsonRejection>,
) -> Result<T, Response> {
    match body {
        Ok(Json(b)) => Ok(b),
        Err(rej) => Err(refuse_twirp(
            profile,
            Refusal::Malformed,
            &format!("Invalid body: {}", rej.body_text()),
        )),
    }
}

fn refuse_twirp(profile: ServiceProfile, refusal: Refusal, message: &str) -> Response {
    refuse(profile, Surface::Twirp, refusal, message)
}

#[cfg(test)]
#[path = "twirp_tests.rs"]
mod tests;
