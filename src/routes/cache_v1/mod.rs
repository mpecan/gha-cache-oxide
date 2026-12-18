//! The first version of the cache protocol (`_apis/artifactcache`) on
//! the cache-token model, served in the `eventemper` profile only
//! (Eventemper spec, `CacheService.V1Calls`).
//!
//! The Forgejo dialect (`routes::forgejo`) serves the same paths for
//! Forgejo runners: mounted only with `FORGEJO_CACHE_SECRET`,
//! authenticated by a runner's MAC and scoped by one isolation key. The
//! `eventemper` profile refuses that secret at startup, mounts this
//! router instead, and needs no runner secret:
//!
//! - Every call carries the forge's cache token, checked by the same
//!   middleware as the second version's (`require_cache_token_v1`), so
//!   the token's `ac` scopes and `task_id` apply exactly as they do
//!   there (Scopes, `TheCacheTokenCarriesTheScope`).
//! - One store answers both versions: a reservation is an `uploads` row,
//!   a commit a `cache_entries` row, matched by the same rules
//!   (`MatchRules::Strict`), so an entry either version saved is found
//!   by the other when the version hash agrees. Keys are compared as
//!   written, letter case kept.
//!
//! | Call                         | Answer                                     |
//! |------------------------------|--------------------------------------------|
//! | `GET cache?keys=&version=`   | 200 `{cacheKey, scope, archiveLocation, creationTime}`, or 204 |
//! | `POST caches {key, version, cacheSize?}` | 201 `{cacheId}`; 409 `actions.cache_upload_in_progress` |
//! | `PATCH caches/<id>` + `Content-Range: bytes a-b/*` | 204; 400 `request.malformed`; 404 once a commit started |
//! | `POST caches/<id> {size}`    | 204; 400 `actions.cache_upload_incomplete`; 409 `actions.cache_upload_in_progress` while a chunk is in flight |
//!
//! A `cacheId` the calling task did not reserve, one past
//! `UPLOAD_TTL_SECONDS`, and one already committed answer 404
//! `access.not_found`. A save by a token with no scope of permission 3
//! answers 403 `actions.cache_scope_read_only`. Refusals carry
//! `{code, message}` (`routes::errors::refuse`, `Surface::Rest`). An
//! `Accept` header naming an API version is read and ignored.
//!
//! # Transfer addresses
//!
//! `archiveLocation` is the same kind of no-credential address
//! `GetCacheEntryDownloadURL` answers, `<API_BASE_URL>/download/<grant>`:
//! a download grant minted for this lookup (128 random bits), working
//! for `DOWNLOAD_TTL_SECONDS` and ended at once by a save-again or the
//! entry's removal, served as `application/octet-stream`
//! (`routes::blob`). `cacheId` stays a
//! positive integer (the forge's path matcher requires one, spec
//! `ForgeMediatesCacheCalls`); it is not a credential: chunks reach the
//! service only through the forge with the cache token, and the id
//! answers only the task that reserved it.
//!
//! # Chunks
//!
//! Chunks are stored and committed by the Forgejo dialect's machinery
//! (`cache::chunked`): each `PATCH` streams to `<folder>/chunks/<first
//! byte>`, so chunks may come in any order and at once, and one sent
//! again at the same offset replaces the earlier one. A chunk claims the
//! upload while it streams and a commit claims it before reading the
//! chunks, each by one update of the upload's row (`db::ChunkClaim`), so
//! across replicas sharing the database a commit never runs while a
//! chunk is in flight (409) and no chunk lands once a commit started
//! (404). Commit proves the
//! chunks tile `[0, size)` with no gap or overlap, copies them into the
//! `parts/` layout every download path reads, and commits the entry,
//! replacing an entry the scope already holds under that key and
//! version (`SavingAgain`). Unlike the Forgejo dialect no background
//! merge follows the commit: the first download merges lazily, as the
//! second version's does. A merge finishing while a lookup probes the
//! entry's parts can make that probe see no parts and purge the entry
//! (`cache::probe_storage_for_entry` reads the location, then counts);
//! merging right after every commit, while the next job is looking the
//! key up, would widen that window.

mod chunks;
mod claim;
mod lookup;
mod range;
mod reserve;

use axum::Router;
use axum::middleware as axum_mw;
use axum::response::Response;
use axum::routing::{get, post};

use crate::auth::{CacheScope, require_cache_token_v1};
use crate::config::ServiceProfile;
use crate::routes::errors::{Refusal, Surface, refuse};
use crate::state::AppState;

/// Path the router is nested under, hard-coded by `@actions/cache`'s
/// first-version client (`<ACTIONS_CACHE_URL>_apis/artifactcache/`).
pub const BASE_PATH: &str = "/_apis/artifactcache";

/// Builds the first-version sub-router, every route behind the cache
/// token. Paths it does not serve fall through to the app's fallback
/// (404 `access.not_found`).
pub fn router(state: AppState) -> Router<AppState> {
    Router::new()
        .route("/cache", get(lookup::find))
        .route("/caches", post(reserve::reserve))
        .route("/caches/{id}", post(chunks::commit).patch(chunks::upload))
        .route_layer(axum_mw::from_fn_with_state(state, require_cache_token_v1))
}

/// A refusal in the first version's body shape, `{code, message}`.
fn refuse_v1(refusal: Refusal, message: &str) -> Response {
    refuse(ServiceProfile::Eventemper, Surface::Rest, refusal, message)
}

/// The scope a save writes to: the token's one scope of permission 3
/// (spec `Scopes`), or the 403 that refuses the save.
// `Response` (~128 bytes) trips `result_large_err`; boxing it would add
// an allocation per request for nothing.
#[allow(clippy::result_large_err)]
fn write_scope(scope: &CacheScope) -> Result<&str, Response> {
    crate::routes::twirp::find_write_scope(ServiceProfile::Eventemper, scope).ok_or_else(|| {
        refuse_v1(
            Refusal::ScopeReadOnly,
            "The cache token grants no scope this job may save to.",
        )
    })
}
