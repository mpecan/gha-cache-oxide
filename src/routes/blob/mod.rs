//! Azure-blob-shaped upload (`PUT`) and direct download (`GET`) routes.
//!
//! These routes are served at the root (not under `/twirp/...`) and
//! intentionally skip the OIDC middleware: the `upload_id` in the upload
//! URL and the `cache_entry_id` in the download URL are capability tokens
//! minted by `CreateCacheEntry` / `GetCacheEntryDownloadURL` (both auth'd).
//!
//! Upstream references:
//! - `routes/devstoreaccount1/upload/[uploadId].put.ts` (canonical)
//! - `routes/upload/[uploadId].put.ts` (alias — re-exports the
//!   canonical handler; issue #74)
//! - `routes/download/[cacheEntryId].ts`
//! - `lib/storage.ts#uploadPart` and `lib/storage.ts#download`
//!
//! # Deviations from upstream
//!
//! - Upstream `uploadPart` silently returns (leaving the handler to emit
//!   201) when the `uploads` row does not exist (`lib/storage.ts:84`).
//!   We return **404** — the `upload_id` was just minted by
//!   `CreateCacheEntry`, so a miss is unrecoverable and a silent success
//!   would violate the constitution's "never silently fall back or
//!   swallow errors" rule.
//! - Lazy merge (`merge::start_lazy_merge`) claims the merge via a
//!   compare-and-swap on `mergeStartedAt`. Upstream reads the column
//!   and races two concurrent first-downloads into two merges; the CAS
//!   here guarantees **exactly one** merger per location (issue #15
//!   AC). The CAS loser falls back to streaming parts directly —
//!   same branch upstream takes when `mergeStartedAt` is already set.
//! - Terminal 404 when `partsDeletedAt` is set but `mergedAt` is not:
//!   upstream would start a merge over missing parts; we surface it
//!   as a terminal cache miss rather than risk a partial download.
//!   Only reachable if an operator manually flipped the column, or if
//!   `finalize_merge`'s rollback path ran incorrectly — a
//!   schema-invariant violation either way.
//! - Missing merged blob despite `mergedAt` set (external deletion,
//!   backup restore where DB and storage are out of sync): log at
//!   warn and fall through to the parts logic rather than returning
//!   404 on the first failing storage read. Upstream surfaces the
//!   bubbled storage error. Issue #17 AC.
//! - Download responses set `Content-Type: application/octet-stream`
//!   explicitly; upstream leaves the header to whatever h3's
//!   `sendStream` emits by default. Being explicit matches what the
//!   GitHub client expects.
//! - Error response bodies follow the `{statusCode, message}` shape
//!   already used by `routes::twirp`'s `error_response`. Upstream's h3
//!   `createError` emits a richer `{statusCode, statusMessage,
//!   message, ...}` shape — but `actions/cache` only consumes the
//!   status code, so the smaller body is benign.
//!
//! # Transfer addresses (Eventemper spec, `TransferAddresses`)
//!
//! - Upload: the `github` profile names the numeric upload id (about 33
//!   bits, upstream's); the `eventemper` profile names a 128-bit
//!   transfer token instead and bounds the address's life (see
//!   `blob::upload`).
//! - Download: `/download/{id}`. The `github` profile names the cache
//!   entry's id (a UUID v4), as upstream; the `eventemper` profile
//!   names a per-lookup download grant (128 bits) that stops working
//!   `DOWNLOAD_TTL_SECONDS` after the lookup, on a save-again and when
//!   the entry is removed (see `blob::grant`). Both resolve to the
//!   entry's storage location, and from there the download machinery
//!   below (merged blob, lazy merge, parts) is the same.
//!
//! In the `eventemper` profile refusals answer `{code, message}` with
//! the stable code (`access.not_found`, `request.malformed`), through
//! `routes::errors::refuse`; 500 and 503 bodies are the same
//! in both profiles.

use std::io;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use futures::{StreamExt, TryStreamExt};

use crate::config::ServiceProfile;
use crate::db::entities::StorageLocation;
use crate::db::id::now_ms;
use crate::merge::{self, LazyMergeOutcome, WaitMergeError};
use crate::routes::errors::{Refusal, Surface, internal_error, refuse, service_unavailable_retry};
use crate::state::AppState;
use crate::storage::{ByteStream, StorageAdapter, StorageError};

mod block_id;
mod grant;
mod upload;

pub(crate) use grant::download_url;

/// Canonical upload path (`CreateCacheEntry`'s `signed_upload_url`).
const UPLOAD_PATH: &str = "/devstoreaccount1/upload/{upload_id}";
/// Un-prefixed upload alias (issue #74).
const UPLOAD_ALIAS_PATH: &str = "/upload/{upload_id}";
/// Download path (`signed_download_url`, and the first version's
/// `archiveLocation`): an entry id or a grant token (`blob::grant`).
const DOWNLOAD_PATH: &str = "/download/{download_id}";

/// Every path [`router`] serves: the transfer paths. With
/// `TRANSFER_PORT` set they are served on the transfer listener only,
/// and the protocol listener answers them 404 (`server::routers`).
pub(crate) const TRANSFER_PATHS: [&str; 3] = [UPLOAD_PATH, UPLOAD_ALIAS_PATH, DOWNLOAD_PATH];

/// Builds the unauthenticated blob sub-router.
///
/// The caller is expected to `.merge(...)` this into the main router so
/// the routes live at the app root (`/devstoreaccount1/...`,
/// `/download/...`) — that's what `CreateCacheEntry` and
/// `GetCacheEntryDownloadURL` advertise in their `signed_*_url` fields.
/// The upload paths name the numeric upload id in the `github` profile
/// and the upload's transfer token in the `eventemper` profile (see
/// `blob::upload`).
pub(crate) fn router(profile: ServiceProfile) -> Router<AppState> {
    let upload = match profile {
        ServiceProfile::Github => put(upload::upload_part),
        ServiceProfile::Eventemper => put(upload::upload_part_by_token),
    };
    Router::new()
        .route(UPLOAD_PATH, upload.clone())
        // Issue #74: upstream registers the same handler at the
        // un-prefixed path too (`routes/upload/[uploadId].put.ts:1`
        // re-exports the canonical handler). Real `actions/cache`
        // clients always hit the canonical URL because that's what
        // we return from `CreateCacheEntry`, but the alias exists
        // for tools (and a handful of upstream tests) that bypass
        // the mock-Azure prefix.
        .route(UPLOAD_ALIAS_PATH, upload)
        .route(DOWNLOAD_PATH, get(download))
}

pub(super) fn refuse_rest(profile: ServiceProfile, refusal: Refusal, message: &str) -> Response {
    refuse(profile, Surface::Rest, refusal, message)
}

pub(crate) async fn download(
    State(state): State<AppState>,
    download_id: Result<Path<String>, PathRejection>,
) -> Response {
    let profile = state.config.service_profile;
    let download_id = match download_id {
        Ok(Path(id)) => id,
        Err(_) if profile == ServiceProfile::Eventemper => return entry_not_found(profile),
        Err(rej) => return rej.into_response(),
    };
    match grant::location_for_address(&state, &download_id).await {
        Ok(Some(location)) => serve_location(&state, location).await,
        Ok(None) => entry_not_found(profile),
        Err(e) => internal_error(&e.to_string()),
    }
}

/// Serves the archive at `location`: the merged blob when there is one,
/// else the parts (merging them on the way out when no merge is under
/// way).
async fn serve_location(state: &AppState, location: StorageLocation) -> Response {
    let profile = state.config.service_profile;
    spawn_touch_last_downloaded(state, &location.id);

    let merged_blob_missing = match try_serve_merged_blob(state, &location).await {
        MergedBlobOutcome::Served(resp) => return resp,
        MergedBlobOutcome::Missing => true,
        MergedBlobOutcome::NotApplicable => false,
    };

    // Parts deleted but no merged blob: the cache is stale. Upstream
    // would race the merge here; we treat it as a terminal cache miss
    // to avoid leaking a partial download.
    if location.parts_deleted_at.is_some() {
        return entry_not_found(profile);
    }

    // `partCount` is declared `INTEGER NOT NULL` in the schema and
    // written via `DbTx::insert_storage_location` from a `u64` count —
    // so a negative value would be a schema invariant violation.
    // Surface it as a 500 rather than silently coercing to zero.
    let Ok(expected_parts) = u64::try_from(location.part_count) else {
        return internal_error(&format!(
            "negative partCount ({}) on storage_location {}",
            location.part_count, location.id
        ));
    };

    if let Err(resp) = ensure_parts_exist(
        profile,
        state.storage.as_ref(),
        &location.folder_name,
        expected_parts,
    )
    .await
    {
        return resp;
    }

    // Recovery fall-through (issue #17): the merged blob was advertised
    // by the DB but is missing from storage. The wait path can't help
    // here — it would just re-discover the missing blob. Stream parts
    // directly instead. The CAS path also can't help because mergedAt
    // is already set, so `start_lazy_merge` would return LostRace.
    if merged_blob_missing {
        return stream_parts_response(state.storage.clone(), location.folder_name, expected_parts);
    }

    // If someone else is already merging (`merge_started_at` set,
    // mergedAt not yet), wait for that merge to complete and serve the
    // merged blob — issue #51. The previous code lazy-fetched parts
    // directly, which raced with the winner's `finalize_merge`
    // deleting them mid-stream. Upstream still has this race
    // (`lib/storage.ts:301-306`); we deliberately diverge to close it.
    if location.merge_started_at.is_some() {
        return wait_or_error(state, &location.id, &location.folder_name).await;
    }

    // Cold cache: claim the merge via CAS and tee the parts into a
    // merged blob on the way out.
    let folder = location.folder_name.clone();
    let location_id = location.id.clone();
    match merge::start_lazy_merge(
        state.db.clone(),
        state.storage.clone(),
        &state.merges,
        location,
    )
    .await
    {
        Ok(LazyMergeOutcome::Claimed(stream)) => octet_stream_response(stream),
        // Lost the CAS to another concurrent request. Wait for that
        // merge to land and serve the merged blob — issue #51. The
        // previous fallback (stream parts directly) raced with the
        // winner's parts-deletion mid-stream.
        Ok(LazyMergeOutcome::LostRace) => wait_or_error(state, &location_id, &folder).await,
        Err(e) => internal_error(&e.to_string()),
    }
}

/// Outcome of the merged-blob fast path attempt at the top of `download`.
enum MergedBlobOutcome {
    /// `mergedAt` was set and the blob fetched successfully — return
    /// the response directly.
    Served(Response),
    /// `mergedAt` was set but the blob is missing on storage. Caller
    /// must fall through to streaming parts (issue #17 recovery).
    Missing,
    /// `mergedAt` was not set; caller proceeds with the parts /
    /// in-flight / cold-cache branches.
    NotApplicable,
}

/// Tries the merged-blob fast path: if `location.merged_at` is set,
/// fetch `<folder>/merged` and return [`MergedBlobOutcome::Served`].
/// Logs and reports [`MergedBlobOutcome::Missing`] on
/// `ObjectNotFound` (backup-restore / out-of-sync DB — issue #17).
/// Returns [`MergedBlobOutcome::Served`] wrapping a 500 on any other
/// storage error; the caller short-circuits.
async fn try_serve_merged_blob(state: &AppState, location: &StorageLocation) -> MergedBlobOutcome {
    if location.merged_at.is_none() {
        return MergedBlobOutcome::NotApplicable;
    }
    let name = format!("{}/merged", location.folder_name);
    match state.storage.download_stream(&name).await {
        Ok(stream) => MergedBlobOutcome::Served(octet_stream_response(stream)),
        Err(StorageError::ObjectNotFound(_)) => {
            tracing::warn!(
                location_id = %location.id,
                folder = %location.folder_name,
                "merged blob missing despite mergedAt set; falling through to parts"
            );
            MergedBlobOutcome::Missing
        }
        Err(e) => MergedBlobOutcome::Served(internal_error(&e.to_string())),
    }
}

/// Drives [`merge::wait_for_merge_then_serve`] and renders its result
/// as an HTTP response. Issue #51.
async fn wait_or_error(state: &AppState, location_id: &str, folder_name: &str) -> Response {
    match merge::wait_for_merge_then_serve(
        state.db.as_ref(),
        state.storage.as_ref(),
        location_id,
        folder_name,
    )
    .await
    {
        Ok(stream) => octet_stream_response(stream),
        Err(WaitMergeError::Timeout) => {
            service_unavailable_retry("merger did not finalise within timeout; retry")
        }
        Err(WaitMergeError::Reset) => {
            service_unavailable_retry("merger reset its flags; retry will re-claim")
        }
        Err(WaitMergeError::LocationGone) => entry_not_found(state.config.service_profile),
        Err(WaitMergeError::Db(e)) => internal_error(&e.to_string()),
        Err(WaitMergeError::Storage(e)) => internal_error(&e.to_string()),
    }
}

/// Best-effort `UPDATE storage_locations SET lastDownloadedAt = ?`.
/// Mirrors upstream's fire-and-forget `void this.db.updateTable...`
/// (`lib/storage.ts:218-224`): a failure here is observability noise,
/// not a functional bug.
fn spawn_touch_last_downloaded(state: &AppState, location_id: &str) {
    let db = state.db.clone();
    let id = location_id.to_string();
    tokio::spawn(async move {
        if let Err(e) = db.touch_location_downloaded(&id, now_ms()).await {
            tracing::warn!(error = %e, location_id = id, "failed to touch lastDownloadedAt");
        }
    });
}

/// Verifies the parts folder contains at least `expected_part_count`
/// files. Mirrors upstream `ensurePartsExist` (lib/storage.ts:295-299).
/// A stale / incomplete cache returns 404 up-front rather than
/// truncating mid-stream.
#[allow(clippy::result_large_err)]
async fn ensure_parts_exist(
    profile: ServiceProfile,
    adapter: &dyn StorageAdapter,
    folder_name: &str,
    expected_part_count: u64,
) -> Result<(), Response> {
    let parts_folder = format!("{folder_name}/parts");
    let actual = adapter
        .count_files_in_folder(&parts_folder)
        .await
        .map_err(|e| internal_error(&e.to_string()))?;
    if actual < expected_part_count {
        Err(entry_not_found(profile))
    } else {
        Ok(())
    }
}

/// Builds a streaming response that concatenates parts
/// `{folder_name}/parts/{0..part_count}`. Each part is fetched lazily
/// via `try_flatten`, so only one part's bytes are in flight at a
/// time — the body flows through chunk-by-chunk.
fn stream_parts_response(
    storage: Arc<dyn StorageAdapter>,
    folder_name: String,
    part_count: u64,
) -> Response {
    let indices = 0..part_count;
    let stream = futures::stream::iter(indices)
        .then(move |i| {
            let storage = storage.clone();
            let folder = folder_name.clone();
            async move {
                storage
                    .download_stream(&format!("{folder}/parts/{i}"))
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .try_flatten();
    octet_stream_response(stream.boxed())
}

fn octet_stream_response(stream: ByteStream) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/octet-stream")],
        Body::from_stream(stream),
    )
        .into_response()
}

/// 404 for a download address naming no servable entry.
fn entry_not_found(profile: ServiceProfile) -> Response {
    refuse_rest(profile, Refusal::NotFound, "Cache file not found")
}

pub(super) fn storage_error_to_response(profile: ServiceProfile, e: &StorageError) -> Response {
    tracing::error!(error = %e, "storage adapter error in blob route");
    match e {
        StorageError::ObjectNotFound(_) => entry_not_found(profile),
        StorageError::InvalidObjectName { .. } => {
            refuse_rest(profile, Refusal::Malformed, &e.to_string())
        }
        // BucketUnavailable fails at startup, not during request handling —
        // but the match is exhaustive so we collapse it into the same 500
        // bucket as other backend-level failures. If it ever reaches here
        // the trace logged above identifies it.
        StorageError::BucketUnavailable { .. } | StorageError::Backend(_) | StorageError::Io(_) => {
            internal_error(&e.to_string())
        }
    }
}
