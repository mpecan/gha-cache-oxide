//! `PATCH caches/<cacheId>` (a chunk) and `POST caches/<cacheId>
//! {size}` (the commit), Eventemper spec `V1Calls`.
//!
//! Both answer only the task that reserved the id, in the scope it
//! reserved it in; any other id (unknown, another task's or
//! repository's, committed, or past `UPLOAD_TTL_SECONDS`) is 404
//! `access.not_found`.
//!
//! A chunk holds a claim on its upload while it streams, and a commit
//! claims the upload before it reads the chunks (`db::ChunkClaim`, an
//! update of the upload's row each, so they exclude each other across
//! replicas): a
//! commit while a chunk is in flight is 409
//! `actions.cache_upload_in_progress`, and a chunk that arrives once a
//! commit started is 404 `access.not_found`, as for a committed upload
//! (spec `V1Calls`: "one already committed, is 404").

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use axum::body::{Body, Bytes};
use axum::extract::{Extension, Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use serde::Deserialize;

use super::claim::ChunkClaimGuard;
use super::range::{self, ChunkRange};
use super::{refuse_v1, write_scope};
use crate::auth::CacheScope;
use crate::cache::chunked::{
    ChunkedCommit, ChunkedCommitError, chunk_object_name, complete_chunked_upload,
};
use crate::cache::{discard_upload, upload_expired};
use crate::db::ChunkClaim;
use crate::db::entities::Upload;
use crate::db::id::now_ms;
use crate::routes::errors::{Refusal, internal_error};
use crate::state::AppState;
use crate::storage::ByteStream;

#[derive(Debug, Deserialize)]
struct CommitBody {
    size: i64,
}

// -- PATCH caches/<cacheId> ----------------------------------------------

/// Streams one chunk to `<folder>/chunks/<first byte>`: 204; 404 once
/// a commit of the upload has started. A chunk
/// sent again at the same offset replaces the earlier one. A
/// `Content-Range` that cannot be read, or that reaches past the
/// reservation's `cacheSize`, is 400 `request.malformed`; so is a body
/// whose length is not the range's, which is then not stored (the
/// header is what bounds the chunk by `cacheSize`).
pub(super) async fn upload(
    State(state): State<AppState>,
    Extension(scope): Extension<CacheScope>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let upload = match own_live_upload(&state, &scope, &id).await {
        Ok(OwnUpload::Live(u)) => u,
        Ok(OwnUpload::Expired(_)) => return upload_not_found(),
        Err(resp) => return resp,
    };
    let range = match chunk_range(&headers, &upload) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    // The claim also touches the upload, so `cleanup:uploads` leaves an
    // upload whose chunk is in flight alone. A commit that started
    // first wins: the chunk is refused as for a committed upload.
    let claim = match ChunkClaimGuard::take(&state.db, &upload, state.config.upload_ttl).await {
        Ok(Some(claim)) => claim,
        Ok(None) => return upload_not_found(),
        Err(e) => return internal_error(&e),
    };
    let resp = store_chunk(&state, &upload, range, body).await;
    claim.release().await;
    resp
}

/// Streams the chunk to storage and answers the `PATCH`, the caller
/// holding the chunk's claim.
async fn store_chunk(state: &AppState, upload: &Upload, range: ChunkRange, body: Body) -> Response {
    let object = chunk_object_name(&upload.folder_name, range.first);
    let (stream, mismatch) = exact_length(body, range.len());
    if let Err(e) = state.storage.upload_stream(&object, stream).await {
        if mismatch.load(Ordering::Acquire) {
            tracing::info!(
                upload_id = upload.id,
                "v1 chunk length differs from its range"
            );
            return refuse_v1(
                Refusal::Malformed,
                "The chunk's body length does not match its Content-Range.",
            );
        }
        return internal_error(&e.to_string());
    }
    match state.db.touch_upload(upload.id, now_ms()).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => late_chunk(state, upload).await,
        Err(e) => internal_error(&e.to_string()),
    }
}

/// `body` as a stream that fails, before it ends, unless it carries
/// exactly `expected` bytes: at the first byte past `expected`, or at
/// its end when short. A failed stream never becomes an object (every
/// driver only publishes it at `shutdown`), so a body that disagrees
/// with its range leaves storage as it was. The flag tells that failure
/// apart from the storage's own.
fn exact_length(body: Body, expected: u64) -> (ByteStream, Arc<AtomicBool>) {
    let mismatch = Arc::new(AtomicBool::new(false));
    let total = Arc::new(AtomicU64::new(0));
    let (flag, seen) = (Arc::clone(&mismatch), Arc::clone(&total));
    let counted = body.into_data_stream().map(move |item| {
        let bytes = item.map_err(io::Error::other)?;
        let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let sum = seen.fetch_add(len, Ordering::AcqRel).saturating_add(len);
        if sum > expected {
            flag.store(true, Ordering::Release);
            return Err(length_error());
        }
        Ok(bytes)
    });
    let flag = Arc::clone(&mismatch);
    let tail = futures::stream::once(async move {
        if total.load(Ordering::Acquire) == expected {
            None
        } else {
            flag.store(true, Ordering::Release);
            Some(Err(length_error()))
        }
    })
    .filter_map(futures::future::ready);
    (counted.chain(tail).boxed(), mismatch)
}

fn length_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "chunk body length differs from its Content-Range",
    )
}

/// The chunk's `Content-Range`, read and checked against `cacheSize`.
#[allow(clippy::result_large_err)]
fn chunk_range(headers: &HeaderMap, upload: &Upload) -> Result<ChunkRange, Response> {
    let raw = headers
        .get(header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let Some(range) = range::parse(raw) else {
        return Err(refuse_v1(
            Refusal::Malformed,
            "The Content-Range header cannot be read; expected bytes <first>-<last>/*.",
        ));
    };
    let declared = upload.cache_size.and_then(|s| u64::try_from(s).ok());
    if declared.is_some_and(|size| range.reaches_past(size)) {
        return Err(refuse_v1(
            Refusal::Malformed,
            "The Content-Range reaches past the reserved cacheSize.",
        ));
    }
    Ok(range)
}

/// The upload was committed or discarded while this chunk streamed. Its
/// `chunks/` folder is garbage either way (a commit already copied what
/// it needed into `parts/`), so it is dropped rather than left behind.
async fn late_chunk(state: &AppState, upload: &Upload) -> Response {
    let chunks = format!("{}/chunks", upload.folder_name);
    if let Err(e) = state.storage.delete_folder(&chunks).await {
        tracing::warn!(error = %e, folder = chunks, "failed to drop late chunk");
    }
    upload_not_found()
}

// -- POST caches/<cacheId> -----------------------------------------------

/// Commits the upload: the chunks must cover `0..size` without a gap or
/// overlap, else 400 `actions.cache_upload_incomplete` (and the upload
/// is discarded, as the second version's finalize does); 204, and
/// lookups find the entry from then on. A body without a non-negative
/// `size` is 400 `request.malformed`; a commit while a chunk of the
/// upload is in flight is 409 `actions.cache_upload_in_progress`.
pub(super) async fn commit(
    State(state): State<AppState>,
    Extension(scope): Extension<CacheScope>,
    Path(id): Path<String>,
    body: Bytes,
) -> Response {
    let upload = match own_live_upload(&state, &scope, &id).await {
        Ok(OwnUpload::Live(u)) => u,
        Ok(OwnUpload::Expired(u)) => {
            // Past its bound the upload is not finalised but discarded,
            // as the second version's finalize does.
            if let Err(e) = discard_upload(&*state.db, state.storage.as_ref(), &u).await {
                return internal_error(&e.to_string());
            }
            return upload_not_found();
        }
        Err(resp) => return resp,
    };
    let size = match serde_json::from_slice::<CommitBody>(&body) {
        Ok(CommitBody { size }) => match u64::try_from(size) {
            Ok(s) => s,
            Err(_) => return refuse_v1(Refusal::Malformed, "The commit's size is negative."),
        },
        Err(e) => {
            return refuse_v1(
                Refusal::Malformed,
                &format!("The commit cannot be read: {e}"),
            );
        }
    };
    if let Err(resp) = begin_commit(&state, &upload).await {
        return resp;
    }
    let result = complete_chunked_upload(
        &*state.db,
        state.storage.as_ref(),
        &upload,
        ChunkedCommit {
            expected_size: Some(size),
            now_ms: now_ms(),
            case_sensitive: true,
        },
    )
    .await;
    match result {
        Ok(committed) => {
            // No background merge, unlike the Forgejo dialect: the first
            // download merges lazily, as the second version's does.
            tracing::info!(
                upload_id = upload.id,
                size = committed.size,
                "v1 cache committed"
            );
            StatusCode::NO_CONTENT.into_response()
        }
        Err(ChunkedCommitError::UploadGone) => upload_not_found(),
        Err(e) if e.is_client_error() => {
            tracing::info!(upload_id = upload.id, error = %e, "v1 commit refused");
            refuse_v1(
                Refusal::UploadIncomplete,
                &format!("The upload is incomplete: {e}."),
            )
        }
        Err(e) => internal_error(&e.to_string()),
    }
}

/// Claims the upload for its commit (`ChunkClaim::BeginCommit`): 409
/// `actions.cache_upload_in_progress` while a chunk of it is in flight,
/// so the commit never checks one set of chunks and copies another; 404
/// when the upload went meanwhile. Chunks that arrive from here on are
/// refused 404, as for a committed upload.
#[allow(clippy::result_large_err)]
async fn begin_commit(state: &AppState, upload: &Upload) -> Result<(), Response> {
    let claim = ChunkClaim::BeginCommit { now_ms: now_ms() };
    match state.db.claim_upload_chunk(upload.id, claim).await {
        Ok(true) => return Ok(()),
        Ok(false) => {}
        Err(e) => return Err(internal_error(&e.to_string())),
    }
    match state.db.find_upload_by_id(upload.id).await {
        Ok(Some(_)) => {
            tracing::info!(upload_id = upload.id, "v1 commit refused: chunk in flight");
            Err(refuse_v1(
                Refusal::UploadInProgress,
                "A chunk of this upload is still being uploaded; commit once every chunk is done.",
            ))
        }
        Ok(None) => Err(upload_not_found()),
        Err(e) => Err(internal_error(&e.to_string())),
    }
}

// -- Shared ----------------------------------------------------------------

/// An upload the calling task reserved, by whether its address still
/// works.
enum OwnUpload {
    Live(Upload),
    /// Reserved at least `UPLOAD_TTL_SECONDS` ago.
    Expired(Upload),
}

/// The upload `raw_id` names, if the calling task reserved it in the
/// token's write scope; 403 for a token with no write scope, 404 for
/// any other id.
async fn own_live_upload(
    state: &AppState,
    scope: &CacheScope,
    raw_id: &str,
) -> Result<OwnUpload, Response> {
    let write_scope = write_scope(scope)?;
    let Some(id) = parse_cache_id(raw_id) else {
        return Err(upload_not_found());
    };
    let upload = match state.db.find_upload_by_id(id).await {
        Ok(Some(u)) => u,
        Ok(None) => return Err(upload_not_found()),
        Err(e) => return Err(internal_error(&e.to_string())),
    };
    let own = upload.task_id.is_some()
        && upload.task_id == scope.task_id
        && upload.repo_id == scope.repo_id
        && upload.scope == write_scope;
    if !own {
        return Err(upload_not_found());
    }
    if upload_expired(&upload, state.config.upload_ttl, now_ms()) {
        return Ok(OwnUpload::Expired(upload));
    }
    Ok(OwnUpload::Live(upload))
}

/// A `cacheId` is a positive decimal integer; anything else names no
/// upload the service made.
fn parse_cache_id(raw: &str) -> Option<i64> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<i64>().ok().filter(|id| *id > 0)
}

fn upload_not_found() -> Response {
    refuse_v1(
        Refusal::NotFound,
        "No upload of this task has that cacheId.",
    )
}

#[cfg(test)]
mod tests {
    use super::parse_cache_id;

    #[test]
    fn cache_ids_are_positive_decimal_integers() {
        assert_eq!(parse_cache_id("42"), Some(42));
        assert_eq!(parse_cache_id("9999999999"), Some(9_999_999_999));
        for raw in [
            "",
            "0",
            "-1",
            "+1",
            "1.0",
            " 1",
            "0x1",
            "99999999999999999999",
        ] {
            assert_eq!(parse_cache_id(raw), None, "{raw:?}");
        }
    }
}
