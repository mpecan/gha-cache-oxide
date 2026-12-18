//! The Azure-blob-shaped upload `PUT`, in the two shapes the profiles
//! address it by.
//!
//! - `github`: `/devstoreaccount1/upload/{upload_id}` names the numeric
//!   upload id, as upstream's `routes/devstoreaccount1/upload/
//!   [uploadId].put.ts` does. The address lives until finalize or the
//!   `cleanup:uploads` reaper removes the row.
//! - `eventemper`: the same paths name the upload's 128-bit transfer
//!   token, the transfer's only credential (Eventemper spec,
//!   `TransferAddresses`). A numeric id, a token the service never made,
//!   a finalised upload (its row is gone) and an upload reserved more
//!   than `UPLOAD_TTL_SECONDS` ago all answer 404 `access.not_found`,
//!   the block-list commit (`?comp=blocklist`) included; the age is
//!   checked on every request, so it holds before the reaper runs. A
//!   block whose body is still streaming when the bound passes is not
//!   counted (404 too), so finalize refuses the upload as incomplete.
//!
//! In both profiles a block is written only after its
//! `startedPartUploadCount` bump found the row: a request that resolved
//! the address just before a concurrent finalize deleted the row gets
//! 404 instead of overwriting a part of the committed entry.

use std::io;

use axum::body::Body;
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures::{StreamExt, TryStreamExt};
use serde::Deserialize;
use uuid::Uuid;

use super::block_id::parse_chunk_index;
use super::{refuse_rest, storage_error_to_response};
use crate::cache::upload_expired;
use crate::config::ServiceProfile;
use crate::db::entities::Upload;
use crate::db::id::now_ms;
use crate::routes::errors::{Refusal, internal_error};
use crate::state::AppState;
use crate::storage::ByteStream;

#[derive(Debug, Deserialize)]
pub(super) struct UploadQuery {
    #[serde(default)]
    comp: Option<String>,
    #[serde(default)]
    blockid: Option<String>,
}

/// `github` profile: the path names the numeric upload id.
pub(super) async fn upload_part(
    State(state): State<AppState>,
    upload_id: Result<Path<i64>, PathRejection>,
    query: Result<Query<UploadQuery>, QueryRejection>,
    body: Body,
) -> Response {
    let profile = state.config.service_profile;
    let upload_id = match upload_id {
        Ok(Path(id)) => id,
        Err(rej) => return rej.into_response(),
    };
    let query = match query {
        Ok(Query(q)) => q,
        Err(rej) => return rej.into_response(),
    };
    // `?comp=blocklist` is the Azure-protocol "commit" step — upstream
    // treats it as a no-op (commit happens in FinalizeCacheEntryUpload)
    // and returns 201 with a request-id header for
    // tonistiigi/go-actions-cache compatibility.
    if query.comp.as_deref() == Some("blocklist") {
        return blob_accepted();
    }
    let chunk_index = match chunk_index_from_query(profile, &query) {
        Ok(i) => i,
        Err(resp) => return resp,
    };
    let upload = match state.db.find_upload_by_id(upload_id).await {
        Ok(Some(u)) => u,
        Ok(None) => return upload_not_found(profile),
        Err(e) => return internal_error(&e.to_string()),
    };
    store_block(&state, &upload, chunk_index, body).await
}

/// `eventemper` profile: the path names the upload's transfer token.
pub(super) async fn upload_part_by_token(
    State(state): State<AppState>,
    token: Result<Path<String>, PathRejection>,
    query: Result<Query<UploadQuery>, QueryRejection>,
    body: Body,
) -> Response {
    let profile = state.config.service_profile;
    // An address that does not parse names no upload the service made.
    let Ok(Path(token)) = token else {
        return upload_not_found(profile);
    };
    let query = match query {
        Ok(Query(q)) => q,
        Err(rej) => {
            return refuse_rest(
                profile,
                Refusal::Malformed,
                &format!("Invalid query: {}", rej.body_text()),
            );
        }
    };
    let upload = match live_upload_by_token(&state, &token).await {
        Ok(Some(u)) => u,
        Ok(None) => return upload_not_found(profile),
        Err(e) => return internal_error(&e.to_string()),
    };
    // The block-list commit is a no-op here too, but only on an address
    // that still works.
    if query.comp.as_deref() == Some("blocklist") {
        return blob_accepted();
    }
    let chunk_index = match chunk_index_from_query(profile, &query) {
        Ok(i) => i,
        Err(resp) => return resp,
    };
    store_block(&state, &upload, chunk_index, body).await
}

/// The upload `token` names, if it is still accepting blocks: not yet
/// finalised (finalize deletes the row) and reserved less than
/// `UPLOAD_TTL_SECONDS` ago.
async fn live_upload_by_token(
    state: &AppState,
    token: &str,
) -> Result<Option<Upload>, sqlx::Error> {
    let Some(upload) = state.db.find_upload_by_transfer_token(token).await? else {
        return Ok(None);
    };
    if upload_expired(&upload, state.config.upload_ttl, now_ms()) {
        tracing::info!(
            upload_id = upload.id,
            created_at = upload.created_at,
            "upload address past UPLOAD_TTL_SECONDS; refusing block"
        );
        return Ok(None);
    }
    Ok(Some(upload))
}

/// Increment started → stream body to storage → increment finished,
/// mirroring `lib/storage.ts#uploadPart` (lines 86-106). The two
/// counters diverge briefly while the body is in flight; that's what
/// `complete_upload` checks on finalize (started == finished).
///
/// Unlike upstream, a started bump that finds no row (a concurrent
/// finalize or the reaper removed it) writes nothing and answers 404,
/// and with an upload bound set a block that finished streaming past
/// the bound is not counted.
async fn store_block(state: &AppState, upload: &Upload, chunk_index: u64, body: Body) -> Response {
    let profile = state.config.service_profile;
    match state.db.increment_upload_started(upload.id).await {
        Ok(true) => {}
        Ok(false) => return upload_not_found(profile),
        Err(e) => return internal_error(&e.to_string()),
    }

    let object_name = format!("{}/parts/{}", upload.folder_name, chunk_index);
    let body_stream: ByteStream = body.into_data_stream().map_err(io::Error::other).boxed();
    if let Err(e) = state.storage.upload_stream(&object_name, body_stream).await {
        return storage_error_to_response(profile, &e);
    }

    // Leaves started > finished, so a finalize refuses the upload.
    if let Some(ttl) = state.config.upload_bound()
        && upload_expired(upload, ttl, now_ms())
    {
        tracing::info!(
            upload_id = upload.id,
            "block finished past UPLOAD_TTL_SECONDS; not counted"
        );
        return upload_not_found(profile);
    }

    if let Err(e) = state
        .db
        .increment_upload_finished(upload.id, now_ms())
        .await
    {
        return internal_error(&e.to_string());
    }

    blob_accepted()
}

/// Resolves the chunk index from the query string, matching upstream
/// `routes/devstoreaccount1/upload/[uploadId].put.ts:29-36`: a missing
/// or empty `blockid` means "upload smaller than one chunk" (index 0),
/// anything present must decode to a valid index or we 400.
///
/// `Response` is large enough (~128 B) to trip `result_large_err`; the
/// caller consumes this in one place so the size is irrelevant —
/// boxing would trade a cheap move for a heap alloc.
#[allow(clippy::result_large_err)]
fn chunk_index_from_query(profile: ServiceProfile, query: &UploadQuery) -> Result<u64, Response> {
    match query.blockid.as_deref() {
        None | Some("") => Ok(0),
        Some(b64) => parse_chunk_index(b64).ok_or_else(|| {
            refuse_rest(
                profile,
                Refusal::Malformed,
                &format!("Invalid block id: {b64}"),
            )
        }),
    }
}

fn upload_not_found(profile: ServiceProfile) -> Response {
    refuse_rest(profile, Refusal::NotFound, "Upload not found")
}

/// 201 Created with `x-ms-request-id` — the response shape expected by
/// both `actions/cache` and `tonistiigi/go-actions-cache`. Upstream
/// `routes/devstoreaccount1/upload/[uploadId].put.ts:22-26,49-51`.
fn blob_accepted() -> Response {
    let request_id = Uuid::new_v4().to_string();
    (
        StatusCode::CREATED,
        [(
            header::HeaderName::from_static("x-ms-request-id"),
            request_id,
        )],
    )
        .into_response()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn upload_created_at(created_at: i64) -> Upload {
        Upload {
            id: 1,
            key: "k".into(),
            version: "v".into(),
            scope: "s".into(),
            repo_id: "r".into(),
            created_at,
            last_part_uploaded_at: None,
            folder_name: "1".into(),
            finished_part_upload_count: 0,
            started_part_upload_count: 0,
            transfer_token: Some("t".into()),
            task_id: Some(7),
            cache_size: None,
        }
    }

    #[test]
    fn upload_expires_at_the_ttl_not_before() {
        let ttl = Duration::from_secs(3600);
        let u = upload_created_at(1_000);
        assert!(!upload_expired(&u, ttl, 1_000));
        assert!(!upload_expired(&u, ttl, 1_000 + 3_599_999));
        assert!(upload_expired(&u, ttl, 1_000 + 3_600_000));
        assert!(upload_expired(&u, ttl, i64::MAX));
    }

    #[test]
    fn a_clock_behind_the_reservation_does_not_expire_it() {
        let u = upload_created_at(10_000);
        assert!(!upload_expired(&u, Duration::from_secs(1), 0));
    }
}
