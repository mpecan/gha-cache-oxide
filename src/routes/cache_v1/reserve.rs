//! `POST caches {key, version, cacheSize?}` (Eventemper spec,
//! `V1Calls`): `create_entry` in the first version's shape.

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use serde::{Deserialize, Serialize};

use super::{refuse_v1, write_scope};
use crate::auth::CacheScope;
use crate::cache::upload_under_way;
use crate::db::entities::{CacheEntryCoord, NewUpload};
use crate::db::id::{new_upload_id, new_uuid, now_ms};
use crate::routes::errors::{Refusal, internal_error};
use crate::state::AppState;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReserveBody {
    key: String,
    version: String,
    #[serde(default)]
    cache_size: Option<i64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Reserved {
    cache_id: i64,
}

/// Reserves an upload of `key` and `version` in the token's write
/// scope, bound to the token's task: 201 `{cacheId}`, or 409
/// `actions.cache_upload_in_progress` while an upload of that key and
/// version in that scope is under way (one reserved by either version,
/// whose address has not passed `UPLOAD_TTL_SECONDS`). The body is read
/// as JSON whatever its `Content-Type`; one that cannot be read, an
/// empty key or version, or a negative `cacheSize` is 400
/// `request.malformed`.
pub(super) async fn reserve(
    State(state): State<AppState>,
    Extension(scope): Extension<CacheScope>,
    body: Bytes,
) -> Response {
    let body = match parse_body(&body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let write_scope = match write_scope(&scope) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let coord = CacheEntryCoord {
        key: &body.key,
        version: &body.version,
        scope: write_scope,
        repo_id: &scope.repo_id,
    };
    let under_way = upload_under_way(
        &*state.db,
        state.storage.as_ref(),
        coord,
        true,
        state.config.upload_bound(),
    )
    .await;
    match under_way {
        Ok(true) => return in_progress(),
        Ok(false) => {}
        Err(e) => return internal_error(&e.to_string()),
    }
    // A UUID folder rather than the id: ids are drawn from 10^10 values,
    // and a collision with a live entry's folder would let chunks land
    // in (and the commit copy over) that entry.
    let folder = new_uuid();
    let upload = NewUpload {
        id: positive_upload_id(),
        coord,
        folder_name: &folder,
        created_at_ms: now_ms(),
        task_id: scope.task_id,
        cache_size: body.cache_size,
    };
    // Atomic: a reservation that raced past the check above and landed
    // first makes this one under way too.
    match state.db.reserve_upload(upload, true).await {
        Ok(Some(u)) => (StatusCode::CREATED, Json(Reserved { cache_id: u.id })).into_response(),
        Ok(None) => in_progress(),
        Err(e) => internal_error(&e.to_string()),
    }
}

fn in_progress() -> Response {
    refuse_v1(
        Refusal::UploadInProgress,
        "An upload of this key and version is already under way.",
    )
}

#[allow(clippy::result_large_err)]
fn parse_body(body: &[u8]) -> Result<ReserveBody, Response> {
    let body: ReserveBody = serde_json::from_slice(body).map_err(|e| {
        refuse_v1(
            Refusal::Malformed,
            &format!("The reservation cannot be read: {e}"),
        )
    })?;
    if body.key.is_empty() || body.version.is_empty() {
        return Err(refuse_v1(
            Refusal::Malformed,
            "A reservation needs a key and a version.",
        ));
    }
    if body.cache_size.is_some_and(|s| s < 0) {
        return Err(refuse_v1(
            Refusal::Malformed,
            "The reservation's cacheSize is negative.",
        ));
    }
    Ok(body)
}

/// `cacheId` is a positive integer (spec `V1Calls`; `@actions/cache`
/// treats a falsy id as a failed reservation), so 0, a 1-in-10^10 draw
/// from `new_upload_id`, is drawn again.
fn positive_upload_id() -> i64 {
    loop {
        let id = new_upload_id();
        if id > 0 {
            return id;
        }
    }
}
