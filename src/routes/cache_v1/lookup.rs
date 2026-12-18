//! `GET cache?keys=<k1,k2,...>&version=<v>` (Eventemper spec,
//! `V1Calls`): `entry_download_url` in the first version's shape.

use axum::extract::rejection::QueryRejection;
use axum::extract::{Extension, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use chrono::{DateTime, SecondsFormat};
use serde::{Deserialize, Serialize};

use super::refuse_v1;
use crate::auth::CacheScope;
use crate::cache::match_servable_entry;
use crate::config::ServiceProfile;
use crate::db::entities::{CacheEntry, MatchRequest};
use crate::routes::blob::download_url;
use crate::routes::errors::{Refusal, internal_error};
use crate::routes::twirp::{lookup_scopes, match_rules};
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub(super) struct FindQuery {
    keys: Option<String>,
    version: Option<String>,
}

/// A hit (`ArtifactCacheEntry` to `@actions/cache`).
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Hit {
    cache_key: String,
    scope: String,
    archive_location: String,
    creation_time: String,
}

/// Looks the keys up in the token's scopes, in `ac` order: the first
/// key is the primary key, the rest the restore keys, matched as the
/// second version matches (`KeyMatching`). A hit answers 200, a miss
/// 204 with no body; no `keys` or no `version` is 400
/// `request.malformed`. Empty items in `keys` (`a,,b`) name nothing
/// and are skipped.
pub(super) async fn find(
    State(state): State<AppState>,
    Extension(scope): Extension<CacheScope>,
    query: Result<Query<FindQuery>, QueryRejection>,
) -> Response {
    let (keys, version) = match parse_query(query) {
        Ok(q) => q,
        Err(resp) => return resp,
    };
    let keys: Vec<&str> = keys.split(',').filter(|k| !k.is_empty()).collect();
    let Some((primary, restore)) = keys.split_first() else {
        return refuse_v1(Refusal::Malformed, "The keys parameter names no key.");
    };
    let scopes = lookup_scopes(ServiceProfile::Eventemper, &scope.scopes);
    let scopes: Vec<&str> = scopes.iter().map(String::as_str).collect();
    let req = MatchRequest {
        primary_key: primary,
        restore_keys: restore,
        version: &version,
        scopes: &scopes,
        repo_id: &scope.repo_id,
        rules: match_rules(ServiceProfile::Eventemper),
    };
    // `ENABLE_DIRECT_DOWNLOADS` is refused in this profile, so the
    // archive is always served by `/download/<grant>`.
    let matched = match_servable_entry(&*state.db, state.storage.as_ref(), false, req).await;
    match matched {
        Ok(Some(entry)) => hit(&state, entry).await,
        Ok(None) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => internal_error(&e.to_string()),
    }
}

/// `keys` and `version`, both required and non-empty.
#[allow(clippy::result_large_err)]
fn parse_query(
    query: Result<Query<FindQuery>, QueryRejection>,
) -> Result<(String, String), Response> {
    let Query(q) = query.map_err(|rej| {
        refuse_v1(
            Refusal::Malformed,
            &format!("The query cannot be read: {}", rej.body_text()),
        )
    })?;
    match (q.keys, q.version) {
        (Some(keys), Some(version)) if !version.is_empty() => Ok((keys, version)),
        _ => Err(refuse_v1(
            Refusal::Malformed,
            "A lookup needs the keys and version parameters.",
        )),
    }
}

/// A hit, its `archiveLocation` a download grant minted for this
/// lookup (`routes::blob::download_url`); 204 when the entry went away
/// between the match and the grant.
async fn hit(state: &AppState, entry: CacheEntry) -> Response {
    let Some(saved) = DateTime::from_timestamp_millis(entry.updated_at) else {
        return internal_error(&format!(
            "cache entry {} has an updatedAt out of range: {}",
            entry.id, entry.updated_at
        ));
    };
    let archive_location = match download_url(state, &entry.id).await {
        Ok(Some(url)) => url,
        Ok(None) => return StatusCode::NO_CONTENT.into_response(),
        Err(e) => return internal_error(&e.to_string()),
    };
    Json(Hit {
        cache_key: entry.key,
        scope: entry.scope,
        archive_location,
        creation_time: saved.to_rfc3339_opts(SecondsFormat::Millis, true),
    })
    .into_response()
}
