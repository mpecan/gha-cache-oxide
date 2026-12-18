//! A first-version client over the refusal-codes harness: the calls
//! `@actions/cache`'s v1 client makes, with its headers, plus the
//! second version's save and restore for the cross-version tests.

use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use super::harness::Server;

pub const V1: &str = "/_apis/artifactcache";
/// The `Accept` header `@actions/cache` sends; read and ignored.
pub const ACCEPT: &str = "application/json;api-version=6.0-preview.1";
pub const VERSION: &str = "v1";

pub fn v1(
    srv: &Server,
    method: Method,
    path: &str,
    token: Option<&str>,
) -> reqwest::RequestBuilder {
    let mut req = srv
        .http
        .request(method, format!("{}{V1}/{path}", srv.base))
        .header("accept", ACCEPT);
    if let Some(t) = token {
        req = req.bearer_auth(t);
    }
    req
}

pub async fn reserve_resp(
    srv: &Server,
    token: &str,
    key: &str,
    cache_size: Option<u64>,
) -> reqwest::Response {
    let mut body = json!({"key": key, "version": VERSION});
    if let Some(size) = cache_size {
        body["cacheSize"] = json!(size);
    }
    v1(srv, Method::POST, "caches", Some(token))
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .unwrap()
}

/// Reserves `key` and returns its `cacheId`.
pub async fn reserve(srv: &Server, token: &str, key: &str, cache_size: Option<u64>) -> i64 {
    let resp = reserve_resp(srv, token, key, cache_size).await;
    assert_eq!(resp.status(), StatusCode::CREATED);
    let body: Value = resp.json().await.unwrap();
    let id = body["cacheId"].as_i64().unwrap();
    assert!(id > 0, "{body}");
    id
}

/// One chunk at `first`, with the `Content-Range` the client sends.
pub async fn patch(
    srv: &Server,
    token: &str,
    id: i64,
    first: u64,
    chunk: &str,
) -> reqwest::Response {
    let last = first + chunk.len() as u64 - 1;
    patch_with_range(
        srv,
        token,
        id,
        Some(&format!("bytes {first}-{last}/*")),
        chunk,
    )
    .await
}

pub async fn patch_with_range(
    srv: &Server,
    token: &str,
    id: i64,
    range: Option<&str>,
    chunk: &str,
) -> reqwest::Response {
    let mut req = v1(srv, Method::PATCH, &format!("caches/{id}"), Some(token))
        .header("content-type", "application/octet-stream")
        .body(chunk.to_owned());
    if let Some(r) = range {
        req = req.header("content-range", r);
    }
    req.send().await.unwrap()
}

pub async fn commit(srv: &Server, token: &str, id: i64, size: u64) -> reqwest::Response {
    v1(srv, Method::POST, &format!("caches/{id}"), Some(token))
        .header("content-type", "application/json")
        .body(json!({"size": size}).to_string())
        .send()
        .await
        .unwrap()
}

/// Reserve, upload `archive` in chunks of `chunk` bytes (last first),
/// commit; every step must succeed.
pub async fn save(srv: &Server, token: &str, key: &str, archive: &str, chunk: usize) {
    let id = reserve(srv, token, key, Some(archive.len() as u64)).await;
    let mut offsets: Vec<usize> = (0..archive.len()).step_by(chunk).collect();
    offsets.reverse();
    for first in offsets {
        let end = (first + chunk).min(archive.len());
        let resp = patch(srv, token, id, first as u64, &archive[first..end]).await;
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    }
    let resp = commit(srv, token, id, archive.len() as u64).await;
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
}

pub async fn lookup(srv: &Server, token: &str, keys: &str) -> reqwest::Response {
    let url = reqwest::Url::parse_with_params(
        &format!("{}{V1}/cache", srv.base),
        &[("keys", keys), ("version", VERSION)],
    )
    .unwrap();
    srv.http
        .get(url)
        .header("accept", ACCEPT)
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
}

/// Looks `keys` up and downloads the archive without a credential;
/// `None` on a 204 miss. Returns the hit's body too.
pub async fn restore(srv: &Server, token: &str, keys: &str) -> Option<(Value, String)> {
    let resp = lookup(srv, token, keys).await;
    if resp.status() == StatusCode::NO_CONTENT {
        assert!(resp.text().await.unwrap().is_empty(), "a miss has no body");
        return None;
    }
    assert_eq!(resp.status(), StatusCode::OK);
    let hit: Value = resp.json().await.unwrap();
    let location = hit["archiveLocation"].as_str().unwrap();
    let archive = reqwest::get(location).await.unwrap();
    assert_eq!(archive.status(), StatusCode::OK, "{location}");
    assert_eq!(
        archive.headers()["content-type"],
        "application/octet-stream"
    );
    Some((hit, archive.text().await.unwrap()))
}

/// The second version's save: reserve, one block, finalize.
pub async fn save_v2(srv: &Server, token: &str, key: &str, archive: &str) {
    let upload = srv.reserve(token, key).await;
    assert!(srv.put_body(&upload, archive).await.status().is_success());
    let resp = srv
        .twirp(
            "FinalizeCacheEntryUpload",
            Some(token),
            &json!({"key": key, "version": VERSION, "size_bytes": archive.len()}).to_string(),
        )
        .await;
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["ok"], true, "{body}");
}

/// The second version's restore; `None` on `{ok: false}`.
pub async fn restore_v2(srv: &Server, token: &str, key: &str) -> Option<String> {
    let resp = srv
        .twirp(
            "GetCacheEntryDownloadURL",
            Some(token),
            &json!({"key": key, "version": VERSION}).to_string(),
        )
        .await;
    let body: Value = resp.json().await.unwrap();
    if body["ok"] == false {
        return None;
    }
    let url = body["signed_download_url"].as_str().unwrap();
    Some(reqwest::get(url).await.unwrap().text().await.unwrap())
}
