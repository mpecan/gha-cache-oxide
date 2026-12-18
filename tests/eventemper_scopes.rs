//! `SERVICE_PROFILE=eventemper` over real HTTP: scopes, key matching
//! and saving again (Eventemper spec `Scopes`, `KeyMatching`,
//! `SavingAgain`).
//!
//! - A save writes only in the one scope with permission 3; a token
//!   without one is refused 403 `actions.cache_scope_read_only`, a
//!   permission-2 scope included (the `github` profile writes there).
//! - A lookup searches the scopes in the token's `ac` order, unsorted,
//!   every scope even without restore keys; keys keep letter case.
//! - A finalize under a key and version the scope already holds
//!   replaces the entry: the next download serves the second archive.

#![allow(clippy::unwrap_used, clippy::panic, clippy::expect_used)]

#[path = "refusal_codes/harness.rs"]
#[allow(dead_code)]
mod harness;

use gha_cache_oxide::config::ServiceProfile;
use harness::{Server, assert_twirp, cache_token, serve};
use reqwest::StatusCode;
use serde_json::{Value, json};

const OWN: &str = "refs/heads/feature";
const BASE: &str = "refs/heads/release";
const DEFAULT: &str = "refs/heads/main";
const PR: &str = "refs/pull/7/head";

fn token(scopes: &[(&str, u8)]) -> String {
    let ac: Vec<Value> = scopes
        .iter()
        .map(|(s, p)| json!({"Scope": s, "Permission": p}))
        .collect();
    cache_token(&Value::Array(ac))
}

/// Reserve, upload `archive` as one chunk, finalize.
async fn save(srv: &Server, token: &str, key: &str, archive: &str) {
    let upload = srv.reserve(token, key).await;
    let resp = srv.put_body(&upload, archive).await;
    assert!(resp.status().is_success(), "upload: {}", resp.status());
    let resp = srv
        .twirp(
            "FinalizeCacheEntryUpload",
            Some(token),
            &json!({"key": key, "version": "v1", "size_bytes": archive.len()}).to_string(),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["ok"], true, "{body}");
}

/// Looks `key` up and downloads the match; `None` on a miss.
async fn restore(srv: &Server, token: &str, key: &str, restore_keys: &[&str]) -> Option<String> {
    let resp = srv
        .twirp(
            "GetCacheEntryDownloadURL",
            Some(token),
            &json!({"key": key, "version": "v1", "restore_keys": restore_keys}).to_string(),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    if body["ok"] != true {
        return None;
    }
    let url = body["signed_download_url"].as_str().unwrap();
    let resp = srv.get(url.strip_prefix(&srv.base).unwrap()).await;
    assert_eq!(resp.status(), StatusCode::OK);
    Some(resp.text().await.unwrap())
}

#[tokio::test]
async fn lookup_walks_own_then_base_then_default_without_restore_keys() {
    let srv = serve(ServiceProfile::Eventemper).await;
    save(&srv, &token(&[(DEFAULT, 3)]), "deps", "default").await;
    let job = token(&[(OWN, 3), (BASE, 1), (DEFAULT, 1)]);

    assert_eq!(
        restore(&srv, &job, "deps", &[]).await.as_deref(),
        Some("default")
    );

    save(&srv, &token(&[(BASE, 3)]), "deps", "base").await;
    assert_eq!(
        restore(&srv, &job, "deps", &[]).await.as_deref(),
        Some("base")
    );

    save(&srv, &job, "deps", "own").await;
    assert_eq!(
        restore(&srv, &job, "deps", &[]).await.as_deref(),
        Some("own")
    );
}

/// The `ac` order is the search order, not the permission order: a
/// later scope with permission 3 is still searched last.
#[tokio::test]
async fn lookup_keeps_ac_order_without_sorting_by_permission() {
    let srv = serve(ServiceProfile::Eventemper).await;
    save(&srv, &token(&[(BASE, 3)]), "deps", "base").await;
    save(&srv, &token(&[(DEFAULT, 3)]), "deps", "default").await;

    let job = token(&[(BASE, 1), (DEFAULT, 3)]);
    assert_eq!(
        restore(&srv, &job, "deps", &[]).await.as_deref(),
        Some("base")
    );
}

/// A pull request run writes only its own scope: its save never lands
/// in the default branch's scope, which carries permission 1.
#[tokio::test]
async fn pull_request_token_never_writes_the_default_branch_scope() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let pr = token(&[(PR, 3), (DEFAULT, 1)]);
    save(&srv, &pr, "pr-deps", "from-pr").await;

    let default_run = token(&[(DEFAULT, 3)]);
    assert_eq!(restore(&srv, &default_run, "pr-deps", &[]).await, None);
    assert_eq!(
        restore(&srv, &pr, "pr-deps", &[]).await.as_deref(),
        Some("from-pr")
    );
}

/// No scope with permission 3 means no save, permission 2 included.
#[tokio::test]
async fn token_without_permission_3_is_read_only() {
    let srv = serve(ServiceProfile::Eventemper).await;
    for scopes in [
        vec![(DEFAULT, 1)],
        vec![(DEFAULT, 2)],
        vec![(PR, 1), (DEFAULT, 1)],
    ] {
        let t = token(&scopes);
        for method in ["CreateCacheEntry", "FinalizeCacheEntryUpload"] {
            let resp = srv
                .twirp(method, Some(&t), r#"{"key":"k","version":"v1"}"#)
                .await;
            assert_twirp(
                resp,
                StatusCode::FORBIDDEN,
                "permission_denied",
                "actions.cache_scope_read_only",
            )
            .await;
        }
    }
}

#[tokio::test]
async fn saving_again_replaces_the_entry() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let job = token(&[(DEFAULT, 3)]);
    save(&srv, &job, "again", "first").await;
    assert_eq!(
        restore(&srv, &job, "again", &[]).await.as_deref(),
        Some("first")
    );

    save(&srv, &job, "again", "second").await;
    assert_eq!(
        restore(&srv, &job, "again", &[]).await.as_deref(),
        Some("second")
    );
    assert_eq!(
        restore(&srv, &job, "again-", &["ag"]).await.as_deref(),
        Some("second")
    );
}

#[tokio::test]
async fn keys_keep_letter_case() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let job = token(&[(DEFAULT, 3)]);
    save(&srv, &job, "Linux-Deps", "upper").await;

    assert_eq!(restore(&srv, &job, "linux-deps", &["linux-"]).await, None);
    assert_eq!(
        restore(&srv, &job, "Linux-", &[]).await.as_deref(),
        Some("upper")
    );
}
