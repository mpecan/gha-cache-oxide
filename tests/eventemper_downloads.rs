//! `SERVICE_PROFILE=eventemper` over real HTTP: per-lookup download
//! addresses (Eventemper spec, `TransferAddresses`, as amended by the
//! maintainer answers of 2026-12-18, Q4).
//!
//! - `signed_download_url` names a 128-bit grant minted for the lookup,
//!   not the entry id; two lookups give two working addresses.
//! - An address stops working `DOWNLOAD_TTL_SECONDS` after its lookup,
//!   and at once when the entry is saved again or removed: 404
//!   `access.not_found`, as an address that never existed.
//! - The grant is in the database: a replica (or the server after a
//!   restart) sharing it serves the address.
//! - The `github` profile keeps `/download/<entry id>`.
//!
//! The first version's `archiveLocation` is covered in
//! `tests/eventemper_v1/downloads.rs`.

#![allow(clippy::unwrap_used, clippy::panic, clippy::expect_used)]

#[path = "refusal_codes/harness.rs"]
#[allow(dead_code)]
mod harness;

use std::time::Duration;

use gha_cache_oxide::config::{AppConfig, ServiceProfile};
use harness::{Server, assert_bytes, assert_rest, serve, serve_with, write_token};
use reqwest::StatusCode;
use serde_json::{Value, json};

/// Reserve, one block holding `archive`, finalize.
async fn save(srv: &Server, token: &str, key: &str, archive: &str) {
    let upload = srv.reserve(token, key).await;
    assert!(srv.put_body(&upload, archive).await.status().is_success());
    let resp = srv
        .twirp(
            "FinalizeCacheEntryUpload",
            Some(token),
            &json!({"key": key, "version": "v1", "size_bytes": archive.len().to_string()})
                .to_string(),
        )
        .await;
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["ok"], true, "{body}");
}

/// `GetCacheEntryDownloadURL` for `key`; returns the address's path.
async fn lookup(srv: &Server, token: &str, key: &str) -> String {
    let resp = srv
        .twirp(
            "GetCacheEntryDownloadURL",
            Some(token),
            &json!({"key": key, "version": "v1"}).to_string(),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["ok"], true, "{body}");
    let url = body["signed_download_url"].as_str().unwrap();
    url.strip_prefix(&srv.base).unwrap().to_owned()
}

async fn entry_id(srv: &Server, key: &str) -> String {
    let rows = srv.db.list_cache_entries(None, None, 100, 0).await.unwrap();
    rows.into_iter().find(|e| e.key == key).unwrap().id
}

async fn assert_gone(srv: &Server, path: &str) {
    assert_rest(
        srv.get(path).await,
        StatusCode::NOT_FOUND,
        "access.not_found",
    )
    .await;
}

#[tokio::test]
async fn each_lookup_gets_its_own_128_bit_address() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    save(&srv, &token, "grant", "archive bytes").await;

    let first = lookup(&srv, &token, "grant").await;
    let second = lookup(&srv, &token, "grant").await;
    assert_ne!(first, second, "two lookups, two addresses");
    let entry = entry_id(&srv, "grant").await;
    for path in [&first, &second] {
        let id = path.strip_prefix("/download/").unwrap();
        assert_eq!(id.len(), 32, "{path}");
        assert!(
            id.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        assert_ne!(id, entry, "the address does not name the entry id");
    }
    for path in [&first, &second, &first] {
        let resp = srv.get(path).await;
        assert_eq!(resp.headers()["content-type"], "application/octet-stream");
        assert_bytes(resp, StatusCode::OK, "archive bytes").await;
    }
    // The entry id is not an address in this profile.
    assert_gone(&srv, &format!("/download/{entry}")).await;
}

#[tokio::test]
async fn address_stops_working_after_download_ttl() {
    let srv = serve_with(ServiceProfile::Eventemper, |c| AppConfig {
        download_ttl: Duration::from_secs(1),
        ..c
    })
    .await;
    let token = write_token();
    save(&srv, &token, "short-lived", "archive").await;
    let early = lookup(&srv, &token, "short-lived").await;
    assert_bytes(srv.get(&early).await, StatusCode::OK, "archive").await;

    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_gone(&srv, &early).await;
    // No reaper runs in the harness: the refusal is the bound's own.
    // A new lookup hands out a new, working address.
    let fresh = lookup(&srv, &token, "short-lived").await;
    assert_bytes(srv.get(&fresh).await, StatusCode::OK, "archive").await;
}

#[tokio::test]
async fn saving_again_ends_the_old_address_at_once() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    save(&srv, &token, "again", "first archive").await;
    let old = lookup(&srv, &token, "again").await;
    assert_bytes(srv.get(&old).await, StatusCode::OK, "first archive").await;
    let entry = entry_id(&srv, "again").await;

    save(&srv, &token, "again", "second, longer archive").await;
    assert_eq!(entry_id(&srv, "again").await, entry, "the entry id is kept");
    assert_gone(&srv, &old).await;
    let new = lookup(&srv, &token, "again").await;
    assert_ne!(new, old);
    assert_bytes(
        srv.get(&new).await,
        StatusCode::OK,
        "second, longer archive",
    )
    .await;
}

#[tokio::test]
async fn removing_the_entry_ends_its_addresses() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    save(&srv, &token, "removed", "bytes").await;
    let path = lookup(&srv, &token, "removed").await;
    let filter = gha_cache_oxide::db::entities::CacheEntryFilter {
        key: Some("removed"),
        ..Default::default()
    };
    assert_eq!(
        srv.db.delete_cache_entries_by_filter(filter).await.unwrap(),
        1
    );
    assert_gone(&srv, &path).await;
}

#[tokio::test]
async fn unknown_addresses_are_not_found() {
    let srv = serve(ServiceProfile::Eventemper).await;
    for path in [
        "/download/00000000000000000000000000000000",
        "/download/not-a-grant",
    ] {
        assert_gone(&srv, path).await;
    }
}

#[tokio::test]
async fn a_replica_sharing_the_database_serves_the_address() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    save(&srv, &token, "shared", "replicated").await;
    let path = lookup(&srv, &token, "shared").await;

    // A second process on the same database and storage (a replica, or
    // this server restarted) holds no state of the first.
    let replica = srv.serve_replica().await;
    let resp = srv
        .http
        .get(format!("{replica}{path}"))
        .send()
        .await
        .unwrap();
    assert_bytes(resp, StatusCode::OK, "replicated").await;
}

#[tokio::test]
async fn github_profile_keeps_the_entry_id_address() {
    let srv = serve(ServiceProfile::Github).await;
    // The github profile in this harness skips token validation.
    let token = write_token();
    save(&srv, &token, "upstream", "github bytes").await;
    let first = lookup(&srv, &token, "upstream").await;
    let second = lookup(&srv, &token, "upstream").await;
    let entry = entry_id(&srv, "upstream").await;
    assert_eq!(first, format!("/download/{entry}"));
    assert_eq!(first, second, "one address per entry, as upstream");
    assert_bytes(srv.get(&first).await, StatusCode::OK, "github bytes").await;
    assert_eq!(
        srv.db
            .delete_expired_download_grants(i64::MAX)
            .await
            .unwrap(),
        0,
        "no grant is written"
    );
}
