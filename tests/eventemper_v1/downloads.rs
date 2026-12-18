//! The first version's `archiveLocation` as a per-lookup download
//! grant (Eventemper spec, `TransferAddresses`, as amended by the
//! maintainer answers of 2026-12-18, Q4): its own address per lookup,
//! ended by `DOWNLOAD_TTL_SECONDS` and by saving again.

use std::time::Duration;

use gha_cache_oxide::config::{AppConfig, ServiceProfile};
use reqwest::StatusCode;
use serde_json::Value;

use super::client::{lookup, save, save_v2};
use super::harness::{Server, assert_rest, serve, serve_with, write_token};

/// A hit's `archiveLocation`.
async fn archive_location(srv: &Server, token: &str, key: &str) -> String {
    let resp = lookup(srv, token, key).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let hit: Value = resp.json().await.unwrap();
    hit["archiveLocation"].as_str().unwrap().to_owned()
}

async fn fetch(location: &str) -> reqwest::Response {
    reqwest::get(location).await.unwrap()
}

async fn assert_gone(location: &str) {
    assert_rest(
        fetch(location).await,
        StatusCode::NOT_FOUND,
        "access.not_found",
    )
    .await;
}

#[tokio::test]
async fn two_lookups_give_two_working_archive_locations() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    save(&srv, &token, "v1-grant", "v1 archive", 4).await;
    let first = archive_location(&srv, &token, "v1-grant").await;
    let second = archive_location(&srv, &token, "v1-grant").await;
    assert_ne!(first, second);
    for location in [&first, &second] {
        assert_eq!(fetch(location).await.text().await.unwrap(), "v1 archive");
    }
}

#[tokio::test]
async fn archive_location_stops_working_after_download_ttl() {
    let srv = serve_with(ServiceProfile::Eventemper, |c| AppConfig {
        download_ttl: Duration::from_secs(1),
        ..c
    })
    .await;
    let token = write_token();
    save(&srv, &token, "v1-ttl", "short-lived", 64).await;
    let location = archive_location(&srv, &token, "v1-ttl").await;
    assert_eq!(fetch(&location).await.status(), StatusCode::OK);

    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_gone(&location).await;
    let fresh = archive_location(&srv, &token, "v1-ttl").await;
    assert_eq!(fetch(&fresh).await.text().await.unwrap(), "short-lived");
}

#[tokio::test]
async fn saving_again_ends_the_old_archive_location() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    save(&srv, &token, "v1-again", "first archive", 5).await;
    let old = archive_location(&srv, &token, "v1-again").await;

    // Replaced by the second version: the old v1 address dies too.
    save_v2(&srv, &token, "v1-again", "second archive").await;
    assert_gone(&old).await;
    let new = archive_location(&srv, &token, "v1-again").await;
    assert_eq!(fetch(&new).await.text().await.unwrap(), "second archive");
}
