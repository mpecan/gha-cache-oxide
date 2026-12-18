//! `SERVICE_PROFILE=eventemper` over real HTTP: upload addresses and
//! the task binding (Eventemper spec, `TransferAddresses` and
//! `TheCacheTokenCarriesTheScope`).
//!
//! - `signed_upload_url` names a 128-bit transfer token, not the
//!   numeric upload id; the numeric id (guessed, or known) is refused.
//! - Only the task that reserved an upload finalises it; a matrix
//!   sibling (same repository and scope, another `task_id`) gets 404
//!   `access.not_found` and the upload survives for its own task.
//! - An upload address stops working once finalised and once older
//!   than `UPLOAD_TTL_SECONDS`, block-list commit included; an expired
//!   upload is neither under way (a new reservation replaces it) nor
//!   finalised, and a block still streaming at the bound is not
//!   counted.
//! - The `github` profile keeps the numeric address.

#![allow(clippy::unwrap_used, clippy::panic, clippy::expect_used)]

#[path = "refusal_codes/harness.rs"]
#[allow(dead_code)]
mod harness;

use std::time::Duration;

use gha_cache_oxide::config::{AppConfig, ServiceProfile};
use harness::{
    Server, assert_rest, assert_twirp, cache_token_for_task, serve, serve_with, write_token,
};
use reqwest::StatusCode;
use serde_json::{Value, json};

/// A valid `actions/cache` block id (48-byte form) for chunk 0.
const BLOCK0: &str =
    "?comp=block&blockid=MDAwMDAwMDAtMDAwMC0wMDAwLTAwMDAtMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAw";

fn task_token(task_id: &str) -> String {
    cache_token_for_task(
        &json!([{"Scope": "refs/heads/main", "Permission": 3}]),
        task_id,
    )
}

/// Finalizes `key` with the `size_bytes` of one [`Server::put`] block
/// (the five bytes "chunk").
async fn finalize(srv: &Server, token: &str, key: &str) -> reqwest::Response {
    srv.twirp(
        "FinalizeCacheEntryUpload",
        Some(token),
        &json!({"key": key, "version": "v1", "size_bytes": "5"}).to_string(),
    )
    .await
}

/// The last path segment of an upload path.
fn address_id(upload_path: &str) -> &str {
    upload_path.rsplit('/').next().unwrap()
}

#[tokio::test]
async fn upload_address_names_a_128_bit_token_not_the_numeric_id() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let upload = srv.reserve(&write_token(), "token-address").await;
    let id = address_id(&upload);
    assert!(upload.starts_with("/devstoreaccount1/upload/"), "{upload}");
    assert_eq!(id.len(), 32, "{upload}");
    assert!(
        id.chars()
            .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)),
        "{upload}"
    );
    let row = srv
        .db
        .find_upload_by_transfer_token(id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.task_id, Some(7), "bound to the reserving task");
    assert_ne!(id, row.id.to_string());
}

#[tokio::test]
async fn numeric_upload_id_is_refused_guessed_or_known() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let upload = srv.reserve(&write_token(), "numeric").await;
    let row = srv
        .db
        .find_upload_by_transfer_token(address_id(&upload))
        .await
        .unwrap()
        .unwrap();

    for path in [
        format!("/devstoreaccount1/upload/{}", row.id),
        format!("/upload/{}", row.id),
        format!("/devstoreaccount1/upload/{}?comp=blocklist", row.id),
        "/devstoreaccount1/upload/1".to_owned(),
    ] {
        assert_rest(
            srv.put(&path).await,
            StatusCode::NOT_FOUND,
            "access.not_found",
        )
        .await;
    }
    let after = srv.db.find_upload_by_id(row.id).await.unwrap().unwrap();
    assert_eq!(after.started_part_upload_count, 0, "no block landed");

    // The real address works, on the alias path too.
    let alias = format!("/upload/{}", address_id(&upload));
    assert_eq!(srv.put(&alias).await.status(), StatusCode::CREATED);
}

#[tokio::test]
async fn sibling_task_cannot_finalize_and_the_owner_still_can() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let owner = task_token("7");
    let sibling = task_token("8");
    let upload = srv.reserve(&owner, "matrix").await;
    assert_eq!(srv.put(&upload).await.status(), StatusCode::CREATED);

    assert_twirp(
        finalize(&srv, &sibling, "matrix").await,
        StatusCode::NOT_FOUND,
        "not_found",
        "access.not_found",
    )
    .await;
    // The sibling's refusal left the upload as it was.
    let row = srv
        .db
        .find_upload_by_transfer_token(address_id(&upload))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.finished_part_upload_count, 1);

    let resp = finalize(&srv, &owner, "matrix").await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["ok"], true, "{body}");
}

#[tokio::test]
async fn finalised_upload_address_refuses_further_blocks() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let upload = srv.reserve(&token, "done").await;
    assert_eq!(srv.put(&upload).await.status(), StatusCode::CREATED);
    assert_eq!(
        finalize(&srv, &token, "done").await.status(),
        StatusCode::OK
    );

    for path in [
        upload.clone(),
        format!("{upload}{BLOCK0}"),
        format!("{upload}?comp=blocklist"),
    ] {
        assert_rest(
            srv.put_body(&path, "late").await,
            StatusCode::NOT_FOUND,
            "access.not_found",
        )
        .await;
    }
}

#[tokio::test]
async fn upload_address_expires_after_upload_ttl() {
    let srv = serve_with(ServiceProfile::Eventemper, |c| AppConfig {
        upload_ttl: Duration::from_secs(1),
        ..c
    })
    .await;
    let token = write_token();
    let upload = srv.reserve(&token, "slow").await;
    assert_eq!(
        srv.put(&format!("{upload}{BLOCK0}")).await.status(),
        StatusCode::CREATED,
        "fresh address works"
    );

    tokio::time::sleep(Duration::from_millis(1_200)).await;
    for path in [
        upload.clone(),
        format!("{upload}{BLOCK0}"),
        format!("{upload}?comp=blocklist"),
    ] {
        assert_rest(
            srv.put(&path).await,
            StatusCode::NOT_FOUND,
            "access.not_found",
        )
        .await;
    }
    // Refused before the reaper ran: the row is still there.
    let row = srv
        .db
        .find_upload_by_transfer_token(address_id(&upload))
        .await
        .unwrap();
    assert!(row.is_some(), "no reaper ran; the refusal is the TTL's");
}

/// A server whose upload addresses expire after one second; no reaper
/// runs in the harness, so every expiry below is the TTL's own.
async fn serve_short_ttl() -> Server {
    serve_with(ServiceProfile::Eventemper, |c| AppConfig {
        upload_ttl: Duration::from_secs(1),
        ..c
    })
    .await
}

async fn reserve_status(srv: &Server, token: &str, key: &str) -> Value {
    let resp = srv
        .twirp(
            "CreateCacheEntry",
            Some(token),
            &json!({"key": key, "version": "v1"}).to_string(),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    resp.json().await.unwrap()
}

/// An upload whose address stopped working is no longer under way: a
/// later reservation of the same key gets a fresh upload instead of
/// `{ok: false}`, without waiting for the reaper.
#[tokio::test]
async fn an_expired_upload_does_not_block_a_new_reservation() {
    let srv = serve_short_ttl().await;
    let token = write_token();
    let first = srv.reserve(&token, "abandoned").await;
    let live = reserve_status(&srv, &token, "abandoned").await;
    assert_eq!(live["ok"], false, "under way while live: {live}");

    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let again = reserve_status(&srv, &token, "abandoned").await;
    assert_eq!(again["ok"], true, "{again}");
    let second = again["signed_upload_url"].as_str().unwrap();
    assert_ne!(address_id(second), address_id(&first));
    assert!(
        srv.db
            .find_upload_by_transfer_token(address_id(&first))
            .await
            .unwrap()
            .is_none(),
        "the expired reservation was discarded"
    );
    assert_rest(
        srv.put(&first).await,
        StatusCode::NOT_FOUND,
        "access.not_found",
    )
    .await;
}

/// An upload past its bound is not finalised, even with every block in.
#[tokio::test]
async fn an_expired_upload_is_not_finalised() {
    let srv = serve_short_ttl().await;
    let token = write_token();
    let upload = srv.reserve(&token, "late-finalize").await;
    assert_eq!(srv.put(&upload).await.status(), StatusCode::CREATED);

    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_twirp(
        finalize(&srv, &token, "late-finalize").await,
        StatusCode::NOT_FOUND,
        "not_found",
        "access.not_found",
    )
    .await;
}

/// A block accepted just inside the bound whose body is still streaming
/// when the bound passes is not counted.
#[tokio::test]
async fn a_block_still_streaming_past_the_bound_is_refused() {
    let srv = serve_short_ttl().await;
    let upload = srv.reserve(&write_token(), "trickle").await;
    let body = futures::stream::unfold(0u8, |n| async move {
        match n {
            0 => Some((Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"a")), 1)),
            1 => {
                tokio::time::sleep(Duration::from_millis(1_300)).await;
                Some((Ok(bytes::Bytes::from_static(b"b")), 2))
            }
            _ => None,
        }
    });
    let resp = srv
        .http
        .put(format!("{}{upload}{BLOCK0}", srv.base))
        .body(reqwest::Body::wrap_stream(body))
        .send()
        .await
        .unwrap();
    assert_rest(resp, StatusCode::NOT_FOUND, "access.not_found").await;
    let row = srv
        .db
        .find_upload_by_transfer_token(address_id(&upload))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.finished_part_upload_count, 0,
        "the late block was not counted"
    );
}

#[tokio::test]
async fn github_profile_keeps_the_numeric_upload_address() {
    let srv = serve(ServiceProfile::Github).await;
    let upload = srv.reserve(&write_token(), "numeric-github").await;
    let id: i64 = address_id(&upload).parse().unwrap();
    let row = srv.db.find_upload_by_id(id).await.unwrap().unwrap();
    assert_eq!(row.task_id, None, "the github profile has no task");
    assert_eq!(srv.put(&upload).await.status(), StatusCode::CREATED);
}

async fn finalize_sized(srv: &Server, token: &str, key: &str, size: Value) -> reqwest::Response {
    srv.twirp(
        "FinalizeCacheEntryUpload",
        Some(token),
        &json!({"key": key, "version": "v1", "size_bytes": size}).to_string(),
    )
    .await
}

/// Blocks that do not make `size_bytes` are an incomplete upload
/// (Eventemper spec, `V2Calls`), even when every block that started
/// also finished; v1 refuses the same short upload the same way.
#[tokio::test]
async fn blocks_short_of_size_bytes_are_an_incomplete_upload() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    // `put` sends the five bytes "chunk".
    for (key, size) in [("short-str", json!("10")), ("short-num", json!(10))] {
        let upload = srv.reserve(&token, key).await;
        assert_eq!(srv.put(&upload).await.status(), StatusCode::CREATED);
        assert_twirp(
            finalize_sized(&srv, &token, key, size).await,
            StatusCode::BAD_REQUEST,
            "invalid_argument",
            "actions.cache_upload_incomplete",
        )
        .await;
        assert!(
            srv.db
                .find_upload_by_transfer_token(address_id(&upload))
                .await
                .unwrap()
                .is_none(),
            "the incomplete upload was discarded"
        );
    }
}

#[tokio::test]
async fn blocks_that_make_size_bytes_finalize() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    for (key, size) in [("exact-str", json!("5")), ("exact-num", json!(5))] {
        let upload = srv.reserve(&token, key).await;
        assert_eq!(srv.put(&upload).await.status(), StatusCode::CREATED);
        let resp = finalize_sized(&srv, &token, key, size).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["ok"], true, "{body}");
    }
    // The camelCase name protobuf JSON also allows.
    let upload = srv.reserve(&token, "camel").await;
    assert_eq!(srv.put(&upload).await.status(), StatusCode::CREATED);
    let resp = srv
        .twirp(
            "FinalizeCacheEntryUpload",
            Some(&token),
            &json!({"key": "camel", "version": "v1", "sizeBytes": "6"}).to_string(),
        )
        .await;
    assert_twirp(
        resp,
        StatusCode::BAD_REQUEST,
        "invalid_argument",
        "actions.cache_upload_incomplete",
    )
    .await;
}

/// The `github` profile keeps upstream's rule: `size_bytes` is not
/// checked.
#[tokio::test]
async fn github_profile_does_not_check_size_bytes() {
    let srv = serve(ServiceProfile::Github).await;
    let token = write_token();
    let upload = srv.reserve(&token, "github-size").await;
    assert_eq!(srv.put(&upload).await.status(), StatusCode::CREATED);
    let resp = finalize_sized(&srv, &token, "github-size", json!("10")).await;
    assert_eq!(resp.status(), StatusCode::OK);
}

/// A finalize that does not say its size is refused, the upload left
/// as it was (Eventemper maintainer answer Q2).
#[tokio::test]
async fn finalize_without_size_bytes_is_malformed() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let upload = srv.reserve(&token, "no-size").await;
    assert_eq!(srv.put(&upload).await.status(), StatusCode::CREATED);
    for body in [
        json!({"key": "no-size", "version": "v1"}),
        json!({"key": "no-size", "version": "v1", "size_bytes": null}),
    ] {
        let resp = srv
            .twirp("FinalizeCacheEntryUpload", Some(&token), &body.to_string())
            .await;
        assert_twirp(
            resp,
            StatusCode::BAD_REQUEST,
            "malformed",
            "request.malformed",
        )
        .await;
    }
    assert!(
        srv.db
            .find_upload_by_transfer_token(address_id(&upload))
            .await
            .unwrap()
            .is_some(),
        "the refused finalize left the upload in place"
    );
    assert_eq!(
        finalize(&srv, &token, "no-size").await.status(),
        StatusCode::OK
    );
}

/// The `github` profile keeps upstream's rule: a finalize without
/// `size_bytes` commits.
#[tokio::test]
async fn github_profile_finalizes_without_size_bytes() {
    let srv = serve(ServiceProfile::Github).await;
    let token = write_token();
    let upload = srv.reserve(&token, "github-no-size").await;
    assert_eq!(srv.put(&upload).await.status(), StatusCode::CREATED);
    let resp = srv
        .twirp(
            "FinalizeCacheEntryUpload",
            Some(&token),
            &json!({"key": "github-no-size", "version": "v1"}).to_string(),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn unreadable_size_bytes_is_malformed() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let upload = srv.reserve(&token, "bad-size").await;
    assert_eq!(srv.put(&upload).await.status(), StatusCode::CREATED);
    for size in [json!("five"), json!(-5), json!([5])] {
        assert_twirp(
            finalize_sized(&srv, &token, "bad-size", size).await,
            StatusCode::BAD_REQUEST,
            "malformed",
            "request.malformed",
        )
        .await;
    }
}

/// A v2 upload's storage folder is a fresh UUID, never the numeric
/// upload id: a committed entry keeps its upload's folder after the
/// upload row is gone, so an id drawn again must not lead a new upload
/// (from any repository or scope) into that entry's folder (Eventemper
/// spec, `Scopes` and `TransferAddresses`).
#[tokio::test]
async fn v2_upload_folder_is_a_uuid_not_the_numeric_id() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let upload = srv.reserve(&write_token(), "folder").await;
    let row = srv
        .db
        .find_upload_by_transfer_token(address_id(&upload))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(row.folder_name, row.id.to_string());
    assert!(
        uuid::Uuid::parse_str(&row.folder_name).is_ok(),
        "{}",
        row.folder_name
    );
}
