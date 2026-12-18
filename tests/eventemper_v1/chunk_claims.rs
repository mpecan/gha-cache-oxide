//! A commit while a chunk of the same upload is in flight is 409
//! `actions.cache_upload_in_progress`, also from another replica; a
//! chunk that arrives once a commit started is 404 `access.not_found`;
//! the claim goes with the chunk, so a later commit succeeds.

use std::time::Duration;

use axum::body::Bytes;
use reqwest::{Method, StatusCode};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use gha_cache_oxide::config::ServiceProfile;
use gha_cache_oxide::db::ChunkClaim;
use gha_cache_oxide::db::id::now_ms;

use super::client::{ACCEPT, V1, commit, patch, reserve, restore};
use super::harness::{Server, assert_rest, serve, write_token};

type Sent = JoinHandle<reqwest::Result<reqwest::Response>>;

/// A `PATCH` of `len` bytes at `first` to `base`, its body sent through
/// the returned sender; dropping the sender ends the body.
fn held_patch(
    srv: &Server,
    base: &str,
    token: &str,
    (id, first, len): (i64, u64, u64),
) -> (mpsc::Sender<Bytes>, Sent) {
    let (tx, rx) = mpsc::channel::<Bytes>(4);
    let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|b| (Ok::<_, std::io::Error>(b), rx))
    });
    let req = srv
        .http
        .request(Method::PATCH, format!("{base}{V1}/caches/{id}"))
        .header("accept", ACCEPT)
        .header("content-type", "application/octet-stream")
        .header(
            "content-range",
            format!("bytes {first}-{}/*", first + len - 1),
        )
        .bearer_auth(token)
        .body(reqwest::Body::wrap_stream(stream));
    (tx, tokio::spawn(req.send()))
}

/// Waits until the upload's chunk claim is taken: the claim is what sets
/// `lastPartUploadedAt` on an upload no chunk has touched yet.
async fn wait_claimed(srv: &Server, id: i64) {
    for _ in 0..200 {
        let row = srv.db.find_upload_by_id(id).await.unwrap().unwrap();
        if row.last_part_uploaded_at.is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the chunk never claimed upload {id}");
}

async fn commit_at(srv: &Server, base: &str, token: &str, id: i64, size: u64) -> reqwest::Response {
    srv.http
        .request(Method::POST, format!("{base}{V1}/caches/{id}"))
        .header("accept", ACCEPT)
        .header("content-type", "application/json")
        .bearer_auth(token)
        .body(serde_json::json!({"size": size}).to_string())
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn commit_while_a_chunk_is_in_flight_is_409_until_it_finishes() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let id = reserve(&srv, &token, "in-flight", Some(8)).await;
    let (body, sent) = held_patch(&srv, &srv.base, &token, (id, 4, 4));
    body.send(Bytes::from_static(b"ef")).await.unwrap();
    wait_claimed(&srv, id).await;

    assert_rest(
        commit(&srv, &token, id, 8).await,
        StatusCode::CONFLICT,
        "actions.cache_upload_in_progress",
    )
    .await;
    // The refused commit left the upload as it was: the chunk goes on.
    body.send(Bytes::from_static(b"gh")).await.unwrap();
    drop(body);
    assert_eq!(
        sent.await.unwrap().unwrap().status(),
        StatusCode::NO_CONTENT
    );

    // The claim went with the chunk, so the commit now succeeds.
    let resp = patch(&srv, &token, id, 0, "abcd").await;
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        commit(&srv, &token, id, 8).await.status(),
        StatusCode::NO_CONTENT
    );
    let (_, archive) = restore(&srv, &token, "in-flight").await.unwrap();
    assert_eq!(archive, "abcdefgh");
}

#[tokio::test]
async fn a_chunk_in_flight_on_one_replica_holds_off_a_commit_on_another() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let replica = srv.serve_replica().await;
    let token = write_token();
    let id = reserve(&srv, &token, "replicas", Some(4)).await;
    let (body, sent) = held_patch(&srv, &replica, &token, (id, 0, 4));
    body.send(Bytes::from_static(b"ab")).await.unwrap();
    wait_claimed(&srv, id).await;

    assert_rest(
        commit_at(&srv, &srv.base, &token, id, 4).await,
        StatusCode::CONFLICT,
        "actions.cache_upload_in_progress",
    )
    .await;
    body.send(Bytes::from_static(b"cd")).await.unwrap();
    drop(body);
    assert_eq!(
        sent.await.unwrap().unwrap().status(),
        StatusCode::NO_CONTENT
    );
    let resp = commit_at(&srv, &srv.base, &token, id, 4).await;
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn a_chunk_after_the_commit_started_is_404() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let id = reserve(&srv, &token, "late", Some(8)).await;
    assert_eq!(
        patch(&srv, &token, id, 0, "abcd").await.status(),
        StatusCode::NO_CONTENT
    );
    // A commit under way on another replica: it has claimed the upload
    // and is still copying the chunks it checked.
    let claim = ChunkClaim::BeginCommit { now_ms: now_ms() };
    assert!(srv.db.claim_upload_chunk(id, claim).await.unwrap());

    assert_rest(
        patch(&srv, &token, id, 4, "efgh").await,
        StatusCode::NOT_FOUND,
        "access.not_found",
    )
    .await;
    assert!(
        srv.db.find_upload_by_id(id).await.unwrap().is_some(),
        "refused, not discarded"
    );

    // After the commit, a chunk is 404 too, as for a committed upload.
    assert_eq!(
        commit(&srv, &token, id, 4).await.status(),
        StatusCode::NO_CONTENT
    );
    assert_rest(
        patch(&srv, &token, id, 4, "efgh").await,
        StatusCode::NOT_FOUND,
        "access.not_found",
    )
    .await;
}

#[tokio::test]
async fn a_chunk_whose_client_went_away_releases_its_claim() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let id = reserve(&srv, &token, "gone-away", Some(4)).await;
    let (body, sent) = held_patch(&srv, &srv.base, &token, (id, 0, 4));
    body.send(Bytes::from_static(b"ab")).await.unwrap();
    wait_claimed(&srv, id).await;
    sent.abort();
    drop(body);

    assert_eq!(
        patch(&srv, &token, id, 0, "abcd").await.status(),
        StatusCode::NO_CONTENT
    );
    let mut status = StatusCode::CONFLICT;
    for _ in 0..200 {
        status = commit(&srv, &token, id, 4).await.status();
        if status != StatusCode::CONFLICT {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (_, archive) = restore(&srv, &token, "gone-away").await.unwrap();
    assert_eq!(archive, "abcd");
}
