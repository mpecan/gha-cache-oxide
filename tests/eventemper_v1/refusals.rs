//! Every first-version refusal, in the `{code, message}` shape.

use std::time::Duration;

use gha_cache_oxide::config::{AppConfig, ServiceProfile};
use reqwest::{Method, StatusCode};
use serde_json::json;

use super::client::{
    commit, lookup, patch, patch_with_range, reserve, reserve_resp, restore, save, v1,
};
use super::harness::{
    assert_rest, cache_token_for_task, read_only_token, serve, serve_with, write_token,
};

fn task(task_id: &str) -> String {
    cache_token_for_task(
        &json!([{"Scope": "refs/heads/main", "Permission": 3}]),
        task_id,
    )
}

#[tokio::test]
async fn every_call_needs_a_cache_token() {
    let srv = serve(ServiceProfile::Eventemper).await;
    for token in [None, Some("not-a-jwt")] {
        for (method, path) in [
            (Method::GET, "cache?keys=k&version=v1"),
            (Method::POST, "caches"),
            (Method::PATCH, "caches/1"),
            (Method::POST, "caches/1"),
        ] {
            let resp = v1(&srv, method.clone(), path, token).send().await.unwrap();
            assert_rest(resp, StatusCode::UNAUTHORIZED, "access.sign_in_required").await;
        }
    }
}

#[tokio::test]
async fn paths_the_first_version_does_not_serve_are_not_found() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    for (method, path) in [
        (Method::GET, "artifacts/1"),
        (Method::POST, "clean"),
        (Method::GET, "caches/1"),
        (Method::DELETE, "caches"),
    ] {
        let resp = v1(&srv, method.clone(), path, Some(&token))
            .send()
            .await
            .unwrap();
        assert_rest(resp, StatusCode::NOT_FOUND, "access.not_found").await;
    }
}

#[tokio::test]
async fn a_reservation_while_one_is_under_way_is_409() {
    let srv = serve(ServiceProfile::Eventemper).await;
    reserve(&srv, &task("7"), "busy", None).await;
    // Any task of the scope, the reserving one included.
    for token in [task("7"), task("8")] {
        assert_rest(
            reserve_resp(&srv, &token, "busy", None).await,
            StatusCode::CONFLICT,
            "actions.cache_upload_in_progress",
        )
        .await;
    }
    // A second-version upload of the key is under way for v1 too.
    srv.reserve(&write_token(), "busy-v2").await;
    assert_rest(
        reserve_resp(&srv, &write_token(), "busy-v2", None).await,
        StatusCode::CONFLICT,
        "actions.cache_upload_in_progress",
    )
    .await;
}

#[tokio::test]
async fn a_read_only_token_cannot_save() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let id = reserve(&srv, &write_token(), "ro", None).await;
    let ro = read_only_token();
    assert_rest(
        reserve_resp(&srv, &ro, "ro-2", None).await,
        StatusCode::FORBIDDEN,
        "actions.cache_scope_read_only",
    )
    .await;
    for resp in [
        patch(&srv, &ro, id, 0, "x").await,
        commit(&srv, &ro, id, 1).await,
    ] {
        assert_rest(resp, StatusCode::FORBIDDEN, "actions.cache_scope_read_only").await;
    }
}

#[tokio::test]
async fn another_tasks_cache_id_is_not_found_and_left_alone() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let (owner, sibling) = (task("7"), task("8"));
    let id = reserve(&srv, &owner, "matrix", None).await;
    assert_eq!(
        patch(&srv, &owner, id, 0, "abcd").await.status(),
        StatusCode::NO_CONTENT
    );

    let other_scope = cache_token_for_task(
        &json!([{"Scope": "refs/heads/other", "Permission": 3}]),
        "7",
    );
    for token in [&sibling, &other_scope] {
        assert_rest(
            patch(&srv, token, id, 0, "EVIL").await,
            StatusCode::NOT_FOUND,
            "access.not_found",
        )
        .await;
        assert_rest(
            commit(&srv, token, id, 4).await,
            StatusCode::NOT_FOUND,
            "access.not_found",
        )
        .await;
    }
    assert_eq!(
        commit(&srv, &owner, id, 4).await.status(),
        StatusCode::NO_CONTENT
    );
    let (_, archive) = restore(&srv, &owner, "matrix").await.unwrap();
    assert_eq!(archive, "abcd", "the sibling's chunk never landed");
}

#[tokio::test]
async fn unknown_and_unreadable_ids_are_not_found() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    for id in ["1", "0", "-5", "abc", "99999999999999999999"] {
        for method in [Method::PATCH, Method::POST] {
            let resp = v1(&srv, method.clone(), &format!("caches/{id}"), Some(&token))
                .header("content-range", "bytes 0-0/*")
                .body(r#"{"size":1}"#)
                .send()
                .await
                .unwrap();
            assert_rest(resp, StatusCode::NOT_FOUND, "access.not_found").await;
        }
    }
}

#[tokio::test]
async fn a_committed_cache_id_is_not_found() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let id = reserve(&srv, &token, "done", None).await;
    assert_eq!(
        patch(&srv, &token, id, 0, "abc").await.status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        commit(&srv, &token, id, 3).await.status(),
        StatusCode::NO_CONTENT
    );
    assert_rest(
        patch(&srv, &token, id, 0, "zzz").await,
        StatusCode::NOT_FOUND,
        "access.not_found",
    )
    .await;
    assert_rest(
        commit(&srv, &token, id, 3).await,
        StatusCode::NOT_FOUND,
        "access.not_found",
    )
    .await;
    let (_, archive) = restore(&srv, &token, "done").await.unwrap();
    assert_eq!(archive, "abc");
}

#[tokio::test]
async fn a_gap_or_a_wrong_size_is_incomplete() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    for (key, chunks, size) in [
        ("gap", vec![(0, "abcd"), (5, "fgh")], 8),
        ("no-start", vec![(4, "efgh")], 8),
        ("short", vec![(0, "abcd")], 8),
        ("long", vec![(0, "abcdefgh")], 4),
        ("overlap", vec![(0, "abcd"), (2, "cdef")], 6),
        ("empty", vec![], 0),
    ] {
        let id = reserve(&srv, &token, key, None).await;
        for (first, chunk) in chunks {
            assert_eq!(
                patch(&srv, &token, id, first, chunk).await.status(),
                StatusCode::NO_CONTENT
            );
        }
        assert_rest(
            commit(&srv, &token, id, size).await,
            StatusCode::BAD_REQUEST,
            "actions.cache_upload_incomplete",
        )
        .await;
        assert!(
            restore(&srv, &token, key).await.is_none(),
            "{key}: nothing committed"
        );
        // The refused upload is gone, so the key can be reserved again.
        reserve(&srv, &token, key, None).await;
    }
}

#[tokio::test]
async fn an_unreadable_content_range_is_malformed() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let id = reserve(&srv, &token, "ranges", None).await;
    for range in [
        None,
        Some("garbage"),
        Some("bytes 5-1/*"),
        Some("bytes 0-3"),
        Some("items 0-3/*"),
    ] {
        assert_rest(
            patch_with_range(&srv, &token, id, range, "abcd").await,
            StatusCode::BAD_REQUEST,
            "request.malformed",
        )
        .await;
    }
}

#[tokio::test]
async fn a_chunk_past_the_reserved_cache_size_is_malformed() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let id = reserve(&srv, &token, "sized", Some(8)).await;
    assert_rest(
        patch(&srv, &token, id, 4, "efghi").await,
        StatusCode::BAD_REQUEST,
        "request.malformed",
    )
    .await;
    assert_eq!(
        patch(&srv, &token, id, 4, "efgh").await.status(),
        StatusCode::NO_CONTENT
    );

    // Without a cacheSize any offset is accepted.
    let open = reserve(&srv, &token, "unsized", None).await;
    assert_eq!(
        patch(&srv, &token, open, 1 << 40, "x").await.status(),
        StatusCode::NO_CONTENT
    );
}

#[tokio::test]
async fn a_body_longer_or_shorter_than_its_range_is_malformed() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let id = reserve(&srv, &token, "lying", Some(10)).await;
    let too_long = "x".repeat(20);
    for body in [too_long.as_str(), "abcde"] {
        assert_rest(
            patch_with_range(&srv, &token, id, Some("bytes 0-9/*"), body).await,
            StatusCode::BAD_REQUEST,
            "request.malformed",
        )
        .await;
    }
    // Nothing was stored, so the long body's size does not commit.
    assert_rest(
        commit(&srv, &token, id, 20).await,
        StatusCode::BAD_REQUEST,
        "actions.cache_upload_incomplete",
    )
    .await;
    assert!(restore(&srv, &token, "lying").await.is_none());

    // A cacheSize of one cannot carry eight bytes under `bytes 0-0/*`.
    let tiny = reserve(&srv, &token, "tiny", Some(1)).await;
    assert_rest(
        patch_with_range(&srv, &token, tiny, Some("bytes 0-0/*"), "abcdefgh").await,
        StatusCode::BAD_REQUEST,
        "request.malformed",
    )
    .await;
    assert_rest(
        commit(&srv, &token, tiny, 8).await,
        StatusCode::BAD_REQUEST,
        "actions.cache_upload_incomplete",
    )
    .await;
}

#[tokio::test]
async fn a_refused_chunk_leaves_the_earlier_one_in_place() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let id = reserve(&srv, &token, "kept", Some(4)).await;
    assert_eq!(
        patch(&srv, &token, id, 0, "abcd").await.status(),
        StatusCode::NO_CONTENT
    );
    for body in ["abcdEVIL", "ab"] {
        assert_rest(
            patch_with_range(&srv, &token, id, Some("bytes 0-3/*"), body).await,
            StatusCode::BAD_REQUEST,
            "request.malformed",
        )
        .await;
    }
    assert_eq!(
        commit(&srv, &token, id, 4).await.status(),
        StatusCode::NO_CONTENT
    );
    let (_, archive) = restore(&srv, &token, "kept").await.unwrap();
    assert_eq!(archive, "abcd");
}

#[tokio::test]
async fn unreadable_bodies_and_queries_are_malformed() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    for body in [
        "",
        "{",
        r#"{"version":"v1"}"#,
        r#"{"key":"","version":"v1"}"#,
        r#"{"key":"k","version":"v1","cacheSize":-1}"#,
    ] {
        let resp = v1(&srv, Method::POST, "caches", Some(&token))
            .body(body)
            .send()
            .await
            .unwrap();
        assert_rest(resp, StatusCode::BAD_REQUEST, "request.malformed").await;
    }
    let id = reserve(&srv, &token, "body", None).await;
    for body in [
        "",
        "{}",
        r#"{"size":null}"#,
        r#"{"size":-1}"#,
        r#"{"size":"3"}"#,
    ] {
        let resp = v1(&srv, Method::POST, &format!("caches/{id}"), Some(&token))
            .body(body)
            .send()
            .await
            .unwrap();
        assert_rest(resp, StatusCode::BAD_REQUEST, "request.malformed").await;
    }
    for query in [
        "cache",
        "cache?keys=k",
        "cache?version=v1",
        "cache?keys=,&version=v1",
        "cache?keys=k&version=",
    ] {
        let resp = v1(&srv, Method::GET, query, Some(&token))
            .send()
            .await
            .unwrap();
        assert_rest(resp, StatusCode::BAD_REQUEST, "request.malformed").await;
    }
    assert_eq!(
        lookup(&srv, &token, "k").await.status(),
        StatusCode::NO_CONTENT
    );
}

#[tokio::test]
async fn an_expired_cache_id_is_not_found_and_does_not_block() {
    let srv = serve_with(ServiceProfile::Eventemper, |c| AppConfig {
        upload_ttl: Duration::from_secs(1),
        ..c
    })
    .await;
    let token = write_token();
    let id = reserve(&srv, &token, "slow", None).await;
    assert_eq!(
        patch(&srv, &token, id, 0, "abc").await.status(),
        StatusCode::NO_CONTENT
    );

    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_rest(
        patch(&srv, &token, id, 3, "def").await,
        StatusCode::NOT_FOUND,
        "access.not_found",
    )
    .await;
    assert!(
        srv.db.find_upload_by_id(id).await.unwrap().is_some(),
        "no reaper ran"
    );
    assert_rest(
        commit(&srv, &token, id, 3).await,
        StatusCode::NOT_FOUND,
        "access.not_found",
    )
    .await;
    assert!(
        srv.db.find_upload_by_id(id).await.unwrap().is_none(),
        "discarded at commit"
    );

    let again = reserve(&srv, &token, "slow-2", None).await;
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    // An expired upload is not under way: a new reservation replaces it.
    assert_ne!(reserve(&srv, &token, "slow-2", None).await, again);
    save(&srv, &token, "slow-3", "quick", 8).await;
}
