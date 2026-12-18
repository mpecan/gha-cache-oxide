//! Refusal bodies over real HTTP.
//!
//! `eventemper` profile: every refusal carries a stable code (AGENTS.md
//! §14 of the Eventemper repository; spec `CacheService`). Twirp paths
//! keep twirp's own `{"code": <twirp code>, "msg"}` and add
//! `"error_code": <stable code>`; transfer paths (and any path the
//! service does not serve) answer `{"code": <stable code>, "message"}`.
//!
//! `github` profile: the same requests answer the bodies upstream's
//! h3 `createError` shapes, byte for byte as before the profile
//! existed.

#![allow(clippy::unwrap_used, clippy::panic, clippy::expect_used)]

#[allow(dead_code)]
mod harness;

use harness::{
    TWIRP, assert_bytes, assert_rest, assert_twirp, read_only_token, serve, write_token,
};

use gha_cache_oxide::config::ServiceProfile;
use reqwest::{Method, StatusCode};

// --- eventemper profile: twirp -------------------------------------------

#[tokio::test]
async fn eventemper_twirp_missing_token_is_sign_in_required() {
    let srv = serve(ServiceProfile::Eventemper).await;
    for method in [
        "CreateCacheEntry",
        "FinalizeCacheEntryUpload",
        "GetCacheEntryDownloadURL",
    ] {
        let resp = srv
            .twirp(method, None, r#"{"key":"k","version":"v1"}"#)
            .await;
        assert_twirp(
            resp,
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "access.sign_in_required",
        )
        .await;
    }
}

#[tokio::test]
async fn eventemper_twirp_unreadable_body_is_request_malformed() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    for (method, body) in [
        ("CreateCacheEntry", "not json"),
        ("FinalizeCacheEntryUpload", r#"{"key":"k"}"#),
        ("GetCacheEntryDownloadURL", r#"{"key":1,"version":"v1"}"#),
    ] {
        let resp = srv.twirp(method, Some(&token), body).await;
        assert_twirp(
            resp,
            StatusCode::BAD_REQUEST,
            "malformed",
            "request.malformed",
        )
        .await;
    }
}

#[tokio::test]
async fn eventemper_twirp_save_without_write_scope_is_read_only() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = read_only_token();
    for method in ["CreateCacheEntry", "FinalizeCacheEntryUpload"] {
        let resp = srv
            .twirp(method, Some(&token), r#"{"key":"k","version":"v1"}"#)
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

#[tokio::test]
async fn eventemper_twirp_finalize_without_upload_is_not_found() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let resp = srv
        .twirp(
            "FinalizeCacheEntryUpload",
            Some(&write_token()),
            r#"{"key":"never-reserved","version":"v1","size_bytes":"5"}"#,
        )
        .await;
    assert_twirp(resp, StatusCode::NOT_FOUND, "not_found", "access.not_found").await;
}

#[tokio::test]
async fn eventemper_twirp_finalize_without_blocks_is_upload_incomplete() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    srv.reserve(&token, "no-blocks").await;
    let resp = srv
        .twirp(
            "FinalizeCacheEntryUpload",
            Some(&token),
            r#"{"key":"no-blocks","version":"v1","size_bytes":"5"}"#,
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

// --- eventemper profile: transfer paths ----------------------------------

#[tokio::test]
async fn eventemper_transfer_unknown_ids_are_not_found() {
    let srv = serve(ServiceProfile::Eventemper).await;
    for path in [
        "/devstoreaccount1/upload/999999",
        "/upload/999999",
        // Not an id the service could have made at all.
        "/devstoreaccount1/upload/not-an-id",
    ] {
        assert_rest(
            srv.put(path).await,
            StatusCode::NOT_FOUND,
            "access.not_found",
        )
        .await;
    }
    let resp = srv.get("/download/no-such-entry").await;
    assert_rest(resp, StatusCode::NOT_FOUND, "access.not_found").await;
}

#[tokio::test]
async fn eventemper_transfer_unreadable_block_id_is_request_malformed() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let upload = srv.reserve(&write_token(), "bad-block").await;
    let resp = srv
        .put(&format!("{upload}?comp=block&blockid=%21%21"))
        .await;
    assert_rest(resp, StatusCode::BAD_REQUEST, "request.malformed").await;
}

#[tokio::test]
async fn eventemper_unserved_path_is_not_found() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let resp = srv.get("/no/such/path").await;
    assert_rest(resp, StatusCode::NOT_FOUND, "access.not_found").await;
}

// --- eventemper profile: wrong method, unknown twirp method ---------------

/// The spec names no code for a wrong HTTP method; it answers like a
/// path the service does not serve, never axum's bare, uncoded 405.
#[tokio::test]
async fn eventemper_wrong_method_on_transfer_path_is_not_found() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let upload = srv.reserve(&write_token(), "wrong-method").await;
    for (method, path) in [
        (Method::GET, upload.as_str()),
        (Method::POST, "/devstoreaccount1/upload/999999"),
        (Method::GET, "/upload/999999"),
        (Method::PUT, "/download/no-such-entry"),
        (Method::POST, "/download/no-such-entry"),
        (Method::POST, "/health"),
    ] {
        let resp = srv.send(method.clone(), path, None).await;
        assert_rest(resp, StatusCode::NOT_FOUND, "access.not_found").await;
    }
}

#[tokio::test]
async fn eventemper_wrong_method_on_twirp_path_is_twirp_not_found() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    for method in [
        "CreateCacheEntry",
        "FinalizeCacheEntryUpload",
        "GetCacheEntryDownloadURL",
    ] {
        let path = format!("{TWIRP}/{method}");
        let resp = srv.send(Method::GET, &path, Some(&token)).await;
        assert_twirp(resp, StatusCode::NOT_FOUND, "not_found", "access.not_found").await;
    }
}

#[tokio::test]
async fn eventemper_unknown_twirp_method_is_twirp_not_found() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let resp = srv
        .twirp("DeleteCacheEntry", Some(&write_token()), "{}")
        .await;
    assert_twirp(resp, StatusCode::NOT_FOUND, "not_found", "access.not_found").await;
}

/// The twirp fallbacks sit inside the auth layer: a caller without a
/// token learns nothing about which methods exist.
#[tokio::test]
async fn eventemper_unknown_or_wrong_twirp_method_without_token_is_sign_in_required() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let resp = srv.twirp("DeleteCacheEntry", None, "{}").await;
    assert_twirp(
        resp,
        StatusCode::UNAUTHORIZED,
        "unauthenticated",
        "access.sign_in_required",
    )
    .await;
    let path = format!("{TWIRP}/CreateCacheEntry");
    let resp = srv.send(Method::GET, &path, None).await;
    assert_twirp(
        resp,
        StatusCode::UNAUTHORIZED,
        "unauthenticated",
        "access.sign_in_required",
    )
    .await;
}

// --- github profile: bodies unchanged ------------------------------------

#[tokio::test]
async fn github_twirp_refusal_bodies_are_unchanged() {
    let srv = serve(ServiceProfile::Github).await;
    let kv = r#"{"key":"k","version":"v1"}"#;

    let resp = srv.twirp("CreateCacheEntry", None, kv).await;
    assert_bytes(
        resp,
        StatusCode::UNAUTHORIZED,
        r#"{"message":"Authorization header missing or malformed","statusCode":401}"#,
    )
    .await;

    let token = write_token();
    let resp = srv
        .twirp("CreateCacheEntry", Some(&token), "not json")
        .await;
    assert_bytes(
        resp,
        StatusCode::BAD_REQUEST,
        r#"{"statusCode":400,"statusMessage":"Invalid body: Failed to parse the request body as JSON: expected ident at line 1 column 2"}"#,
    )
    .await;

    let resp = srv
        .twirp("CreateCacheEntry", Some(&read_only_token()), kv)
        .await;
    assert_bytes(
        resp,
        StatusCode::FORBIDDEN,
        r#"{"message":"No scope with write permission found","statusCode":403}"#,
    )
    .await;

    let resp = srv
        .twirp("FinalizeCacheEntryUpload", Some(&token), kv)
        .await;
    assert_bytes(
        resp,
        StatusCode::NOT_FOUND,
        r#"{"message":"Upload not found","statusCode":404}"#,
    )
    .await;

    srv.reserve(&token, "no-blocks").await;
    let resp = srv
        .twirp(
            "FinalizeCacheEntryUpload",
            Some(&token),
            r#"{"key":"no-blocks","version":"v1"}"#,
        )
        .await;
    assert_bytes(
        resp,
        StatusCode::BAD_REQUEST,
        r#"{"message":"no parts have been uploaded","statusCode":400}"#,
    )
    .await;
}

#[tokio::test]
async fn github_transfer_refusal_bodies_are_unchanged() {
    let srv = serve(ServiceProfile::Github).await;
    let not_found = r#"{"message":"Upload not found","statusCode":404}"#;
    let resp = srv.put("/devstoreaccount1/upload/999999").await;
    assert_bytes(resp, StatusCode::NOT_FOUND, not_found).await;
    let resp = srv.put("/upload/999999").await;
    assert_bytes(resp, StatusCode::NOT_FOUND, not_found).await;

    let resp = srv.put("/devstoreaccount1/upload/not-an-id").await;
    assert_bytes(
        resp,
        StatusCode::BAD_REQUEST,
        "Invalid URL: Cannot parse `not-an-id` to a `i64`",
    )
    .await;

    let upload = srv.reserve(&write_token(), "bad-block").await;
    let resp = srv
        .put(&format!("{upload}?comp=block&blockid=%21%21"))
        .await;
    assert_bytes(
        resp,
        StatusCode::BAD_REQUEST,
        r#"{"message":"Invalid block id: !!","statusCode":400}"#,
    )
    .await;

    let resp = srv.get("/download/no-such-entry").await;
    assert_bytes(
        resp,
        StatusCode::NOT_FOUND,
        r#"{"message":"Cache file not found","statusCode":404}"#,
    )
    .await;
}

/// The github profile keeps axum's bare 405 on a wrong method.
#[tokio::test]
async fn github_wrong_method_is_bare_405() {
    let srv = serve(ServiceProfile::Github).await;
    let token = write_token();
    let twirp = format!("{TWIRP}/CreateCacheEntry");
    for (method, path, token) in [
        (Method::GET, "/devstoreaccount1/upload/999999", None),
        (Method::PUT, "/download/no-such-entry", None),
        (Method::GET, twirp.as_str(), Some(token.as_str())),
    ] {
        let resp = srv.send(method, path, token).await;
        assert_bytes(resp, StatusCode::METHOD_NOT_ALLOWED, "").await;
    }
}
