//! `SERVICE_PROFILE=eventemper`: the first version of the protocol
//! (`_apis/artifactcache`) on the cache-token model, over real HTTP
//! (Eventemper spec, `CacheService.V1Calls`).
//!
//! - The save/restore round trip as `@actions/cache`'s v1 client makes
//!   it: chunks in any order, commit, lookup, archive by
//!   `archiveLocation` without a credential.
//! - One store answers both versions.
//! - Refusals: 204 miss, 409 in progress, other task's id 404, gap 400,
//!   unreadable `Content-Range` 400, committed or expired id 404, 403
//!   with no write scope, 401 without a cache token.
//! - Saving again replaces the entry; download addresses are
//!   per-lookup grants (`downloads`).

#![allow(clippy::unwrap_used, clippy::panic, clippy::expect_used)]

#[path = "../refusal_codes/harness.rs"]
#[allow(dead_code)]
mod harness;

mod chunk_claims;
mod client;
mod downloads;
mod refusals;

use client::{commit, lookup, patch, reserve, restore, restore_v2, save, save_v2};
use gha_cache_oxide::config::ServiceProfile;
use harness::{cache_token, serve, write_token};
use reqwest::StatusCode;
use serde_json::{Value, json};

const ARCHIVE: &str = "0123456789abcdefghijklmnopqrstuvwxyz";

#[tokio::test]
async fn v1_round_trip_with_chunks_out_of_order() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    save(&srv, &token, "deps-Linux-abc", ARCHIVE, 10).await;

    let (hit, archive) = restore(&srv, &token, "deps-Linux-abc").await.unwrap();
    assert_eq!(archive, ARCHIVE);
    assert_eq!(hit["cacheKey"], "deps-Linux-abc");
    assert_eq!(hit["scope"], "refs/heads/main");
    let location = hit["archiveLocation"].as_str().unwrap();
    let id = location
        .strip_prefix(&format!("{}/download/", srv.base))
        .unwrap();
    // A download grant: 128 random bits as 32 lowercase hex characters.
    assert_eq!(id.len(), 32, "{location}");
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    let saved = chrono::DateTime::parse_from_rfc3339(hit["creationTime"].as_str().unwrap());
    let age = chrono::Utc::now().signed_duration_since(saved.unwrap());
    assert!(age.num_seconds().abs() < 60, "{hit}");
    assert_eq!(hit.as_object().unwrap().len(), 4, "{hit}");
}

#[tokio::test]
async fn restore_keys_match_by_prefix_with_letter_case_kept() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    save(&srv, &token, "deps-Linux-abc", ARCHIVE, 64).await;

    let (hit, _) = restore(&srv, &token, "deps-Linux-zzz,deps-Linux-")
        .await
        .unwrap();
    assert_eq!(hit["cacheKey"], "deps-Linux-abc", "{hit}");
    assert!(restore(&srv, &token, "deps-linux-abc").await.is_none());
    assert!(
        restore(&srv, &token, "deps-linux-zzz,deps-linux-")
            .await
            .is_none()
    );
}

#[tokio::test]
async fn a_miss_answers_204_without_a_body() {
    let srv = serve(ServiceProfile::Eventemper).await;
    assert!(
        restore(&srv, &write_token(), "nothing-here")
            .await
            .is_none()
    );
}

#[tokio::test]
async fn saved_by_v2_is_restored_by_v1_and_back() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    save_v2(&srv, &token, "from-v2", "second version").await;
    let (hit, archive) = restore(&srv, &token, "from-v2").await.unwrap();
    assert_eq!(archive, "second version");
    assert_eq!(hit["cacheKey"], "from-v2");

    save(&srv, &token, "from-v1", "first version", 4).await;
    assert_eq!(
        restore_v2(&srv, &token, "from-v1").await.as_deref(),
        Some("first version")
    );
}

#[tokio::test]
async fn saving_again_replaces_the_entry() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    save(&srv, &token, "again", "first archive", 5).await;
    let (first, _) = restore(&srv, &token, "again").await.unwrap();
    save(&srv, &token, "again", "second, longer archive", 5).await;

    let (second, archive) = restore(&srv, &token, "again").await.unwrap();
    assert_eq!(archive, "second, longer archive");
    // The earlier address stops working at once; never the old archive.
    let old = reqwest::get(first["archiveLocation"].as_str().unwrap())
        .await
        .unwrap();
    assert_eq!(old.status(), StatusCode::NOT_FOUND);
    assert_ne!(first["archiveLocation"], second["archiveLocation"]);

    // A v2 save under the same key and version replaces it too.
    save_v2(&srv, &token, "again", "third, from v2").await;
    let (_, archive) = restore(&srv, &token, "again").await.unwrap();
    assert_eq!(archive, "third, from v2");
}

#[tokio::test]
async fn lookups_search_every_scope_in_ac_order() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let main = cache_token(&json!([{"Scope": "refs/heads/main", "Permission": 3}]));
    let feature = cache_token(&json!([{"Scope": "refs/heads/feature", "Permission": 3}]));
    save(&srv, &main, "shared", "from main", 64).await;

    // Read-only main listed after the own scope; no restore keys.
    let pr_like = cache_token(&json!([
        {"Scope": "refs/heads/feature", "Permission": 3},
        {"Scope": "refs/heads/main", "Permission": 1},
    ]));
    let (hit, archive) = restore(&srv, &pr_like, "shared").await.unwrap();
    assert_eq!(
        (archive.as_str(), &hit["scope"]),
        ("from main", &json!("refs/heads/main"))
    );

    save(&srv, &feature, "shared", "from feature", 64).await;
    let (hit, archive) = restore(&srv, &pr_like, "shared").await.unwrap();
    assert_eq!(archive, "from feature", "the first scope in ac order wins");
    assert_eq!(hit["scope"], "refs/heads/feature");

    // A token that does not list a scope does not read it.
    let other = cache_token(&json!([{"Scope": "refs/heads/other", "Permission": 3}]));
    assert!(restore(&srv, &other, "shared").await.is_none());
}

#[tokio::test]
async fn a_chunk_sent_again_replaces_the_earlier_one() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let id = reserve(&srv, &token, "resend", Some(8)).await;
    for (first, chunk) in [(4, "XXXX"), (0, "abcd"), (4, "efgh")] {
        assert_eq!(
            patch(&srv, &token, id, first, chunk).await.status(),
            StatusCode::NO_CONTENT
        );
    }
    assert_eq!(
        commit(&srv, &token, id, 8).await.status(),
        StatusCode::NO_CONTENT
    );
    let (_, archive) = restore(&srv, &token, "resend").await.unwrap();
    assert_eq!(archive, "abcdefgh");
}

#[tokio::test]
async fn concurrent_chunks_commit_in_order() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    let archive: String = (0..64).map(|i| char::from(b'a' + (i % 26))).collect();
    let id = reserve(&srv, &token, "parallel", None).await;
    let sends = (0..8).map(|i| {
        let chunk = archive[i * 8..i * 8 + 8].to_owned();
        let (srv, token) = (&srv, &token);
        async move { patch(srv, token, id, (i * 8) as u64, &chunk).await.status() }
    });
    for status in futures::future::join_all(sends).await {
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
    assert_eq!(
        commit(&srv, &token, id, 64).await.status(),
        StatusCode::NO_CONTENT
    );
    let (_, restored) = restore(&srv, &token, "parallel").await.unwrap();
    assert_eq!(restored, archive);
}

#[tokio::test]
async fn reservation_binds_the_task_size_and_write_scope() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let id = reserve(&srv, &write_token(), "bound", Some(36)).await;
    let row = srv.db.find_upload_by_id(id).await.unwrap().unwrap();
    assert_eq!(row.task_id, Some(7));
    assert_eq!(row.cache_size, Some(36));
    assert_eq!(row.scope, "refs/heads/main");
    assert_eq!(row.repo_id, "42");
    assert_ne!(row.folder_name, id.to_string(), "a UUID folder, not the id");
}

#[tokio::test]
async fn the_lookup_body_is_the_hit_shape_only() {
    let srv = serve(ServiceProfile::Eventemper).await;
    let token = write_token();
    save(&srv, &token, "shape", ARCHIVE, 64).await;
    let resp = lookup(&srv, &token, "shape").await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("application/json")
    );
    let hit: Value = resp.json().await.unwrap();
    for field in ["cacheKey", "scope", "archiveLocation", "creationTime"] {
        assert!(hit[field].is_string(), "{field} in {hit}");
    }
}
