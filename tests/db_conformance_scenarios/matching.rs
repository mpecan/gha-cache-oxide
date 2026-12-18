//! Scenarios for [`MatchRules::Strict`], the Eventemper spec's
//! `KeyMatching`: every scope is searched (a lookup without restore
//! keys included), the newest entry wins a try, and keys keep letter
//! case on every driver.

use gha_cache_oxide::db::Db;
use gha_cache_oxide::db::entities::{
    CacheEntryCoord, MatchRequest, MatchRules, MatchType, NewUpload,
};
use gha_cache_oxide::db::id::{new_upload_id, new_uuid};

async fn seed_at(db: &dyn Db, key: &str, scope: &str, updated_at_ms: i64) -> String {
    let location_id = new_uuid();
    let entry_id = new_uuid();
    let mut tx = db.begin().await.unwrap();
    tx.insert_storage_location(&location_id, &format!("folder-{entry_id}"), 1)
        .await
        .unwrap();
    let coord = CacheEntryCoord {
        key,
        version: "v1",
        scope,
        repo_id: "r",
    };
    tx.seed_cache_entry(&entry_id, coord, updated_at_ms, &location_id)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    entry_id
}

const fn strict<'a>(
    primary: &'a str,
    restore: &'a [&'a str],
    scopes: &'a [&'a str],
) -> MatchRequest<'a> {
    MatchRequest {
        primary_key: primary,
        restore_keys: restore,
        version: "v1",
        scopes,
        repo_id: "r",
        rules: MatchRules::Strict,
    }
}

/// Without restore keys, a miss in the first scope falls through to
/// the next, and the first scope holding a match answers: own scope,
/// then base, then default, as the token lists them.
pub async fn strict_match_searches_every_scope_without_restore_keys(db: &dyn Db) {
    let scopes = ["scn-strict-own", "scn-strict-base", "scn-strict-default"];
    let default = seed_at(db, "k-abc", "scn-strict-default", 100).await;

    let m = db
        .match_cache_entry(strict("k-abc", &[], &scopes))
        .await
        .unwrap()
        .expect("third scope must be searched without restore keys");
    assert_eq!(m.entry.id, default);
    assert_eq!(m.match_type, MatchType::ExactPrimary);

    let base = seed_at(db, "k-abd", "scn-strict-base", 50).await;
    let m = db
        .match_cache_entry(strict("k-ab", &[], &scopes))
        .await
        .unwrap()
        .expect("prefix hit in the second scope");
    assert_eq!(m.entry.id, base, "earlier scope answers, though older");
    assert_eq!(m.match_type, MatchType::PrefixedPrimary);

    let none = db
        .match_cache_entry(strict("absent", &[], &scopes))
        .await
        .unwrap();
    assert!(none.is_none());
}

/// Within one try the entry saved last wins; the first scope holding
/// any match answers, even with a restore-key match only.
pub async fn strict_match_newest_wins_within_a_try(db: &dyn Db) {
    let scopes = ["scn-strict-new-a", "scn-strict-new-b"];
    seed_at(db, "deps-1", "scn-strict-new-a", 100).await;
    let newer = seed_at(db, "deps-2", "scn-strict-new-a", 200).await;
    seed_at(db, "primary", "scn-strict-new-b", 300).await;

    let m = db
        .match_cache_entry(strict("primary", &["deps-"], &scopes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m.entry.id, newer);
    assert_eq!(m.match_type, MatchType::PrefixedRestore);
}

/// Keys compare as written: neither exact nor prefix tries fold case.
pub async fn strict_match_keeps_letter_case(db: &dyn Db) {
    let scopes = ["scn-strict-case"];
    let upper = seed_at(db, "Linux-Deps", "scn-strict-case", 100).await;

    for key in ["linux-deps", "LINUX-DEPS", "linux-", "Linux-deps"] {
        let m = db
            .match_cache_entry(strict(key, &[key], &scopes))
            .await
            .unwrap();
        assert!(m.is_none(), "{key} must not match Linux-Deps");
    }
    let m = db
        .match_cache_entry(strict("Linux-", &[], &scopes))
        .await
        .unwrap()
        .expect("case-kept prefix matches");
    assert_eq!(m.entry.id, upper);
    let m = db
        .match_cache_entry(strict("Linux-Deps", &[], &scopes))
        .await
        .unwrap()
        .expect("case-kept exact matches");
    assert_eq!(m.match_type, MatchType::ExactPrimary);
}

/// Saves `coord` the way finalize does under [`MatchRules::Strict`]:
/// reserve, find the reservation by coordinate, then claim it and
/// upsert the entry in one transaction. Returns the new location id
/// and the location the save replaced, if any.
async fn strict_save(
    db: &dyn Db,
    coord: CacheEntryCoord<'_>,
    now_ms: i64,
) -> (String, Option<String>) {
    let id = new_upload_id();
    let folder = format!("folder-{id}");
    db.create_upload(NewUpload {
        id,
        coord,
        folder_name: &folder,
        created_at_ms: now_ms,
        task_id: None,
        cache_size: None,
    })
    .await
    .unwrap();
    let upload = db
        .find_upload_by_coord(coord, true)
        .await
        .unwrap()
        .expect("the reservation is found by its own coordinate");
    assert_eq!(upload.id, id, "{coord:?} must find its own reservation");

    let location_id = new_uuid();
    let mut tx = db.begin().await.unwrap();
    assert!(tx.delete_upload(id).await.unwrap());
    tx.insert_storage_location(&location_id, &folder, 1)
        .await
        .unwrap();
    let previous = tx
        .upsert_cache_entry(coord, &location_id, now_ms, true)
        .await
        .unwrap();
    if let Some(prev) = &previous {
        tx.delete_storage_location(&prev.id).await.unwrap();
    }
    tx.commit().await.unwrap();
    (location_id, previous.map(|p| p.id))
}

async fn strict_location(db: &dyn Db, key: &str, scope: &str) -> Option<String> {
    let scopes = [scope];
    db.match_cache_entry(strict(key, &[], &scopes))
        .await
        .unwrap()
        .filter(|m| m.match_type == MatchType::ExactPrimary)
        .map(|m| m.entry.location_id)
}

/// A reservation in progress for one spelling is not the other's.
async fn reservation_keeps_case(db: &dyn Db, lower_scope: &str, upper_scope: &str) {
    let coord = |key, scope| CacheEntryCoord {
        key,
        version: "v1",
        scope,
        repo_id: "r",
    };
    let pending = new_upload_id();
    db.create_upload(NewUpload {
        id: pending,
        coord: coord("Linux-Deps", lower_scope),
        folder_name: "folder-pending",
        created_at_ms: 150,
        task_id: None,
        cache_size: None,
    })
    .await
    .unwrap();
    for (key, scope) in [
        ("linux-deps", lower_scope),
        ("LINUX-DEPS", lower_scope),
        ("Linux-Deps", upper_scope),
    ] {
        assert!(
            db.find_upload_by_coord(coord(key, scope), true)
                .await
                .unwrap()
                .is_none(),
            "{key} in {scope} must not find the Linux-Deps reservation",
        );
    }
    assert!(db.delete_upload(pending).await.unwrap());
}

/// The save path keeps letter case too: a reservation, and the entry a
/// save replaces, must carry the key and scope byte for byte. Keys or
/// scopes that differ only in case (`linux-deps` / `Linux-Deps`,
/// `refs/heads/main` / `refs/heads/Main`) are separate entries that
/// neither save nor lookup crosses; saving again under the very same
/// coordinate still replaces.
pub async fn strict_save_keeps_key_and_scope_case(db: &dyn Db) {
    let (lower_scope, upper_scope) = ("scn-strict-save/main", "scn-strict-save/Main");
    let coord = |key, scope| CacheEntryCoord {
        key,
        version: "v1",
        scope,
        repo_id: "r",
    };

    let (lower, replaced) = strict_save(db, coord("linux-deps", lower_scope), 100).await;
    assert_eq!(replaced, None);

    reservation_keeps_case(db, lower_scope, upper_scope).await;

    let (upper_key, replaced) = strict_save(db, coord("Linux-Deps", lower_scope), 200).await;
    assert_eq!(replaced, None, "Linux-Deps must not replace linux-deps");
    let (upper_scope_loc, replaced) = strict_save(db, coord("linux-deps", upper_scope), 300).await;
    assert_eq!(
        replaced, None,
        "refs/heads/Main must not replace refs/heads/main"
    );

    assert_eq!(
        strict_location(db, "linux-deps", lower_scope).await,
        Some(lower.clone())
    );
    assert_eq!(
        strict_location(db, "Linux-Deps", lower_scope).await,
        Some(upper_key)
    );
    assert_eq!(
        strict_location(db, "linux-deps", upper_scope).await,
        Some(upper_scope_loc)
    );
    assert_eq!(strict_location(db, "Linux-Deps", upper_scope).await, None);

    // Saving again under the same coordinate replaces the entry.
    let (again, replaced) = strict_save(db, coord("linux-deps", lower_scope), 400).await;
    assert_eq!(replaced, Some(lower));
    assert_eq!(
        strict_location(db, "linux-deps", lower_scope).await,
        Some(again)
    );
}
