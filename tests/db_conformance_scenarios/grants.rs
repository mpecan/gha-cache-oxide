//! Download-grant scenarios (`download_grants`, the `eventemper`
//! profile's per-lookup download addresses): mint, resolve while live,
//! refuse once expired, revoke on a save-again, cascade on removal,
//! reap. The races with a concurrent save or removal are in
//! `grant_races.rs`.
//!
//! Every grant here expires at or after `10_000` except the reaper
//! scenario's, so `run_conformance_suite` (one `Db` for every
//! scenario) can count what the reaper deletes exactly.

use gha_cache_oxide::db::Db;
use gha_cache_oxide::db::entities::{CacheEntryCoord, CacheEntryFilter};

use super::scoped_coord;

/// Seeds a location and an entry in `scope`; returns the entry's id
/// (`entry-<scope>`) and the location's (`loc-<scope>`).
async fn seed_entry(db: &dyn Db, scope: &str) -> (String, String) {
    let entry = format!("entry-{scope}");
    let location = format!("loc-{scope}");
    let mut tx = db.begin().await.unwrap();
    tx.insert_storage_location(&location, &format!("folder-{scope}"), 1)
        .await
        .unwrap();
    tx.seed_cache_entry(&entry, scoped_coord(scope), 1_000, &location)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    (entry, location)
}

/// A grant resolves to its entry's location while `expiresAt` is after
/// now, and not at or after it; each mint is a distinct 128-bit token;
/// an unknown token, or one differing only in letter case, resolves to
/// nothing.
pub async fn download_grant_resolves_until_it_expires(db: &dyn Db) {
    let (entry, location) = seed_entry(db, "scn-grant-live").await;
    let first = db
        .create_download_grant(&entry, 20_000)
        .await
        .unwrap()
        .unwrap();
    let second = db
        .create_download_grant(&entry, 20_000)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(first, second, "two lookups, two addresses");
    for token in [&first, &second] {
        assert_eq!(token.len(), 32, "{token}");
        assert!(
            token
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
    }

    let live = db.find_location_for_grant(&first, 19_999).await.unwrap();
    assert_eq!(live.unwrap().id, location);
    assert!(
        db.find_location_for_grant(&first, 20_000)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        db.find_location_for_grant(&first, 30_000)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        db.find_location_for_grant("0".repeat(32).as_str(), 0)
            .await
            .unwrap()
            .is_none()
    );
    let upper = first.to_ascii_uppercase();
    if upper != first {
        assert!(
            db.find_location_for_grant(&upper, 0)
                .await
                .unwrap()
                .is_none(),
            "the token compares byte for byte"
        );
    }
}

/// No grant is minted for an entry that does not exist.
pub async fn download_grant_for_a_missing_entry_is_none(db: &dyn Db) {
    let none = db
        .create_download_grant("no-such-entry", 20_000)
        .await
        .unwrap();
    assert!(none.is_none());
}

/// Saving again keeps the entry's id but revokes every grant handed out
/// for the replaced archive; a grant minted after the save serves the
/// new location.
pub async fn download_grants_are_revoked_when_the_entry_is_replaced(db: &dyn Db) {
    let coord = scoped_coord("scn-grant-replace");
    let mut tx = db.begin().await.unwrap();
    tx.insert_storage_location("loc-grant-old", "folder-grant-old", 1)
        .await
        .unwrap();
    tx.upsert_cache_entry(coord, "loc-grant-old", 1_000, true)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let entry = find_entry_id(db, coord).await;
    let old = db
        .create_download_grant(&entry, 20_000)
        .await
        .unwrap()
        .unwrap();

    let mut tx = db.begin().await.unwrap();
    tx.insert_storage_location("loc-grant-new", "folder-grant-new", 1)
        .await
        .unwrap();
    let previous = tx
        .upsert_cache_entry(coord, "loc-grant-new", 2_000, true)
        .await
        .unwrap();
    tx.delete_storage_location(&previous.unwrap().id)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(find_entry_id(db, coord).await, entry, "the id is kept");

    assert!(
        db.find_location_for_grant(&old, 0).await.unwrap().is_none(),
        "the old address stops at once"
    );
    let new = db
        .create_download_grant(&entry, 20_000)
        .await
        .unwrap()
        .unwrap();
    let loc = db.find_location_for_grant(&new, 0).await.unwrap().unwrap();
    assert_eq!(loc.id, "loc-grant-new");
}

/// Removing an entry removes its grants: deleting the entry, and
/// deleting its storage location (which cascades to the entry).
pub async fn download_grants_go_with_their_entry(db: &dyn Db) {
    let (entry, _) = seed_entry(db, "scn-grant-del-entry").await;
    let by_entry = db
        .create_download_grant(&entry, 20_000)
        .await
        .unwrap()
        .unwrap();
    let filter = CacheEntryFilter {
        scope: Some("scn-grant-del-entry"),
        ..CacheEntryFilter::default()
    };
    assert_eq!(db.delete_cache_entries_by_filter(filter).await.unwrap(), 1);
    assert!(
        db.find_location_for_grant(&by_entry, 0)
            .await
            .unwrap()
            .is_none()
    );

    let (entry, location) = seed_entry(db, "scn-grant-del-loc").await;
    let by_location = db
        .create_download_grant(&entry, 20_000)
        .await
        .unwrap()
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    tx.delete_storage_location(&location).await.unwrap();
    tx.commit().await.unwrap();
    assert!(
        db.find_location_for_grant(&by_location, 0)
            .await
            .unwrap()
            .is_none()
    );
    // Nothing is left for either entry, expired or not.
    assert!(
        db.create_download_grant(&entry, 20_000)
            .await
            .unwrap()
            .is_none()
    );
}

/// The reaper deletes the grants expired at `now` (at or before it) and
/// keeps the live ones.
pub async fn delete_expired_download_grants_reaps_only_expired(db: &dyn Db) {
    let (entry, location) = seed_entry(db, "scn-grant-reap").await;
    let gone_early = db.create_download_grant(&entry, 1).await.unwrap().unwrap();
    let gone_at_now = db.create_download_grant(&entry, 5).await.unwrap().unwrap();
    let kept = db
        .create_download_grant(&entry, 10_000)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(db.delete_expired_download_grants(5).await.unwrap(), 2);
    for token in [&gone_early, &gone_at_now] {
        // Even read at a time before its expiry, the row is gone.
        assert!(
            db.find_location_for_grant(token, 0)
                .await
                .unwrap()
                .is_none()
        );
    }
    let loc = db.find_location_for_grant(&kept, 5).await.unwrap().unwrap();
    assert_eq!(loc.id, location);
    assert_eq!(db.delete_expired_download_grants(5).await.unwrap(), 0);
}

async fn find_entry_id(db: &dyn Db, coord: CacheEntryCoord<'_>) -> String {
    let rows = db
        .list_cache_entries(Some(coord.scope), Some(coord.repo_id), 10, 0)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "one entry per coordinate");
    rows[0].id.clone()
}
