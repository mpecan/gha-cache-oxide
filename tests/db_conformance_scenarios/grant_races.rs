//! Download-grant races: a lookup minting a grant while a save-again or
//! a removal of the same entry is still in flight.
//!
//! Each scenario holds a write transaction open while a second
//! connection mints a grant, so they run only where a second writer can
//! proceed (or wait for the commit) while the first is open. `SQLite`'s
//! single writer makes these races impossible (the mint waits for the
//! whole transaction), so the suite does not list them for it.

use std::time::Duration;

use gha_cache_oxide::db::Db;

use super::scoped_coord;

/// How long the open transaction stays open after the mint starts,
/// so the mint is waiting on the entry's row when the removal commits.
const HOLD: Duration = Duration::from_millis(300);

/// Seeds `loc-<scope>` and the entry for `scoped_coord(scope)`; returns
/// the entry's id.
async fn seed(db: &dyn Db, scope: &str) -> String {
    let location = format!("loc-{scope}");
    let entry = format!("entry-{scope}");
    let mut tx = db.begin().await.unwrap();
    tx.insert_storage_location(&location, &format!("folder-{scope}"), 1)
        .await
        .unwrap();
    tx.seed_cache_entry(&entry, scoped_coord(scope), 1_000, &location)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    entry
}

/// A grant minted after a save-again has revoked the entry's grants but
/// before the save commits was minted for the archive being replaced:
/// once the save commits it must not work (maintainer answer Q4: the old
/// address stops at once).
///
/// Postgres only: there the mint does not wait for the save (its
/// foreign-key check takes `FOR KEY SHARE` on the entry, which the
/// save's `FOR NO KEY UPDATE` does not block), so it reads the entry as
/// it was before the save. `MySQL`'s foreign-key check waits for the
/// save, and the mint then reads the saved entry, a grant for the new
/// archive.
pub async fn grant_minted_during_a_save_again_dies_with_it(db: &dyn Db) {
    let scope = "scn-race-save";
    let entry = seed(db, scope).await;

    let mut save = db.begin().await.unwrap();
    save.insert_storage_location("loc-scn-race-save-new", "folder-race-new", 1)
        .await
        .unwrap();
    let previous = save
        .upsert_cache_entry(scoped_coord(scope), "loc-scn-race-save-new", 2_000, true)
        .await
        .unwrap();
    assert!(previous.is_some(), "a save-again");

    let mint = db.create_download_grant(&entry, 20_000);
    let commit = async {
        tokio::time::sleep(HOLD).await;
        save.commit().await
    };
    let (minted, committed) = tokio::join!(mint, commit);
    committed.unwrap();
    let token = minted.unwrap().expect("the entry existed when minted");
    assert!(
        db.find_location_for_grant(&token, 0)
            .await
            .unwrap()
            .is_none(),
        "a grant minted for the replaced archive outlived the save"
    );
}

/// A lookup racing the removal of its entry answers a miss (`Ok(None)`)
/// or a grant that no longer works, never an error. On Postgres the
/// mint reads the entry from its snapshot, then its foreign-key check
/// waits for the removal and finds the row gone; on `MySQL` the mint's
/// locking read waits and then finds nothing.
pub async fn grant_minted_during_a_removal_is_a_miss(db: &dyn Db) {
    let scope = "scn-race-remove";
    let entry = seed(db, scope).await;

    let mut remove = db.begin().await.unwrap();
    // Deleting the location cascades to the entry.
    remove
        .delete_storage_location("loc-scn-race-remove")
        .await
        .unwrap();

    let mint = db.create_download_grant(&entry, 20_000);
    let commit = async {
        tokio::time::sleep(HOLD).await;
        remove.commit().await
    };
    let (minted, committed) = tokio::join!(mint, commit);
    committed.unwrap();
    let minted = minted.expect("a lookup racing a removal must not fail");
    if let Some(token) = minted {
        assert!(
            db.find_location_for_grant(&token, 0)
                .await
                .unwrap()
                .is_none()
        );
    }
}
