//! Upload-row scenarios: the lifecycle and coordinate lookups, the
//! no-op contract on unknown ids, and the claim semantics of
//! `delete_upload` / `delete_settled_upload` / `touch_upload` /
//! `increment_upload_started` the upload and commit paths rely on. A
//! sibling submodule so `mod.rs` stays under the 700-line hard limit.

use gha_cache_oxide::db::Db;
use gha_cache_oxide::db::entities::{CacheEntryCoord, NewUpload};
use gha_cache_oxide::db::id::new_upload_id;

use super::scoped_coord;

/// End-to-end upload lifecycle: `create_upload` → `find_upload_by_id`
/// → `find_upload_by_coord` → started/finished counters diverge as
/// rounds of increments land → `delete_upload` removes the row.
/// Rolls the full set of `Db::*_upload*` helpers into one scenario
/// so a failing driver can't hide behind partial coverage.
pub async fn upload_lifecycle_round_trip(db: &dyn Db) {
    let id = new_upload_id();
    let coord = scoped_coord("scn-upload-lifecycle");
    let inserted = db
        .create_upload(NewUpload {
            id,
            coord,
            folder_name: "fldr-1",
            created_at_ms: 1_700_000_000_000,
            task_id: None,
            cache_size: None,
        })
        .await
        .unwrap();
    assert_eq!(inserted.id, id);
    assert_eq!(inserted.started_part_upload_count, 0);
    assert_eq!(inserted.finished_part_upload_count, 0);
    assert!(inserted.last_part_uploaded_at.is_none());

    let fetched = db.find_upload_by_id(id).await.unwrap().unwrap();
    assert_eq!(fetched.id, id);
    assert_eq!(fetched.folder_name, "fldr-1");

    let by_coord = db
        .find_upload_by_coord(coord, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(by_coord.id, id);

    db.increment_upload_started(id).await.unwrap();
    db.increment_upload_started(id).await.unwrap();
    db.increment_upload_finished(id, 1_700_000_500_000)
        .await
        .unwrap();

    let after = db.find_upload_by_id(id).await.unwrap().unwrap();
    assert_eq!(after.started_part_upload_count, 2);
    assert_eq!(after.finished_part_upload_count, 1);
    assert_eq!(after.last_part_uploaded_at, Some(1_700_000_500_000));

    db.delete_upload(id).await.unwrap();
    assert!(db.find_upload_by_id(id).await.unwrap().is_none());
}

/// `find_upload_by_coord`'s `WHERE` clause must discriminate on all
/// four fields independently. Flipping any one to a value not in the
/// DB must miss, even when the other three match.
pub async fn find_upload_by_coord_discriminates_each_field(db: &dyn Db) {
    let id = new_upload_id();
    let base = CacheEntryCoord {
        key: "K",
        version: "V",
        scope: "scn-upload-discrim",
        repo_id: "R",
    };
    db.create_upload(NewUpload {
        id,
        coord: base,
        folder_name: "f",
        created_at_ms: 0,
        task_id: None,
        cache_size: None,
    })
    .await
    .unwrap();

    for (label, c) in [
        ("wrong key", CacheEntryCoord { key: "X", ..base }),
        (
            "wrong version",
            CacheEntryCoord {
                version: "X",
                ..base
            },
        ),
        ("wrong scope", CacheEntryCoord { scope: "X", ..base }),
        (
            "wrong repo_id",
            CacheEntryCoord {
                repo_id: "X",
                ..base
            },
        ),
    ] {
        assert!(
            db.find_upload_by_coord(c, false).await.unwrap().is_none(),
            "should miss on {label}"
        );
    }
    assert!(
        db.find_upload_by_coord(base, false)
            .await
            .unwrap()
            .is_some()
    );
}

/// Upstream contract: the update/delete helpers silently no-op on
/// missing rows rather than raising. A driver that flipped to
/// erroring would break `touch_location_downloaded`'s fire-and-forget
/// call site in the download handler.
pub async fn update_helpers_are_noops_on_unknown_ids(db: &dyn Db) {
    assert!(
        !db.increment_upload_started(1).await.unwrap(),
        "no row to bump"
    );
    db.increment_upload_finished(1, 0).await.unwrap();
    assert!(!db.delete_upload(1).await.unwrap(), "no row to delete");
    assert!(!db.touch_upload(1, 0).await.unwrap(), "no row to touch");
    db.touch_location_downloaded("does-not-exist", 0)
        .await
        .unwrap();
}

/// `delete_upload` reports whether it removed the row — both on the
/// pool and inside a transaction — so concurrent commits of one upload
/// can tell which of them claimed it. `touch_upload` moves only
/// `lastPartUploadedAt` and reports whether the row still exists.
pub async fn upload_claim_and_touch_report_row_presence(db: &dyn Db) {
    let coord = CacheEntryCoord {
        key: "k",
        version: "v",
        scope: "scn-upload-claim",
        repo_id: "r",
    };
    let mut ids = Vec::new();
    for _ in 0..2 {
        let id = new_upload_id();
        db.create_upload(NewUpload {
            id,
            coord,
            folder_name: "f",
            created_at_ms: 1,
            task_id: None,
            cache_size: None,
        })
        .await
        .unwrap();
        ids.push(id);
    }

    assert!(db.touch_upload(ids[0], 42).await.unwrap());
    // Same value twice in one millisecond must still report the row as
    // present (MySQL counts *changed* rows unless CLIENT_FOUND_ROWS is
    // negotiated, which sqlx does) — `late_chunk` relies on it.
    assert!(db.touch_upload(ids[0], 42).await.unwrap());
    let touched = db.find_upload_by_id(ids[0]).await.unwrap().unwrap();
    assert_eq!(touched.last_part_uploaded_at, Some(42));
    assert_eq!(touched.started_part_upload_count, 0);
    assert_eq!(touched.finished_part_upload_count, 0);

    assert!(db.delete_upload(ids[0]).await.unwrap());
    assert!(!db.delete_upload(ids[0]).await.unwrap());
    assert!(!db.touch_upload(ids[0], 43).await.unwrap());

    let mut tx = db.begin().await.unwrap();
    assert!(tx.delete_upload(ids[1]).await.unwrap());
    assert!(!tx.delete_upload(ids[1]).await.unwrap());
    tx.commit().await.unwrap();
    assert!(db.find_upload_by_id(ids[1]).await.unwrap().is_none());
}

/// Every reservation gets its own 128-bit transfer token, and
/// `find_upload_by_transfer_token` resolves it byte for byte: an
/// unknown token, the numeric id as text, and the token in upper case
/// (which `MySQL`'s default collation would fold) all miss; a deleted
/// (finalised) upload's token resolves to nothing. The reserving task's
/// id round-trips, `None` included.
pub async fn transfer_token_resolves_byte_for_byte(db: &dyn Db) {
    let task = Some(9_007_199_254_740_993);
    let bound = seed_token_upload(db, "scn-token-bound", task).await;
    let unbound = seed_token_upload(db, "scn-token-unbound", None).await;

    let token = bound.transfer_token.clone().unwrap();
    assert_eq!(token.len(), 32, "{token}");
    assert!(
        token
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
    assert_ne!(Some(token.clone()), unbound.transfer_token);
    assert_eq!(bound.task_id, task);
    assert_eq!(unbound.task_id, None);

    let found = db.find_upload_by_transfer_token(&token).await.unwrap();
    let found = found.unwrap();
    assert_eq!(found.id, bound.id);
    assert_eq!(found.task_id, task);

    let misses = [
        token.to_uppercase(),
        bound.id.to_string(),
        "0".repeat(32),
        String::new(),
    ];
    for miss in misses {
        let got = db.find_upload_by_transfer_token(&miss).await.unwrap();
        assert!(got.is_none(), "{miss:?} must not resolve");
    }

    assert!(db.delete_upload(bound.id).await.unwrap());
    let gone = db.find_upload_by_transfer_token(&token).await.unwrap();
    assert!(
        gone.is_none(),
        "a finalised upload's token resolves to nothing"
    );
}

async fn seed_token_upload(
    db: &dyn Db,
    scope: &str,
    task_id: Option<i64>,
) -> gha_cache_oxide::db::entities::Upload {
    db.create_upload(NewUpload {
        id: new_upload_id(),
        coord: CacheEntryCoord {
            key: "k",
            version: "v",
            scope,
            repo_id: "r",
        },
        folder_name: "f",
        created_at_ms: 5,
        task_id,
        cache_size: None,
    })
    .await
    .unwrap()
}

/// `find_upload_by_coord_and_task` picks the caller's own row when
/// matrix siblings each reserved the same coordinate, never a
/// sibling's or an unbound one; it compares the coordinate as
/// `find_upload_by_coord` does (byte for byte under `case_sensitive`).
pub async fn coord_and_task_lookup_picks_the_callers_row(db: &dyn Db) {
    let coord = scoped_coord("scn-upload-task");
    let mut ids = Vec::new();
    for task_id in [Some(7), Some(8), None] {
        let id = new_upload_id();
        db.create_upload(NewUpload {
            id,
            coord,
            folder_name: "f",
            created_at_ms: 0,
            task_id,
            cache_size: None,
        })
        .await
        .unwrap();
        ids.push(id);
    }
    for case_sensitive in [false, true] {
        for (task, want) in [(7, ids[0]), (8, ids[1])] {
            let got = db
                .find_upload_by_coord_and_task(coord, case_sensitive, task)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(got.id, want, "task {task}, case_sensitive {case_sensitive}");
        }
        let none = db
            .find_upload_by_coord_and_task(coord, case_sensitive, 9)
            .await
            .unwrap();
        assert!(none.is_none(), "no row of task 9");
        let wrong_repo = CacheEntryCoord {
            repo_id: "other",
            ..coord
        };
        let none = db
            .find_upload_by_coord_and_task(wrong_repo, case_sensitive, 7)
            .await
            .unwrap();
        assert!(none.is_none(), "another repository's coordinate");
    }
    let folded = CacheEntryCoord {
        key: "CACHE-KEY",
        ..coord
    };
    let strict = db
        .find_upload_by_coord_and_task(folded, true, 7)
        .await
        .unwrap();
    assert!(
        strict.is_none(),
        "case_sensitive compares the key byte for byte"
    );
}

/// `increment_upload_started` reports whether the row is still there,
/// and `delete_settled_upload` deletes only while
/// `started = finished = part_count`: a block in flight, or one that
/// landed since the caller counted, refuses the claim.
pub async fn started_bump_and_settled_delete_report_the_row(db: &dyn Db) {
    let id = new_upload_id();
    db.create_upload(NewUpload {
        id,
        coord: scoped_coord("scn-upload-settled"),
        folder_name: "f",
        created_at_ms: 0,
        task_id: None,
        cache_size: None,
    })
    .await
    .unwrap();

    assert!(db.increment_upload_started(id).await.unwrap());
    let mut tx = db.begin().await.unwrap();
    assert!(
        !tx.delete_settled_upload(id, 0).await.unwrap(),
        "a block is in flight"
    );
    tx.rollback().await.unwrap();

    db.increment_upload_finished(id, 1).await.unwrap();
    let mut tx = db.begin().await.unwrap();
    assert!(
        !tx.delete_settled_upload(id, 2).await.unwrap(),
        "not the counted part count"
    );
    assert!(tx.delete_settled_upload(id, 1).await.unwrap());
    assert!(
        !tx.delete_settled_upload(id, 1).await.unwrap(),
        "already gone"
    );
    tx.commit().await.unwrap();

    assert!(db.find_upload_by_id(id).await.unwrap().is_none());
    assert!(
        !db.increment_upload_started(id).await.unwrap(),
        "a block after the claim finds no row"
    );
}

/// `create_upload` stores the `cacheSize` a first-version reservation
/// declared and every upload lookup returns it; a reservation without
/// one reads back `None`.
pub async fn reserved_cache_size_round_trips(db: &dyn Db) {
    let coord = scoped_coord("scn-upload-cache-size");
    let mut rows = Vec::new();
    for (task_id, cache_size) in [(Some(7), Some(5_000_000_000_i64)), (Some(8), None)] {
        let row = db
            .create_upload(NewUpload {
                id: new_upload_id(),
                coord,
                folder_name: "f",
                created_at_ms: 0,
                task_id,
                cache_size,
            })
            .await
            .unwrap();
        assert_eq!(row.cache_size, cache_size, "as inserted");
        rows.push(row);
    }
    let by_id = db.find_upload_by_id(rows[0].id).await.unwrap().unwrap();
    assert_eq!(by_id.cache_size, Some(5_000_000_000), "beyond 32 bits");
    let token = rows[0].transfer_token.as_deref().unwrap();
    let by_token = db.find_upload_by_transfer_token(token).await.unwrap();
    assert_eq!(by_token.unwrap().cache_size, Some(5_000_000_000));
    let by_task = db
        .find_upload_by_coord_and_task(coord, true, 8)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(by_task.cache_size, None, "no size declared");
}

fn reservation(id: i64, coord: CacheEntryCoord<'_>) -> NewUpload<'_> {
    NewUpload {
        id,
        coord,
        folder_name: "fldr-reserve",
        created_at_ms: 1_700_000_000_000,
        task_id: Some(7),
        cache_size: None,
    }
}

/// `reserve_upload` inserts only while no upload is at the coordinate:
/// a second reservation of it gets `None`, any other coordinate (each
/// field on its own, and `key` / `scope` case on the strict rule) gets
/// its own row, and once the upload is gone the coordinate is free.
pub async fn reserve_upload_refuses_a_taken_coordinate(db: &dyn Db) {
    let coord = scoped_coord("scn-reserve");
    let first = db
        .reserve_upload(reservation(new_upload_id(), coord), true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.task_id, Some(7));
    assert!(first.transfer_token.is_some());
    for case_sensitive in [true, false] {
        let again = db
            .reserve_upload(reservation(new_upload_id(), coord), case_sensitive)
            .await
            .unwrap();
        assert!(again.is_none(), "case_sensitive={case_sensitive}");
    }
    for other in [
        CacheEntryCoord {
            key: "other-key",
            ..coord
        },
        CacheEntryCoord {
            version: "v2",
            ..coord
        },
        CacheEntryCoord {
            scope: "scn-reserve-2",
            ..coord
        },
        CacheEntryCoord {
            repo_id: "43",
            ..coord
        },
        CacheEntryCoord {
            key: "CACHE-KEY",
            ..coord
        },
        CacheEntryCoord {
            scope: "SCN-RESERVE",
            ..coord
        },
    ] {
        let row = db
            .reserve_upload(reservation(new_upload_id(), other), true)
            .await
            .unwrap();
        assert!(row.is_some(), "{other:?}");
    }
    db.delete_upload(first.id).await.unwrap();
    assert!(
        db.reserve_upload(reservation(new_upload_id(), coord), true)
            .await
            .unwrap()
            .is_some()
    );
}

/// Of concurrent reservations of one coordinate exactly one inserts
/// (Eventemper spec, `V2Calls` / `V1Calls`: the others are told an
/// upload is under way).
pub async fn concurrent_reservations_insert_exactly_one(db: &dyn Db) {
    let coord = scoped_coord("scn-reserve-race");
    let ids: Vec<i64> = (0..8).map(|_| new_upload_id()).collect();
    let results = futures::future::join_all(
        ids.iter()
            .map(|id| db.reserve_upload(reservation(*id, coord), true)),
    )
    .await;
    let won: Vec<_> = results.into_iter().filter_map(Result::unwrap).collect();
    assert_eq!(won.len(), 1, "{won:?}");
    let row = db.find_upload_by_coord(coord, true).await.unwrap().unwrap();
    assert_eq!(row.id, won[0].id);
}
