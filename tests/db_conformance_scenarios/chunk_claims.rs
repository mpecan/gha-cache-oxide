//! Chunk claims of first-version uploads (`Db::claim_upload_chunk`): a
//! commit cannot start while a chunk is in flight, a chunk cannot be
//! claimed once a commit started, a release frees only its own claim,
//! and every step reports a gone row as `false`.

use gha_cache_oxide::db::entities::NewUpload;
use gha_cache_oxide::db::id::new_upload_id;
use gha_cache_oxide::db::{ChunkClaim, Db};

use super::scoped_coord;

async fn seed_upload(db: &dyn Db, scope: &str) -> i64 {
    let id = new_upload_id();
    db.create_upload(NewUpload {
        id,
        coord: scoped_coord(scope),
        folder_name: "f",
        created_at_ms: 1,
        task_id: Some(7),
        cache_size: None,
    })
    .await
    .unwrap();
    id
}

const COMMIT: ChunkClaim<'static> = ChunkClaim::BeginCommit { now_ms: 60 };

const fn take(claim_id: &str) -> ChunkClaim<'_> {
    ChunkClaim::Take {
        now_ms: 50,
        claim_id,
    }
}

const fn release(claim_id: &str) -> ChunkClaim<'_> {
    ChunkClaim::Release { claim_id }
}

/// Two chunks in flight hold the commit off until both are released;
/// a taken claim touches `lastPartUploadedAt`; once the commit started,
/// no chunk can be claimed, and the commit may start again (a retry).
pub async fn chunk_claims_exclude_a_commit(db: &dyn Db) {
    let id = seed_upload(db, "scn-chunk-claims").await;
    assert!(db.claim_upload_chunk(id, take("excl-c1")).await.unwrap());
    assert!(db.claim_upload_chunk(id, take("excl-c2")).await.unwrap());
    let row = db.find_upload_by_id(id).await.unwrap().unwrap();
    assert_eq!(row.last_part_uploaded_at, Some(50));

    assert!(!db.claim_upload_chunk(id, COMMIT).await.unwrap());
    assert!(db.claim_upload_chunk(id, release("excl-c1")).await.unwrap());
    assert!(
        !db.claim_upload_chunk(id, COMMIT).await.unwrap(),
        "one still in flight"
    );
    assert!(db.claim_upload_chunk(id, release("excl-c2")).await.unwrap());
    assert!(
        !db.claim_upload_chunk(id, release("excl-c2")).await.unwrap(),
        "already released"
    );

    assert!(db.claim_upload_chunk(id, COMMIT).await.unwrap());
    assert!(
        !db.claim_upload_chunk(id, take("excl-c3")).await.unwrap(),
        "commit started"
    );
    let retry = ChunkClaim::BeginCommit { now_ms: 61 };
    assert!(db.claim_upload_chunk(id, retry).await.unwrap());
}

/// Releasing one claim again (a retry of a release that landed), or
/// releasing a claim that was never taken (a take reported as failed
/// that did not land), frees no other chunk's claim: the commit is
/// still refused while that chunk is in flight.
pub async fn a_release_frees_only_its_own_claim(db: &dyn Db) {
    let id = seed_upload(db, "scn-chunk-claims-own").await;
    assert!(db.claim_upload_chunk(id, take("own-c1")).await.unwrap());
    assert!(db.claim_upload_chunk(id, take("own-c2")).await.unwrap());
    assert!(db.claim_upload_chunk(id, release("own-c1")).await.unwrap());
    assert!(!db.claim_upload_chunk(id, release("own-c1")).await.unwrap());
    assert!(
        !db.claim_upload_chunk(id, release("own-never-taken"))
            .await
            .unwrap()
    );
    assert!(
        !db.claim_upload_chunk(id, COMMIT).await.unwrap(),
        "own-c2 is still in flight"
    );

    // A claim of another upload is not this upload's to release.
    let other = seed_upload(db, "scn-chunk-claims-other").await;
    assert!(
        !db.claim_upload_chunk(other, release("own-c2"))
            .await
            .unwrap()
    );
    assert!(!db.claim_upload_chunk(id, COMMIT).await.unwrap());

    assert!(db.claim_upload_chunk(id, release("own-c2")).await.unwrap());
    assert!(db.claim_upload_chunk(id, COMMIT).await.unwrap());
}

/// Every step on an unknown or deleted upload is `false`, and deleting
/// an upload with a claim held removes the claim with it.
pub async fn chunk_claims_on_a_gone_upload_are_false(db: &dyn Db) {
    let id = seed_upload(db, "scn-chunk-claims-gone").await;
    assert!(db.claim_upload_chunk(id, take("gone-held")).await.unwrap());
    assert!(db.delete_upload(id).await.unwrap());
    for claim in [take("gone-c1"), release("gone-held"), COMMIT] {
        assert!(
            !db.claim_upload_chunk(id, claim).await.unwrap(),
            "{claim:?}"
        );
    }
}

/// Many chunk claims racing one commit, none released: the commit
/// starts only if it ran before every claim (then none was taken), and
/// fails only if a claim was taken before it. So it starts exactly when
/// no claim was taken; afterwards every claim taken releases once.
pub async fn concurrent_chunk_claims_and_commit_exclude(db: &dyn Db) {
    let id = seed_upload(db, "scn-chunk-claims-race").await;
    let ids: Vec<String> = (0..8).map(|n| format!("race-{n}")).collect();
    let claims = futures::future::join_all(ids.iter().map(|c| db.claim_upload_chunk(id, take(c))));
    let (taken, committed) = tokio::join!(claims, db.claim_upload_chunk(id, COMMIT));
    let committed = committed.unwrap();
    let taken: Vec<bool> = taken.into_iter().map(Result::unwrap).collect();
    let held = taken.iter().filter(|t| **t).count();
    assert_eq!(
        committed,
        held == 0,
        "committed {committed}, {held} claims held"
    );
    for (claim_id, was_taken) in ids.iter().zip(taken) {
        assert_eq!(
            db.claim_upload_chunk(id, release(claim_id)).await.unwrap(),
            was_taken,
            "{claim_id}"
        );
    }
}
