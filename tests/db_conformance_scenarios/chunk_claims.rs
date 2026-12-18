//! Chunk claims of first-version uploads (`Db::claim_upload_chunk`): a
//! commit cannot start while a chunk is in flight, a chunk cannot be
//! claimed once a commit started, a release never goes below zero, and
//! every step reports a gone row as `false`.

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

const TAKE: ChunkClaim = ChunkClaim::Take { now_ms: 50 };
const COMMIT: ChunkClaim = ChunkClaim::BeginCommit { now_ms: 60 };

/// Two chunks in flight hold the commit off until both are released;
/// a taken claim touches `lastPartUploadedAt`; once the commit started,
/// no chunk can be claimed, and the commit may start again (a retry).
pub async fn chunk_claims_exclude_a_commit(db: &dyn Db) {
    let id = seed_upload(db, "scn-chunk-claims").await;
    assert!(db.claim_upload_chunk(id, TAKE).await.unwrap());
    assert!(db.claim_upload_chunk(id, TAKE).await.unwrap());
    let row = db.find_upload_by_id(id).await.unwrap().unwrap();
    assert_eq!(row.last_part_uploaded_at, Some(50));

    assert!(!db.claim_upload_chunk(id, COMMIT).await.unwrap());
    assert!(
        db.claim_upload_chunk(id, ChunkClaim::Release)
            .await
            .unwrap()
    );
    assert!(
        !db.claim_upload_chunk(id, COMMIT).await.unwrap(),
        "one still in flight"
    );
    assert!(
        db.claim_upload_chunk(id, ChunkClaim::Release)
            .await
            .unwrap()
    );
    assert!(
        !db.claim_upload_chunk(id, ChunkClaim::Release)
            .await
            .unwrap(),
        "never below zero"
    );

    assert!(db.claim_upload_chunk(id, COMMIT).await.unwrap());
    assert!(
        !db.claim_upload_chunk(id, TAKE).await.unwrap(),
        "commit started"
    );
    let retry = ChunkClaim::BeginCommit { now_ms: 61 };
    assert!(db.claim_upload_chunk(id, retry).await.unwrap());
}

/// Every step on an unknown or deleted upload is `false`.
pub async fn chunk_claims_on_a_gone_upload_are_false(db: &dyn Db) {
    let id = seed_upload(db, "scn-chunk-claims-gone").await;
    assert!(db.delete_upload(id).await.unwrap());
    for claim in [TAKE, ChunkClaim::Release, COMMIT] {
        assert!(
            !db.claim_upload_chunk(id, claim).await.unwrap(),
            "{claim:?}"
        );
    }
}

/// Many chunk claims racing one commit, none released: the commit
/// starts only if it ran before every claim (then none was taken), and
/// fails only if a claim was taken before it. So it starts exactly when
/// no claim was taken; afterwards the counter equals the claims taken.
pub async fn concurrent_chunk_claims_and_commit_exclude(db: &dyn Db) {
    let id = seed_upload(db, "scn-chunk-claims-race").await;
    let claims = futures::future::join_all((0..8).map(|_| db.claim_upload_chunk(id, TAKE)));
    let (taken, committed) = tokio::join!(claims, db.claim_upload_chunk(id, COMMIT));
    let committed = committed.unwrap();
    let held = taken.into_iter().map(Result::unwrap).filter(|t| *t).count();
    assert_eq!(
        committed,
        held == 0,
        "committed {committed}, {held} claims held"
    );
    for _ in 0..held {
        assert!(
            db.claim_upload_chunk(id, ChunkClaim::Release)
                .await
                .unwrap()
        );
    }
    assert!(
        !db.claim_upload_chunk(id, ChunkClaim::Release)
            .await
            .unwrap()
    );
}
