//! Tests for `claim.rs`: a chunk's claim is released however its
//! handler ends (cancelled mid-`Take`, mid-release, or dropped), and a
//! failed release is retried.

#![allow(clippy::unwrap_used, clippy::panic, clippy::expect_used)]

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::Context;
use std::time::Duration;

use tokio::sync::{Notify, oneshot};
use tokio::time::Instant;

use super::{ChunkClaimGuard, release_until_done};
use crate::db::entities::{CacheEntryCoord, NewUpload, Upload};
use crate::db::id::{new_upload_id, now_ms};
use crate::db::{ChunkClaim, Db, SqliteDb};

const TTL: Duration = Duration::from_secs(3600);

async fn db_with_upload() -> (Arc<dyn Db>, Upload) {
    let db = SqliteDb::connect_in_memory().await.unwrap();
    db.migrate().await.unwrap();
    let upload = db
        .create_upload(NewUpload {
            id: new_upload_id(),
            coord: CacheEntryCoord {
                key: "k",
                version: "v",
                scope: "refs/heads/main",
                repo_id: "42",
            },
            folder_name: "folder",
            created_at_ms: now_ms(),
            task_id: Some(7),
            cache_size: Some(4),
        })
        .await
        .unwrap();
    (Arc::new(db), upload)
}

/// Polls `fut` exactly once, then drops it: a handler cancelled at its
/// first `.await`.
fn poll_once_then_drop<F: Future>(fut: F) {
    let mut fut = pin!(fut);
    let waker = futures::task::noop_waker();
    let _ = fut.as_mut().poll(&mut Context::from_waker(&waker));
}

/// Waits until no chunk claim is held: a commit can claim the upload.
async fn wait_commit_can_start(db: &Arc<dyn Db>, id: i64) {
    for _ in 0..200 {
        let claim = ChunkClaim::BeginCommit { now_ms: now_ms() };
        if db.claim_upload_chunk(id, claim).await.unwrap() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("upload {id} kept a chunk claim");
}

/// Waits until the `Take` ran: it sets `lastPartUploadedAt`.
async fn wait_taken(db: &Arc<dyn Db>, id: i64) {
    for _ in 0..200 {
        let row = db.find_upload_by_id(id).await.unwrap().unwrap();
        if row.last_part_uploaded_at.is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the claim on upload {id} was never taken");
}

#[tokio::test]
async fn a_claim_held_blocks_the_commit_and_release_frees_it() {
    let (db, upload) = db_with_upload().await;
    let guard = ChunkClaimGuard::take(&db, &upload, TTL).await.unwrap();
    let guard = guard.expect("taken");
    let claim = ChunkClaim::BeginCommit { now_ms: now_ms() };
    assert!(!db.claim_upload_chunk(upload.id, claim).await.unwrap());
    guard.release().await;
    let claim = ChunkClaim::BeginCommit { now_ms: now_ms() };
    assert!(db.claim_upload_chunk(upload.id, claim).await.unwrap());
}

#[tokio::test]
async fn a_handler_cancelled_while_taking_still_releases_the_claim() {
    let (db, upload) = db_with_upload().await;
    poll_once_then_drop(ChunkClaimGuard::take(&db, &upload, TTL));
    // The Take ran in its own task although its caller is gone ...
    wait_taken(&db, upload.id).await;
    // ... and the guard that task built released it.
    wait_commit_can_start(&db, upload.id).await;
}

#[tokio::test]
async fn a_handler_cancelled_while_releasing_still_releases_the_claim() {
    let (db, upload) = db_with_upload().await;
    let guard = ChunkClaimGuard::take(&db, &upload, TTL).await.unwrap();
    poll_once_then_drop(guard.expect("taken").release());
    wait_commit_can_start(&db, upload.id).await;
}

#[tokio::test]
async fn a_dropped_claim_is_released() {
    let (db, upload) = db_with_upload().await;
    let guard = ChunkClaimGuard::take(&db, &upload, TTL).await.unwrap();
    drop(guard.expect("taken"));
    wait_commit_can_start(&db, upload.id).await;
}

#[tokio::test]
async fn a_claim_is_refused_once_the_commit_started() {
    let (db, upload) = db_with_upload().await;
    let claim = ChunkClaim::BeginCommit { now_ms: now_ms() };
    assert!(db.claim_upload_chunk(upload.id, claim).await.unwrap());
    let guard = ChunkClaimGuard::take(&db, &upload, TTL).await.unwrap();
    assert!(guard.is_none());
}

#[tokio::test]
async fn a_failed_release_is_retried_until_it_lands() {
    let tries = AtomicU32::new(0);
    let attempt = || {
        let n = tries.fetch_add(1, Ordering::SeqCst);
        async move {
            if n < 2 {
                Err(sqlx::Error::PoolTimedOut)
            } else {
                Ok(true)
            }
        }
    };
    let (tx, mut rx) = oneshot::channel();
    let until = Instant::now() + Duration::from_secs(60);
    assert!(release_until_done(attempt, 1, until, tx).await);
    assert_eq!(tries.load(Ordering::SeqCst), 3);
    assert!(rx.try_recv().is_ok(), "told after the first attempt");
}

/// The first attempt is reported while the retry is still held back:
/// the report cannot have waited for the retries.
#[tokio::test]
async fn the_first_attempt_is_reported_before_the_retries() {
    let tries = Arc::new(AtomicU32::new(0));
    let gate = Arc::new(Notify::new());
    let (counted, retry_gate) = (Arc::clone(&tries), Arc::clone(&gate));
    let attempt = move || {
        let n = counted.fetch_add(1, Ordering::SeqCst);
        let retry_gate = Arc::clone(&retry_gate);
        async move {
            if n < 1 {
                Err(sqlx::Error::PoolTimedOut)
            } else {
                retry_gate.notified().await;
                Ok(true)
            }
        }
    };
    let (tx, rx) = oneshot::channel();
    let until = Instant::now() + Duration::from_secs(60);
    let task = tokio::spawn(release_until_done(attempt, 1, until, tx));
    let reported = tokio::time::timeout(Duration::from_secs(5), rx).await;
    reported
        .expect("the first attempt was not reported while the retry was held back")
        .unwrap();
    assert_eq!(tries.load(Ordering::SeqCst), 1, "reported after one try");
    gate.notify_one();
    assert!(task.await.unwrap());
    assert_eq!(tries.load(Ordering::SeqCst), 2);
}

/// A `Take` reported as failed may have landed (its acknowledgement was
/// lost); releasing that claim, as the `Take` task then does, frees it.
#[tokio::test]
async fn a_take_reported_as_failed_but_landed_is_released() {
    let (db, upload) = db_with_upload().await;
    let claim_id: Arc<str> = "lost-ack".into();
    let take = ChunkClaim::Take {
        now_ms: now_ms(),
        claim_id: &claim_id,
    };
    assert!(db.claim_upload_chunk(upload.id, take).await.unwrap());
    let until = Instant::now() + TTL;
    let first = super::spawn_release(&db, upload.id, &claim_id, until);
    first.expect("a runtime").await.unwrap();
    wait_commit_can_start(&db, upload.id).await;
}

/// Releasing a `Take` that never landed frees no other chunk's claim:
/// the commit is still refused while that chunk streams.
#[tokio::test]
async fn releasing_a_take_that_never_landed_frees_no_other_claim() {
    let (db, upload) = db_with_upload().await;
    let held = ChunkClaimGuard::take(&db, &upload, TTL).await.unwrap();
    let held = held.expect("taken");
    let until = Instant::now() + TTL;
    let first = super::spawn_release(&db, upload.id, &"never-landed".into(), until);
    first.expect("a runtime").await.unwrap();
    let claim = ChunkClaim::BeginCommit { now_ms: now_ms() };
    assert!(!db.claim_upload_chunk(upload.id, claim).await.unwrap());
    held.release().await;
    let claim = ChunkClaim::BeginCommit { now_ms: now_ms() };
    assert!(db.claim_upload_chunk(upload.id, claim).await.unwrap());
}

/// A claim released twice (a retried release that had landed) frees
/// only itself, not another chunk's claim of the same upload.
#[tokio::test]
async fn a_claim_released_twice_frees_no_other_claim() {
    let (db, upload) = db_with_upload().await;
    let first = ChunkClaimGuard::take(&db, &upload, TTL).await.unwrap();
    let first = first.expect("taken");
    let second = ChunkClaimGuard::take(&db, &upload, TTL).await.unwrap();
    let second = second.expect("taken");
    let (claim_id, until) = (Arc::clone(&first.claim_id), first.until);
    first.release().await;
    let again = super::spawn_release(&db, upload.id, &claim_id, until);
    again.expect("a runtime").await.unwrap();
    let claim = ChunkClaim::BeginCommit { now_ms: now_ms() };
    assert!(!db.claim_upload_chunk(upload.id, claim).await.unwrap());
    second.release().await;
    let claim = ChunkClaim::BeginCommit { now_ms: now_ms() };
    assert!(db.claim_upload_chunk(upload.id, claim).await.unwrap());
}

#[tokio::test]
async fn a_release_failing_past_the_upload_bound_gives_up() {
    let tries = AtomicU32::new(0);
    let attempt = || {
        tries.fetch_add(1, Ordering::SeqCst);
        async { Err::<bool, _>(sqlx::Error::PoolTimedOut) }
    };
    let (tx, _rx) = oneshot::channel();
    let until = Instant::now() + Duration::from_millis(200);
    assert!(!release_until_done(attempt, 1, until, tx).await);
    assert!(
        tries.load(Ordering::SeqCst) >= 2,
        "retried before giving up"
    );
}

#[tokio::test]
async fn the_bound_ends_at_the_uploads_ttl() {
    let (_, mut upload) = db_with_upload().await;
    upload.created_at = 1_000_000;
    let before = Instant::now();
    let end = super::bound_end(&upload, Duration::from_secs(10), 1_004_000);
    let left = end.duration_since(before);
    let slack = Duration::from_millis(100);
    assert!(left <= Duration::from_secs(6) + slack, "{left:?}");
    assert!(left + slack >= Duration::from_secs(6), "{left:?}");
    let past = super::bound_end(&upload, Duration::from_secs(1), 9_000_000);
    assert!(past.duration_since(before) < slack);
}
