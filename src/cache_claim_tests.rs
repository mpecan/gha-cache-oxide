//! Tests for the `eventemper` profile's upload bounds in
//! [`complete_upload`] and [`upload_under_way`]: the task-bound lookup,
//! `UPLOAD_TTL_SECONDS`, and the settled-counter claim that keeps a late
//! block off a committed entry. Fixtures come from `cache_tests.rs`.

#![allow(clippy::unwrap_used, clippy::panic, clippy::expect_used)]

use std::time::Duration;

use super::tests::{
    TestFixture, coord, count_cache_entries, count_uploads, fixture, seed_task_upload,
};
use super::*;

const HOUR: Duration = Duration::from_secs(3600);

fn params(
    bound_task: Option<i64>,
    upload_ttl: Option<Duration>,
    now_ms: i64,
) -> CompleteUploadParams<'static> {
    CompleteUploadParams {
        coord: coord(),
        now_ms,
        case_sensitive: false,
        bound_task,
        upload_ttl,
        expected_size: None,
    }
}

async fn finalize(
    fx: &TestFixture,
    p: CompleteUploadParams<'_>,
) -> Result<Upload, CompleteUploadError> {
    complete_upload(&fx.db, fx.adapter.as_ref(), p).await
}

/// Matrix siblings that both reserved the same coordinate (the
/// check-then-insert reservation lets both through) each finalise their
/// own row, whichever the database would return first.
#[tokio::test]
async fn each_sibling_finalises_its_own_row_at_a_shared_coordinate() {
    let fx = fixture().await;
    let seven = seed_task_upload(&fx, Some(7), (1, 1, 1)).await;
    let eight = seed_task_upload(&fx, Some(8), (1, 1, 1)).await;

    let got = finalize(&fx, params(Some(8), Some(HOUR), 1_000))
        .await
        .unwrap();
    assert_eq!(got.id, eight, "task 8 committed its own upload");
    assert_eq!(count_uploads(&fx.db).await, 1);

    let got = finalize(&fx, params(Some(7), Some(HOUR), 2_000))
        .await
        .unwrap();
    assert_eq!(got.id, seven, "task 7 committed its own upload");
    assert_eq!(count_uploads(&fx.db).await, 0);
    assert_eq!(
        count_cache_entries(&fx.db).await,
        1,
        "the second save replaced the first"
    );
}

/// An upload past `UPLOAD_TTL_SECONDS` is not finalised, even with every
/// block in place: it is discarded (row and folder) as not found.
#[tokio::test]
async fn an_expired_upload_is_discarded_not_finalised() {
    let fx = fixture().await;
    let id = seed_task_upload(&fx, Some(7), (1, 1, 1)).await;

    let err = finalize(&fx, params(Some(7), Some(Duration::from_secs(1)), 1_000))
        .await
        .unwrap_err();
    assert!(
        matches!(err, CompleteUploadError::UploadNotFound),
        "{err:?}"
    );
    assert_eq!(count_uploads(&fx.db).await, 0);
    assert_eq!(count_cache_entries(&fx.db).await, 0);
    let parts = format!("{id}/parts");
    assert_eq!(fx.adapter.count_files_in_folder(&parts).await.unwrap(), 0);
}

/// Just inside the bound the upload still finalises.
#[tokio::test]
async fn an_upload_inside_its_bound_finalises() {
    let fx = fixture().await;
    seed_task_upload(&fx, Some(7), (1, 1, 1)).await;
    finalize(&fx, params(Some(7), Some(Duration::from_secs(1)), 999))
        .await
        .unwrap();
    assert_eq!(count_cache_entries(&fx.db).await, 1);
}

/// Once committed, the row is gone: a block that resolved the address
/// before the commit gets `false` from its started bump and must not
/// write.
#[tokio::test]
async fn started_bump_after_commit_reports_the_row_gone() {
    let fx = fixture().await;
    let id = seed_task_upload(&fx, Some(7), (1, 1, 1)).await;
    finalize(&fx, params(Some(7), None, 1_000)).await.unwrap();
    assert!(!fx.db.increment_upload_started(id).await.unwrap());
}

/// A block admitted after validation (its started bump landed) fails
/// the commit's claim: nothing is committed, and the finalize reports
/// the upload incomplete and drops it, like the other validation
/// failures.
#[tokio::test]
async fn a_block_admitted_after_validation_stops_the_commit() {
    let fx = fixture().await;
    let id = seed_task_upload(&fx, Some(7), (1, 1, 1)).await;
    let upload = fx.db.find_upload_by_id(id).await.unwrap().unwrap();
    // Validation saw 1 == 1; then a second block is admitted.
    assert!(fx.db.increment_upload_started(id).await.unwrap());

    let spec = CommitSpec {
        coord: coord(),
        part_count: 1,
        now_ms: 1_000,
        case_sensitive: false,
        require_settled: true,
    };
    let outcome = commit_upload_tx(&fx.db, &upload, spec).await.unwrap();
    assert!(matches!(outcome, CommitTxOutcome::UploadGone));
    assert_eq!(count_cache_entries(&fx.db).await, 0, "nothing committed");

    let err = refused_claim(&fx.db, &upload).await.unwrap();
    assert!(
        matches!(
            err,
            CompleteUploadError::PartsCountMismatch {
                started: 2,
                finished: 1
            }
        ),
        "{err:?}"
    );
    assert_eq!(count_uploads(&fx.db).await, 0);
}

/// A claim refused because the row is gone (a concurrent commit or the
/// reaper) is plain not-found.
#[tokio::test]
async fn a_claim_on_a_gone_row_is_not_found() {
    let fx = fixture().await;
    let id = seed_task_upload(&fx, Some(7), (1, 1, 1)).await;
    let upload = fx.db.find_upload_by_id(id).await.unwrap().unwrap();
    fx.db.delete_upload(id).await.unwrap();
    let err = refused_claim(&fx.db, &upload).await.unwrap();
    assert!(
        matches!(err, CompleteUploadError::UploadNotFound),
        "{err:?}"
    );
}

/// `upload_under_way` reads the real clock; the seeded rows are
/// reserved at t=0 (ms), so they are past any bound used here.
#[tokio::test]
async fn an_expired_upload_is_not_under_way_and_is_discarded() {
    let fx = fixture().await;
    let id = seed_task_upload(&fx, Some(7), (1, 1, 1)).await;
    let under_way = |ttl| upload_under_way(&fx.db, fx.adapter.as_ref(), coord(), false, ttl);

    assert!(under_way(None).await.unwrap(), "no bound: any row counts");
    assert_eq!(count_uploads(&fx.db).await, 1);

    assert!(!under_way(Some(Duration::from_secs(1))).await.unwrap());
    assert_eq!(count_uploads(&fx.db).await, 0, "the expired row is gone");
    let parts = format!("{id}/parts");
    assert_eq!(fx.adapter.count_files_in_folder(&parts).await.unwrap(), 0);
}

/// Every expired row at the coordinate goes; a live one (reserved now)
/// still counts, whichever row the database returns first.
#[tokio::test]
async fn a_live_upload_behind_expired_ones_is_under_way() {
    let fx = fixture().await;
    seed_task_upload(&fx, Some(7), (0, 0, 0)).await;
    seed_task_upload(&fx, Some(8), (0, 0, 0)).await;
    assert!(
        !upload_under_way(
            &fx.db,
            fx.adapter.as_ref(),
            coord(),
            false,
            Some(Duration::from_secs(1))
        )
        .await
        .unwrap()
    );
    assert_eq!(count_uploads(&fx.db).await, 0);

    // The expired row goes in first, with the lower id, so whichever
    // order the driver scans in (insertion or primary key) it is met
    // ahead of the live one and must be skipped and discarded.
    let upload = |id, folder_name, created_at_ms, task| crate::db::entities::NewUpload {
        id,
        coord: coord(),
        folder_name,
        created_at_ms,
        task_id: Some(task),
        cache_size: None,
    };
    fx.db
        .create_upload(upload(1, "expired", 0, 10))
        .await
        .unwrap();
    let fresh = upload(2, "fresh", crate::db::id::now_ms(), 9);
    fx.db.create_upload(fresh).await.unwrap();
    assert!(
        upload_under_way(
            &fx.db,
            fx.adapter.as_ref(),
            coord(),
            false,
            Some(HOUR * 24 * 365)
        )
        .await
        .unwrap()
    );
    assert_eq!(
        count_uploads(&fx.db).await,
        1,
        "the expired row was discarded, the live one kept"
    );
    assert!(fx.db.find_upload_by_id(2).await.unwrap().is_some());
}
