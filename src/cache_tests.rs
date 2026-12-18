//! Tests for [`complete_upload`]. Attached via `#[path]` from cache.rs
//! so both production code and tests stay well under the 500-line soft
//! limit. Each test drives the real schema + a temp-dir filesystem
//! adapter to exercise the DB/storage interaction end-to-end.

#![allow(clippy::unwrap_used, clippy::panic, clippy::expect_used)]

use std::sync::Arc;

use tempfile::TempDir;
use tokio::io::AsyncWriteExt;

use super::*;
use crate::db::SqliteDb;
use crate::db::entities::{CacheEntryCoord, NewUpload};
use crate::db::id::new_upload_id;
use crate::storage::FilesystemAdapter;

pub(super) struct TestFixture {
    pub(super) db: SqliteDb,
    pub(super) adapter: Arc<FilesystemAdapter>,
    pub(super) tmp: TempDir,
}

pub(super) async fn fixture() -> TestFixture {
    let tmp = TempDir::new().unwrap();
    let db = SqliteDb::connect_in_memory().await.unwrap();
    db.migrate().await.unwrap();
    let adapter = Arc::new(FilesystemAdapter::new(tmp.path()).unwrap());
    TestFixture { db, adapter, tmp }
}

pub(super) fn coord<'a>() -> CacheEntryCoord<'a> {
    CacheEntryCoord {
        key: "build-cache",
        version: "v1",
        scope: "refs/heads/main",
        repo_id: "42",
    }
}

/// Seeds an upload row + drops `parts_on_disk` empty files at
/// `<folder>/parts/{i}` so the disk-count check sees the expected
/// number. Returns the upload id.
pub(super) async fn seed_upload(
    fx: &TestFixture,
    started: i64,
    finished: i64,
    parts_on_disk: usize,
) -> i64 {
    seed_task_upload(fx, None, (started, finished, parts_on_disk)).await
}

/// [`seed_upload`] with the reserving task's id; `counts` is
/// `(started, finished, parts_on_disk)`.
pub(super) async fn seed_task_upload(
    fx: &TestFixture,
    task_id: Option<i64>,
    (started, finished, parts_on_disk): (i64, i64, usize),
) -> i64 {
    let id = new_upload_id();
    let folder = id.to_string();
    fx.db
        .create_upload(NewUpload {
            id,
            coord: coord(),
            folder_name: &folder,
            created_at_ms: 0,
            task_id,
            cache_size: None,
        })
        .await
        .unwrap();
    // Bring the counters up to the requested values via the existing
    // increment helpers so the fixture matches real post-upload state.
    for _ in 0..started {
        fx.db.increment_upload_started(id).await.unwrap();
    }
    for _ in 0..finished {
        fx.db.increment_upload_finished(id, 0).await.unwrap();
    }
    // Drop empty files at <folder>/parts/{i} on disk. Bypass the
    // adapter here; we want a raw directory structure without feeding
    // streams through the public API.
    let parts_dir = fx.tmp.path().join(&folder).join("parts");
    tokio::fs::create_dir_all(&parts_dir).await.unwrap();
    for i in 0..parts_on_disk {
        let path = parts_dir.join(i.to_string());
        let mut f = tokio::fs::File::create(&path).await.unwrap();
        f.write_all(b"x").await.unwrap();
    }
    id
}

pub(super) async fn count_uploads(db: &SqliteDb) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM uploads")
        .fetch_one(db.as_sqlite_pool().expect("SQLite test harness"))
        .await
        .unwrap()
}

pub(super) async fn count_storage_locations(db: &SqliteDb) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM storage_locations")
        .fetch_one(db.as_sqlite_pool().expect("SQLite test harness"))
        .await
        .unwrap()
}

pub(super) async fn count_cache_entries(db: &SqliteDb) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM cache_entries")
        .fetch_one(db.as_sqlite_pool().expect("SQLite test harness"))
        .await
        .unwrap()
}

#[tokio::test]
async fn happy_path_commits_entry_and_removes_upload() {
    let fx = fixture().await;
    let id = seed_upload(&fx, 2, 2, 2).await;

    let upload = complete_upload(
        &fx.db,
        fx.adapter.as_ref(),
        CompleteUploadParams {
            coord: coord(),
            now_ms: 1_000,
            case_sensitive: false,
            bound_task: None,
            upload_ttl: None,
            expected_size: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(upload.id, id);
    assert_eq!(count_uploads(&fx.db).await, 0, "uploads row should be gone");
    assert_eq!(count_cache_entries(&fx.db).await, 1);
    assert_eq!(count_storage_locations(&fx.db).await, 1);
}

#[tokio::test]
async fn missing_upload_returns_not_found_without_mutating_state() {
    let fx = fixture().await;

    let err = complete_upload(
        &fx.db,
        fx.adapter.as_ref(),
        CompleteUploadParams {
            coord: coord(),
            now_ms: 0,
            case_sensitive: false,
            bound_task: None,
            upload_ttl: None,
            expected_size: None,
        },
    )
    .await
    .unwrap_err();

    assert!(matches!(err, CompleteUploadError::UploadNotFound));
    assert_eq!(count_storage_locations(&fx.db).await, 0);
    assert_eq!(count_cache_entries(&fx.db).await, 0);
}

#[tokio::test]
async fn no_parts_uploaded_deletes_row_and_returns_error() {
    let fx = fixture().await;
    let _id = seed_upload(&fx, 0, 0, 0).await;

    let err = complete_upload(
        &fx.db,
        fx.adapter.as_ref(),
        CompleteUploadParams {
            coord: coord(),
            now_ms: 0,
            case_sensitive: false,
            bound_task: None,
            upload_ttl: None,
            expected_size: None,
        },
    )
    .await
    .unwrap_err();

    assert!(matches!(err, CompleteUploadError::NoPartsUploaded));
    assert_eq!(count_uploads(&fx.db).await, 0);
    assert_eq!(count_cache_entries(&fx.db).await, 0);
}

#[tokio::test]
async fn started_finished_mismatch_deletes_row_and_returns_error() {
    let fx = fixture().await;
    let _id = seed_upload(&fx, 2, 1, 1).await;

    let err = complete_upload(
        &fx.db,
        fx.adapter.as_ref(),
        CompleteUploadParams {
            coord: coord(),
            now_ms: 0,
            case_sensitive: false,
            bound_task: None,
            upload_ttl: None,
            expected_size: None,
        },
    )
    .await
    .unwrap_err();

    match err {
        CompleteUploadError::PartsCountMismatch { started, finished } => {
            assert_eq!(started, 2);
            assert_eq!(finished, 1);
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(count_uploads(&fx.db).await, 0);
    assert_eq!(count_cache_entries(&fx.db).await, 0);
}

#[tokio::test]
async fn disk_count_mismatch_deletes_row_and_returns_error() {
    let fx = fixture().await;
    // DB thinks 2 parts uploaded; only 1 on disk.
    let _id = seed_upload(&fx, 2, 2, 1).await;

    let err = complete_upload(
        &fx.db,
        fx.adapter.as_ref(),
        CompleteUploadParams {
            coord: coord(),
            now_ms: 0,
            case_sensitive: false,
            bound_task: None,
            upload_ttl: None,
            expected_size: None,
        },
    )
    .await
    .unwrap_err();

    match err {
        CompleteUploadError::DiskCountMismatch { db, disk } => {
            assert_eq!(db, 2);
            assert_eq!(disk, 1);
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(count_uploads(&fx.db).await, 0);
}

#[tokio::test]
async fn overwriting_existing_entry_deletes_previous_location_row() {
    let fx = fixture().await;

    // Seed an existing cache_entry + storage_location at the same coord
    // so the upsert takes the update path.
    let mut tx = fx.db.begin().await.unwrap();
    tx.insert_storage_location("old-loc", "old-folder", 1)
        .await
        .unwrap();
    let _ = tx
        .upsert_cache_entry(coord(), "old-loc", 500, false)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    tokio::fs::create_dir_all(fx.tmp.path().join("old-folder").join("parts"))
        .await
        .unwrap();

    assert_eq!(count_storage_locations(&fx.db).await, 1);
    assert_eq!(count_cache_entries(&fx.db).await, 1);

    // Now the fresh upload.
    let _ = seed_upload(&fx, 1, 1, 1).await;

    let _ = complete_upload(
        &fx.db,
        fx.adapter.as_ref(),
        CompleteUploadParams {
            coord: coord(),
            now_ms: 1_000,
            case_sensitive: false,
            bound_task: None,
            upload_ttl: None,
            expected_size: None,
        },
    )
    .await
    .unwrap();

    // Only one cache_entry (updated), only one storage_location (new),
    // uploads gone.
    assert_eq!(count_cache_entries(&fx.db).await, 1);
    assert_eq!(count_storage_locations(&fx.db).await, 1);
    assert_eq!(count_uploads(&fx.db).await, 0);

    // The cache_entry row points at the NEW location, not old-loc.
    let loc_id: String = sqlx::query_scalar("SELECT locationId FROM cache_entries WHERE key = ?")
        .bind("build-cache")
        .fetch_one(fx.db.as_sqlite_pool().expect("SQLite test harness"))
        .await
        .unwrap();
    assert_ne!(loc_id, "old-loc");
}

#[tokio::test]
async fn overwriting_existing_entry_deletes_previous_folder_from_storage() {
    let fx = fixture().await;

    // Same setup as the previous test, but inspect the filesystem
    // afterwards. The old folder must be gone.
    let mut tx = fx.db.begin().await.unwrap();
    tx.insert_storage_location("old-loc", "old-folder", 1)
        .await
        .unwrap();
    let _ = tx
        .upsert_cache_entry(coord(), "old-loc", 500, false)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    // Put a sentinel file inside old-folder/parts to prove delete_folder ran.
    let old_parts = fx.tmp.path().join("old-folder").join("parts");
    tokio::fs::create_dir_all(&old_parts).await.unwrap();
    tokio::fs::File::create(old_parts.join("0"))
        .await
        .unwrap()
        .write_all(b"sentinel")
        .await
        .unwrap();
    assert!(old_parts.join("0").exists());

    let _ = seed_upload(&fx, 1, 1, 1).await;
    let _ = complete_upload(
        &fx.db,
        fx.adapter.as_ref(),
        CompleteUploadParams {
            coord: coord(),
            now_ms: 1_000,
            case_sensitive: false,
            bound_task: None,
            upload_ttl: None,
            expected_size: None,
        },
    )
    .await
    .unwrap();

    assert!(
        !old_parts.join("0").exists(),
        "the old upload's folder should be deleted from storage"
    );
}

/// Two overlapping finalizes of one upload (a client retry): only the
/// one that claims the `uploads` row commits; the other is
/// `UploadNotFound` and must not delete the winner's blobs. Before the
/// claim both "succeeded" and the second deleted the shared folder as
/// "superseded".
#[tokio::test]
async fn concurrent_finalize_commits_once_and_keeps_blobs() {
    let fx = fixture().await;
    let id = seed_upload(&fx, 2, 2, 2).await;
    let params = || CompleteUploadParams {
        coord: coord(),
        now_ms: 1_000,
        case_sensitive: false,
        bound_task: None,
        upload_ttl: None,
        expected_size: None,
    };

    let (a, b) = tokio::join!(
        complete_upload(&fx.db, fx.adapter.as_ref(), params()),
        complete_upload(&fx.db, fx.adapter.as_ref(), params()),
    );
    let oks = [&a, &b].iter().filter(|r| r.is_ok()).count();
    assert_eq!(oks, 1, "exactly one finalize wins: {a:?} / {b:?}");
    assert!(
        [&a, &b]
            .iter()
            .any(|r| matches!(r, Err(CompleteUploadError::UploadNotFound))),
        "the loser reports UploadNotFound: {a:?} / {b:?}"
    );
    assert_eq!(count_cache_entries(&fx.db).await, 1);
    assert_eq!(count_storage_locations(&fx.db).await, 1);
    let parts = format!("{id}/parts");
    assert_eq!(fx.adapter.count_files_in_folder(&parts).await.unwrap(), 2);
}

/// A task finalises only the upload it reserved: a sibling task gets
/// `UploadNotFound` and leaves the upload intact for its own task,
/// which then commits it.
#[tokio::test]
async fn bound_task_finalises_only_its_own_upload() {
    let fx = fixture().await;
    seed_task_upload(&fx, Some(7), (1, 1, 1)).await;
    let params = |bound_task| CompleteUploadParams {
        coord: coord(),
        now_ms: 1_000,
        case_sensitive: false,
        bound_task,
        upload_ttl: None,
        expected_size: None,
    };

    let err = complete_upload(&fx.db, fx.adapter.as_ref(), params(Some(8)))
        .await
        .unwrap_err();
    assert!(
        matches!(err, CompleteUploadError::UploadNotFound),
        "{err:?}"
    );
    assert_eq!(count_uploads(&fx.db).await, 1, "sibling leaves it alone");
    assert_eq!(count_cache_entries(&fx.db).await, 0);

    complete_upload(&fx.db, fx.adapter.as_ref(), params(Some(7)))
        .await
        .unwrap();
    assert_eq!(count_cache_entries(&fx.db).await, 1);
}

/// A bound caller never finalises an upload reserved without a task.
#[tokio::test]
async fn bound_task_refuses_an_unbound_upload() {
    let fx = fixture().await;
    seed_upload(&fx, 1, 1, 1).await;
    let err = complete_upload(
        &fx.db,
        fx.adapter.as_ref(),
        CompleteUploadParams {
            coord: coord(),
            now_ms: 1_000,
            case_sensitive: false,
            bound_task: Some(7),
            upload_ttl: None,
            expected_size: None,
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, CompleteUploadError::UploadNotFound),
        "{err:?}"
    );
    assert_eq!(count_uploads(&fx.db).await, 1);
}
