//! Commit path for byte-range ("chunked") uploads — the Forgejo runner
//! v1 cache dialect (`PATCH /_apis/artifactcache/caches/:id` with
//! `Content-Range`).
//!
//! Each `PATCH` streams its body to `<folder>/chunks/<start>`, where
//! `<start>` is the chunk's byte offset as 16 lowercase hex digits
//! (the widest `u64`), so a name-sorted listing is offset-ordered —
//! the same naming act's `Storage.tempName` uses. Chunks can therefore
//! arrive in parallel and out of order with no coordination.
//!
//! On commit we list the chunks, prove they tile `[0, size)` exactly,
//! server-side copy them into the `<folder>/parts/<i>` layout every
//! other code path (lazy merge, parts streaming, cleanup) already
//! understands, and then run the same commit transaction as the v2
//! path. Unlike act — which concatenates whatever it finds and only
//! checks the total — gaps and overlaps are rejected, since either
//! would silently corrupt the archive.

use futures::{StreamExt, TryStreamExt};

use super::{CommitSpec, CommitTxOutcome, commit_upload_tx, delete_superseded_folder};
use crate::db::Db;
use crate::db::entities::{CacheEntryCoord, Upload};
use crate::storage::{ObjectInfo, StorageAdapter, StorageError};

/// Hex width of a chunk object name. 16 digits cover all of `u64`, so
/// lexicographic order equals numeric order.
const CHUNK_NAME_WIDTH: usize = 16;

/// Server-side copies in flight per commit. ~500 MB caches in 32 MiB
/// chunks are ~16 copies; 8 keeps commit latency low without
/// hammering the backend.
const COPY_CONCURRENCY: usize = 8;

/// Object name for the chunk starting at `start` inside `folder`.
pub fn chunk_object_name(folder: &str, start: u64) -> String {
    format!("{folder}/chunks/{start:0CHUNK_NAME_WIDTH$x}")
}

/// Errors returned by [`complete_chunked_upload`]. The layout variants
/// are client-caused and leave the upload (row + blobs) deleted.
#[derive(Debug, thiserror::Error)]
pub enum ChunkedCommitError {
    /// The upload was consumed concurrently (another commit of the same
    /// id — typically a client retry — or `cleanup:uploads`).
    #[error("upload no longer exists")]
    UploadGone,

    #[error("{0} chunks exceed the partCount column")]
    TooManyChunks(usize),

    #[error("no chunks have been uploaded")]
    NoChunks,

    #[error("unexpected object {0:?} in chunk folder")]
    BadChunkName(String),

    #[error("chunk layout broken at offset {expected}: next chunk starts at {found}")]
    Discontiguous { expected: u64, found: u64 },

    #[error("uploaded {actual} bytes but commit declared {expected}")]
    SizeMismatch { expected: u64, actual: u64 },

    #[error("db error: {0}")]
    Db(#[from] sqlx::Error),

    #[error("storage error: {0}")]
    Storage(#[from] StorageError),
}

impl ChunkedCommitError {
    /// True for failures caused by what the client uploaded (as
    /// opposed to infrastructure errors).
    pub const fn is_client_error(&self) -> bool {
        matches!(
            self,
            Self::NoChunks
                | Self::TooManyChunks(_)
                | Self::BadChunkName(_)
                | Self::Discontiguous { .. }
                | Self::SizeMismatch { .. }
        )
    }
}

/// Checks that name-sorted `chunks` tile `[0, total)` with no gaps or
/// overlaps, and that `total == expected_size` when a size is given.
/// Returns `total`.
///
/// # Errors
/// Returns the layout-class [`ChunkedCommitError`] variant that
/// describes the first problem found.
pub fn validate_chunk_layout(
    chunks: &[ObjectInfo],
    expected_size: Option<u64>,
) -> Result<u64, ChunkedCommitError> {
    if chunks.is_empty() {
        return Err(ChunkedCommitError::NoChunks);
    }
    let mut offset: u64 = 0;
    for chunk in chunks {
        let start = parse_chunk_name(&chunk.name)
            .ok_or_else(|| ChunkedCommitError::BadChunkName(chunk.name.clone()))?;
        if start != offset {
            return Err(ChunkedCommitError::Discontiguous {
                expected: offset,
                found: start,
            });
        }
        offset = offset.saturating_add(chunk.size);
    }
    match expected_size {
        Some(expected) if expected != offset => Err(ChunkedCommitError::SizeMismatch {
            expected,
            actual: offset,
        }),
        _ => Ok(offset),
    }
}

fn parse_chunk_name(name: &str) -> Option<u64> {
    if name.len() != CHUNK_NAME_WIDTH {
        return None;
    }
    u64::from_str_radix(name, 16).ok()
}

/// A committed chunked upload.
#[derive(Debug)]
pub struct CommittedUpload {
    /// Size in bytes of the committed archive.
    pub size: u64,
    /// `storage_locations.id` the entry now points at (for a follow-up
    /// background merge).
    pub location_id: String,
}

/// How [`complete_chunked_upload`] commits.
#[derive(Debug, Clone, Copy)]
pub struct ChunkedCommit {
    /// The size the client declared on commit; `None` skips the size
    /// check (act does the same for old clients that don't send one).
    pub expected_size: Option<u64>,
    pub now_ms: i64,
    /// Match the entry the commit replaces by `key` and `scope` byte
    /// for byte (`eventemper` profile). The Forgejo dialect serves the
    /// `github` profile, whose matching keeps each driver's own
    /// comparison, so it passes `false`.
    pub case_sensitive: bool,
}

/// Validates the uploaded chunks of `upload`, rewrites them into the
/// `parts/<i>` layout, and commits the upload as a cache entry.
///
/// # Errors
/// Layout failures delete the upload row and its folder before
/// returning; `Db` / `Storage` errors leave state as-is for the
/// stale-upload cleanup task.
pub async fn complete_chunked_upload(
    db: &dyn Db,
    adapter: &dyn StorageAdapter,
    upload: &Upload,
    commit: ChunkedCommit,
) -> Result<CommittedUpload, ChunkedCommitError> {
    let ChunkedCommit {
        expected_size,
        now_ms,
        case_sensitive,
    } = commit;
    // Refresh `lastPartUploadedAt` so `cleanup:uploads` leaves the
    // upload alone while the (possibly slow, on S3) copies run.
    if !db.touch_upload(upload.id, now_ms).await? {
        return Err(ChunkedCommitError::UploadGone);
    }
    let chunks_folder = format!("{}/chunks", upload.folder_name);
    let chunks = match adapter.list_folder(&chunks_folder).await {
        Ok(c) => c,
        Err(e) => return Err(storage_or_gone(db, upload, e).await),
    };
    let layout = validate_chunk_layout(&chunks, expected_size).and_then(|total| {
        let n = i64::try_from(chunks.len())
            .map_err(|_| ChunkedCommitError::TooManyChunks(chunks.len()))?;
        Ok((total, n))
    });
    let (total, part_count) = match layout {
        Ok(v) => v,
        Err(e) => return Err(discard_upload(db, adapter, upload, e).await),
    };

    copy_and_check(db, adapter, upload, &chunks, total).await?;

    let coord = CacheEntryCoord {
        key: &upload.key,
        version: &upload.version,
        scope: &upload.scope,
        repo_id: &upload.repo_id,
    };
    let spec = CommitSpec {
        coord,
        part_count,
        now_ms,
        case_sensitive,
        require_settled: false,
    };
    let outcome = commit_upload_tx(db, upload, spec).await?;
    let CommitTxOutcome::Committed {
        location_id,
        previous,
    } = outcome
    else {
        // A concurrent commit won. The parts/* we just copied are
        // byte-identical overwrites of what it committed, so there is
        // nothing to undo — and the folder must not be touched.
        return Err(ChunkedCommitError::UploadGone);
    };
    delete_superseded_folder(adapter, previous, &upload.folder_name).await;

    // The chunk objects are now duplicates of parts/*. Leaving them is
    // harmless (the whole folder goes when the location is reaped), so
    // a failure here is logged, not surfaced.
    if let Err(e) = adapter.delete_folder(&chunks_folder).await {
        tracing::warn!(error = %e, folder = chunks_folder, "failed to delete committed chunks");
    }
    Ok(CommittedUpload {
        size: total,
        location_id,
    })
}

/// Copies the validated `chunks` into `parts/<i>` and checks the copies.
/// A chunk sent again while the commit ran may have been copied in place
/// of the one validated; such an upload is discarded rather than
/// committed with bytes nobody checked.
async fn copy_and_check(
    db: &dyn Db,
    adapter: &dyn StorageAdapter,
    upload: &Upload,
    chunks: &[ObjectInfo],
    total: u64,
) -> Result<(), ChunkedCommitError> {
    if let Err(e) = copy_chunks_to_parts(adapter, &upload.folder_name, chunks).await {
        return Err(storage_or_gone(db, upload, e).await);
    }
    let parts = match adapter
        .list_folder(&format!("{}/parts", upload.folder_name))
        .await
    {
        Ok(p) => p,
        Err(e) => return Err(storage_or_gone(db, upload, e).await),
    };
    match check_copied_parts(chunks, &parts, total) {
        Ok(()) => Ok(()),
        Err(e) => Err(discard_upload(db, adapter, upload, e).await),
    }
}

/// Checks that `parts/<i>` holds exactly as many bytes as the `i`th
/// validated chunk, so the archive committed is the one whose layout
/// was proven. A mismatch is reported as [`ChunkedCommitError::SizeMismatch`]
/// of the validated `total` against the bytes the parts hold.
fn check_copied_parts(
    chunks: &[ObjectInfo],
    parts: &[ObjectInfo],
    total: u64,
) -> Result<(), ChunkedCommitError> {
    let copied = |i: usize| {
        let name = i.to_string();
        parts.iter().find(|p| p.name == name).map(|p| p.size)
    };
    let intact = chunks
        .iter()
        .enumerate()
        .all(|(i, c)| copied(i) == Some(c.size));
    if intact {
        return Ok(());
    }
    let actual = (0..chunks.len())
        .filter_map(copied)
        .fold(0_u64, u64::saturating_add);
    Err(ChunkedCommitError::SizeMismatch {
        expected: total,
        actual,
    })
}

async fn copy_chunks_to_parts(
    adapter: &dyn StorageAdapter,
    folder: &str,
    chunks: &[ObjectInfo],
) -> Result<(), StorageError> {
    // Owned pairs: a closure borrowing `chunks` trips the higher-ranked
    // lifetime check on the `Send` future the handler must return.
    let pairs: Vec<(String, String)> = chunks
        .iter()
        .enumerate()
        .map(|(i, c)| {
            (
                format!("{folder}/chunks/{}", c.name),
                format!("{folder}/parts/{i}"),
            )
        })
        .collect();
    futures::stream::iter(pairs)
        .map(|(from, to)| async move { adapter.copy(&from, &to).await })
        .buffer_unordered(COPY_CONCURRENCY)
        .try_collect::<()>()
        .await
}

/// A storage error while listing / copying is usually a concurrent
/// commit of the same upload having deleted `chunks/` under us (the
/// data is safe — it committed). Report that as [`UploadGone`] (404)
/// rather than a 500 that tells the client its save failed.
///
/// [`UploadGone`]: ChunkedCommitError::UploadGone
async fn storage_or_gone(db: &dyn Db, upload: &Upload, err: StorageError) -> ChunkedCommitError {
    match db.find_upload_by_id(upload.id).await {
        Ok(None) => ChunkedCommitError::UploadGone,
        Ok(Some(_)) => err.into(),
        Err(e) => e.into(),
    }
}

/// Rejects the upload: deletes its row and, only if that delete is what
/// removed the row, its folder. When the row was already gone a
/// concurrent commit owns the folder (it may be a live entry now), so
/// the caller gets [`ChunkedCommitError::UploadGone`] instead of `err`.
async fn discard_upload(
    db: &dyn Db,
    adapter: &dyn StorageAdapter,
    upload: &Upload,
    err: ChunkedCommitError,
) -> ChunkedCommitError {
    match db.delete_upload(upload.id).await {
        Ok(true) => {}
        Ok(false) => return ChunkedCommitError::UploadGone,
        Err(e) => return e.into(),
    }
    if let Err(e) = adapter.delete_folder(&upload.folder_name).await {
        tracing::warn!(
            error = %e,
            folder = upload.folder_name,
            "failed to delete rejected chunked upload; its blobs are orphaned",
        );
    }
    err
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn chunk(start: u64, size: u64) -> ObjectInfo {
        ObjectInfo {
            name: format!("{start:016x}"),
            size,
        }
    }

    #[test]
    fn chunk_names_are_fixed_width_hex() {
        assert_eq!(chunk_object_name("f", 0), "f/chunks/0000000000000000");
        assert_eq!(chunk_object_name("f", 255), "f/chunks/00000000000000ff");
        assert_eq!(
            chunk_object_name("f", u64::MAX),
            "f/chunks/ffffffffffffffff"
        );
        // Lexicographic order must equal numeric order.
        assert!(chunk_object_name("f", 9) < chunk_object_name("f", 10));
    }

    #[test]
    fn contiguous_chunks_validate_to_total() {
        let chunks = [chunk(0, 10), chunk(10, 10), chunk(20, 5)];
        assert_eq!(validate_chunk_layout(&chunks, Some(25)).unwrap(), 25);
        assert_eq!(validate_chunk_layout(&chunks, None).unwrap(), 25);
    }

    #[test]
    fn empty_is_rejected() {
        assert!(matches!(
            validate_chunk_layout(&[], None),
            Err(ChunkedCommitError::NoChunks)
        ));
    }

    #[test]
    fn gap_is_rejected() {
        let chunks = [chunk(0, 10), chunk(11, 10)];
        assert!(matches!(
            validate_chunk_layout(&chunks, None),
            Err(ChunkedCommitError::Discontiguous {
                expected: 10,
                found: 11
            })
        ));
    }

    #[test]
    fn missing_first_chunk_is_rejected() {
        let chunks = [chunk(10, 10)];
        assert!(matches!(
            validate_chunk_layout(&chunks, None),
            Err(ChunkedCommitError::Discontiguous {
                expected: 0,
                found: 10
            })
        ));
    }

    #[test]
    fn overlap_is_rejected() {
        let chunks = [chunk(0, 10), chunk(5, 10)];
        assert!(matches!(
            validate_chunk_layout(&chunks, None),
            Err(ChunkedCommitError::Discontiguous { .. })
        ));
    }

    #[test]
    fn size_mismatch_is_rejected() {
        let chunks = [chunk(0, 10)];
        assert!(matches!(
            validate_chunk_layout(&chunks, Some(11)),
            Err(ChunkedCommitError::SizeMismatch {
                expected: 11,
                actual: 10
            })
        ));
    }

    fn part(i: usize, size: u64) -> ObjectInfo {
        ObjectInfo {
            name: i.to_string(),
            size,
        }
    }

    #[test]
    fn copied_parts_must_match_the_validated_chunks() {
        let chunks = [chunk(0, 4), chunk(4, 2)];
        // Listing order does not matter.
        assert!(check_copied_parts(&chunks, &[part(1, 2), part(0, 4)], 6).is_ok());
        // A chunk replaced between validation and copy.
        assert!(matches!(
            check_copied_parts(&chunks, &[part(0, 8), part(1, 2)], 6),
            Err(ChunkedCommitError::SizeMismatch {
                expected: 6,
                actual: 10
            })
        ));
        // A part that never landed.
        assert!(matches!(
            check_copied_parts(&chunks, &[part(0, 4)], 6),
            Err(ChunkedCommitError::SizeMismatch {
                expected: 6,
                actual: 4
            })
        ));
    }

    #[test]
    fn foreign_object_name_is_rejected() {
        let chunks = [ObjectInfo {
            name: "stray".into(),
            size: 1,
        }];
        assert!(matches!(
            validate_chunk_layout(&chunks, None),
            Err(ChunkedCommitError::BadChunkName(_))
        ));
    }
}
