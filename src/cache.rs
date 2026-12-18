//! Service-layer operations that span the DB and the storage adapter.
//!
//! Handlers stay thin by delegating multi-step dances (tx bounds,
//! cleanup on failure, ordering of DB vs blob mutations) here.
//! Current occupants:
//!
//! - `complete_upload` — validate-and-commit the parts of an upload
//!   into a durable cache entry.
//! - `upload_expired` / `upload_under_way` — the `eventemper`
//!   profile's `UPLOAD_TTL_SECONDS` bound on an upload address.
//! - `probe_storage_for_entry` / `purge_broken_entry` — the
//!   storage-health probe and FK-cascade purge primitives used by the
//!   download path's purge-and-retry loop (#72),
//!   `match_servable_entry`, which both protocol versions share.

pub(crate) mod chunked;
mod servable;

pub(crate) use servable::match_servable_entry;

use std::time::Duration;

use crate::db::Db;
use crate::db::entities::{CacheEntry, CacheEntryCoord, Upload};
use crate::db::id::new_uuid;
use crate::storage::{StorageAdapter, StorageError};

/// Errors returned by [`complete_upload`].
///
/// Validation-class variants leave the `uploads` row deleted — the
/// server has already decided the upload is doomed and further retries
/// against the same id are pointless. `Db` / `Storage` variants are
/// infrastructure failures and leave the DB in whatever state the tx /
/// query produced.
#[derive(Debug, thiserror::Error)]
pub(crate) enum CompleteUploadError {
    #[error("upload not found for the given coordinates")]
    UploadNotFound,

    #[error("no parts have been uploaded")]
    NoPartsUploaded,

    #[error("only {finished} of {started} parts uploaded")]
    PartsCountMismatch { started: i64, finished: i64 },

    #[error("uploaded part count {db} does not match disk count {disk}")]
    DiskCountMismatch { db: i64, disk: u64 },

    #[error("uploaded {actual} bytes but size_bytes declared {expected}")]
    SizeMismatch { expected: u64, actual: u64 },

    #[error("db error: {0}")]
    Db(#[from] sqlx::Error),

    #[error("storage error: {0}")]
    Storage(#[from] StorageError),
}

/// Inputs to [`complete_upload`]. Bundled to keep the function at 3 args.
pub(crate) struct CompleteUploadParams<'a> {
    pub coord: CacheEntryCoord<'a>,
    pub now_ms: i64,
    /// Match the reservation and the entry it replaces with `key` and
    /// `scope` byte for byte ([`MatchRules::Strict`]), so a save never
    /// takes over an upload or entry whose key or scope differs only in
    /// letter case on a case-folding driver.
    ///
    /// [`MatchRules::Strict`]: crate::db::entities::MatchRules::Strict
    pub case_sensitive: bool,
    /// The calling task's `task_id` (`eventemper` profile). When set,
    /// only an upload that task reserved is finalised; any other is
    /// [`CompleteUploadError::UploadNotFound`], left untouched for its
    /// own task (Eventemper spec, `TheCacheTokenCarriesTheScope`: "an
    /// upload is continued and finalised only by the task that reserved
    /// it, matrix siblings included"). `None` checks no task (`github`
    /// profile, Forgejo dialect).
    pub bound_task: Option<i64>,
    /// `UPLOAD_TTL_SECONDS` (`eventemper` profile). When set, an upload
    /// reserved at least this long before `now_ms` is past its bound:
    /// its address no longer works (Eventemper spec, `TransferAddresses`),
    /// so it is not finalised either but discarded as
    /// [`CompleteUploadError::UploadNotFound`]. `None` sets no bound
    /// (`github` profile: the reaper alone ends an upload).
    pub upload_ttl: Option<Duration>,
    /// The `size_bytes` the finalize declared (`eventemper` profile).
    /// When set, blocks that do not add up to it are an incomplete
    /// upload (Eventemper spec, `V2Calls`). `None` checks no size
    /// (`github` profile, as upstream).
    pub expected_size: Option<u64>,
}

/// Validates a finished upload and commits it as a cache entry.
///
/// Ports upstream `lib/storage.ts#completeUpload` (lines 110-208):
///
/// 1. Look up the upload by `(key, version, scope, repo_id)`; with
///    [`CompleteUploadParams::bound_task`] set, that task's own (a
///    matrix sibling's row at the same coordinate is never picked).
///    With [`CompleteUploadParams::upload_ttl`] set, an expired upload
///    is discarded and reported as not found.
/// 2. Require `finished_part_upload_count > 0`.
/// 3. Require `started_part_upload_count == finished_part_upload_count`.
/// 4. Re-count files under `<folder>/parts/` on disk; require equality
///    with `finished_part_upload_count`. With
///    [`CompleteUploadParams::expected_size`] set, the parts' bytes
///    must also add up to it.
/// 5. In one DB transaction: delete the `uploads` row only while no
///    block is in flight and the part count is the validated one (a
///    block admitted since step 3 fails the finalize as incomplete),
///    insert a fresh `storage_locations` row, upsert the
///    `cache_entries` row pointing at it, delete any previous
///    `storage_locations` row that was superseded.
/// 6. Best-effort: delete the old folder from blob storage.
///
/// The validation-class failures (2, 3, 4) delete the `uploads`
/// row before returning — the upload is unrecoverable and letting the
/// client retry against the same id would loop on the same error.
///
/// # Errors
/// Returns [`CompleteUploadError`]. See the variant docs for which
/// branch each represents.
pub(crate) async fn complete_upload(
    db: &dyn Db,
    adapter: &dyn StorageAdapter,
    params: CompleteUploadParams<'_>,
) -> Result<Upload, CompleteUploadError> {
    let upload = find_upload_to_finalize(db, &params)
        .await?
        .ok_or(CompleteUploadError::UploadNotFound)?;
    if let Some(ttl) = params.upload_ttl
        && upload_expired(&upload, ttl, params.now_ms)
    {
        discard_upload(db, adapter, &upload).await?;
        return Err(CompleteUploadError::UploadNotFound);
    }

    validate_upload_counts(db, &upload).await?;
    validate_disk_parts(db, adapter, &upload, params.expected_size).await?;

    let outcome = commit_upload_tx(
        db,
        &upload,
        CommitSpec {
            coord: params.coord,
            part_count: upload.finished_part_upload_count,
            now_ms: params.now_ms,
            case_sensitive: params.case_sensitive,
            require_settled: true,
        },
    )
    .await?;
    let CommitTxOutcome::Committed { previous, .. } = outcome else {
        return Err(refused_claim(db, &upload).await?);
    };
    delete_superseded_folder(adapter, previous, &upload.folder_name).await;
    Ok(upload)
}

/// Step 1 of [`complete_upload`]: the caller's own upload when a task
/// is bound, else any upload at the coordinate.
async fn find_upload_to_finalize(
    db: &dyn Db,
    params: &CompleteUploadParams<'_>,
) -> Result<Option<Upload>, sqlx::Error> {
    match params.bound_task {
        Some(task) => {
            db.find_upload_by_coord_and_task(params.coord, params.case_sensitive, task)
                .await
        }
        None => {
            db.find_upload_by_coord(params.coord, params.case_sensitive)
                .await
        }
    }
}

/// Why the commit's claim on `upload` failed. The row gone means a
/// concurrent commit or the reaper consumed it
/// ([`CompleteUploadError::UploadNotFound`]). The row still there means
/// a block was admitted after validation: the upload is incomplete, and
/// like the other validation failures its row is deleted.
async fn refused_claim(db: &dyn Db, upload: &Upload) -> Result<CompleteUploadError, sqlx::Error> {
    let Some(now) = db.find_upload_by_id(upload.id).await? else {
        return Ok(CompleteUploadError::UploadNotFound);
    };
    db.delete_upload(now.id).await?;
    Ok(CompleteUploadError::PartsCountMismatch {
        started: now.started_part_upload_count,
        finished: now.finished_part_upload_count,
    })
}

/// Whether `upload`, reserved at `created_at` (ms), is at least `ttl`
/// old at `now_ms`: its address has stopped working (Eventemper spec,
/// `TransferAddresses`). A clock behind the reservation expires nothing.
pub(crate) fn upload_expired(upload: &Upload, ttl: Duration, now_ms: i64) -> bool {
    let ttl_ms = i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX);
    now_ms.saturating_sub(upload.created_at) >= ttl_ms
}

/// Whether an upload of `coord` is under way, so a new reservation must
/// answer `{ok: false}` (Eventemper spec, `V2Calls`). With `upload_ttl`
/// set, an upload past its bound is not under way: it is discarded (row
/// and folder) so the new reservation replaces it, whether or not the
/// reaper has run. `None` keeps upstream's rule: any row counts.
///
/// # Errors
/// Returns `sqlx::Error` on query failure.
pub(crate) async fn upload_under_way(
    db: &dyn Db,
    adapter: &dyn StorageAdapter,
    coord: CacheEntryCoord<'_>,
    case_sensitive: bool,
    upload_ttl: Option<Duration>,
) -> Result<bool, sqlx::Error> {
    // Each pass removes the row it found (or a concurrent caller did),
    // so the loop ends once the coordinate holds no expired row.
    while let Some(upload) = db.find_upload_by_coord(coord, case_sensitive).await? {
        if !upload_expired_at_now(&upload, upload_ttl) {
            return Ok(true);
        }
        discard_upload(db, adapter, &upload).await?;
    }
    Ok(false)
}

fn upload_expired_at_now(upload: &Upload, upload_ttl: Option<Duration>) -> bool {
    upload_ttl.is_some_and(|ttl| upload_expired(upload, ttl, crate::db::id::now_ms()))
}

/// Deletes an expired upload's row and, if this call removed it, its
/// folder. The row goes first and is the claim: a folder whose row is
/// gone backs no reservation, and no commit took it (a commit deletes
/// the row too). A folder-delete failure only leaves files behind, so
/// it is logged.
pub(crate) async fn discard_upload(
    db: &dyn Db,
    adapter: &dyn StorageAdapter,
    upload: &Upload,
) -> Result<(), sqlx::Error> {
    if !db.delete_upload(upload.id).await? {
        return Ok(());
    }
    tracing::info!(
        upload_id = upload.id,
        created_at = upload.created_at,
        "discarded upload past UPLOAD_TTL_SECONDS"
    );
    if let Err(e) = adapter.delete_folder(&upload.folder_name).await {
        tracing::warn!(
            error = %e,
            folder = upload.folder_name,
            "failed to delete expired upload folder; row already removed",
        );
    }
    Ok(())
}

/// Post-commit cleanup of the superseded blob folder. Failure here
/// does not un-do the commit — the row is already repointed — so we
/// log and continue. Upstream does the same (fire-and-forget
/// `adapter.deleteFolder` inside the tx callback, storage.ts:189).
///
/// `committed_folder` is never deleted, even if the superseded
/// location names it: upload ids (and so folder names) are random, and
/// deleting the folder the entry now points at would destroy it.
async fn delete_superseded_folder(
    adapter: &dyn StorageAdapter,
    previous: Option<crate::db::entities::PreviousLocation>,
    committed_folder: &str,
) {
    if let Some(prev) = previous
        && prev.folder_name != committed_folder
        && let Err(e) = adapter.delete_folder(&prev.folder_name).await
    {
        tracing::warn!(
            error = %e,
            folder = prev.folder_name,
            "failed to delete superseded upload folder; storage row already removed",
        );
    }
}

async fn validate_upload_counts(db: &dyn Db, upload: &Upload) -> Result<(), CompleteUploadError> {
    if upload.finished_part_upload_count == 0 {
        db.delete_upload(upload.id).await?;
        return Err(CompleteUploadError::NoPartsUploaded);
    }
    if upload.started_part_upload_count != upload.finished_part_upload_count {
        db.delete_upload(upload.id).await?;
        return Err(CompleteUploadError::PartsCountMismatch {
            started: upload.started_part_upload_count,
            finished: upload.finished_part_upload_count,
        });
    }
    Ok(())
}

async fn validate_disk_parts(
    db: &dyn Db,
    adapter: &dyn StorageAdapter,
    upload: &Upload,
    expected_size: Option<u64>,
) -> Result<(), CompleteUploadError> {
    let parts_folder = format!("{}/parts", upload.folder_name);
    let disk_count = adapter.count_files_in_folder(&parts_folder).await?;
    if disk_count != u64::try_from(upload.finished_part_upload_count).unwrap_or(0) {
        db.delete_upload(upload.id).await?;
        return Err(CompleteUploadError::DiskCountMismatch {
            db: upload.finished_part_upload_count,
            disk: disk_count,
        });
    }
    if let Some(expected) = expected_size {
        let parts = adapter.list_folder(&parts_folder).await?;
        let actual = parts.iter().map(|p| p.size).fold(0, u64::saturating_add);
        if actual != expected {
            db.delete_upload(upload.id).await?;
            return Err(CompleteUploadError::SizeMismatch { expected, actual });
        }
    }
    Ok(())
}

/// Outcome of [`commit_upload_tx`].
enum CommitTxOutcome {
    /// Committed. Carries the new location's id and the superseded
    /// location (if any) so the caller can delete its blob folder.
    Committed {
        location_id: String,
        previous: Option<crate::db::entities::PreviousLocation>,
    },
    /// The `uploads` row was already gone — a concurrent commit (a
    /// client retry) or `cleanup:uploads` consumed it first. Nothing was
    /// written.
    UploadGone,
}

/// What [`commit_upload_tx`] commits: the entry's coordinates, the
/// part count of the new location, the commit time, and whether the
/// entry it replaces must match `key` and `scope` byte for byte.
pub(crate) struct CommitSpec<'a> {
    pub coord: CacheEntryCoord<'a>,
    pub part_count: i64,
    pub now_ms: i64,
    pub case_sensitive: bool,
    /// Claim the upload only while its part counters still read
    /// `part_count` with no block in flight (the block-counter upload
    /// path). The chunked path keeps no such counters and claims
    /// unconditionally.
    pub require_settled: bool,
}

/// Performs the commit transaction.
///
/// Deleting the `uploads` row comes first and doubles as the claim: of
/// two overlapping commits for the same upload only one removes the
/// row; the other rolls back without touching `cache_entries`. With
/// [`CommitSpec::require_settled`] the delete also requires the
/// validated counters, so a block admitted since validation fails the
/// claim (reported as [`CommitTxOutcome::UploadGone`]; the caller tells
/// the two apart).
async fn commit_upload_tx(
    db: &dyn Db,
    upload: &Upload,
    spec: CommitSpec<'_>,
) -> Result<CommitTxOutcome, sqlx::Error> {
    let mut tx = db.begin().await?;
    let claimed = if spec.require_settled {
        tx.delete_settled_upload(upload.id, spec.part_count).await?
    } else {
        tx.delete_upload(upload.id).await?
    };
    if !claimed {
        tx.rollback().await?;
        return Ok(CommitTxOutcome::UploadGone);
    }
    let new_location_id = new_uuid();
    tx.insert_storage_location(&new_location_id, &upload.folder_name, spec.part_count)
        .await?;

    let previous = tx
        .upsert_cache_entry(
            spec.coord,
            &new_location_id,
            spec.now_ms,
            spec.case_sensitive,
        )
        .await?;

    if let Some(prev) = &previous {
        // The cache_entries row was already repointed at new_location_id
        // by upsert_cache_entry, so ON DELETE CASCADE won't fire when we
        // drop the old storage_locations row.
        tx.delete_storage_location(&prev.id).await?;
    }

    tx.commit().await?;
    Ok(CommitTxOutcome::Committed {
        location_id: new_location_id,
        previous,
    })
}

/// Caps the storage-probe loop at three attempts per request. Mirrors
/// the issue spec ("never spins more than 3 storage probes per
/// request" — #72): three is enough for normal multi-scope walks while
/// still bounding work on a misconfigured backend.
pub(crate) const MAX_STORAGE_PROBES: u8 = 3;

/// Errors returned by [`probe_storage_for_entry`].
#[derive(Debug, thiserror::Error)]
pub(crate) enum ProbeError {
    #[error("db error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("storage error: {0}")]
    Storage(#[from] StorageError),
}

/// Returns `Ok(true)` when storage backing `entry` looks healthy
/// enough to hand the client a URL we expect to resolve, `Ok(false)`
/// when the blob is provably gone, `Err` on transport failures.
///
/// Probe shape:
/// - **Merged + `enable_direct_downloads = true`**: the caller is
///   about to return a presigned URL pointing at `<folder>/merged`.
///   Probe `count_files_in_folder(<folder>)`; if zero, the merged
///   blob (and any leftover parts) is gone.
/// - **Not-yet-merged**: the default URL routes through
///   `/download/<id>` which reads parts. Probe
///   `count_files_in_folder(<folder>/parts)`; if zero, parts are gone.
/// - **Merged + `enable_direct_downloads = false`**: the default
///   server-proxied URL has its own missing-blob recovery
///   (`src/routes/blob.rs` lazy-merge fallback for issue #17), so no
///   probe is needed here.
///
/// The narrow window "merged file deleted while parts/* still exist"
/// is not caught by `count_files_in_folder("<folder>") > 0`. That's
/// the lazy-merge recovery path's territory and is self-healing on
/// the next download.
///
/// # Errors
/// Returns [`ProbeError::Db`] when the location lookup fails (or the
/// FK invariant `cache_entries.locationId` is violated, which would
/// only happen on a corrupted DB), and [`ProbeError::Storage`] when
/// the storage adapter fails the count.
pub(crate) async fn probe_storage_for_entry(
    db: &dyn Db,
    storage: &dyn StorageAdapter,
    enable_direct_downloads: bool,
    entry: &CacheEntry,
) -> Result<bool, ProbeError> {
    let location = db
        .find_location_for_entry(&entry.id)
        .await?
        .ok_or(sqlx::Error::RowNotFound)?;

    if enable_direct_downloads && location.merged_at.is_some() {
        let count = storage.count_files_in_folder(&location.folder_name).await?;
        return Ok(count > 0);
    }
    if location.merged_at.is_none() {
        let parts_folder = format!("{}/parts", location.folder_name);
        let count = storage.count_files_in_folder(&parts_folder).await?;
        return Ok(count > 0);
    }
    Ok(true)
}

/// Deletes the entry's `storage_locations` row, which CASCADE-deletes
/// the `cache_entries` row via the FK. The storage adapter is **not**
/// touched: this is called by the download path after
/// [`probe_storage_for_entry`] has already established the storage is
/// gone, so there's nothing to remove.
///
/// # Errors
/// Returns [`sqlx::Error`] on tx-begin / delete / commit failures.
pub(crate) async fn purge_broken_entry(db: &dyn Db, entry: &CacheEntry) -> Result<(), sqlx::Error> {
    let mut tx = db.begin().await?;
    tx.delete_storage_location(&entry.location_id).await?;
    tx.commit().await
}

#[cfg(test)]
#[path = "cache_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "cache_claim_tests.rs"]
mod claim_tests;
