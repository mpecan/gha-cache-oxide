//! The lookup both protocol versions answer a restore with: the best
//! match whose storage is still there, purging broken entries on the
//! way (#72).

use super::{MAX_STORAGE_PROBES, ProbeError, probe_storage_for_entry, purge_broken_entry};
use crate::db::Db;
use crate::db::entities::{CacheEntry, MatchRequest};
use crate::storage::StorageAdapter;

/// Runs `match_cache_entry` → probe storage → purge-and-retry.
///
/// A hit whose storage is gone is purged (its `storage_locations` row,
/// which cascades to the entry) and the next-best candidate is
/// matched. At most [`MAX_STORAGE_PROBES`] probes run; a candidate
/// still left after that is reported as a miss. `direct_downloads` is
/// `ENABLE_DIRECT_DOWNLOADS`, which decides what the probe checks (see
/// [`probe_storage_for_entry`]).
///
/// # Errors
/// [`ProbeError`] on a DB or storage failure.
pub async fn match_servable_entry(
    db: &dyn Db,
    storage: &dyn StorageAdapter,
    direct_downloads: bool,
    req: MatchRequest<'_>,
) -> Result<Option<CacheEntry>, ProbeError> {
    let mut attempts = 0_u8;
    loop {
        let Some(matched) = db.match_cache_entry(req).await? else {
            return Ok(None);
        };
        if attempts >= MAX_STORAGE_PROBES {
            tracing::warn!(
                attempts,
                entry_id = %matched.entry.id,
                "cache lookup: probe cap hit; answering a miss",
            );
            return Ok(None);
        }
        attempts += 1;
        if probe_storage_for_entry(db, storage, direct_downloads, &matched.entry).await? {
            return Ok(Some(matched.entry));
        }
        tracing::info!(
            entry_id = %matched.entry.id,
            location_id = %matched.entry.location_id,
            "cache lookup: storage gone; purging and retrying",
        );
        // The purged entry is gone (FK CASCADE), so the next pass
        // selects the next-best candidate.
        purge_broken_entry(db, &matched.entry).await?;
    }
}
