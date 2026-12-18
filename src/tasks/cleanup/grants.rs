//! `cleanup:download-grants` (not in upstream): deletes the
//! `download_grants` rows past their `expiresAt`.
//!
//! An expired grant already answers 404 (the download route checks the
//! expiry on every request, `Db::find_location_for_grant`); this pass
//! only keeps the table from growing. It runs on the uploads cadence
//! (every five minutes by default) and in the on-demand
//! `POST /management/cleanup/trigger` pass. Only the `eventemper`
//! profile writes grants, so in the `github` profile it deletes nothing.

use crate::db::Db;

/// Runs one pass. Returns the number of grants deleted; a failure is
/// logged at `warn` and counts as zero, like the other passes.
pub async fn run(db: &dyn Db, now_ms: i64) -> u64 {
    match db.delete_expired_download_grants(now_ms).await {
        Ok(deleted) => {
            if deleted > 0 {
                tracing::info!(deleted, "cleanup:download-grants removed expired grants");
            }
            deleted
        }
        Err(e) => {
            tracing::warn!(error = %e, "cleanup:download-grants: delete failed");
            0
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::run;
    use crate::db::entities::CacheEntryCoord;
    use crate::db::{Db, SqliteDb};

    #[tokio::test]
    async fn deletes_expired_grants_and_keeps_live_ones() {
        let db = SqliteDb::connect_in_memory().await.unwrap();
        db.migrate().await.unwrap();
        let mut tx = db.begin().await.unwrap();
        tx.insert_storage_location("loc", "fldr", 1).await.unwrap();
        let coord = CacheEntryCoord {
            key: "k",
            version: "v",
            scope: "s",
            repo_id: "r",
        };
        tx.seed_cache_entry("entry", coord, 0, "loc").await.unwrap();
        tx.commit().await.unwrap();
        let old = db
            .create_download_grant("entry", 100)
            .await
            .unwrap()
            .unwrap();
        let live = db
            .create_download_grant("entry", 300)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(run(&db, 200).await, 1);
        assert!(db.find_location_for_grant(&old, 0).await.unwrap().is_none());
        assert!(
            db.find_location_for_grant(&live, 200)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(run(&db, 200).await, 0, "nothing left to reap");
    }
}
