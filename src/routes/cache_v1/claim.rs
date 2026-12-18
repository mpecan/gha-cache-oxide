//! A chunk `PATCH`'s claim on its upload (`db::ChunkClaim::Take` /
//! `Release`), held while the chunk streams so a commit of the upload
//! answers 409 meanwhile.
//!
//! Neither claim query runs on the handler's own future: hyper drops a
//! handler whose client closed the connection, at any `.await`, and a
//! dropped query may already have committed. Both run in spawned tasks
//! instead, so a cancelled handler still ends with its claim released:
//!
//! - The `Take` task builds the guard itself. If the handler is gone
//!   when it finishes, the guard is dropped with the task's output, and
//!   dropping a guard releases it.
//! - The release task is spawned before the guard counts as released,
//!   and retries a failed `Release` (a transient database error) until
//!   it lands or the upload's `UPLOAD_TTL_SECONDS` ends, after which
//!   the upload is abandoned anyway. Only a process dying mid-chunk, or
//!   a database failing for the whole of the upload's bound, loses the
//!   release.
//!
//! A `Release` reported as failed may still have committed (the
//! connection broke after the write), so its retry can lower the count
//! once too often. `chunksInFlight` never goes below 0; the cost is
//! that a commit may then start while another chunk of the same upload
//! still streams, which is the race this claim narrows, not a lost
//! save.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::db::entities::Upload;
use crate::db::id::now_ms;
use crate::db::{ChunkClaim, Db};

/// First wait before a failed `Release` is tried again; doubled per
/// failure up to [`MAX_RETRY_WAIT`].
const FIRST_RETRY_WAIT: Duration = Duration::from_millis(50);
const MAX_RETRY_WAIT: Duration = Duration::from_secs(5);

/// A chunk's claim on its upload. Released by [`Self::release`], or,
/// dropped unreleased (the handler was cancelled), by a spawned task.
pub(super) struct ChunkClaimGuard {
    db: Arc<dyn Db>,
    upload_id: i64,
    /// When the upload's bound ends: retries of the release stop here.
    until: Instant,
    released: bool,
}

impl ChunkClaimGuard {
    /// Takes the claim. `Ok(None)` when the upload is gone or its commit
    /// has started. The query runs in a spawned task, so cancelling the
    /// caller never leaves a committed claim without a guard.
    ///
    /// # Errors
    /// The database error, or the task's failure, as text.
    pub(super) async fn take(
        db: &Arc<dyn Db>,
        upload: &Upload,
        upload_ttl: Duration,
    ) -> Result<Option<Self>, String> {
        let (db, upload_id) = (Arc::clone(db), upload.id);
        let until = bound_end(upload, upload_ttl, now_ms());
        let task = tokio::spawn(async move {
            let claim = ChunkClaim::Take { now_ms: now_ms() };
            let taken = db.claim_upload_chunk(upload_id, claim).await?;
            Ok::<_, sqlx::Error>(taken.then(|| Self {
                db,
                upload_id,
                until,
                released: false,
            }))
        });
        match task.await {
            Ok(taken) => taken.map_err(|e| e.to_string()),
            Err(e) => Err(format!("the chunk claim task failed: {e}")),
        }
    }

    /// Releases the claim in a spawned task, started before this
    /// returns. The future resolves once the first attempt is done;
    /// retries of a failed one go on without it. Awaiting it is only so
    /// the `PATCH` answers after its claim is gone in the common case.
    pub(super) fn release(mut self) -> impl Future<Output = ()> {
        let first = self.spawn_release();
        self.released = true;
        async move {
            if let Some(first) = first {
                let _ = first.await;
            }
        }
    }

    /// `None` when there is no runtime to spawn on (shutting down).
    fn spawn_release(&self) -> Option<oneshot::Receiver<()>> {
        let (db, upload_id, until) = (Arc::clone(&self.db), self.upload_id, self.until);
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(upload_id, "no runtime to release a chunk's claim");
            return None;
        };
        let (tx, rx) = oneshot::channel();
        rt.spawn(async move {
            let attempt = || db.claim_upload_chunk(upload_id, ChunkClaim::Release);
            release_until_done(attempt, upload_id, until, tx).await;
        });
        Some(rx)
    }
}

impl Drop for ChunkClaimGuard {
    fn drop(&mut self) {
        if !self.released {
            self.released = true;
            let _ = self.spawn_release();
        }
    }
}

/// When `upload`'s `UPLOAD_TTL_SECONDS` ends, as a monotonic instant.
fn bound_end(upload: &Upload, upload_ttl: Duration, now_ms: i64) -> Instant {
    let ttl_ms = i64::try_from(upload_ttl.as_millis()).unwrap_or(i64::MAX);
    let left_ms = upload
        .created_at
        .saturating_add(ttl_ms)
        .saturating_sub(now_ms)
        .max(0);
    let left = Duration::from_millis(u64::try_from(left_ms).unwrap_or(0));
    Instant::now()
        .checked_add(left)
        .unwrap_or_else(Instant::now)
}

/// Runs `attempt` (the `Release`) until it succeeds or the next try
/// would land past `until`; `first` is told when the first attempt is
/// done. `true` once released (or nothing was left to release: the
/// upload is gone or its count is already 0).
async fn release_until_done<F, Fut>(
    mut attempt: F,
    upload_id: i64,
    until: Instant,
    first: oneshot::Sender<()>,
) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool, sqlx::Error>>,
{
    let mut first = Some(first);
    let mut wait = FIRST_RETRY_WAIT;
    loop {
        let result = attempt().await;
        if let Some(first) = first.take() {
            let _ = first.send(());
        }
        let Err(e) = result else { return true };
        if Instant::now() + wait >= until {
            tracing::error!(
                upload_id,
                error = %e,
                "gave up releasing a chunk's claim; the upload cannot be committed"
            );
            return false;
        }
        tracing::warn!(upload_id, error = %e, "failed to release a chunk's claim; retrying");
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(MAX_RETRY_WAIT);
    }
}

#[cfg(test)]
#[path = "claim_tests.rs"]
mod tests;
