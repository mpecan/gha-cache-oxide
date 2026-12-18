//! Chunk claims of first-version uploads (`eventemper` profile,
//! `routes::cache_v1`): a commit is refused while a chunk `PATCH` of the
//! same upload is in flight, and a chunk that arrives after the commit
//! started is refused, so a commit commits only the bytes it checked.
//!
//! A chunk's claim and a commit's are conditional updates of the
//! upload's row (`chunksInFlight`, `commitStartedAt`; migration 0006),
//! so the row lock orders them on every driver and across replicas:
//! whichever lands second sees the other's write and does nothing. Each
//! chunk claim also has its own `upload_chunk_claims` row (migration
//! 0007), taken and released in the same transaction as the count, so
//! releasing a claim twice, or releasing one whose take was reported as
//! failed, lowers the count at most once and only for that claim. See
//! `migrations/sqlite/0006_upload_chunk_claims.sql` for why a lost
//! release cannot wedge an upload past `UPLOAD_TTL_SECONDS`.
//!
//! One set of functions per driver, called from the `Db` impls, so the
//! driver files stay under the length limit.

use sqlx::mysql::MySqlPool;
use sqlx::postgres::PgPool;
use sqlx::sqlite::SqlitePool;

/// A step of an upload's chunk claims ([`super::Db::claim_upload_chunk`]).
/// `claim_id` names one chunk's claim: a fresh random id per chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkClaim<'a> {
    /// A chunk starts streaming: raises `chunksInFlight`, records the
    /// claim, and sets `lastPartUploadedAt` to `now_ms`, unless a commit
    /// has started. `true` when taken; `false` when the row is gone or a
    /// commit started.
    Take { now_ms: i64, claim_id: &'a str },
    /// The chunk is done (stored, refused, or its client went away):
    /// removes the claim and lowers `chunksInFlight`, only if the claim
    /// is still recorded. `true` when released; `false` when there was
    /// no such claim (never taken, already released, or its upload is
    /// gone), which leaves the count alone.
    Release { claim_id: &'a str },
    /// A commit starts: sets `commitStartedAt` to `now_ms` while no
    /// chunk is in flight. `true` when started; `false` when the row is
    /// gone or a chunk is in flight. A commit may start again (a retry
    /// after a failed one).
    BeginCommit { now_ms: i64 },
}

// ---- SQLite ---------------------------------------------------------------

pub(super) async fn sqlite(
    pool: &SqlitePool,
    id: i64,
    claim: ChunkClaim<'_>,
) -> Result<bool, sqlx::Error> {
    match claim {
        ChunkClaim::Take { now_ms, claim_id } => sqlite_take(pool, id, now_ms, claim_id).await,
        ChunkClaim::Release { claim_id } => sqlite_release(pool, id, claim_id).await,
        ChunkClaim::BeginCommit { now_ms } => {
            let done = sqlx::query(
                "UPDATE uploads SET commitStartedAt = ? WHERE id = ? AND chunksInFlight = 0",
            )
            .bind(now_ms)
            .bind(id)
            .execute(pool)
            .await?;
            Ok(done.rows_affected() == 1)
        }
    }
}

async fn sqlite_take(
    pool: &SqlitePool,
    id: i64,
    now_ms: i64,
    claim_id: &str,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let done = sqlx::query(
        "UPDATE uploads SET chunksInFlight = chunksInFlight + 1, lastPartUploadedAt = ? \
         WHERE id = ? AND commitStartedAt IS NULL",
    )
    .bind(now_ms)
    .bind(id)
    .execute(&mut *tx)
    .await?;
    if done.rows_affected() != 1 {
        return Ok(false);
    }
    sqlx::query("INSERT INTO upload_chunk_claims (claimId, uploadId) VALUES (?, ?)")
        .bind(claim_id)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}

async fn sqlite_release(pool: &SqlitePool, id: i64, claim_id: &str) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let done = sqlx::query("DELETE FROM upload_chunk_claims WHERE claimId = ? AND uploadId = ?")
        .bind(claim_id)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    if done.rows_affected() != 1 {
        return Ok(false);
    }
    sqlx::query(
        "UPDATE uploads SET chunksInFlight = chunksInFlight - 1 \
         WHERE id = ? AND chunksInFlight > 0",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

// ---- Postgres -------------------------------------------------------------

pub(super) async fn postgres(
    pool: &PgPool,
    id: i64,
    claim: ChunkClaim<'_>,
) -> Result<bool, sqlx::Error> {
    match claim {
        ChunkClaim::Take { now_ms, claim_id } => postgres_take(pool, id, now_ms, claim_id).await,
        ChunkClaim::Release { claim_id } => postgres_release(pool, id, claim_id).await,
        ChunkClaim::BeginCommit { now_ms } => {
            let done = sqlx::query(
                "UPDATE uploads SET \"commitStartedAt\" = $1 \
                 WHERE id = $2 AND \"chunksInFlight\" = 0",
            )
            .bind(now_ms)
            .bind(id)
            .execute(pool)
            .await?;
            Ok(done.rows_affected() == 1)
        }
    }
}

async fn postgres_take(
    pool: &PgPool,
    id: i64,
    now_ms: i64,
    claim_id: &str,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let done = sqlx::query(
        "UPDATE uploads \
         SET \"chunksInFlight\" = \"chunksInFlight\" + 1, \"lastPartUploadedAt\" = $1 \
         WHERE id = $2 AND \"commitStartedAt\" IS NULL",
    )
    .bind(now_ms)
    .bind(id)
    .execute(&mut *tx)
    .await?;
    if done.rows_affected() != 1 {
        return Ok(false);
    }
    sqlx::query("INSERT INTO upload_chunk_claims (\"claimId\", \"uploadId\") VALUES ($1, $2)")
        .bind(claim_id)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}

async fn postgres_release(pool: &PgPool, id: i64, claim_id: &str) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let done =
        sqlx::query("DELETE FROM upload_chunk_claims WHERE \"claimId\" = $1 AND \"uploadId\" = $2")
            .bind(claim_id)
            .bind(id)
            .execute(&mut *tx)
            .await?;
    if done.rows_affected() != 1 {
        return Ok(false);
    }
    sqlx::query(
        "UPDATE uploads SET \"chunksInFlight\" = \"chunksInFlight\" - 1 \
         WHERE id = $1 AND \"chunksInFlight\" > 0",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

// ---- MySQL ----------------------------------------------------------------

pub(super) async fn mysql(
    pool: &MySqlPool,
    id: i64,
    claim: ChunkClaim<'_>,
) -> Result<bool, sqlx::Error> {
    match claim {
        ChunkClaim::Take { now_ms, claim_id } => mysql_take(pool, id, now_ms, claim_id).await,
        ChunkClaim::Release { claim_id } => mysql_release(pool, id, claim_id).await,
        ChunkClaim::BeginCommit { now_ms } => {
            let done = sqlx::query(
                "UPDATE uploads SET `commitStartedAt` = ? \
                 WHERE id = ? AND `chunksInFlight` = 0",
            )
            .bind(now_ms)
            .bind(id)
            .execute(pool)
            .await?;
            Ok(done.rows_affected() == 1)
        }
    }
}

async fn mysql_take(
    pool: &MySqlPool,
    id: i64,
    now_ms: i64,
    claim_id: &str,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let done = sqlx::query(
        "UPDATE uploads \
         SET `chunksInFlight` = `chunksInFlight` + 1, `lastPartUploadedAt` = ? \
         WHERE id = ? AND `commitStartedAt` IS NULL",
    )
    .bind(now_ms)
    .bind(id)
    .execute(&mut *tx)
    .await?;
    if done.rows_affected() != 1 {
        return Ok(false);
    }
    sqlx::query("INSERT INTO upload_chunk_claims (`claimId`, `uploadId`) VALUES (?, ?)")
        .bind(claim_id)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}

async fn mysql_release(pool: &MySqlPool, id: i64, claim_id: &str) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let done =
        sqlx::query("DELETE FROM upload_chunk_claims WHERE `claimId` = ? AND `uploadId` = ?")
            .bind(claim_id)
            .bind(id)
            .execute(&mut *tx)
            .await?;
    if done.rows_affected() != 1 {
        return Ok(false);
    }
    sqlx::query(
        "UPDATE uploads SET `chunksInFlight` = `chunksInFlight` - 1 \
         WHERE id = ? AND `chunksInFlight` > 0",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}
