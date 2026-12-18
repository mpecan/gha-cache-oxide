//! Chunk claims of first-version uploads (`eventemper` profile,
//! `routes::cache_v1`): a commit is refused while a chunk `PATCH` of the
//! same upload is in flight, and a chunk that arrives after the commit
//! started is refused, so a commit commits only the bytes it checked.
//!
//! Both claims are conditional single-row `UPDATE`s of the upload's row
//! (`chunksInFlight`, `commitStartedAt`; migration 0006), so the row
//! lock orders a chunk's claim and a commit's on every driver and across
//! replicas: whichever lands second sees the other's write and does
//! nothing. See `migrations/sqlite/0006_upload_chunk_claims.sql` for why
//! a lost release cannot wedge an upload past `UPLOAD_TTL_SECONDS`.
//!
//! One function per driver, called from the `Db` impls, so the driver
//! files stay under the length limit.

use sqlx::mysql::MySqlPool;
use sqlx::postgres::PgPool;
use sqlx::sqlite::SqlitePool;

/// A step of an upload's chunk claims ([`super::Db::claim_upload_chunk`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkClaim {
    /// A chunk starts streaming: raises `chunksInFlight` and sets
    /// `lastPartUploadedAt` to `now_ms`, unless a commit has started.
    /// `true` when taken; `false` when the row is gone or a commit
    /// started.
    Take { now_ms: i64 },
    /// The chunk is done (stored, refused, or its client went away):
    /// lowers `chunksInFlight`, never below 0. `true` when lowered.
    Release,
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
    claim: ChunkClaim,
) -> Result<bool, sqlx::Error> {
    let query = match claim {
        ChunkClaim::Take { now_ms } => sqlx::query(
            "UPDATE uploads SET chunksInFlight = chunksInFlight + 1, lastPartUploadedAt = ? \
             WHERE id = ? AND commitStartedAt IS NULL",
        )
        .bind(now_ms),
        ChunkClaim::Release => sqlx::query(
            "UPDATE uploads SET chunksInFlight = chunksInFlight - 1 \
             WHERE id = ? AND chunksInFlight > 0",
        ),
        ChunkClaim::BeginCommit { now_ms } => sqlx::query(
            "UPDATE uploads SET commitStartedAt = ? WHERE id = ? AND chunksInFlight = 0",
        )
        .bind(now_ms),
    };
    let done = query.bind(id).execute(pool).await?;
    Ok(done.rows_affected() == 1)
}

// ---- Postgres -------------------------------------------------------------

pub(super) async fn postgres(
    pool: &PgPool,
    id: i64,
    claim: ChunkClaim,
) -> Result<bool, sqlx::Error> {
    let query = match claim {
        ChunkClaim::Take { now_ms } => sqlx::query(
            "UPDATE uploads \
             SET \"chunksInFlight\" = \"chunksInFlight\" + 1, \"lastPartUploadedAt\" = $1 \
             WHERE id = $2 AND \"commitStartedAt\" IS NULL",
        )
        .bind(now_ms),
        ChunkClaim::Release => sqlx::query(
            "UPDATE uploads SET \"chunksInFlight\" = \"chunksInFlight\" - 1 \
             WHERE id = $1 AND \"chunksInFlight\" > 0",
        ),
        ChunkClaim::BeginCommit { now_ms } => sqlx::query(
            "UPDATE uploads SET \"commitStartedAt\" = $1 \
             WHERE id = $2 AND \"chunksInFlight\" = 0",
        )
        .bind(now_ms),
    };
    let done = query.bind(id).execute(pool).await?;
    Ok(done.rows_affected() == 1)
}

// ---- MySQL ----------------------------------------------------------------

pub(super) async fn mysql(
    pool: &MySqlPool,
    id: i64,
    claim: ChunkClaim,
) -> Result<bool, sqlx::Error> {
    let query = match claim {
        ChunkClaim::Take { now_ms } => sqlx::query(
            "UPDATE uploads \
             SET `chunksInFlight` = `chunksInFlight` + 1, `lastPartUploadedAt` = ? \
             WHERE id = ? AND `commitStartedAt` IS NULL",
        )
        .bind(now_ms),
        ChunkClaim::Release => sqlx::query(
            "UPDATE uploads SET `chunksInFlight` = `chunksInFlight` - 1 \
             WHERE id = ? AND `chunksInFlight` > 0",
        ),
        ChunkClaim::BeginCommit { now_ms } => sqlx::query(
            "UPDATE uploads SET `commitStartedAt` = ? \
             WHERE id = ? AND `chunksInFlight` = 0",
        )
        .bind(now_ms),
    };
    let done = query.bind(id).execute(pool).await?;
    Ok(done.rows_affected() == 1)
}
