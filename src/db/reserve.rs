//! Atomic reservation: insert an upload only while no upload is at its
//! coordinate, so of two concurrent reservations of one key, version,
//! scope and repository exactly one inserts (Eventemper spec,
//! `V2Calls` / `V1Calls`: the second is told an upload is under way).
//!
//! - `SQLite` serialises writers, so one `INSERT ... SELECT ... WHERE
//!   NOT EXISTS` statement is atomic.
//! - Postgres takes a transaction-scoped advisory lock on the
//!   coordinate, then runs the same statement under `READ COMMITTED`,
//!   whose statement snapshot (taken after the lock) sees a concurrent
//!   reservation that committed first.
//! - `MySQL` takes a named lock (`GET_LOCK`) on the coordinate on one
//!   connection, checks with a plain (non-locking, so gap-lock free)
//!   read and inserts on that connection, then releases the lock.
//!
//! Every statement runs on the connection that holds the lock, so a
//! reservation never needs a second pooled connection while holding it.
//! The comparison is [`Db::find_upload_by_coord`]'s with the same
//! `case_sensitive`.
//!
//! [`Db::find_upload_by_coord`]: super::Db::find_upload_by_coord

use sha2::{Digest, Sha256};
use sqlx::mysql::MySqlPool;
use sqlx::postgres::PgPool;
use sqlx::sqlite::SqlitePool;

use super::entities::NewUpload;
use super::id::new_transfer_token;

/// Seconds `MySQL` waits for a coordinate's lock before failing.
const MYSQL_LOCK_TIMEOUT_SECS: i64 = 30;

/// SHA-256 of the coordinate, folded to lower case where the driver
/// compares without case (so case variants that collide share a lock).
fn coord_digest(u: &NewUpload<'_>, case_sensitive: bool) -> [u8; 32] {
    let fold = |s: &str| {
        if case_sensitive {
            s.to_owned()
        } else {
            s.to_lowercase()
        }
    };
    let parts = [
        fold(u.coord.key),
        u.coord.version.to_owned(),
        fold(u.coord.scope),
        u.coord.repo_id.to_owned(),
    ];
    let mut hasher = Sha256::new();
    for part in &parts {
        // Length-prefixed, so no two coordinates encode alike.
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    hasher.finalize().into()
}

/// Inserts `u` unless an upload is at its coordinate (`SQLite`).
/// `true` when inserted.
pub(super) async fn sqlite(pool: &SqlitePool, u: &NewUpload<'_>) -> Result<bool, sqlx::Error> {
    // `=` already compares byte for byte here.
    let done = sqlx::query(
        "INSERT INTO uploads \
         (id, key, version, scope, repoId, createdAt, folderName, transferToken, taskId, \
          cacheSize) \
         SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10 \
         WHERE NOT EXISTS (SELECT 1 FROM uploads \
           WHERE key = ?2 AND version = ?3 AND scope = ?4 AND repoId = ?5)",
    )
    .bind(u.id)
    .bind(u.coord.key)
    .bind(u.coord.version)
    .bind(u.coord.scope)
    .bind(u.coord.repo_id)
    .bind(u.created_at_ms)
    .bind(u.folder_name)
    .bind(new_transfer_token())
    .bind(u.task_id)
    .bind(u.cache_size)
    .execute(pool)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Inserts `u` unless an upload is at its coordinate (Postgres).
/// `true` when inserted.
pub(super) async fn postgres(pool: &PgPool, u: &NewUpload<'_>) -> Result<bool, sqlx::Error> {
    let digest = coord_digest(u, true);
    let mut lock_key = [0_u8; 8];
    lock_key.copy_from_slice(&digest[..8]);
    let mut tx = pool.begin().await?;
    // The statement snapshot must postdate the lock, whatever the
    // server's default isolation.
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(i64::from_be_bytes(lock_key))
        .execute(&mut *tx)
        .await?;
    // `=` already compares byte for byte here.
    let done = sqlx::query(
        "INSERT INTO uploads \
         (id, key, version, scope, \"repoId\", \"createdAt\", \"folderName\", \"transferToken\", \
          \"taskId\", \"cacheSize\") \
         SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10 \
         WHERE NOT EXISTS (SELECT 1 FROM uploads \
           WHERE key = $2 AND version = $3 AND scope = $4 AND \"repoId\" = $5)",
    )
    .bind(u.id)
    .bind(u.coord.key)
    .bind(u.coord.version)
    .bind(u.coord.scope)
    .bind(u.coord.repo_id)
    .bind(u.created_at_ms)
    .bind(u.folder_name)
    .bind(new_transfer_token())
    .bind(u.task_id)
    .bind(u.cache_size)
    .execute(&mut *tx)
    .await?;
    // Committing releases the lock.
    tx.commit().await?;
    Ok(done.rows_affected() == 1)
}

/// Inserts `u` unless an upload is at its coordinate (`MySQL`).
/// `true` when inserted.
pub(super) async fn mysql(
    pool: &MySqlPool,
    u: &NewUpload<'_>,
    case_sensitive: bool,
) -> Result<bool, sqlx::Error> {
    // 64 hex digits: `GET_LOCK`'s longest name.
    let lock_name = hex::encode(coord_digest(u, case_sensitive));
    let mut conn = pool.acquire().await?;
    let got: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, ?)")
        .bind(&lock_name)
        .bind(MYSQL_LOCK_TIMEOUT_SECS)
        .fetch_one(&mut *conn)
        .await?;
    if got != Some(1) {
        return Err(sqlx::Error::Protocol(format!(
            "timed out waiting for the reservation lock of upload {}",
            u.id
        )));
    }
    let inserted = mysql_check_and_insert(&mut conn, u, case_sensitive).await;
    let released = sqlx::query("SELECT RELEASE_LOCK(?)")
        .bind(&lock_name)
        .execute(&mut *conn)
        .await;
    if released.is_err() {
        // A pooled connection must never keep the lock.
        conn.close_on_drop();
    }
    let inserted = inserted?;
    released?;
    Ok(inserted)
}

async fn mysql_check_and_insert(
    conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
    u: &NewUpload<'_>,
    case_sensitive: bool,
) -> Result<bool, sqlx::Error> {
    let sql = if case_sensitive {
        "SELECT 1 FROM uploads WHERE `key` = ? AND version = ? AND scope = ? AND `repoId` = ? \
         AND CAST(`key` AS BINARY) = CAST(? AS BINARY) AND CAST(scope AS BINARY) = CAST(? AS BINARY) \
         LIMIT 1"
    } else {
        "SELECT 1 FROM uploads WHERE `key` = ? AND version = ? AND scope = ? AND `repoId` = ? \
         LIMIT 1"
    };
    let query = sqlx::query_scalar::<_, i32>(sql)
        .bind(u.coord.key)
        .bind(u.coord.version)
        .bind(u.coord.scope)
        .bind(u.coord.repo_id);
    let query = if case_sensitive {
        query.bind(u.coord.key).bind(u.coord.scope)
    } else {
        query
    };
    if query.fetch_optional(&mut **conn).await?.is_some() {
        return Ok(false);
    }
    sqlx::query(
        "INSERT INTO uploads \
         (id, `key`, version, scope, `repoId`, `createdAt`, `folderName`, `transferToken`, `taskId`, \
          `cacheSize`) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(u.id)
    .bind(u.coord.key)
    .bind(u.coord.version)
    .bind(u.coord.scope)
    .bind(u.coord.repo_id)
    .bind(u.created_at_ms)
    .bind(u.folder_name)
    .bind(new_transfer_token())
    .bind(u.task_id)
    .bind(u.cache_size)
    .execute(&mut **conn)
    .await?;
    Ok(true)
}
