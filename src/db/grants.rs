//! Download grants: the per-lookup download addresses of the
//! `eventemper` profile (Eventemper spec, `TransferAddresses`, as
//! amended by the maintainer answers of 2026-12-18, Q4).
//!
//! A grant is a `download_grants` row naming a cache entry by id, with
//! a 128-bit token (the id the address names) and an expiry. Rows live
//! in the database so an address works across restarts and replicas.
//! The foreign key to `cache_entries` cascades, so removing an entry
//! removes its grants; saving again keeps the entry's id, so the commit
//! revokes the entry's grants itself (the `revoke_*` helpers, called by
//! each driver's `upsert_cache_entry`).
//!
//! A grant also records the storage location the entry pointed at when
//! it was minted, and resolves only while the entry still points there.
//! That, not the revoke, is what guarantees a save-again kills every
//! older address: on Postgres a lookup can mint a grant after the
//! save's revoke and before its commit (the grant's foreign-key check,
//! `FOR KEY SHARE`, does not wait for the save's `FOR NO KEY UPDATE`),
//! and that grant names the replaced location.
//!
//! One function per driver and query, called from the `Db` / `DbTx`
//! impls, so the driver files stay under the length limit. The minting
//! insert copies the id from `cache_entries` (`INSERT ... SELECT`), so
//! a grant for an entry removed since the lookup matched it inserts
//! nothing and the caller answers a miss instead of a dead address. On
//! Postgres the insert can read the entry from its snapshot and then
//! find it gone in the foreign-key check (SQLSTATE 23503); that is the
//! same miss. So it is on `MySQL` under READ COMMITTED (error 1452).

use sqlx::mysql::{MySqlConnection, MySqlPool};
use sqlx::postgres::{PgConnection, PgPool};
use sqlx::sqlite::{SqliteConnection, SqlitePool};

use super::entities::StorageLocation;
use super::id::new_transfer_token;

// ---- SQLite ---------------------------------------------------------------

pub(super) async fn sqlite_create(
    pool: &SqlitePool,
    cache_entry_id: &str,
    expires_at_ms: i64,
) -> Result<Option<String>, sqlx::Error> {
    let token = new_transfer_token();
    let done = sqlx::query(
        "INSERT INTO download_grants (token, cacheEntryId, locationId, expiresAt) \
         SELECT ?, id, locationId, ? FROM cache_entries WHERE id = ?",
    )
    .bind(&token)
    .bind(expires_at_ms)
    .bind(cache_entry_id)
    .execute(pool)
    .await?;
    Ok((done.rows_affected() == 1).then_some(token))
}

pub(super) async fn sqlite_resolve(
    pool: &SqlitePool,
    token: &str,
    now_ms: i64,
) -> Result<Option<StorageLocation>, sqlx::Error> {
    sqlx::query_as(
        "SELECT sl.* FROM download_grants g \
         INNER JOIN cache_entries ce \
             ON ce.id = g.cacheEntryId AND ce.locationId = g.locationId \
         INNER JOIN storage_locations sl ON sl.id = g.locationId \
         WHERE g.token = ? AND g.expiresAt > ?",
    )
    .bind(token)
    .bind(now_ms)
    .fetch_optional(pool)
    .await
}

pub(super) async fn sqlite_delete_expired(
    pool: &SqlitePool,
    now_ms: i64,
) -> Result<u64, sqlx::Error> {
    let done = sqlx::query("DELETE FROM download_grants WHERE expiresAt <= ?")
        .bind(now_ms)
        .execute(pool)
        .await?;
    Ok(done.rows_affected())
}

pub(super) async fn sqlite_revoke(
    conn: &mut SqliteConnection,
    cache_entry_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM download_grants WHERE cacheEntryId = ?")
        .bind(cache_entry_id)
        .execute(conn)
        .await?;
    Ok(())
}

// ---- Postgres -------------------------------------------------------------

pub(super) async fn postgres_create(
    pool: &PgPool,
    cache_entry_id: &str,
    expires_at_ms: i64,
) -> Result<Option<String>, sqlx::Error> {
    let token = new_transfer_token();
    let done = sqlx::query(
        "INSERT INTO download_grants (token, \"cacheEntryId\", \"locationId\", \"expiresAt\") \
         SELECT $1, id, \"locationId\", $2 FROM cache_entries WHERE id = $3",
    )
    .bind(&token)
    .bind(expires_at_ms)
    .bind(cache_entry_id)
    .execute(pool)
    .await;
    match done {
        Ok(done) => Ok((done.rows_affected() == 1).then_some(token)),
        // The entry was removed between the insert's read and its
        // foreign-key check: the same miss as an entry already gone.
        Err(e) if is_foreign_key_violation(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// `foreign_key_violation` (SQLSTATE 23503).
fn is_foreign_key_violation(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(sqlx::error::DatabaseError::code)
        .as_deref()
        == Some("23503")
}

pub(super) async fn postgres_resolve(
    pool: &PgPool,
    token: &str,
    now_ms: i64,
) -> Result<Option<StorageLocation>, sqlx::Error> {
    sqlx::query_as(
        "SELECT sl.* FROM download_grants g \
         INNER JOIN cache_entries ce \
             ON ce.id = g.\"cacheEntryId\" AND ce.\"locationId\" = g.\"locationId\" \
         INNER JOIN storage_locations sl ON sl.id = g.\"locationId\" \
         WHERE g.token = $1 AND g.\"expiresAt\" > $2",
    )
    .bind(token)
    .bind(now_ms)
    .fetch_optional(pool)
    .await
}

pub(super) async fn postgres_delete_expired(
    pool: &PgPool,
    now_ms: i64,
) -> Result<u64, sqlx::Error> {
    let done = sqlx::query("DELETE FROM download_grants WHERE \"expiresAt\" <= $1")
        .bind(now_ms)
        .execute(pool)
        .await?;
    Ok(done.rows_affected())
}

pub(super) async fn postgres_revoke(
    conn: &mut PgConnection,
    cache_entry_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM download_grants WHERE \"cacheEntryId\" = $1")
        .bind(cache_entry_id)
        .execute(conn)
        .await?;
    Ok(())
}

// ---- MySQL ----------------------------------------------------------------

pub(super) async fn mysql_create(
    pool: &MySqlPool,
    cache_entry_id: &str,
    expires_at_ms: i64,
) -> Result<Option<String>, sqlx::Error> {
    let token = new_transfer_token();
    let done = sqlx::query(
        "INSERT INTO download_grants (token, `cacheEntryId`, `locationId`, `expiresAt`) \
         SELECT ?, id, `locationId`, ? FROM cache_entries WHERE id = ?",
    )
    .bind(&token)
    .bind(expires_at_ms)
    .bind(cache_entry_id)
    .execute(pool)
    .await;
    match done {
        Ok(done) => Ok((done.rows_affected() == 1).then_some(token)),
        // Under READ COMMITTED the insert's read takes no lock, so the
        // entry can be removed before its foreign-key check: the same
        // miss as an entry already gone.
        Err(e) if is_mysql_missing_parent(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// `ER_NO_REFERENCED_ROW_2` (1452). Its SQLSTATE, 23000, is shared by
/// every integrity error, so the vendor number is what tells it apart.
fn is_mysql_missing_parent(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .is_some_and(|e| e.number() == 1452)
}

pub(super) async fn mysql_resolve(
    pool: &MySqlPool,
    token: &str,
    now_ms: i64,
) -> Result<Option<StorageLocation>, sqlx::Error> {
    sqlx::query_as(
        "SELECT sl.* FROM download_grants g \
         INNER JOIN cache_entries ce \
             ON ce.id = g.`cacheEntryId` AND ce.`locationId` = g.`locationId` \
         INNER JOIN storage_locations sl ON sl.id = g.`locationId` \
         WHERE g.token = ? AND g.`expiresAt` > ?",
    )
    .bind(token)
    .bind(now_ms)
    .fetch_optional(pool)
    .await
}

pub(super) async fn mysql_delete_expired(
    pool: &MySqlPool,
    now_ms: i64,
) -> Result<u64, sqlx::Error> {
    let done = sqlx::query("DELETE FROM download_grants WHERE `expiresAt` <= ?")
        .bind(now_ms)
        .execute(pool)
        .await?;
    Ok(done.rows_affected())
}

pub(super) async fn mysql_revoke(
    conn: &mut MySqlConnection,
    cache_entry_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM download_grants WHERE `cacheEntryId` = ?")
        .bind(cache_entry_id)
        .execute(conn)
        .await?;
    Ok(())
}
