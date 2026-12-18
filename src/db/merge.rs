//! Lazy-merge state queries (issue #15): the `mergeStartedAt` /
//! `mergedAt` columns of `storage_locations`. See the [`super::Db`]
//! methods of the same names for the semantics.
//!
//! One function per driver and query, called from each driver's `Db`
//! impl, so the driver files stay under the length limit (as
//! `grants.rs` does).

use sqlx::mysql::MySqlPool;
use sqlx::postgres::PgPool;
use sqlx::sqlite::SqlitePool;

use super::entities::MergeState;

// ---- SQLite ---------------------------------------------------------------

pub(super) async fn sqlite_try_mark_merge_started(
    pool: &SqlitePool,
    location_id: &str,
    now_ms: i64,
) -> Result<bool, sqlx::Error> {
    let rows = sqlx::query(
        "UPDATE storage_locations SET mergeStartedAt = ? \
         WHERE id = ? AND mergeStartedAt IS NULL AND mergedAt IS NULL",
    )
    .bind(now_ms)
    .bind(location_id)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(rows == 1)
}

pub(super) async fn sqlite_mark_merged(
    pool: &SqlitePool,
    location_id: &str,
    now_ms: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE storage_locations SET mergedAt = ? WHERE id = ?")
        .bind(now_ms)
        .bind(location_id)
        .execute(pool)
        .await?;
    Ok(())
}

pub(super) async fn sqlite_reset_merge_flags(
    pool: &SqlitePool,
    location_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE storage_locations SET mergeStartedAt = NULL, mergedAt = NULL WHERE id = ?")
        .bind(location_id)
        .execute(pool)
        .await?;
    Ok(())
}

pub(super) async fn sqlite_get_merge_state(
    pool: &SqlitePool,
    location_id: &str,
) -> Result<Option<MergeState>, sqlx::Error> {
    sqlx::query_as::<_, MergeState>(
        "SELECT mergeStartedAt, mergedAt FROM storage_locations WHERE id = ?",
    )
    .bind(location_id)
    .fetch_optional(pool)
    .await
}

pub(super) async fn sqlite_clear_stale_merge_claims(
    pool: &SqlitePool,
    cutoff_ms: i64,
) -> Result<u64, sqlx::Error> {
    let rows = sqlx::query(
        "UPDATE storage_locations SET mergeStartedAt = NULL \
         WHERE mergeStartedAt IS NOT NULL \
           AND mergedAt IS NULL \
           AND mergeStartedAt < ?",
    )
    .bind(cutoff_ms)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(rows)
}

// ---- Postgres -------------------------------------------------------------

pub(super) async fn postgres_try_mark_merge_started(
    pool: &PgPool,
    location_id: &str,
    now_ms: i64,
) -> Result<bool, sqlx::Error> {
    let rows = sqlx::query(
        "UPDATE storage_locations SET \"mergeStartedAt\" = $1 \
         WHERE id = $2 AND \"mergeStartedAt\" IS NULL AND \"mergedAt\" IS NULL",
    )
    .bind(now_ms)
    .bind(location_id)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(rows == 1)
}

pub(super) async fn postgres_mark_merged(
    pool: &PgPool,
    location_id: &str,
    now_ms: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE storage_locations SET \"mergedAt\" = $1 WHERE id = $2")
        .bind(now_ms)
        .bind(location_id)
        .execute(pool)
        .await?;
    Ok(())
}

pub(super) async fn postgres_reset_merge_flags(
    pool: &PgPool,
    location_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE storage_locations SET \"mergeStartedAt\" = NULL, \"mergedAt\" = NULL WHERE id = $1",
    )
    .bind(location_id)
    .execute(pool)
    .await?;
    Ok(())
}

pub(super) async fn postgres_get_merge_state(
    pool: &PgPool,
    location_id: &str,
) -> Result<Option<MergeState>, sqlx::Error> {
    sqlx::query_as::<_, MergeState>(
        "SELECT \"mergeStartedAt\", \"mergedAt\" FROM storage_locations WHERE id = $1",
    )
    .bind(location_id)
    .fetch_optional(pool)
    .await
}

pub(super) async fn postgres_clear_stale_merge_claims(
    pool: &PgPool,
    cutoff_ms: i64,
) -> Result<u64, sqlx::Error> {
    let rows = sqlx::query(
        "UPDATE storage_locations SET \"mergeStartedAt\" = NULL \
         WHERE \"mergeStartedAt\" IS NOT NULL \
           AND \"mergedAt\" IS NULL \
           AND \"mergeStartedAt\" < $1",
    )
    .bind(cutoff_ms)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(rows)
}

// ---- MySQL ----------------------------------------------------------------

pub(super) async fn mysql_try_mark_merge_started(
    pool: &MySqlPool,
    location_id: &str,
    now_ms: i64,
) -> Result<bool, sqlx::Error> {
    let rows = sqlx::query(
        "UPDATE storage_locations SET `mergeStartedAt` = ? \
         WHERE id = ? AND `mergeStartedAt` IS NULL AND `mergedAt` IS NULL",
    )
    .bind(now_ms)
    .bind(location_id)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(rows == 1)
}

pub(super) async fn mysql_mark_merged(
    pool: &MySqlPool,
    location_id: &str,
    now_ms: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE storage_locations SET `mergedAt` = ? WHERE id = ?")
        .bind(now_ms)
        .bind(location_id)
        .execute(pool)
        .await?;
    Ok(())
}

pub(super) async fn mysql_reset_merge_flags(
    pool: &MySqlPool,
    location_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE storage_locations SET `mergeStartedAt` = NULL, `mergedAt` = NULL WHERE id = ?",
    )
    .bind(location_id)
    .execute(pool)
    .await?;
    Ok(())
}

pub(super) async fn mysql_get_merge_state(
    pool: &MySqlPool,
    location_id: &str,
) -> Result<Option<MergeState>, sqlx::Error> {
    sqlx::query_as::<_, MergeState>(
        "SELECT `mergeStartedAt`, `mergedAt` FROM storage_locations WHERE id = ?",
    )
    .bind(location_id)
    .fetch_optional(pool)
    .await
}

pub(super) async fn mysql_clear_stale_merge_claims(
    pool: &MySqlPool,
    cutoff_ms: i64,
) -> Result<u64, sqlx::Error> {
    let rows = sqlx::query(
        "UPDATE storage_locations SET `mergeStartedAt` = NULL \
         WHERE `mergeStartedAt` IS NOT NULL \
           AND `mergedAt` IS NULL \
           AND `mergeStartedAt` < ?",
    )
    .bind(cutoff_ms)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(rows)
}
