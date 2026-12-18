//! `MySQL` driver: concrete [`Db`] / [`DbTx`] implementations and all
//! `MySQL`-dialect SQL literals.
//!
//! Mirror of `postgres.rs` — the conformance suite is driver-agnostic,
//! so the only per-dialect differences are the SQL literal flavour.
//! A reviewer comparing the three drivers diffs this file against
//! `postgres.rs` and `sqlite.rs` side-by-side.
//!
//! # Column quoting
//!
//! Upstream's Kysely emits mixed-case columns verbatim (`"folderName"`,
//! `"locationId"`, etc.). `MySQL` folds identifiers based on
//! `lower_case_table_names`; backtick-quoting every camelCase column
//! preserves case and keeps a database populated by the upstream server
//! observably compatible. `key` is also a reserved word, so it's
//! backtick-quoted in every reference even though it isn't camelCase.
//!
//! # Placeholders
//!
//! `MySQL` uses positional `?` placeholders; the same value bound twice
//! is bound twice (no `$1` reuse trick like Postgres has).

use async_trait::async_trait;
use sqlx::ConnectOptions;
use sqlx::mysql::{MySqlConnectOptions, MySqlPool, MySqlPoolOptions};

use super::entities::{
    CacheEntry, CacheEntryCoord, CacheEntryFilter, MergeState, NewUpload, RepoUsage,
    StorageLocation, Upload,
};
use super::id::new_transfer_token;
use super::{Db, DbError, DbTx, ScopeQuery, escape_like_pattern};

/// Match upstream's `connectionLimit: 10` for `MySQL` — same parity
/// argument as the Postgres pool size in `postgres.rs:30`.
const MYSQL_MAX_CONNECTIONS: u32 = 10;

/// `MySQL`-backed [`Db`]. Wraps an `sqlx::MySqlPool`.
#[derive(Debug, Clone)]
pub struct MysqlDb {
    pool: MySqlPool,
}

impl MysqlDb {
    /// Connects to `MySQL` with `max_connections = 10` (match upstream).
    ///
    /// # Errors
    /// Returns [`DbError::Sqlx`] if the URL is malformed or the pool
    /// cannot connect.
    pub async fn connect(url: &str) -> Result<Self, DbError> {
        let opts: MySqlConnectOptions = url
            .parse::<MySqlConnectOptions>()?
            .disable_statement_logging();
        let pool = MySqlPoolOptions::new()
            .max_connections(MYSQL_MAX_CONNECTIONS)
            .connect_with(opts)
            .await?;
        Ok(Self { pool })
    }
}

/// SQL suffix that makes a coordinate match keep letter case: the
/// default utf8mb4 collation folds case (and accents) in `key = ?` and
/// `scope = ?`, so strict matching ([`MatchRules::Strict`]) adds
/// byte-wise comparisons next to the collation ones, which still let
/// the indexes narrow. Takes the table alias prefix (`""` or `"ce."`);
/// the caller binds `key` then `scope` once more.
///
/// [`MatchRules::Strict`]: super::entities::MatchRules::Strict
macro_rules! bytewise_key_scope {
    ($alias:literal) => {
        concat!(
            " AND CAST(",
            $alias,
            "`key` AS BINARY) = CAST(? AS BINARY) AND CAST(",
            $alias,
            "scope AS BINARY) = CAST(? AS BINARY)",
        )
    };
}

#[path = "mysql_tx.rs"]
mod tx;
pub use tx::MysqlTx;

#[async_trait]
impl Db for MysqlDb {
    async fn migrate(&self) -> Result<(), DbError> {
        sqlx::migrate!("./migrations/mysql").run(&self.pool).await?;
        Ok(())
    }

    async fn begin(&self) -> Result<Box<dyn DbTx + '_>, sqlx::Error> {
        let tx = self.pool.begin().await?;
        Ok(Box::new(MysqlTx { tx }))
    }

    async fn create_upload(&self, u: NewUpload<'_>) -> Result<Upload, sqlx::Error> {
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
        .execute(&self.pool)
        .await?;

        self.find_upload_by_id(u.id)
            .await?
            .ok_or(sqlx::Error::RowNotFound)
    }

    async fn reserve_upload(
        &self,
        u: NewUpload<'_>,
        case_sensitive: bool,
    ) -> Result<Option<Upload>, sqlx::Error> {
        if !super::reserve::mysql(&self.pool, &u, case_sensitive).await? {
            return Ok(None);
        }
        self.find_upload_by_id(u.id).await
    }

    async fn find_upload_by_id(&self, id: i64) -> Result<Option<Upload>, sqlx::Error> {
        sqlx::query_as("SELECT * FROM uploads WHERE id = ?")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
    }

    async fn find_upload_by_transfer_token(
        &self,
        token: &str,
    ) -> Result<Option<Upload>, sqlx::Error> {
        sqlx::query_as("SELECT * FROM uploads WHERE `transferToken` = ?")
            .bind(token)
            .fetch_optional(&self.pool)
            .await
    }

    async fn find_upload_by_coord(
        &self,
        coord: CacheEntryCoord<'_>,
        case_sensitive: bool,
    ) -> Result<Option<Upload>, sqlx::Error> {
        macro_rules! select_upload {
            () => {
                "SELECT * FROM uploads WHERE `key` = ? AND version = ? AND scope = ? AND `repoId` = ?"
            };
        }
        let sql = if case_sensitive {
            concat!(select_upload!(), bytewise_key_scope!(""))
        } else {
            select_upload!()
        };
        let query = sqlx::query_as(sql)
            .bind(coord.key)
            .bind(coord.version)
            .bind(coord.scope)
            .bind(coord.repo_id);
        let query = if case_sensitive {
            query.bind(coord.key).bind(coord.scope)
        } else {
            query
        };
        query.fetch_optional(&self.pool).await
    }

    async fn find_upload_by_coord_and_task(
        &self,
        coord: CacheEntryCoord<'_>,
        case_sensitive: bool,
        task_id: i64,
    ) -> Result<Option<Upload>, sqlx::Error> {
        macro_rules! select_task_upload {
            () => {
                "SELECT * FROM uploads WHERE `key` = ? AND version = ? AND scope = ? \
                 AND `repoId` = ? AND `taskId` = ?"
            };
        }
        let sql = if case_sensitive {
            concat!(select_task_upload!(), bytewise_key_scope!(""))
        } else {
            select_task_upload!()
        };
        let query = sqlx::query_as(sql)
            .bind(coord.key)
            .bind(coord.version)
            .bind(coord.scope)
            .bind(coord.repo_id)
            .bind(task_id);
        let query = if case_sensitive {
            query.bind(coord.key).bind(coord.scope)
        } else {
            query
        };
        query.fetch_optional(&self.pool).await
    }

    async fn increment_upload_started(&self, id: i64) -> Result<bool, sqlx::Error> {
        // The counter always changes, so a live row counts 1 whether
        // the server reports matched or changed rows.
        let done = sqlx::query(
            "UPDATE uploads SET `startedPartUploadCount` = `startedPartUploadCount` + 1 WHERE id = ?",
        )
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() == 1)
    }

    async fn increment_upload_finished(&self, id: i64, now_ms: i64) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE uploads \
             SET `finishedPartUploadCount` = `finishedPartUploadCount` + 1, \
                 `lastPartUploadedAt` = ? \
             WHERE id = ?",
        )
        .bind(now_ms)
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn touch_upload(&self, id: i64, now_ms: i64) -> Result<bool, sqlx::Error> {
        let done = sqlx::query("UPDATE uploads SET `lastPartUploadedAt` = ? WHERE id = ?")
            .bind(now_ms)
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(done.rows_affected() == 1)
    }

    async fn delete_upload(&self, id: i64) -> Result<bool, sqlx::Error> {
        let done = sqlx::query("DELETE FROM uploads WHERE id = ?")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(done.rows_affected() == 1)
    }

    async fn find_location_for_entry(
        &self,
        cache_entry_id: &str,
    ) -> Result<Option<StorageLocation>, sqlx::Error> {
        sqlx::query_as(
            "SELECT sl.* FROM storage_locations sl \
             INNER JOIN cache_entries ce ON ce.`locationId` = sl.id \
             WHERE ce.id = ?",
        )
        .bind(cache_entry_id)
        .fetch_optional(&self.pool)
        .await
    }

    async fn touch_location_downloaded(
        &self,
        location_id: &str,
        now_ms: i64,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE storage_locations SET `lastDownloadedAt` = ? WHERE id = ?")
            .bind(now_ms)
            .bind(location_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn try_mark_merge_started(
        &self,
        location_id: &str,
        now_ms: i64,
    ) -> Result<bool, sqlx::Error> {
        let rows = sqlx::query(
            "UPDATE storage_locations SET `mergeStartedAt` = ? \
             WHERE id = ? AND `mergeStartedAt` IS NULL AND `mergedAt` IS NULL",
        )
        .bind(now_ms)
        .bind(location_id)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(rows == 1)
    }

    async fn mark_merged(&self, location_id: &str, now_ms: i64) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE storage_locations SET `mergedAt` = ? WHERE id = ?")
            .bind(now_ms)
            .bind(location_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn reset_merge_flags(&self, location_id: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE storage_locations SET `mergeStartedAt` = NULL, `mergedAt` = NULL WHERE id = ?",
        )
        .bind(location_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get_merge_state(&self, location_id: &str) -> Result<Option<MergeState>, sqlx::Error> {
        sqlx::query_as::<_, MergeState>(
            "SELECT `mergeStartedAt`, `mergedAt` FROM storage_locations WHERE id = ?",
        )
        .bind(location_id)
        .fetch_optional(&self.pool)
        .await
    }

    async fn clear_stale_merge_claims(&self, cutoff_ms: i64) -> Result<u64, sqlx::Error> {
        let rows = sqlx::query(
            "UPDATE storage_locations SET `mergeStartedAt` = NULL \
             WHERE `mergeStartedAt` IS NOT NULL \
               AND `mergedAt` IS NULL \
               AND `mergeStartedAt` < ?",
        )
        .bind(cutoff_ms)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(rows)
    }

    async fn find_stale_uploads(
        &self,
        cutoff_ms: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<Upload>, sqlx::Error> {
        // ORDER BY id pins a stable page order — same rationale as the
        // postgres sibling at `postgres.rs:234-236`.
        sqlx::query_as(
            "SELECT * FROM uploads \
             WHERE `createdAt` < ? \
               AND (`lastPartUploadedAt` IS NULL OR `lastPartUploadedAt` < ?) \
             ORDER BY id \
             LIMIT ? OFFSET ?",
        )
        .bind(cutoff_ms)
        .bind(cutoff_ms)
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
    }

    async fn find_expired_locations(
        &self,
        cutoff_ms: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error> {
        sqlx::query_as(
            "SELECT * FROM storage_locations \
             WHERE `lastDownloadedAt` < ? \
             ORDER BY id \
             LIMIT ? OFFSET ?",
        )
        .bind(cutoff_ms)
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
    }

    async fn find_unused_locations(
        &self,
        cutoff_ms: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error> {
        sqlx::query_as(
            "SELECT sl.* FROM storage_locations sl \
             JOIN cache_entries ce ON ce.`locationId` = sl.id \
             WHERE sl.`lastDownloadedAt` IS NULL AND ce.`updatedAt` < ? \
             ORDER BY sl.id \
             LIMIT ? OFFSET ?",
        )
        .bind(cutoff_ms)
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
    }

    async fn find_orphan_locations(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error> {
        sqlx::query_as(
            "SELECT sl.* FROM storage_locations sl \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM cache_entries ce WHERE ce.`locationId` = sl.id \
             ) \
             ORDER BY sl.id \
             LIMIT ? OFFSET ?",
        )
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
    }

    async fn find_merged_with_parts(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error> {
        sqlx::query_as(
            "SELECT * FROM storage_locations \
             WHERE `mergedAt` IS NOT NULL AND `partsDeletedAt` IS NULL \
             ORDER BY id \
             LIMIT ? OFFSET ?",
        )
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
    }

    async fn find_unsized_locations(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error> {
        sqlx::query_as(
            "SELECT sl.* FROM storage_locations sl \
             WHERE sl.`sizeBytes` IS NULL AND EXISTS ( \
                 SELECT 1 FROM cache_entries ce WHERE ce.`locationId` = sl.id \
             ) \
             ORDER BY sl.id \
             LIMIT ? OFFSET ?",
        )
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
    }

    async fn set_location_size(
        &self,
        location_id: &str,
        size_bytes: i64,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE storage_locations SET `sizeBytes` = ? WHERE id = ?")
            .bind(size_bytes)
            .bind(location_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn find_repos_over_size(&self, max_bytes: i64) -> Result<Vec<RepoUsage>, sqlx::Error> {
        sqlx::query_as(
            "SELECT ce.`repoId` AS `repoId`, \
                    CAST(SUM(COALESCE(sl.`sizeBytes`, 0)) AS SIGNED) AS `totalBytes` \
             FROM cache_entries ce \
             JOIN storage_locations sl ON sl.id = ce.`locationId` \
             GROUP BY ce.`repoId` \
             HAVING SUM(COALESCE(sl.`sizeBytes`, 0)) > ? \
             ORDER BY ce.`repoId`",
        )
        .bind(max_bytes)
        .fetch_all(&self.pool)
        .await
    }

    async fn find_repo_locations_lru(
        &self,
        repo_id: &str,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error> {
        sqlx::query_as(
            "SELECT sl.* FROM storage_locations sl \
             JOIN cache_entries ce ON ce.`locationId` = sl.id \
             WHERE ce.`repoId` = ? \
             ORDER BY GREATEST(ce.`updatedAt`, COALESCE(sl.`lastDownloadedAt`, 0)), sl.id \
             LIMIT ? OFFSET ?",
        )
        .bind(repo_id)
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
    }

    async fn list_cache_entries(
        &self,
        scope: Option<&str>,
        repo_id: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<CacheEntry>, sqlx::Error> {
        // `MySQL` placeholders are positional: each `?` consumes the next
        // bound value, so the optional-filter pattern binds the same
        // value twice (Postgres can reference `$1` twice; `MySQL` can't).
        sqlx::query_as(
            "SELECT * FROM cache_entries \
             WHERE (? IS NULL OR scope = ?) \
               AND (? IS NULL OR `repoId` = ?) \
             ORDER BY `updatedAt` DESC, id \
             LIMIT ? OFFSET ?",
        )
        .bind(scope)
        .bind(scope)
        .bind(repo_id)
        .bind(repo_id)
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
    }

    async fn count_cache_entries(
        &self,
        scope: Option<&str>,
        repo_id: Option<&str>,
    ) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM cache_entries \
             WHERE (? IS NULL OR scope = ?) \
               AND (? IS NULL OR `repoId` = ?)",
        )
        .bind(scope)
        .bind(scope)
        .bind(repo_id)
        .bind(repo_id)
        .fetch_one(&self.pool)
        .await
    }

    async fn list_storage_locations(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error> {
        sqlx::query_as("SELECT * FROM storage_locations ORDER BY id LIMIT ? OFFSET ?")
            .bind(limit)
            .bind(offset)
            .fetch_all(&self.pool)
            .await
    }

    async fn count_storage_locations(&self) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar("SELECT COUNT(*) FROM storage_locations")
            .fetch_one(&self.pool)
            .await
    }

    async fn find_cache_entry_by_id(&self, id: &str) -> Result<Option<CacheEntry>, sqlx::Error> {
        sqlx::query_as("SELECT * FROM cache_entries WHERE id = ?")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
    }

    async fn find_storage_location_by_id(
        &self,
        id: &str,
    ) -> Result<Option<StorageLocation>, sqlx::Error> {
        sqlx::query_as("SELECT * FROM storage_locations WHERE id = ?")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
    }

    async fn delete_cache_entries_by_filter(
        &self,
        filter: CacheEntryFilter<'_>,
    ) -> Result<u64, sqlx::Error> {
        // MySQL placeholders are positional: each `?` consumes the
        // next bound value, so we bind each filter twice (once for
        // the IS-NULL check, once for the equality predicate). Same
        // pattern as `list_cache_entries` in this file.
        let rows = sqlx::query(
            "DELETE FROM cache_entries \
             WHERE (? IS NULL OR `key` = ?) \
               AND (? IS NULL OR version = ?) \
               AND (? IS NULL OR scope = ?) \
               AND (? IS NULL OR `repoId` = ?)",
        )
        .bind(filter.key)
        .bind(filter.key)
        .bind(filter.version)
        .bind(filter.version)
        .bind(filter.scope)
        .bind(filter.scope)
        .bind(filter.repo_id)
        .bind(filter.repo_id)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(rows)
    }

    async fn find_entry_by_exact_key(
        &self,
        key: &str,
        q: &ScopeQuery<'_>,
    ) -> Result<Option<CacheEntry>, sqlx::Error> {
        // The default utf8mb4 collation folds letter case (and
        // accents). Strict matching adds byte-wise comparisons of key
        // and scope next to the collation ones, which still let the
        // index narrow.
        let sql = if q.case_sensitive {
            "SELECT * FROM cache_entries \
             WHERE `key` = ? AND version = ? AND scope = ? AND `repoId` = ? \
             AND CAST(`key` AS BINARY) = CAST(? AS BINARY) \
             AND CAST(scope AS BINARY) = CAST(? AS BINARY) \
             ORDER BY `updatedAt` DESC LIMIT 1"
        } else {
            "SELECT * FROM cache_entries \
             WHERE `key` = ? AND version = ? AND scope = ? AND `repoId` = ? \
             ORDER BY `updatedAt` DESC LIMIT 1"
        };
        let query = sqlx::query_as(sql)
            .bind(key)
            .bind(q.version)
            .bind(q.scope)
            .bind(q.repo_id);
        let query = if q.case_sensitive {
            query.bind(key).bind(q.scope)
        } else {
            query
        };
        query.fetch_optional(&self.pool).await
    }

    async fn find_entry_by_prefix_key(
        &self,
        key: &str,
        q: &ScopeQuery<'_>,
    ) -> Result<Option<CacheEntry>, sqlx::Error> {
        let pattern = format!("{}%", escape_like_pattern(key));
        // `MySQL` string literals process `\` once before the LIKE engine
        // sees the value, so the SQL escape character must be doubled
        // in the source: `'\\\\'` here is literal `\\` reaching `MySQL`,
        // which the LIKE engine then sees as the escape character `\`.
        // Postgres consumes one fewer escape pass, hence the asymmetry
        // with `postgres.rs:392`.
        // Strict matching adds a byte-wise prefix comparison, as in
        // `find_entry_by_exact_key`; both sides count bytes.
        let sql = if q.case_sensitive {
            "SELECT * FROM cache_entries \
             WHERE `key` LIKE ? ESCAPE '\\\\' AND version = ? AND scope = ? AND `repoId` = ? \
             AND LEFT(CAST(`key` AS BINARY), LENGTH(CAST(? AS BINARY))) = CAST(? AS BINARY) \
             AND CAST(scope AS BINARY) = CAST(? AS BINARY) \
             ORDER BY `updatedAt` DESC LIMIT 1"
        } else {
            "SELECT * FROM cache_entries \
             WHERE `key` LIKE ? ESCAPE '\\\\' AND version = ? AND scope = ? AND `repoId` = ? \
             ORDER BY `updatedAt` DESC LIMIT 1"
        };
        let query = sqlx::query_as(sql)
            .bind(&pattern)
            .bind(q.version)
            .bind(q.scope)
            .bind(q.repo_id);
        let query = if q.case_sensitive {
            query.bind(key).bind(key).bind(q.scope)
        } else {
            query
        };
        query.fetch_optional(&self.pool).await
    }
}
