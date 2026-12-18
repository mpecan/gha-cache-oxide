//! Database access layer for the cache's metadata tables.
//!
//! [`Db`] and [`DbTx`] are traits implemented once per driver
//! ([`SqliteDb`] / [`PostgresDb`] in `sqlite.rs` / `postgres.rs`).
//! A running server picks exactly one driver via configuration, so the
//! enum-dispatch that used to live here produced two match arms on
//! every query for no runtime benefit; the trait split collapses each
//! query to a single pool operation, with the dialect-specific SQL
//! literal next to the pool it runs against.
//!
//! `AppState` stores `Arc<dyn Db>`, and functions in the request path
//! take `&dyn Db` / `&mut dyn DbTx`. Tests that need raw SQL against
//! the `SQLite` pool for setup or read-back reach in via
//! [`Db::as_sqlite_pool`] — it returns `None` for non-`SQLite`
//! implementations.
//!
//! # Postgres column quoting
//!
//! Upstream's Kysely writes mixed-case columns verbatim (`"folderName"`,
//! `"locationId"`, etc.). Postgres folds unquoted identifiers to
//! lowercase, so every camelCase column name is double-quoted in the
//! Postgres SQL strings in `postgres.rs`. A bucket populated by the
//! upstream server remains readable by this adapter and vice-versa.

mod chunk_claims;
pub mod entities;
mod grants;
pub mod id;
mod matching;
mod merge;
mod mysql;
mod postgres;
mod reserve;
mod sqlite;
mod tx;

use async_trait::async_trait;

use crate::db::entities::{
    CacheEntry, CacheEntryCoord, CacheEntryFilter, MatchRequest, MatchedEntry, MergeState,
    NewUpload, RepoUsage, StorageLocation, Upload,
};

pub use chunk_claims::ChunkClaim;
pub use mysql::MysqlDb;
pub use postgres::PostgresDb;
pub use sqlite::SqliteDb;
pub use tx::DbTx;

/// Errors produced by the database layer. New variants are added as
/// specific queries start producing their own error kinds.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    #[error("sqlx error: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
}

/// Scope of a single-query lookup inside [`Db::match_cache_entry`].
/// Grouped so the per-driver `find_entry_by_*` methods stay at three
/// args.
#[derive(Debug, Clone, Copy)]
pub struct ScopeQuery<'a> {
    pub version: &'a str,
    pub scope: &'a str,
    pub repo_id: &'a str,
    /// Compare keys byte for byte, letter case kept, even on a driver
    /// whose default comparison folds case ([`MatchRules::Strict`](entities::MatchRules::Strict)).
    pub case_sensitive: bool,
}

/// Database handle — the only interface the request path sees.
///
/// Implementors live in `sqlite.rs` and `postgres.rs`. The request
/// path never names a concrete type directly: handlers take
/// `&dyn Db`, and [`AppState`](crate::state::AppState) holds
/// `Arc<dyn Db>`.
///
/// # Default methods
///
/// [`Db::match_cache_entry`] is a default method — the walk across
/// scopes and restore keys is dialect-independent; only the two
/// lookup queries ([`find_entry_by_exact_key`](Db::find_entry_by_exact_key)
/// and [`find_entry_by_prefix_key`](Db::find_entry_by_prefix_key))
/// vary per driver.
#[async_trait]
pub trait Db: Send + Sync {
    /// Runs pending migrations from the driver's migration directory.
    /// Idempotent — calling twice is a no-op.
    ///
    /// # Errors
    /// Returns [`DbError::Migrate`] if any migration fails. On failure
    /// the database may be in a partially-migrated state.
    async fn migrate(&self) -> Result<(), DbError>;

    /// Begins a transaction on the underlying pool. The returned handle
    /// is `Box<dyn DbTx + '_>` so the caller never sees driver-specific
    /// types; transaction-scoped helpers live on [`DbTx`].
    ///
    /// # Errors
    /// Returns `sqlx::Error` if the pool cannot issue a new transaction.
    async fn begin(&self) -> Result<Box<dyn DbTx + '_>, sqlx::Error>;

    // ---- uploads -------------------------------------------------------

    /// Inserts a new `uploads` row and returns the fully-populated entity.
    ///
    /// Mints the row's `transferToken` (see
    /// [`id::new_transfer_token`]): every reservation gets one, whatever
    /// the profile, so the token is never caller-chosen.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on insert or read-back failure.
    async fn create_upload(&self, u: NewUpload<'_>) -> Result<Upload, sqlx::Error>;

    /// As [`Self::create_upload`], but only while no upload is at
    /// `u.coord` (compared as [`Self::find_upload_by_coord`] does with
    /// `case_sensitive`), atomically: of concurrent reservations of one
    /// coordinate exactly one inserts. `None` when an upload is there.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on lock, insert or read-back failure.
    async fn reserve_upload(
        &self,
        u: NewUpload<'_>,
        case_sensitive: bool,
    ) -> Result<Option<Upload>, sqlx::Error>;

    /// Reads a row from `uploads` by primary key.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_upload_by_id(&self, id: i64) -> Result<Option<Upload>, sqlx::Error>;

    /// Reads a row from `uploads` by its `transferToken`, compared byte
    /// for byte on every driver. Backs the `eventemper` profile's upload
    /// address, which names the token instead of the numeric id.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_upload_by_transfer_token(
        &self,
        token: &str,
    ) -> Result<Option<Upload>, sqlx::Error>;

    /// Reads a row from `uploads` matching the given coordinates.
    ///
    /// With `case_sensitive` (the [`MatchRules::Strict`](entities::MatchRules::Strict) rules), `key`
    /// and `scope` compare byte for byte even on a driver whose default
    /// comparison folds letter case (`MySQL`); without it each driver
    /// compares as it always has.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_upload_by_coord(
        &self,
        coord: CacheEntryCoord<'_>,
        case_sensitive: bool,
    ) -> Result<Option<Upload>, sqlx::Error>;

    /// Reads the row from `uploads` at the given coordinates that task
    /// `task_id` reserved, compared as [`Db::find_upload_by_coord`]
    /// compares. Matrix siblings may each hold a row at one coordinate
    /// (reservation is check-then-insert); this picks the caller's own,
    /// never a sibling's (Eventemper spec, `TheCacheTokenCarriesTheScope`).
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_upload_by_coord_and_task(
        &self,
        coord: CacheEntryCoord<'_>,
        case_sensitive: bool,
        task_id: i64,
    ) -> Result<Option<Upload>, sqlx::Error>;

    /// Increments `startedPartUploadCount` for the given upload by one.
    /// Returns `false` when the row is gone (finalised or reaped): the
    /// caller must then not write the block, whose folder may already
    /// back a committed entry.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on update failure.
    async fn increment_upload_started(&self, id: i64) -> Result<bool, sqlx::Error>;

    /// Increments `finishedPartUploadCount` and sets `lastPartUploadedAt`.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on update failure.
    async fn increment_upload_finished(&self, id: i64, now_ms: i64) -> Result<(), sqlx::Error>;

    /// Deletes an upload row. Returns `true` when a row was removed,
    /// `false` when it was already gone (committed, reaped, or never
    /// existed) — callers use this as a claim to decide who owns the
    /// upload's blobs.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on delete failure.
    async fn delete_upload(&self, id: i64) -> Result<bool, sqlx::Error>;

    /// Sets `lastPartUploadedAt` without touching the part counters.
    /// Used by the chunked (Forgejo v1) upload path at the start and end
    /// of every chunk (and before commit copies) so `cleanup:uploads`,
    /// which keys on the last touch, leaves active uploads alone.
    /// Returns `false` when the row is gone.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on update failure.
    async fn touch_upload(&self, id: i64, now_ms: i64) -> Result<bool, sqlx::Error>;

    /// Takes or releases a chunk's claim on a first-version upload, or
    /// starts its commit (`eventemper` profile; see [`ChunkClaim`] for
    /// what each step does and what `true` means). Each is a
    /// conditional update of the upload's row (in one transaction with
    /// the claim's own row, for a chunk's claim), so a chunk's claim and
    /// a commit's exclude each other across replicas.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on update failure.
    async fn claim_upload_chunk(&self, id: i64, claim: ChunkClaim<'_>)
    -> Result<bool, sqlx::Error>;

    // ---- storage locations --------------------------------------------

    /// Locates the `storage_locations` row backing the given cache entry.
    /// Returns `None` when the cache entry does not exist.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_location_for_entry(
        &self,
        cache_entry_id: &str,
    ) -> Result<Option<StorageLocation>, sqlx::Error>;

    /// Sets `lastDownloadedAt` on a storage location. Fire-and-forget
    /// from the download handler — a failure here is observability
    /// noise, not a functional bug.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on update failure.
    async fn touch_location_downloaded(
        &self,
        location_id: &str,
        now_ms: i64,
    ) -> Result<(), sqlx::Error>;

    // ---- download grants (`eventemper` download addresses) ------------

    /// Mints a download grant for `cache_entry_id`, live until
    /// `expires_at_ms`, and returns its token (128 bits, the id the
    /// download address names). `None` when the entry is gone.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on insert failure.
    async fn create_download_grant(
        &self,
        cache_entry_id: &str,
        expires_at_ms: i64,
    ) -> Result<Option<String>, sqlx::Error>;

    /// The storage location behind the entry a grant names, while the
    /// grant's `expiresAt` is after `now_ms`; `None` for an unknown,
    /// expired or revoked grant. The token compares byte for byte.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_location_for_grant(
        &self,
        token: &str,
        now_ms: i64,
    ) -> Result<Option<StorageLocation>, sqlx::Error>;

    /// Deletes every grant whose `expiresAt` is at or before `now_ms`;
    /// returns how many. Run by `cleanup:uploads`.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on delete failure.
    async fn delete_expired_download_grants(&self, now_ms: i64) -> Result<u64, sqlx::Error>;

    // ---- lazy-merge state (issue #15) ----------------------------------

    /// Atomically claims the lazy-merge for `location_id`. Returns
    /// `true` if the caller is the exclusive winner —
    /// `mergeStartedAt` was NULL, `mergedAt` was NULL, and this call
    /// flipped `mergeStartedAt` to `now_ms`. Returns `false` if
    /// another request already claimed (or completed) the merge.
    ///
    /// # Divergence from upstream
    /// Upstream reads `mergeStartedAt` outside a transaction and races
    /// two concurrent first-downloads into two merges. The CAS here
    /// guarantees exactly one merger per location — required by issue
    /// #15's acceptance criterion.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on update failure.
    async fn try_mark_merge_started(
        &self,
        location_id: &str,
        now_ms: i64,
    ) -> Result<bool, sqlx::Error>;

    /// Records a successful lazy-merge by setting `mergedAt`.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on update failure.
    async fn mark_merged(&self, location_id: &str, now_ms: i64) -> Result<(), sqlx::Error>;

    /// Clears both `mergeStartedAt` and `mergedAt` so the next
    /// download retries the merge from scratch. Called by the
    /// background merger task on upload failure. Mirrors upstream
    /// `lib/storage.ts:265-273`.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on update failure.
    async fn reset_merge_flags(&self, location_id: &str) -> Result<(), sqlx::Error>;

    /// Returns the merge-state columns for `location_id`, or `None`
    /// when the row does not exist.
    ///
    /// Used by the loser-wait path (issue #51) to poll for merge
    /// progress without re-joining `cache_entries`.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn get_merge_state(&self, location_id: &str) -> Result<Option<MergeState>, sqlx::Error>;

    /// Clears `mergeStartedAt` on every row where a lazy-merge was
    /// claimed but never finalized and the claim is older than
    /// `cutoff_ms`. Returns the number of rows updated.
    ///
    /// Called once at server startup (issue #17). A process crash
    /// between the CAS claim and `finalize_merge` leaves
    /// `mergeStartedAt` set and `mergedAt` NULL forever — the download
    /// path would then read "another merger in flight" and stream
    /// parts on every request, never re-running the merge. Clearing
    /// the column restores the idle state so the next download wins
    /// the CAS and re-runs the merge; `mergedAt` (already NULL) is
    /// left alone so the schema invariant "both NULL ⇒ idle" holds.
    ///
    /// Also called from the background `cleanup:merges` task (issue
    /// #18) with a tighter 15-minute cutoff. The query body is
    /// driver-specific but the contract is identical.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on update failure.
    async fn clear_stale_merge_claims(&self, cutoff_ms: i64) -> Result<u64, sqlx::Error>;

    // ---- background cleanup finders (issue #18) ------------------------

    /// Returns one page of `uploads` rows considered stale by the
    /// background `cleanup:uploads` task. A row is stale when its
    /// `createdAt` is strictly less than `cutoff_ms` AND
    /// `lastPartUploadedAt` is either NULL or strictly less than
    /// `cutoff_ms`. Mirrors upstream `tasks/cleanup/uploads.ts:23-34`.
    ///
    /// `limit` / `offset` paginate across the table; the caller loops
    /// until a page returns fewer than `limit` rows.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_stale_uploads(
        &self,
        cutoff_ms: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<Upload>, sqlx::Error>;

    /// Returns one page of `storage_locations` rows whose
    /// `lastDownloadedAt` is strictly less than `cutoff_ms`.
    ///
    /// # NULL semantics (issue #75 audit)
    ///
    /// NULL `lastDownloadedAt` is **never** considered expired,
    /// matching upstream `tasks/cleanup/cache-entries.ts:25` (Kysely's
    /// `where('<', ...)` uses SQL three-valued logic — `NULL < cutoff`
    /// is UNKNOWN, excluded by `WHERE`). Never-downloaded entries
    /// therefore live forever in `storage_locations` until an
    /// operator deletes them via the management API.
    ///
    /// **Considered alternative:** `lastDownloadedAt < ? OR
    /// lastDownloadedAt IS NULL` would silently start reaping
    /// never-downloaded entries. Rejected — parity with upstream
    /// matters more than a "clean up the orphans" instinct, and
    /// operators relying on the upstream "stays forever until
    /// reviewed" contract would be surprised. Pinned by
    /// `find_expired_locations_excludes_null_last_downloaded_at` in
    /// `tests/db_conformance_scenarios/cleanup.rs`.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_expired_locations(
        &self,
        cutoff_ms: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error>;

    /// Returns one page of never-downloaded `storage_locations`
    /// (`lastDownloadedAt IS NULL`) whose cache entry was committed
    /// (`cache_entries.updatedAt`) strictly before `cutoff_ms`.
    ///
    /// Backs the opt-in `CACHE_CLEANUP_UNUSED_OLDER_THAN_DAYS` pass of
    /// `cleanup:cache-entries`; with it unset, never-downloaded entries
    /// are kept forever (upstream parity, see
    /// [`Db::find_expired_locations`]). Locations without an entry are
    /// the orphan sweep's job and are not returned.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_unused_locations(
        &self,
        cutoff_ms: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error>;

    /// Returns one page of `storage_locations` rows that no
    /// `cache_entries` row points at — i.e. orphan storage locations.
    /// Mirrors upstream `tasks/cleanup/storage-locations.ts:22-36`.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_orphan_locations(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error>;

    /// Returns one page of `storage_locations` rows where the lazy
    /// merge has completed (`mergedAt IS NOT NULL`) but the per-part
    /// folder hasn't yet been reaped (`partsDeletedAt IS NULL`).
    /// Mirrors upstream `tasks/cleanup/parts.ts:21-28`.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_merged_with_parts(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error>;

    // ---- per-repository size cap (`CACHE_MAX_REPO_SIZE_GB`) ------------

    /// Returns one page of `storage_locations` rows that a cache entry
    /// points at and whose `sizeBytes` has not been measured yet.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_unsized_locations(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error>;

    /// Records the measured `sizeBytes` of a storage location.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on update failure.
    async fn set_location_size(
        &self,
        location_id: &str,
        size_bytes: i64,
    ) -> Result<(), sqlx::Error>;

    /// Sums `sizeBytes` per `cache_entries.repoId` and returns the
    /// repositories whose total is strictly greater than `max_bytes`,
    /// ordered by `repoId`. Unmeasured locations count as zero.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_repos_over_size(&self, max_bytes: i64) -> Result<Vec<RepoUsage>, sqlx::Error>;

    /// Returns one page of the storage locations behind `repo_id`'s
    /// cache entries, least recently used first: ordered by the later
    /// of the entry's `updatedAt` and the location's `lastDownloadedAt`,
    /// then by location id.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_repo_locations_lru(
        &self,
        repo_id: &str,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error>;

    // ---- management API listings (issue #19) --------------------------

    /// Returns one page of `cache_entries` rows, optionally filtered by
    /// `scope` and/or `repo_id`. `None` filter values disable the
    /// corresponding `WHERE` clause. Ordered by `updatedAt DESC, id`
    /// for newest-first browsing with stable pagination.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn list_cache_entries(
        &self,
        scope: Option<&str>,
        repo_id: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<CacheEntry>, sqlx::Error>;

    /// Counts `cache_entries` rows matching the same optional filters
    /// as [`list_cache_entries`](Self::list_cache_entries).
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn count_cache_entries(
        &self,
        scope: Option<&str>,
        repo_id: Option<&str>,
    ) -> Result<i64, sqlx::Error>;

    /// Returns one page of `storage_locations` rows. Ordered by `id`
    /// for stable pagination (locations have no useful "recency"
    /// column — all timestamps are nullable).
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn list_storage_locations(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StorageLocation>, sqlx::Error>;

    /// Counts every row in `storage_locations`.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn count_storage_locations(&self) -> Result<i64, sqlx::Error>;

    // ---- management API single-row + bulk operations (issue #70) -------

    /// Reads a `cache_entries` row by primary key. Returns `None` when
    /// no row matches.
    ///
    /// Used by the management `GET /cache-entries/{id}` route to
    /// expose a single entry for inspection.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_cache_entry_by_id(&self, id: &str) -> Result<Option<CacheEntry>, sqlx::Error>;

    /// Reads a `storage_locations` row by primary key. Returns `None`
    /// when no row matches.
    ///
    /// Used by the management `GET /storage-locations/{id}` route to
    /// expose a single location for inspection.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_storage_location_by_id(
        &self,
        id: &str,
    ) -> Result<Option<StorageLocation>, sqlx::Error>;

    /// Deletes every `cache_entries` row matching the given filter.
    /// Each `Some` filter narrows the WHERE clause; `None` fields
    /// disable that filter. Returns the number of rows deleted.
    ///
    /// **Caller contract:** `CacheEntryFilter::default()` (all-`None`)
    /// matches every row. The route handler at
    /// `src/routes/management/cache_entries.rs` rejects an empty filter
    /// with `400 Bad Request` so the endpoint can never become a
    /// one-curl wipe; the trait method itself is permissive so unit
    /// tests can exercise the all-rows path deliberately.
    ///
    /// # Divergence from upstream
    /// Upstream's `deleteMany` (`lib/api/cache-entries.ts:163-168`)
    /// silently drops the `repoId` filter even when supplied. We honour
    /// it — issue #70's wire contract lists `repoId` as a filter. See
    /// also the audit issue (#75) which flagged the upstream bug.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on delete failure.
    async fn delete_cache_entries_by_filter(
        &self,
        filter: CacheEntryFilter<'_>,
    ) -> Result<u64, sqlx::Error>;

    // ---- match_cache_entry (dialect-specific queries, default walk) ----

    /// Fetches the single most-recently-updated `cache_entries` row
    /// with an exact key match for the given scope coordinates.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_entry_by_exact_key(
        &self,
        key: &str,
        q: &ScopeQuery<'_>,
    ) -> Result<Option<CacheEntry>, sqlx::Error>;

    /// Fetches the single most-recently-updated `cache_entries` row
    /// whose key starts with `key`, for the given scope coordinates.
    /// The `LIKE` pattern is properly escaped inside the implementation.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on query failure.
    async fn find_entry_by_prefix_key(
        &self,
        key: &str,
        q: &ScopeQuery<'_>,
    ) -> Result<Option<CacheEntry>, sqlx::Error>;

    /// Looks up a cache entry matching `req` — per scope, in the order
    /// given: exact primary, then prefix primary, then each restore
    /// key's exact and prefix variants. Returns the first hit together
    /// with a [`MatchType`](entities::MatchType).
    ///
    /// Under [`MatchRules::Upstream`](entities::MatchRules::Upstream) this line-matches upstream
    /// `lib/storage.ts#matchCacheEntry`, including its early return:
    /// with empty `restore_keys` only the first scope is searched.
    /// Under [`MatchRules::Strict`](entities::MatchRules::Strict) every scope is searched and keys
    /// keep letter case. The walk is dialect-agnostic; only the two
    /// lookup queries differ per driver.
    ///
    /// # Errors
    /// Returns `sqlx::Error` on any query failure.
    async fn match_cache_entry(
        &self,
        req: MatchRequest<'_>,
    ) -> Result<Option<MatchedEntry>, sqlx::Error> {
        matching::match_cache_entry(self, req).await
    }

    // ---- test escape hatch --------------------------------------------

    /// SQLite-only escape hatch for tests that need to run raw SQL
    /// against the underlying pool. Returns `None` for Postgres.
    ///
    /// Production code should never call this — the trait's method
    /// surface is enough. It exists so SQLite-backed integration tests
    /// (the default `cargo test` path) can assert on schema-level
    /// state (`PRAGMA foreign_key_list`, `COUNT(*)`) without each
    /// test reaching for a driver-agnostic helper.
    #[doc(hidden)]
    fn as_sqlite_pool(&self) -> Option<&sqlx::SqlitePool> {
        None
    }
}

/// Escapes `%`, `_` and `\` for a SQL `LIKE ... ESCAPE '\'` pattern.
///
/// Mirrors upstream `escapeLikePattern` in `lib/storage.ts`. Order
/// matters: the backslash must be doubled first, otherwise the escapes
/// we add for `%` and `_` would themselves be doubled.
pub(crate) fn escape_like_pattern(value: &str) -> String {
    value
        .replace('\\', r"\\")
        .replace('%', r"\%")
        .replace('_', r"\_")
}

#[cfg(test)]
mod tests;
