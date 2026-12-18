//! Typed rows for the three cache metadata tables.
//!
//! Column-name mapping uses `sqlx`'s `#[sqlx(rename = "...")]` attribute to
//! keep SQL `camelCase` (matching upstream) while Rust stays `snake_case`.
//!
//! `CacheEntry` and `StorageLocation` derive `serde::Serialize` so the
//! management API (issue #19) can emit them directly as JSON. The
//! parallel `#[serde(rename = ...)]` annotations keep the wire shape
//! identical to upstream's `cacheEntrySchema` / `storageLocationSchema`
//! (camelCase keys), so an operator scripting against either server
//! parses the same response shape.

use serde::Serialize;
use utoipa::ToSchema;

/// One row in `cache_entries`.
#[derive(Debug, Clone, sqlx::FromRow, Serialize, ToSchema)]
pub struct CacheEntry {
    pub id: String,
    pub key: String,
    pub version: String,
    pub scope: String,
    #[sqlx(rename = "repoId")]
    #[serde(rename = "repoId")]
    pub repo_id: String,
    #[sqlx(rename = "updatedAt")]
    #[serde(rename = "updatedAt")]
    pub updated_at: i64,
    #[sqlx(rename = "locationId")]
    #[serde(rename = "locationId")]
    pub location_id: String,
}

/// One row in `storage_locations`.
#[derive(Debug, Clone, sqlx::FromRow, Serialize, ToSchema)]
pub struct StorageLocation {
    pub id: String,
    #[sqlx(rename = "folderName")]
    #[serde(rename = "folderName")]
    pub folder_name: String,
    #[sqlx(rename = "partCount")]
    #[serde(rename = "partCount")]
    pub part_count: i64,
    #[sqlx(rename = "mergeStartedAt")]
    #[serde(rename = "mergeStartedAt")]
    pub merge_started_at: Option<i64>,
    #[sqlx(rename = "mergedAt")]
    #[serde(rename = "mergedAt")]
    pub merged_at: Option<i64>,
    #[sqlx(rename = "partsDeletedAt")]
    #[serde(rename = "partsDeletedAt")]
    pub parts_deleted_at: Option<i64>,
    #[sqlx(rename = "lastDownloadedAt")]
    #[serde(rename = "lastDownloadedAt")]
    pub last_downloaded_at: Option<i64>,
    /// Bytes the cache object takes in storage. NULL until the
    /// `cleanup:repo-size` pass measures it.
    #[sqlx(rename = "sizeBytes")]
    #[serde(rename = "sizeBytes")]
    pub size_bytes: Option<i64>,
}

/// A repository's total cache size, from [`Db::find_repos_over_size`](super::Db::find_repos_over_size).
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct RepoUsage {
    #[sqlx(rename = "repoId")]
    pub repo_id: String,
    #[sqlx(rename = "totalBytes")]
    pub total_bytes: i64,
}

/// Snapshot of `(mergeStartedAt, mergedAt)` on a `storage_locations` row.
///
/// Used by the loser-wait path (issue #51) to poll for merge progress
/// cheaply — narrower than [`StorageLocation`] and skips the
/// `cache_entries` join.
#[derive(Debug, Clone, Copy, sqlx::FromRow)]
pub struct MergeState {
    #[sqlx(rename = "mergeStartedAt")]
    pub merge_started_at: Option<i64>,
    #[sqlx(rename = "mergedAt")]
    pub merged_at: Option<i64>,
}

/// One row in `uploads`.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Upload {
    pub id: i64,
    pub key: String,
    pub version: String,
    pub scope: String,
    #[sqlx(rename = "repoId")]
    pub repo_id: String,
    #[sqlx(rename = "createdAt")]
    pub created_at: i64,
    #[sqlx(rename = "lastPartUploadedAt")]
    pub last_part_uploaded_at: Option<i64>,
    #[sqlx(rename = "folderName")]
    pub folder_name: String,
    #[sqlx(rename = "finishedPartUploadCount")]
    pub finished_part_upload_count: i64,
    #[sqlx(rename = "startedPartUploadCount")]
    pub started_part_upload_count: i64,
    /// The unguessable id the `eventemper` profile names in the upload
    /// address (128 random bits as 32 lowercase hex characters). Minted
    /// by [`Db::create_upload`](super::Db::create_upload) for every new
    /// row; `None` only on rows reserved before migration 0003.
    #[sqlx(rename = "transferToken")]
    pub transfer_token: Option<String>,
    /// The `task_id` of the task that reserved the upload. `None` in
    /// the `github` profile.
    #[sqlx(rename = "taskId")]
    pub task_id: Option<i64>,
    /// The archive size a first-version reservation declared
    /// (`cacheSize`); a chunk reaching past it is refused. `None` when
    /// the reservation gave none, and for every second-version or
    /// Forgejo reservation.
    #[sqlx(rename = "cacheSize")]
    pub cache_size: Option<i64>,
}

/// Coordinates identifying a cache entry: `(key, version, scope, repo_id)`.
/// Used as a single argument to reduce function-arg counts.
#[derive(Debug, Clone, Copy)]
pub struct CacheEntryCoord<'a> {
    pub key: &'a str,
    pub version: &'a str,
    pub scope: &'a str,
    pub repo_id: &'a str,
}

/// Identifies a storage location that has been superseded by an overwriting
/// upload. Returned by `upsert_cache_entry_tx` so the caller (finalize) can
/// delete the old blob from the storage adapter.
#[derive(Debug, Clone)]
pub struct PreviousLocation {
    pub id: String,
    pub folder_name: String,
}

/// Fields required to insert a new `uploads` row. Bundled to stay under
/// the 5-argument clippy threshold on `create_upload`.
#[derive(Debug, Clone)]
pub struct NewUpload<'a> {
    pub id: i64,
    pub coord: CacheEntryCoord<'a>,
    pub folder_name: &'a str,
    pub created_at_ms: i64,
    /// The reserving task's `task_id` (`eventemper` profile); `None`
    /// binds the upload to no task (`github` profile, Forgejo dialect).
    pub task_id: Option<i64>,
    /// The archive size a first-version reservation declared; `None`
    /// for every other reservation.
    pub cache_size: Option<i64>,
}

/// Classifies how a `cache_entries` row was matched.
///
/// Mirrors upstream's four-valued `type` field in
/// `lib/storage.ts#matchCacheEntry` so the caller can surface the same
/// distinction back to `actions/cache`. Serialised as kebab-case
/// (`exact-primary`, `prefixed-primary`, `exact-restore`,
/// `prefixed-restore`) — matches upstream's wire shape at
/// `lib/api/cache-entries.ts:60`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "kebab-case")]
pub enum MatchType {
    /// `key = primaryKey` on the first scope to yield a hit.
    ExactPrimary,
    /// `key LIKE primaryKey%` on the first scope to yield a hit.
    PrefixedPrimary,
    /// `key = restoreKey[i]` for some `i`, after primary failed.
    ExactRestore,
    /// `key LIKE restoreKey[i]%` for some `i`, after primary and exact
    /// restore failed.
    PrefixedRestore,
}

/// A cache entry returned by [`Db::match_cache_entry`](super::Db::match_cache_entry),
/// tagged with how it was matched.
#[derive(Debug, Clone)]
pub struct MatchedEntry {
    pub entry: CacheEntry,
    pub match_type: MatchType,
}

/// Inputs to [`Db::match_cache_entry`](super::Db::match_cache_entry).
///
/// `scopes` is in priority order — the first scope wins when multiple
/// scopes could match. `restore_keys` is ordered from highest to lowest
/// priority (upstream semantics).
#[derive(Debug, Clone, Copy)]
pub struct MatchRequest<'a> {
    pub primary_key: &'a str,
    pub restore_keys: &'a [&'a str],
    pub version: &'a str,
    pub scopes: &'a [&'a str],
    pub repo_id: &'a str,
    pub rules: MatchRules,
}

/// Which matching rules [`Db::match_cache_entry`](super::Db::match_cache_entry)
/// applies. The walk order (per scope: primary exact, primary prefix,
/// then each restore key exact and prefix; newest entry wins a try) is
/// the same under both.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MatchRules {
    /// Upstream `lib/storage.ts#matchCacheEntry`: a lookup without
    /// restore keys stops after the first scope, and keys compare under
    /// the driver's own collation (`SQLite`'s `LIKE` and `MySQL`'s
    /// default collation ignore letter case). The `github` profile.
    #[default]
    Upstream,
    /// The Eventemper spec's `KeyMatching`: every scope is searched,
    /// a lookup without restore keys included, and keys compare as
    /// written, letter case kept, on every driver. The `eventemper`
    /// profile.
    Strict,
}

impl MatchRules {
    /// Whether key comparisons must keep letter case on drivers whose
    /// default comparison folds it.
    pub const fn case_sensitive(self) -> bool {
        matches!(self, Self::Strict)
    }
}

/// Filter passed to
/// [`Db::delete_cache_entries_by_filter`](super::Db::delete_cache_entries_by_filter).
///
/// Each `Some` field narrows the WHERE clause; `None` fields disable
/// that filter. `Default::default()` (all-`None`) matches **every** row,
/// which the route handler short-circuits to a `400 Bad Request` so the
/// management endpoint can never become a one-curl wipe.
#[derive(Debug, Clone, Copy, Default)]
pub struct CacheEntryFilter<'a> {
    pub key: Option<&'a str>,
    pub version: Option<&'a str>,
    pub scope: Option<&'a str>,
    pub repo_id: Option<&'a str>,
}
