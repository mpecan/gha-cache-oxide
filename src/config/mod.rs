//! Runtime configuration loaded from environment variables.
//!
//! The public surface matches upstream `lib/schemas.ts` verbatim for env-var
//! names. `AppConfig` composes a base struct with driver-tagged `storage` and
//! `database` sub-configurations. Secrets are wrapped in [`Secret`] so they
//! redact themselves in `Debug`/`Display` output.

pub mod db;
mod env;
pub mod error;
mod listen;
mod profile;
pub mod secret;
pub mod storage;
mod test_defaults;

#[cfg(test)]
mod app_config_tests;
#[cfg(test)]
mod env_test;
#[cfg(test)]
mod profile_env_tests;

pub use db::{DbConfig, MysqlConfig, PostgresConfig};
pub use error::ConfigError;
pub use listen::TlsFiles;
pub use profile::{GITHUB_ISSUER, GITHUB_JWKS_URL, ServiceProfile, TokenConfig};
pub use secret::Secret;
pub use storage::StorageConfig;

use std::str::FromStr;
use url::Url;

/// Resolved application configuration. Field order mirrors issue #3's
/// proposal for easier review.
#[derive(Debug, Clone)]
pub struct AppConfig {
    /// Deployment profile (`SERVICE_PROFILE`, `github` default or
    /// `eventemper`). See [`ServiceProfile`].
    pub service_profile: ServiceProfile,
    /// How protocol-call bearer tokens are verified (`TOKEN_ISSUER`,
    /// `TOKEN_JWKS_URL`, `TOKEN_AUDIENCE`). See [`TokenConfig`].
    pub token: TokenConfig,
    /// Base URL every transfer address (`signed_upload_url`,
    /// `signed_download_url`, v1 `archiveLocation`) is built on. With
    /// `TRANSFER_PORT` set it must name the transfer listener.
    pub api_base_url: Url,
    /// Protocol listener port (`PORT`, default 3000): twirp, v1,
    /// management, health and metrics, plus the transfer paths unless
    /// `transfer_port` is set.
    pub port: u16,
    /// Optional transfer listener port (`TRANSFER_PORT`). When set, a
    /// second listener serves only the transfer paths (upload `PUT`,
    /// download `GET`, which is also the v1 archive address) and
    /// `/health`, and the protocol listener stops serving them. Not an
    /// upstream knob.
    pub transfer_port: Option<u16>,
    /// Native TLS on every listener (`TLS_CERT_FILE` + `TLS_KEY_FILE`,
    /// both or neither). `None` serves plain HTTP. Not an upstream knob.
    pub tls: Option<TlsFiles>,
    pub log_format: LogFormat,
    pub cache_cleanup_older_than_days: u32,
    /// Opt-in expiry for entries that were **never** downloaded
    /// (`CACHE_CLEANUP_UNUSED_OLDER_THAN_DAYS`), measured from the last
    /// commit of the entry (re-saving a key restarts the clock). `None` (unset) keeps them forever — upstream parity, since
    /// `CACHE_CLEANUP_OLDER_THAN_DAYS` keys on `lastDownloadedAt` and a
    /// NULL never expires. Not an upstream knob; act (the Forgejo runner
    /// cache) uses 7 days for unused and 30 for used entries.
    pub cache_cleanup_unused_older_than_days: Option<u32>,
    /// Per-repository cache size cap in GiB (`CACHE_MAX_REPO_SIZE_GB`).
    /// When a repository's entries add up to more, the hourly cleanup
    /// deletes its least recently used entries until it fits, as
    /// GitHub's hosted cache does at 10 GB. `None` (unset) means no cap.
    /// Not an upstream knob.
    pub cache_max_repo_size_gb: Option<u32>,
    pub disable_cleanup_jobs: bool,
    /// Cron schedule for `cleanup:uploads`. Default `*/5 * * * *`,
    /// matching upstream `nitro.config.ts:25`. 5-field upstream syntax
    /// is normalised to 6-field (sec=0) before parsing; operators can
    /// also write 6-field directly for second-level precision. Use
    /// `DISABLE_CLEANUP_JOBS=true` to disable cleanup entirely.
    pub cleanup_uploads_cron: cron::Schedule,
    /// Cron schedule for the `cleanup:parts` + `cleanup:merges` cycle.
    /// Default `0 * * * *`. Same normalisation + global-disable rule
    /// as `cleanup_uploads_cron`.
    pub cleanup_hourly_cron: cron::Schedule,
    /// Cron schedule for the `cleanup:cache-entries` +
    /// `cleanup:storage-locations` cycle. Default `0 0 * * *`. Same
    /// normalisation + global-disable rule as `cleanup_uploads_cron`.
    pub cleanup_daily_cron: cron::Schedule,
    pub enable_direct_downloads: bool,
    pub skip_token_validation: bool,
    pub management_api_key: Option<Secret>,
    /// Receiver URL the catch-all proxy forwards unmatched requests to.
    /// Mirrors upstream `lib/schemas.ts:60-61` (issue #24). Default
    /// `https://results-receiver.actions.githubusercontent.com`.
    pub default_actions_results_url: Url,
    /// Upper bound on a request body forwarded through the catch-all
    /// proxy fallback (`PROXY_MAX_REQUEST_BODY_BYTES`, default 16 MiB).
    /// Oversized requests respond with `413 Payload Too Large`. Cache
    /// uploads use the explicit blob routes and never reach the
    /// fallback, so this only limits the small RPCs `actions/cache`
    /// makes against the receiver.
    ///
    /// **Deliberate divergence from upstream** (`routes/[...path].ts`
    /// forwards bodies without a cap; this is local `DoS` mitigation —
    /// see `parse_proxy_max_body` for the audit context). Set
    /// `PROXY_MAX_REQUEST_BODY_BYTES=0` to disable the cap entirely
    /// (full upstream parity); the parser normalises `0` to
    /// [`usize::MAX`].
    pub proxy_max_request_body_bytes: usize,
    /// Shared HMAC secret for the Forgejo runner cache dialect
    /// (`FORGEJO_CACHE_SECRET`, must equal the runner's `cache.secret`).
    /// When set, the v1 `/_apis/artifactcache/*` surface that the
    /// Forgejo runner's cache proxy speaks is mounted; unset leaves it
    /// off entirely. Not an upstream knob — upstream dropped v1 in
    /// v9.0.0 — see `src/routes/forgejo/mod.rs`.
    pub forgejo_cache_secret: Option<Secret>,
    /// How long an unfinalised upload's address keeps accepting blocks
    /// in the `eventemper` profile (`UPLOAD_TTL_SECONDS`, default 3600,
    /// at least 1), measured from the reservation and checked on every
    /// request, so it holds even before `cleanup:uploads` reaps the row
    /// (Eventemper spec, `TransferAddresses`). No effect in the `github`
    /// profile, whose upload addresses live until finalize or the reaper
    /// removes them, as upstream's do. Not an upstream knob.
    pub upload_ttl: std::time::Duration,
    /// How long a download address keeps working after the lookup that
    /// handed it out, in the `eventemper` profile (`DOWNLOAD_TTL_SECONDS`,
    /// default 3600, at least 1). Each lookup mints its own address, a
    /// database-backed grant (`download_grants`), so the bound holds
    /// across restarts and replicas; saving again or removing the entry
    /// ends its addresses at once (Eventemper spec, `TransferAddresses`).
    /// No effect in the `github` profile, whose download address names
    /// the entry id, as upstream's does. Not an upstream knob.
    pub download_ttl: std::time::Duration,
    pub storage: StorageConfig,
    pub database: DbConfig,
}

/// Log output format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Text,
    Json,
}

impl AppConfig {
    /// Parses configuration from process environment.
    ///
    /// # Errors
    /// See [`ConfigError`] — every variant names the specific env var that
    /// produced it so operators can fix the misconfiguration directly.
    pub fn from_env() -> Result<Self, ConfigError> {
        let service_profile = profile::parse_service_profile()?;
        let port = parse_port()?;
        let config = Self {
            service_profile,
            token: profile::parse_token_config(service_profile)?,
            api_base_url: env::required_url("API_BASE_URL")?,
            port,
            transfer_port: listen::parse_transfer_port(port)?,
            tls: listen::parse_tls_files()?,
            log_format: parse_log_format()?,
            cache_cleanup_older_than_days: env::u32_or_default(
                "CACHE_CLEANUP_OLDER_THAN_DAYS",
                90,
            )?,
            cache_cleanup_unused_older_than_days: optional_positive_u32(
                "CACHE_CLEANUP_UNUSED_OLDER_THAN_DAYS",
                "must be at least 1 (unset it to keep never-downloaded entries)",
            )?,
            cache_max_repo_size_gb: optional_positive_u32(
                "CACHE_MAX_REPO_SIZE_GB",
                "must be at least 1 (unset it for no size cap)",
            )?,
            disable_cleanup_jobs: env::bool_or_default("DISABLE_CLEANUP_JOBS", false)?,
            cleanup_uploads_cron: cron_schedule_or_default(
                "CLEANUP_UPLOADS_SCHEDULE",
                "*/5 * * * *",
            )?,
            cleanup_hourly_cron: cron_schedule_or_default("CLEANUP_HOURLY_SCHEDULE", "0 * * * *")?,
            cleanup_daily_cron: cron_schedule_or_default("CLEANUP_DAILY_SCHEDULE", "0 0 * * *")?,
            enable_direct_downloads: env::bool_or_default("ENABLE_DIRECT_DOWNLOADS", false)?,
            skip_token_validation: env::bool_or_default("SKIP_TOKEN_VALIDATION", false)?,
            management_api_key: env::optional_secret("MANAGEMENT_API_KEY"),
            default_actions_results_url: env::url_with_default(
                "DEFAULT_ACTIONS_RESULTS_URL",
                "https://results-receiver.actions.githubusercontent.com",
            )?,
            proxy_max_request_body_bytes: parse_proxy_max_body()?,
            forgejo_cache_secret: env::optional_secret("FORGEJO_CACHE_SECRET"),
            upload_ttl: parse_ttl("UPLOAD_TTL_SECONDS", DEFAULT_UPLOAD_TTL_SECONDS)?,
            download_ttl: parse_ttl("DOWNLOAD_TTL_SECONDS", DEFAULT_DOWNLOAD_TTL_SECONDS)?,
            storage: StorageConfig::from_env()?,
            database: DbConfig::from_env()?,
        };
        listen::check_tls_base_url(config.tls.as_ref(), &config.api_base_url)?;
        profile::validate_profile(&profile::ProfileInputs {
            profile: config.service_profile,
            api_base_url: &config.api_base_url,
            token_jwks_url: &config.token.jwks_url,
            skip_token_validation: config.skip_token_validation,
            enable_direct_downloads: config.enable_direct_downloads,
            forgejo_cache_secret_set: config.forgejo_cache_secret.is_some(),
        })?;
        Ok(config)
    }

    /// True in the `eventemper` profile.
    #[must_use]
    pub fn is_eventemper(&self) -> bool {
        self.service_profile == ServiceProfile::Eventemper
    }

    /// The bound after which an upload address stops working:
    /// `UPLOAD_TTL_SECONDS` in the `eventemper` profile, none in the
    /// `github` profile (there the `cleanup:uploads` reaper alone ends
    /// an upload, as upstream).
    #[must_use]
    pub fn upload_bound(&self) -> Option<std::time::Duration> {
        self.is_eventemper().then_some(self.upload_ttl)
    }
}

/// Reads `PROXY_MAX_REQUEST_BODY_BYTES`, normalising `0` to
/// [`usize::MAX`].
///
/// The cap is a deliberate divergence from upstream's uncapped
/// catch-all forwarding (`routes/[...path].ts`) — it's a `DoS`
/// mitigation, not a feature parity item. The audit at issue #76
/// found no current `actions/cache` v2 / `tonistiigi/go-actions-cache`
/// flow that legitimately POSTs >16 MiB through the catch-all path,
/// so 16 MiB is generous as a default. Operators who need full
/// upstream parity (or who hit a future flow that exceeds the cap)
/// set `PROXY_MAX_REQUEST_BODY_BYTES=0`, which we rewrite to
/// `usize::MAX` so `axum::body::to_bytes` accepts the entire buffer.
fn parse_proxy_max_body() -> Result<usize, ConfigError> {
    let raw = env::usize_or_default("PROXY_MAX_REQUEST_BODY_BYTES", 16 * 1024 * 1024)?;
    Ok(if raw == 0 { usize::MAX } else { raw })
}

/// Reads an optional positive integer. Unset/empty → `None` (feature
/// off). `0` is rejected with `zero_reason` rather than read as "expire
/// everything": for `CACHE_CLEANUP_UNUSED_OLDER_THAN_DAYS` it would reap
/// caches before their first restore, for `CACHE_MAX_REPO_SIZE_GB` it
/// would empty every repository's cache each hour.
fn optional_positive_u32(var: &'static str, zero_reason: &str) -> Result<Option<u32>, ConfigError> {
    let Some(raw) = env::optional(var) else {
        return Ok(None);
    };
    match raw.parse::<u32>() {
        Ok(0) => Err(ConfigError::Invalid {
            var,
            value: raw,
            reason: zero_reason.into(),
        }),
        Ok(n) => Ok(Some(n)),
        Err(e) => Err(ConfigError::Invalid {
            var,
            value: raw,
            reason: e.to_string(),
        }),
    }
}

/// Reads a transfer-address lifetime in seconds (`UPLOAD_TTL_SECONDS`,
/// `DOWNLOAD_TTL_SECONDS`), `default` when unset. `0` is rejected: every
/// address would be dead on arrival.
fn parse_ttl(var: &'static str, default: u32) -> Result<std::time::Duration, ConfigError> {
    let secs = optional_positive_u32(
        var,
        &format!("must be at least 1 (unset it for the {default}-second default)"),
    )?
    .unwrap_or(default);
    Ok(std::time::Duration::from_secs(u64::from(secs)))
}

/// Default for `UPLOAD_TTL_SECONDS`.
pub const DEFAULT_UPLOAD_TTL_SECONDS: u32 = 3600;

/// Default for `DOWNLOAD_TTL_SECONDS`.
pub const DEFAULT_DOWNLOAD_TTL_SECONDS: u32 = 3600;

fn parse_port() -> Result<u16, ConfigError> {
    // PORT has a typed default; reuse env::optional's empty-as-missing rule,
    // fall through to the default when unset.
    env::optional("PORT").map_or(Ok(3000), |s| {
        s.parse::<u16>().map_err(|e| ConfigError::Invalid {
            var: "PORT",
            value: s,
            reason: e.to_string(),
        })
    })
}

/// Reads a cron-schedule env var with a static default.
///
/// Operators write upstream-style 5-field cron (`*/5 * * * *`); we
/// prepend `0 ` so the [`cron`] crate's required seconds field gets a
/// sensible "fire at sec=0" default. 6-field input is parsed as-is so
/// operators can opt into second-level precision.
///
/// Empty/missing → parse `default`. Malformed → `ConfigError::Invalid`
/// pointing at the offending env var so operators see the typo at
/// startup (no silent fallback per constitution). The default literal
/// is parsed eagerly; a malformed default surfaces the same error.
fn cron_schedule_or_default(
    var: &'static str,
    default: &'static str,
) -> Result<cron::Schedule, ConfigError> {
    let raw = env::optional(var);
    let expr = raw.as_deref().unwrap_or(default);
    let normalised = match expr.split_whitespace().count() {
        5 => format!("0 {expr}"),
        _ => expr.to_string(),
    };
    cron::Schedule::from_str(&normalised).map_err(|source| ConfigError::Invalid {
        var,
        value: expr.to_string(),
        reason: format!("invalid cron expression: {source}"),
    })
}

fn parse_log_format() -> Result<LogFormat, ConfigError> {
    match env::optional("LOG_FORMAT").as_deref() {
        Some("json") => Ok(LogFormat::Json),
        Some("text") | None => Ok(LogFormat::Text),
        Some(other) => Err(ConfigError::InvalidLogFormat(other.to_string())),
    }
}
