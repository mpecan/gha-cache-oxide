//! Download addresses: what a lookup hands out and what the download
//! route resolves.
//!
//! - `github`: `<API_BASE_URL>/download/<entry id>`, the entry's UUID,
//!   as upstream's address. Saving again keeps the id, so the address
//!   serves the replacement archive; it is not time-bounded.
//! - `eventemper` (Eventemper spec, `TransferAddresses`, as amended by
//!   the maintainer answers of 2026-12-18, Q4): each lookup mints a
//!   download grant, a `download_grants` row with a 128-bit token
//!   (`db::id::new_transfer_token`), and the address names the token:
//!   `<API_BASE_URL>/download/<token>`. It serves the entry's archive
//!   until `DOWNLOAD_TTL_SECONDS` after the lookup; saving again (the
//!   grant names the storage location it was minted for and resolves
//!   only while the entry still points there; `upsert_cache_entry` also
//!   deletes the entry's grants) and removing the entry (the foreign key
//!   cascades) end it at once. Two lookups get
//!   two addresses. The grant is in the database, so it works across
//!   restarts and across replicas sharing it. An address that no longer
//!   works answers 404 `access.not_found`, as an unknown one does.

use std::time::Duration;

use crate::config::ServiceProfile;
use crate::db::entities::StorageLocation;
use crate::db::id::now_ms;
use crate::routes::twirp::trim_slash;
use crate::state::AppState;

/// The download address for `cache_entry_id`, as the profile makes it.
/// `None` when the entry was removed after the lookup matched it (no
/// grant can name it): the caller answers a miss.
///
/// # Errors
/// Returns `sqlx::Error` when the grant cannot be written.
pub async fn download_url(
    state: &AppState,
    cache_entry_id: &str,
) -> Result<Option<String>, sqlx::Error> {
    let id = match state.config.service_profile {
        ServiceProfile::Github => cache_entry_id.to_owned(),
        ServiceProfile::Eventemper => {
            let expires_at = now_ms().saturating_add(ttl_ms(state.config.download_ttl));
            match state
                .db
                .create_download_grant(cache_entry_id, expires_at)
                .await?
            {
                Some(token) => token,
                None => return Ok(None),
            }
        }
    };
    Ok(Some(format!(
        "{}/download/{id}",
        trim_slash(state.config.api_base_url.as_str())
    )))
}

/// The storage location a download address names: by entry id in the
/// `github` profile, by live grant in the `eventemper` profile.
pub(super) async fn location_for_address(
    state: &AppState,
    id: &str,
) -> Result<Option<StorageLocation>, sqlx::Error> {
    match state.config.service_profile {
        ServiceProfile::Github => state.db.find_location_for_entry(id).await,
        ServiceProfile::Eventemper => state.db.find_location_for_grant(id, now_ms()).await,
    }
}

/// `ttl` in milliseconds, saturating (the setting is a `u32` of
/// seconds, so it always fits).
fn ttl_ms(ttl: Duration) -> i64 {
    i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX)
}
