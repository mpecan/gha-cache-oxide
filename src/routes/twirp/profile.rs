//! The rules that differ between the `github` and `eventemper`
//! profiles on the twirp surface: which scope a save writes to, which
//! scopes a lookup searches, how keys match, and how an upload is
//! addressed and stored.

use crate::auth::{CacheScope, ScopeEntry};
use crate::config::ServiceProfile;
use crate::db::entities::{MatchRules, Upload};
use crate::db::id::new_uuid;

/// The scope a save writes to. No sorting — the order matches
/// whatever the token carries.
///
/// - `github`: first scope with `Permission >= 2`, mirroring upstream's
///   `scopes.find(s => s.Permission >= 2)`.
/// - `eventemper`: the scope with `Permission == 3` (spec `Scopes`: "a
///   save writes in the one scope with permission 3"). The forge mints
///   at most one; should a token carry several, the first is used.
pub fn find_write_scope(profile: ServiceProfile, scope: &CacheScope) -> Option<&str> {
    let writable = |s: &&ScopeEntry| match profile {
        ServiceProfile::Github => s.permission >= 2,
        ServiceProfile::Eventemper => s.permission == 3,
    };
    scope.scopes.iter().find(writable).map(|s| s.scope.as_str())
}

/// The scopes a lookup searches, in order.
///
/// - `github`: by permission, highest first (upstream's sort).
/// - `eventemper`: as the token's `ac` lists them, unsorted (spec
///   `Scopes`: "a lookup searches the scopes in that order").
pub fn lookup_scopes(profile: ServiceProfile, scopes: &[ScopeEntry]) -> Vec<String> {
    match profile {
        ServiceProfile::Github => scopes_by_permission_desc(scopes),
        ServiceProfile::Eventemper => scopes.iter().map(|s| s.scope.clone()).collect(),
    }
}

/// The key-matching rules for a profile: upstream's for `github`, the
/// spec's `KeyMatching` for `eventemper`.
pub const fn match_rules(profile: ServiceProfile) -> MatchRules {
    match profile {
        ServiceProfile::Github => MatchRules::Upstream,
        ServiceProfile::Eventemper => MatchRules::Strict,
    }
}

/// Stable sort of scopes by `permission` descending, mirroring
/// upstream's `sortBy([prop('Permission'), 'desc'])` used by
/// `GetCacheEntryDownloadURL`. Equal permissions retain input order.
pub fn scopes_by_permission_desc(scopes: &[ScopeEntry]) -> Vec<String> {
    let mut out: Vec<&ScopeEntry> = scopes.iter().collect();
    out.sort_by_key(|s| std::cmp::Reverse(s.permission));
    out.into_iter().map(|s| s.scope.clone()).collect()
}

/// The id `signed_upload_url` names (Eventemper spec,
/// `TransferAddresses`):
///
/// - `github`: the numeric upload id, as upstream does.
/// - `eventemper`: the row's 128-bit transfer token, since the address
///   is the transfer's only credential and the numeric id has about 33
///   bits. `None` if the row has none, which `create_upload` rules out.
pub fn upload_address_id(profile: ServiceProfile, upload: &Upload) -> Option<String> {
    match profile {
        ServiceProfile::Github => Some(upload.id.to_string()),
        ServiceProfile::Eventemper => upload.transfer_token.clone(),
    }
}

/// `eventemper`: a UUID, as a committed entry keeps its folder after
/// its row is gone and a redrawn id must not lead into it. `github`
/// keeps upstream's id-named folder.
pub fn upload_folder(profile: ServiceProfile, id: i64) -> String {
    match profile {
        ServiceProfile::Eventemper => new_uuid(),
        ServiceProfile::Github => id.to_string(),
    }
}
