//! The lookup walk behind [`Db::match_cache_entry`]: dialect-agnostic,
//! built on the two per-driver lookups (`find_entry_by_exact_key`,
//! `find_entry_by_prefix_key`). Kept out of `mod.rs` so the trait file
//! stays under the length limit.

use super::entities::{MatchRequest, MatchRules, MatchType, MatchedEntry};
use super::{Db, ScopeQuery};

/// See [`Db::match_cache_entry`].
pub(super) async fn match_cache_entry<D: Db + ?Sized>(
    db: &D,
    req: MatchRequest<'_>,
) -> Result<Option<MatchedEntry>, sqlx::Error> {
    for scope in req.scopes {
        let q = ScopeQuery {
            version: req.version,
            scope,
            repo_id: req.repo_id,
            case_sensitive: req.rules.case_sensitive(),
        };

        if let Some(entry) = db.find_entry_by_exact_key(req.primary_key, &q).await? {
            return Ok(Some(MatchedEntry {
                entry,
                match_type: MatchType::ExactPrimary,
            }));
        }
        if let Some(entry) = db.find_entry_by_prefix_key(req.primary_key, &q).await? {
            return Ok(Some(MatchedEntry {
                entry,
                match_type: MatchType::PrefixedPrimary,
            }));
        }
        // Upstream stops after the first scope when there are no
        // restore keys; the spec's KeyMatching searches them all.
        if req.restore_keys.is_empty() && req.rules == MatchRules::Upstream {
            return Ok(None);
        }
        for rk in req.restore_keys {
            if let Some(entry) = db.find_entry_by_exact_key(rk, &q).await? {
                return Ok(Some(MatchedEntry {
                    entry,
                    match_type: MatchType::ExactRestore,
                }));
            }
            if let Some(entry) = db.find_entry_by_prefix_key(rk, &q).await? {
                return Ok(Some(MatchedEntry {
                    entry,
                    match_type: MatchType::PrefixedRestore,
                }));
            }
        }
    }
    Ok(None)
}
