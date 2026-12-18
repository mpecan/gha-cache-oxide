//! Unit tests for the twirp helpers, attached via `#[path]` from
//! `twirp.rs` to keep that file under the 500-line soft limit.

#![allow(clippy::unwrap_used)]

use super::*;
use crate::auth::ScopeEntry;
use crate::db::entities::MatchRules;

#[test]
fn find_write_scope_picks_first_with_permission_gte_2() {
    let scope = CacheScope {
        repo_id: "1".into(),
        task_id: None,
        scopes: vec![
            ScopeEntry {
                scope: "read".into(),
                permission: 1,
            },
            ScopeEntry {
                scope: "write-a".into(),
                permission: 2,
            },
            ScopeEntry {
                scope: "write-b".into(),
                permission: 3,
            },
        ],
    };
    assert_eq!(
        find_write_scope(ServiceProfile::Github, &scope),
        Some("write-a")
    );
    assert_eq!(
        find_write_scope(ServiceProfile::Eventemper, &scope),
        Some("write-b")
    );
}

#[test]
fn find_write_scope_returns_none_when_all_read_only() {
    let scope = CacheScope {
        repo_id: "1".into(),
        task_id: None,
        scopes: vec![ScopeEntry {
            scope: "r".into(),
            permission: 0,
        }],
    };
    assert!(find_write_scope(ServiceProfile::Github, &scope).is_none());
    assert!(find_write_scope(ServiceProfile::Eventemper, &scope).is_none());
}

#[test]
fn scopes_by_permission_desc_is_stable() {
    let scopes = vec![
        ScopeEntry {
            scope: "low".into(),
            permission: 0,
        },
        ScopeEntry {
            scope: "high-1".into(),
            permission: 3,
        },
        ScopeEntry {
            scope: "mid".into(),
            permission: 1,
        },
        ScopeEntry {
            scope: "high-2".into(),
            permission: 3,
        },
    ];
    let out = scopes_by_permission_desc(&scopes);
    assert_eq!(out, vec!["high-1", "high-2", "mid", "low"]);
}

#[test]
fn eventemper_write_scope_needs_permission_3() {
    let scope = CacheScope {
        repo_id: "1".into(),
        task_id: Some(1),
        scopes: vec![ScopeEntry {
            scope: "refs/heads/main".into(),
            permission: 2,
        }],
    };
    assert_eq!(
        find_write_scope(ServiceProfile::Github, &scope),
        Some("refs/heads/main")
    );
    assert!(find_write_scope(ServiceProfile::Eventemper, &scope).is_none());
}

#[test]
fn lookup_scopes_keep_ac_order_only_in_eventemper() {
    let scopes = vec![
        ScopeEntry {
            scope: "own".into(),
            permission: 1,
        },
        ScopeEntry {
            scope: "base".into(),
            permission: 3,
        },
    ];
    assert_eq!(
        lookup_scopes(ServiceProfile::Eventemper, &scopes),
        vec!["own", "base"]
    );
    assert_eq!(
        lookup_scopes(ServiceProfile::Github, &scopes),
        vec!["base", "own"]
    );
}

#[test]
fn match_rules_follow_profile() {
    assert_eq!(match_rules(ServiceProfile::Github), MatchRules::Upstream);
    assert_eq!(match_rules(ServiceProfile::Eventemper), MatchRules::Strict);
}

#[test]
fn trim_slash_strips_trailing_slash_only() {
    assert_eq!(trim_slash("http://x:1/"), "http://x:1");
    assert_eq!(trim_slash("http://x:1"), "http://x:1");
    assert_eq!(trim_slash("http://x:1/path"), "http://x:1/path");
}
