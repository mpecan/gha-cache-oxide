//! `AppConfig::from_env` coverage for `SERVICE_PROFILE` and the token
//! settings. Split from `app_config_tests.rs` to keep both files under
//! the line limits.

#![allow(clippy::unwrap_used, clippy::panic)]

use super::app_config_tests::minimal_env;
use super::*;
use crate::config::env_test::{set, with_env};

type Env = Vec<(&'static str, Option<&'static str>)>;

/// `minimal_env` clears every profile/token var, so it is the
/// `github` default.
fn github_env() -> Env {
    minimal_env()
}

/// A complete, valid `eventemper` profile.
fn eventemper_env() -> Env {
    let mut env = github_env();
    set(&mut env, "SERVICE_PROFILE", Some("eventemper"));
    set(&mut env, "API_BASE_URL", Some("https://cache.example"));
    set(
        &mut env,
        "TOKEN_ISSUER",
        Some("https://forge.example/api/v1/actions/cache"),
    );
    set(
        &mut env,
        "TOKEN_JWKS_URL",
        Some("https://forge.example/api/v1/actions/cache/jwks"),
    );
    set(&mut env, "TOKEN_AUDIENCE", Some("https://cache.example"));
    env
}

fn expect_err(env: &Env) -> ConfigError {
    let mut out = None;
    with_env(env, || out = Some(AppConfig::from_env().unwrap_err()));
    out.unwrap()
}

#[test]
fn github_profile_is_the_default_with_github_token_settings() {
    with_env(&github_env(), || {
        let cfg = AppConfig::from_env().unwrap();
        assert_eq!(cfg.service_profile, ServiceProfile::Github);
        assert!(!cfg.is_eventemper());
        assert_eq!(cfg.token.issuer, GITHUB_ISSUER);
        assert_eq!(cfg.token.jwks_url.as_str(), GITHUB_JWKS_URL);
        assert!(cfg.token.audience.is_none());
    });
}

#[test]
fn github_profile_accepts_explicit_value_and_token_overrides() {
    let mut env = github_env();
    set(&mut env, "SERVICE_PROFILE", Some("github"));
    set(&mut env, "TOKEN_ISSUER", Some("https://issuer.example"));
    set(
        &mut env,
        "TOKEN_JWKS_URL",
        Some("https://issuer.example/jwks"),
    );
    set(&mut env, "TOKEN_AUDIENCE", Some("aud-1"));
    with_env(&env, || {
        let cfg = AppConfig::from_env().unwrap();
        assert_eq!(cfg.service_profile, ServiceProfile::Github);
        assert_eq!(cfg.token.issuer, "https://issuer.example");
        assert_eq!(cfg.token.jwks_url.as_str(), "https://issuer.example/jwks");
        assert_eq!(cfg.token.audience.as_deref(), Some("aud-1"));
    });
}

#[test]
fn github_profile_keeps_accepting_settings_eventemper_refuses() {
    let mut env = github_env();
    set(&mut env, "API_BASE_URL", Some("http://cache.example"));
    set(&mut env, "SKIP_TOKEN_VALIDATION", Some("true"));
    set(&mut env, "ENABLE_DIRECT_DOWNLOADS", Some("true"));
    set(&mut env, "FORGEJO_CACHE_SECRET", Some("s3cret"));
    set(&mut env, "TOKEN_JWKS_URL", Some("http://jwks.example/keys"));
    with_env(&env, || {
        let cfg = AppConfig::from_env().unwrap();
        assert!(cfg.skip_token_validation);
        assert!(cfg.enable_direct_downloads);
        assert!(cfg.forgejo_cache_secret.is_some());
    });
}

#[test]
fn unknown_profile_is_refused() {
    let mut env = github_env();
    set(&mut env, "SERVICE_PROFILE", Some("gitlab"));
    assert!(matches!(
        expect_err(&env),
        ConfigError::Invalid {
            var: "SERVICE_PROFILE",
            ..
        }
    ));
}

#[test]
fn eventemper_profile_parses_token_settings() {
    with_env(&eventemper_env(), || {
        let cfg = AppConfig::from_env().unwrap();
        assert!(cfg.is_eventemper());
        assert_eq!(
            cfg.token.issuer,
            "https://forge.example/api/v1/actions/cache"
        );
        assert_eq!(
            cfg.token.jwks_url.as_str(),
            "https://forge.example/api/v1/actions/cache/jwks"
        );
        assert_eq!(cfg.token.audience.as_deref(), Some("https://cache.example"));
    });
}

#[test]
fn eventemper_profile_requires_each_token_var() {
    for var in ["TOKEN_ISSUER", "TOKEN_JWKS_URL", "TOKEN_AUDIENCE"] {
        let mut env = eventemper_env();
        set(&mut env, var, None);
        match expect_err(&env) {
            ConfigError::Missing { var: got } => assert_eq!(got, var),
            other => panic!("expected Missing({var}), got {other:?}"),
        }
    }
}

#[test]
fn eventemper_profile_rejects_malformed_jwks_url() {
    let mut env = eventemper_env();
    set(&mut env, "TOKEN_JWKS_URL", Some("not a url"));
    assert!(matches!(
        expect_err(&env),
        ConfigError::InvalidUrl {
            var: "TOKEN_JWKS_URL",
            ..
        }
    ));
}

#[test]
fn eventemper_profile_refuses_weakening_settings() {
    for (var, value) in [
        ("SKIP_TOKEN_VALIDATION", "true"),
        ("ENABLE_DIRECT_DOWNLOADS", "true"),
        ("FORGEJO_CACHE_SECRET", "s3cret"),
        ("API_BASE_URL", "http://cache.example"),
    ] {
        let mut env = eventemper_env();
        set(&mut env, var, Some(value));
        match expect_err(&env) {
            ConfigError::RefusedByProfile { var: got, .. } => assert_eq!(got, var),
            other => panic!("expected refusal of {var}, got {other:?}"),
        }
    }
}

/// A cluster-internal plain-http forge address is a valid setup; it is
/// warned about at startup, not refused.
#[test]
fn eventemper_profile_accepts_a_plain_http_jwks_url() {
    let mut env = eventemper_env();
    set(
        &mut env,
        "TOKEN_JWKS_URL",
        Some("http://forge.svc:3000/api/v1/actions/cache/jwks"),
    );
    with_env(&env, || {
        let cfg = AppConfig::from_env().unwrap();
        assert_eq!(
            cfg.token.jwks_url.as_str(),
            "http://forge.svc:3000/api/v1/actions/cache/jwks"
        );
    });
}

#[test]
fn eventemper_profile_accepts_loopback_http_base_and_jwks_urls() {
    for url in [
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        "http://[::1]:3000",
    ] {
        let mut env = eventemper_env();
        set(&mut env, "API_BASE_URL", Some(url));
        set(&mut env, "TOKEN_JWKS_URL", Some(url));
        with_env(&env, || {
            assert!(AppConfig::from_env().is_ok(), "{url}");
        });
    }
}

#[test]
fn refusal_message_names_var_and_profile() {
    let mut env = eventemper_env();
    set(&mut env, "SKIP_TOKEN_VALIDATION", Some("true"));
    let msg = expect_err(&env).to_string();
    assert!(msg.contains("SKIP_TOKEN_VALIDATION"), "{msg}");
    assert!(msg.contains("SERVICE_PROFILE=eventemper"), "{msg}");
}

#[test]
fn upload_ttl_defaults_to_an_hour_and_parses_custom() {
    with_env(&eventemper_env(), || {
        assert_eq!(
            AppConfig::from_env().unwrap().upload_ttl,
            std::time::Duration::from_secs(3600)
        );
    });
    let mut env = eventemper_env();
    set(&mut env, "UPLOAD_TTL_SECONDS", Some("90"));
    with_env(&env, || {
        assert_eq!(
            AppConfig::from_env().unwrap().upload_ttl,
            std::time::Duration::from_secs(90)
        );
    });
}

#[test]
fn upload_ttl_rejects_zero_and_garbage() {
    for bad in ["0", "1h", "-5"] {
        let mut env = eventemper_env();
        set(&mut env, "UPLOAD_TTL_SECONDS", Some(bad));
        match expect_err(&env) {
            ConfigError::Invalid {
                var: "UPLOAD_TTL_SECONDS",
                ..
            } => {}
            other => panic!("{bad}: expected UPLOAD_TTL_SECONDS error, got {other:?}"),
        }
    }
}

#[test]
fn download_ttl_defaults_to_an_hour_and_parses_custom() {
    with_env(&eventemper_env(), || {
        assert_eq!(
            AppConfig::from_env().unwrap().download_ttl,
            std::time::Duration::from_secs(3600)
        );
    });
    let mut env = eventemper_env();
    set(&mut env, "DOWNLOAD_TTL_SECONDS", Some("45"));
    with_env(&env, || {
        let cfg = AppConfig::from_env().unwrap();
        assert_eq!(cfg.download_ttl, std::time::Duration::from_secs(45));
        assert_eq!(
            cfg.upload_ttl,
            std::time::Duration::from_secs(3600),
            "the two bounds are separate settings"
        );
    });
}

#[test]
fn download_ttl_rejects_zero_and_garbage() {
    for bad in ["0", "1h", "-5", "4294967296"] {
        let mut env = eventemper_env();
        set(&mut env, "DOWNLOAD_TTL_SECONDS", Some(bad));
        match expect_err(&env) {
            ConfigError::Invalid {
                var: "DOWNLOAD_TTL_SECONDS",
                ..
            } => {}
            other => panic!("{bad}: expected DOWNLOAD_TTL_SECONDS error, got {other:?}"),
        }
    }
}
