//! Service profile (`SERVICE_PROFILE`) and cache-token verification
//! settings (`TOKEN_ISSUER`, `TOKEN_JWKS_URL`, `TOKEN_AUDIENCE`).
//!
//! The `github` profile (default) is upstream parity: GitHub's OIDC
//! issuer and key set, no audience check. The `eventemper` profile
//! serves the Eventemper forge, which mediates every cache call and
//! mints a cache token per call (Eventemper spec, `CacheService`
//! invariants `TwoTokens` and `TheCacheTokenCarriesTheScope`): the
//! issuer, key set and audience are required, and settings that would
//! weaken the token check or expose more than the transfer paths are
//! refused at startup ([`validate_profile`]).

use std::net::IpAddr;

use url::{Host, Url};

use super::env;
use super::error::ConfigError;

/// GitHub Actions OIDC issuer. Matches upstream `lib/scope.ts`
/// (`jose.jwtVerify(..., { issuer: ... })`).
pub const GITHUB_ISSUER: &str = "https://token.actions.githubusercontent.com";

/// GitHub Actions OIDC key set, as upstream `lib/scope.ts` fetches it.
pub const GITHUB_JWKS_URL: &str = "https://token.actions.githubusercontent.com/.well-known/jwks";

/// Which deployment the service is configured for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceProfile {
    /// Drop-in GitHub Actions cache (upstream parity). Default.
    Github,
    /// Companion cache service of an Eventemper forge.
    Eventemper,
}

/// How the bearer token on protocol calls is verified.
#[derive(Debug, Clone)]
pub struct TokenConfig {
    /// Required `iss` claim (`TOKEN_ISSUER`).
    pub issuer: String,
    /// Key set the token's `kid` is resolved against (`TOKEN_JWKS_URL`).
    pub jwks_url: Url,
    /// Required `aud` claim (`TOKEN_AUDIENCE`). `None` skips the
    /// audience check, as upstream does; the `eventemper` profile
    /// always has one.
    pub audience: Option<String>,
}

impl TokenConfig {
    /// GitHub's issuer and key set, no audience: today's behaviour.
    ///
    /// # Errors
    /// [`ConfigError::InvalidUrl`] if [`GITHUB_JWKS_URL`] does not
    /// parse; it is a valid literal, pinned by a unit test.
    pub fn github_default() -> Result<Self, ConfigError> {
        let jwks_url = Url::parse(GITHUB_JWKS_URL).map_err(|source| ConfigError::InvalidUrl {
            var: "TOKEN_JWKS_URL",
            source,
        })?;
        Ok(Self {
            issuer: GITHUB_ISSUER.to_string(),
            jwks_url,
            audience: None,
        })
    }
}

/// Reads `SERVICE_PROFILE`. Empty/missing → `github`.
pub(super) fn parse_service_profile() -> Result<ServiceProfile, ConfigError> {
    match env::optional("SERVICE_PROFILE").as_deref() {
        None | Some("github") => Ok(ServiceProfile::Github),
        Some("eventemper") => Ok(ServiceProfile::Eventemper),
        Some(other) => Err(ConfigError::Invalid {
            var: "SERVICE_PROFILE",
            value: other.to_string(),
            reason: "expected 'github' or 'eventemper'".into(),
        }),
    }
}

/// Reads the token settings. In the `eventemper` profile all three are
/// required ([`ConfigError::Missing`] names the first one unset); in
/// the `github` profile the issuer and key set default to GitHub's and
/// the audience stays unchecked unless set.
pub(super) fn parse_token_config(profile: ServiceProfile) -> Result<TokenConfig, ConfigError> {
    match profile {
        ServiceProfile::Eventemper => Ok(TokenConfig {
            issuer: env::required("TOKEN_ISSUER")?,
            jwks_url: env::required_url("TOKEN_JWKS_URL")?,
            audience: Some(env::required("TOKEN_AUDIENCE")?),
        }),
        ServiceProfile::Github => {
            let defaults = TokenConfig::github_default()?;
            Ok(TokenConfig {
                issuer: env::optional("TOKEN_ISSUER").unwrap_or(defaults.issuer),
                jwks_url: env::optional_url("TOKEN_JWKS_URL")?.unwrap_or(defaults.jwks_url),
                audience: env::optional("TOKEN_AUDIENCE"),
            })
        }
    }
}

/// The settings [`validate_profile`] checks, borrowed from the parsed
/// config so the check stays a pure function.
pub(super) struct ProfileInputs<'a> {
    pub profile: ServiceProfile,
    pub api_base_url: &'a Url,
    pub token_jwks_url: &'a Url,
    pub skip_token_validation: bool,
    pub enable_direct_downloads: bool,
    pub forgejo_cache_secret_set: bool,
}

/// Refuses, in the `eventemper` profile, every setting the spec rules
/// out. The `github` profile accepts everything it accepts today.
///
/// - `SKIP_TOKEN_VALIDATION=true`: the service must verify every token
///   (`TheCacheTokenCarriesTheScope`).
/// - `ENABLE_DIRECT_DOWNLOADS=true`: download addresses must be the
///   service's own (`TransferAddresses`), not presigned store links.
/// - `FORGEJO_CACHE_SECRET`: the Forgejo v1 dialect's routes collide
///   with the profile's own v1 routes.
/// - `API_BASE_URL` must be https unless its host is loopback
///   (`TransferAddresses`).
///
/// A plain-http `TOKEN_JWKS_URL` to a non-loopback host is not refused
/// (neither the spec nor the agreed startup refusals rule it out, and a
/// cluster-internal forge address is a valid setup) but warned about
/// loudly: the key set is the cache tokens' only trust anchor, so
/// anyone on that path could mint them ([`jwks_url_is_plain_http`]).
pub(super) fn validate_profile(inputs: &ProfileInputs<'_>) -> Result<(), ConfigError> {
    if inputs.profile != ServiceProfile::Eventemper {
        return Ok(());
    }
    if inputs.skip_token_validation {
        return Err(refused(
            "SKIP_TOKEN_VALIDATION",
            "must not be true: the service verifies every cache token",
        ));
    }
    if inputs.enable_direct_downloads {
        return Err(refused(
            "ENABLE_DIRECT_DOWNLOADS",
            "must not be true: download addresses must be the service's own transfer addresses",
        ));
    }
    if inputs.forgejo_cache_secret_set {
        return Err(refused(
            "FORGEJO_CACHE_SECRET",
            "must be unset: the Forgejo v1 dialect collides with this profile's v1 routes",
        ));
    }
    if !is_https_or_loopback(inputs.api_base_url) {
        return Err(refused(
            "API_BASE_URL",
            "must be https unless its host is a loopback address",
        ));
    }
    if jwks_url_is_plain_http(inputs) {
        tracing::warn!(
            var = "TOKEN_JWKS_URL",
            url = %inputs.token_jwks_url,
            "TOKEN_JWKS_URL is not https and its host is not loopback: the key set is the \
             cache tokens' trust anchor, so anyone on that network path could mint tokens",
        );
    }
    Ok(())
}

/// Whether the `eventemper` profile's `TOKEN_JWKS_URL` is fetched over
/// plain http from a non-loopback host, which [`validate_profile`]
/// warns about.
pub(super) fn jwks_url_is_plain_http(inputs: &ProfileInputs<'_>) -> bool {
    inputs.profile == ServiceProfile::Eventemper && !is_https_or_loopback(inputs.token_jwks_url)
}

const fn refused(var: &'static str, reason: &'static str) -> ConfigError {
    ConfigError::RefusedByProfile {
        var,
        profile: "eventemper",
        reason,
    }
}

/// `https`, or `http` to `localhost` / a loopback IP literal.
fn is_https_or_loopback(url: &Url) -> bool {
    match url.scheme() {
        "https" => true,
        "http" => match url.host() {
            Some(Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
            Some(Host::Ipv4(ip)) => IpAddr::V4(ip).is_loopback(),
            Some(Host::Ipv6(ip)) => IpAddr::V6(ip).is_loopback(),
            None => false,
        },
        _ => false,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    fn inputs(url: &Url) -> ProfileInputs<'_> {
        ProfileInputs {
            profile: ServiceProfile::Eventemper,
            api_base_url: url,
            token_jwks_url: url,
            skip_token_validation: false,
            enable_direct_downloads: false,
            forgejo_cache_secret_set: false,
        }
    }

    #[test]
    fn github_default_matches_upstream_constants() {
        let t = TokenConfig::github_default().unwrap();
        assert_eq!(t.issuer, GITHUB_ISSUER);
        assert_eq!(t.jwks_url.as_str(), GITHUB_JWKS_URL);
        assert!(t.audience.is_none());
    }

    #[test]
    fn https_or_loopback_accepts_and_refuses() {
        for ok in [
            "https://cache.example",
            "http://localhost:3000",
            "http://LOCALHOST",
            "http://127.0.0.1:8080",
            "http://127.1.2.3",
            "http://[::1]:3000",
        ] {
            assert!(is_https_or_loopback(&Url::parse(ok).unwrap()), "{ok}");
        }
        for bad in [
            "http://cache.example",
            "http://10.0.0.1",
            "http://localhost.example.com",
            "ftp://localhost",
        ] {
            assert!(!is_https_or_loopback(&Url::parse(bad).unwrap()), "{bad}");
        }
    }

    #[test]
    fn github_profile_accepts_everything() {
        let url = Url::parse("http://cache.example").unwrap();
        let i = ProfileInputs {
            profile: ServiceProfile::Github,
            skip_token_validation: true,
            enable_direct_downloads: true,
            forgejo_cache_secret_set: true,
            ..inputs(&url)
        };
        assert!(validate_profile(&i).is_ok());
    }

    #[test]
    fn eventemper_refusals_name_the_var() {
        let url = Url::parse("https://cache.example").unwrap();
        let cases = [
            (
                ProfileInputs {
                    skip_token_validation: true,
                    ..inputs(&url)
                },
                "SKIP_TOKEN_VALIDATION",
            ),
            (
                ProfileInputs {
                    enable_direct_downloads: true,
                    ..inputs(&url)
                },
                "ENABLE_DIRECT_DOWNLOADS",
            ),
            (
                ProfileInputs {
                    forgejo_cache_secret_set: true,
                    ..inputs(&url)
                },
                "FORGEJO_CACHE_SECRET",
            ),
        ];
        for (i, want) in cases {
            match validate_profile(&i) {
                Err(ConfigError::RefusedByProfile { var, .. }) => assert_eq!(var, want),
                other => panic!("expected refusal of {want}, got {other:?}"),
            }
        }
        let plain = Url::parse("http://cache.example").unwrap();
        assert!(matches!(
            validate_profile(&inputs(&plain)),
            Err(ConfigError::RefusedByProfile {
                var: "API_BASE_URL",
                ..
            })
        ));
        assert!(validate_profile(&inputs(&url)).is_ok());
    }

    #[test]
    fn eventemper_accepts_plain_http_jwks_url_with_a_warning() {
        let base = Url::parse("https://cache.example").unwrap();
        let plain = Url::parse("http://forge.internal/api/v1/actions/cache/jwks").unwrap();
        let i = ProfileInputs {
            token_jwks_url: &plain,
            ..inputs(&base)
        };
        assert!(validate_profile(&i).is_ok());
        assert!(jwks_url_is_plain_http(&i), "warned about");
        for ok in ["https://forge.example/jwks", "http://127.0.0.1:3000/jwks"] {
            let url = Url::parse(ok).unwrap();
            let i = ProfileInputs {
                token_jwks_url: &url,
                ..inputs(&base)
            };
            assert!(validate_profile(&i).is_ok());
            assert!(!jwks_url_is_plain_http(&i), "{ok}");
        }
        let github = ProfileInputs {
            profile: ServiceProfile::Github,
            token_jwks_url: &plain,
            ..inputs(&base)
        };
        assert!(validate_profile(&github).is_ok());
        assert!(!jwks_url_is_plain_http(&github));
    }
}
