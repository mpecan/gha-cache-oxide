//! Listener settings: the optional transfer listener (`TRANSFER_PORT`)
//! and native TLS (`TLS_CERT_FILE` + `TLS_KEY_FILE`).
//!
//! Only the settings are parsed here. The certificate and key are read
//! and checked by `server::tls::load`, which the binary calls right
//! after the config resolves, before it touches the database or binds a
//! port, so a bad file fails startup rather than the first handshake.

use std::path::PathBuf;

use url::Url;

use super::env;
use super::error::ConfigError;

/// PEM files for native TLS, applied to every listener.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsFiles {
    /// `TLS_CERT_FILE`: the certificate chain, leaf first, PEM.
    pub cert_file: PathBuf,
    /// `TLS_KEY_FILE`: the leaf's private key (PKCS#8, PKCS#1 or SEC1), PEM.
    pub key_file: PathBuf,
}

/// Reads `TRANSFER_PORT`. Unset or empty: no transfer listener, the
/// protocol listener serves the transfer paths too. A value equal to a
/// non-zero `port` is refused: both listeners cannot bind one port.
pub(super) fn parse_transfer_port(port: u16) -> Result<Option<u16>, ConfigError> {
    let Some(raw) = env::optional("TRANSFER_PORT") else {
        return Ok(None);
    };
    let transfer = raw.parse::<u16>().map_err(|e| ConfigError::Invalid {
        var: "TRANSFER_PORT",
        value: raw.clone(),
        reason: e.to_string(),
    })?;
    if transfer != 0 && transfer == port {
        return Err(ConfigError::Invalid {
            var: "TRANSFER_PORT",
            value: raw,
            reason: "must differ from PORT".into(),
        });
    }
    Ok(Some(transfer))
}

/// Reads `TLS_CERT_FILE` and `TLS_KEY_FILE`: both set turns TLS on,
/// neither leaves it off, one alone is refused.
pub(super) fn parse_tls_files() -> Result<Option<TlsFiles>, ConfigError> {
    match (
        env::optional("TLS_CERT_FILE"),
        env::optional("TLS_KEY_FILE"),
    ) {
        (None, None) => Ok(None),
        (Some(cert), Some(key)) => Ok(Some(TlsFiles {
            cert_file: cert.into(),
            key_file: key.into(),
        })),
        (Some(_), None) => Err(ConfigError::Unpaired {
            set: "TLS_CERT_FILE",
            missing: "TLS_KEY_FILE",
        }),
        (None, Some(_)) => Err(ConfigError::Unpaired {
            set: "TLS_KEY_FILE",
            missing: "TLS_CERT_FILE",
        }),
    }
}

/// Refuses a non-https `API_BASE_URL` while native TLS is on, in every
/// profile and for loopback hosts too: the transfer addresses built from
/// it would point plain HTTP at a listener that only speaks TLS, and
/// every upload and download would fail at the handshake with nothing
/// logged. The port is not compared with `PORT` / `TRANSFER_PORT`: a
/// port mapping or Service can legitimately make them differ.
pub(super) fn check_tls_base_url(
    tls: Option<&TlsFiles>,
    api_base_url: &Url,
) -> Result<(), ConfigError> {
    if tls.is_some() && api_base_url.scheme() != "https" {
        return Err(ConfigError::Invalid {
            var: "API_BASE_URL",
            value: api_base_url.to_string(),
            reason: "must be https when TLS_CERT_FILE/TLS_KEY_FILE turn on native TLS".into(),
        });
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::super::app_config_tests::minimal_env;
    use super::*;
    use crate::config::AppConfig;
    use crate::config::env_test::{set, with_env};

    fn parse(overrides: &[(&'static str, &'static str)]) -> Result<AppConfig, ConfigError> {
        let mut env = minimal_env();
        for (var, val) in overrides {
            set(&mut env, var, Some(val));
        }
        let mut out = None;
        with_env(&env, || out = Some(AppConfig::from_env()));
        out.unwrap()
    }

    #[test]
    fn defaults_are_one_plain_listener() {
        let cfg = parse(&[]).unwrap();
        assert_eq!(cfg.transfer_port, None);
        assert_eq!(cfg.tls, None);
    }

    #[test]
    fn transfer_port_parses() {
        let cfg = parse(&[("TRANSFER_PORT", "3001")]).unwrap();
        assert_eq!(cfg.transfer_port, Some(3001));
    }

    #[test]
    fn transfer_port_rejects_garbage() {
        let err = parse(&[("TRANSFER_PORT", "x")]).unwrap_err();
        assert!(matches!(
            err,
            ConfigError::Invalid {
                var: "TRANSFER_PORT",
                ..
            }
        ));
    }

    #[test]
    fn transfer_port_must_differ_from_port() {
        let err = parse(&[("PORT", "8443"), ("TRANSFER_PORT", "8443")]).unwrap_err();
        assert!(matches!(
            err,
            ConfigError::Invalid {
                var: "TRANSFER_PORT",
                ..
            }
        ));
        // Default PORT is 3000.
        assert!(parse(&[("TRANSFER_PORT", "3000")]).is_err());
        // Two ephemeral ports never collide.
        let cfg = parse(&[("PORT", "0"), ("TRANSFER_PORT", "0")]).unwrap();
        assert_eq!(cfg.transfer_port, Some(0));
    }

    #[test]
    fn tls_files_both_set() {
        let cfg = parse(&[
            ("TLS_CERT_FILE", "/c.pem"),
            ("TLS_KEY_FILE", "/k.pem"),
            ("API_BASE_URL", "https://cache.internal:8444"),
        ])
        .unwrap();
        assert_eq!(
            cfg.tls,
            Some(TlsFiles {
                cert_file: "/c.pem".into(),
                key_file: "/k.pem".into(),
            })
        );
    }

    #[test]
    fn tls_files_one_alone_is_refused_naming_both() {
        let err = parse(&[("TLS_CERT_FILE", "/c.pem")]).unwrap_err();
        assert!(matches!(
            err,
            ConfigError::Unpaired {
                set: "TLS_CERT_FILE",
                missing: "TLS_KEY_FILE"
            }
        ));
        let msg = err.to_string();
        assert!(msg.contains("TLS_CERT_FILE") && msg.contains("TLS_KEY_FILE"));
        let err = parse(&[("TLS_KEY_FILE", "/k.pem")]).unwrap_err();
        assert!(matches!(
            err,
            ConfigError::Unpaired {
                set: "TLS_KEY_FILE",
                missing: "TLS_CERT_FILE"
            }
        ));
    }

    #[test]
    fn tls_with_http_base_url_is_refused_naming_api_base_url() {
        for base in ["http://cache.internal:3000", "http://127.0.0.1:3000"] {
            let err = parse(&[
                ("TLS_CERT_FILE", "/c.pem"),
                ("TLS_KEY_FILE", "/k.pem"),
                ("API_BASE_URL", base),
            ])
            .unwrap_err();
            assert!(
                matches!(
                    err,
                    ConfigError::Invalid {
                        var: "API_BASE_URL",
                        ..
                    }
                ),
                "{base}: {err}"
            );
            assert!(err.to_string().contains("API_BASE_URL"));
        }
    }

    #[test]
    fn tls_with_https_base_url_is_accepted() {
        let cfg = parse(&[
            ("TLS_CERT_FILE", "/c.pem"),
            ("TLS_KEY_FILE", "/k.pem"),
            ("API_BASE_URL", "https://127.0.0.1:3000"),
        ])
        .unwrap();
        assert!(cfg.tls.is_some());
    }

    #[test]
    fn no_tls_with_http_base_url_is_still_accepted() {
        let cfg = parse(&[("API_BASE_URL", "http://cache.internal:3000")]).unwrap();
        assert_eq!(cfg.tls, None);
        assert_eq!(cfg.api_base_url.scheme(), "http");
    }
}
