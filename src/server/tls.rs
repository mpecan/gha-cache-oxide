//! Native TLS: reads `TLS_CERT_FILE` / `TLS_KEY_FILE` into a rustls
//! server config.
//!
//! The config is built on rustls's `aws-lc-rs` provider, named
//! explicitly: it is the provider the crate's HTTP stack already uses
//! (`reqwest`'s `rustls` feature, `object_store`), and rustls's `ring`
//! provider (compiled in for `sqlx`'s `tls-rustls-ring`) is deprecated
//! for lacking post-quantum key exchange. With both compiled in rustls
//! cannot pick a process default on its own, so the provider is passed
//! rather than installed. ALPN offers `h2` and `http/1.1`, as plain
//! listeners serve both.
//!
//! [`spawn_reloader`] rereads both files every `TLS_RELOAD_SECONDS` and
//! swaps the config in place, so a certificate renewed on disk (for
//! example by cert-manager) is served to new connections without a
//! restart. A pair that no longer loads keeps the one being served.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum_server::tls_rustls::RustlsConfig;
use rustls::ServerConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::config::{ConfigError, TlsFiles};

/// Reads and checks the certificate chain and key, and builds the TLS
/// config every listener shares.
///
/// # Errors
/// [`ConfigError::Invalid`] naming `TLS_CERT_FILE` or `TLS_KEY_FILE`
/// when a file cannot be read, holds no PEM certificate or key, or the
/// key does not belong to the leaf certificate.
pub fn load(files: &TlsFiles) -> Result<RustlsConfig, ConfigError> {
    Ok(RustlsConfig::from_config(server_config(files)?))
}

/// Rereads `files` every `every` and swaps the result into `config`.
///
/// Every listener holds `config`, so new connections get the files as
/// they are now. Connections already open keep the certificate they shook
/// hands with. A pair that does not load (half-written, mismatched,
/// gone) is logged at warn, naming the file and the reason, and the
/// pair being served stays.
pub fn spawn_reloader(
    config: RustlsConfig,
    files: TlsFiles,
    every: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticks = tokio::time::interval(every);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // The first tick fires at once; the files were just loaded.
        ticks.tick().await;
        loop {
            ticks.tick().await;
            let reread = files.clone();
            match tokio::task::spawn_blocking(move || server_config(&reread)).await {
                Ok(Ok(fresh)) => {
                    config.reload_from_config(fresh);
                    tracing::debug!(
                        cert_file = %files.cert_file.display(),
                        "reloaded TLS certificate and key"
                    );
                }
                Ok(Err(e)) => tracing::warn!(
                    error = %e,
                    "could not reload the TLS certificate and key; still serving the previous pair"
                ),
                Err(e) => tracing::warn!(
                    error = %e,
                    "TLS reload task failed; still serving the previous pair"
                ),
            }
        }
    })
}

fn server_config(files: &TlsFiles) -> Result<Arc<ServerConfig>, ConfigError> {
    let certs = read_certs(&files.cert_file)?;
    let key = PrivateKeyDer::from_pem_file(&files.key_file)
        .map_err(|e| invalid("TLS_KEY_FILE", &files.key_file, &e.to_string()))?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| invalid("TLS_CERT_FILE", &files.cert_file, &e.to_string()))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| {
            invalid(
                "TLS_KEY_FILE",
                &files.key_file,
                &format!("does not pair with TLS_CERT_FILE's leaf certificate: {e}"),
            )
        })?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

fn read_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, ConfigError> {
    let certs = CertificateDer::pem_file_iter(path)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|e| invalid("TLS_CERT_FILE", path, &e.to_string()))?;
    if certs.is_empty() {
        return Err(invalid("TLS_CERT_FILE", path, "holds no PEM certificate"));
    }
    Ok(certs)
}

fn invalid(var: &'static str, path: &Path, reason: &str) -> ConfigError {
    ConfigError::Invalid {
        var,
        value: path.display().to_string(),
        reason: reason.to_string(),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    struct Pair {
        _dir: tempfile::TempDir,
        cert: PathBuf,
        key: PathBuf,
    }

    fn write_pair(cert_pem: &str, key_pem: &str) -> Pair {
        let dir = tempfile::TempDir::new().unwrap();
        let cert = dir.path().join("cert.pem");
        let key = dir.path().join("key.pem");
        std::fs::write(&cert, cert_pem).unwrap();
        std::fs::write(&key, key_pem).unwrap();
        Pair {
            _dir: dir,
            cert,
            key,
        }
    }

    fn files(p: &Pair) -> TlsFiles {
        TlsFiles {
            cert_file: p.cert.clone(),
            key_file: p.key.clone(),
            reload_every: None,
        }
    }

    fn self_signed() -> rcgen::CertifiedKey<rcgen::KeyPair> {
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap()
    }

    fn var_of(err: &ConfigError) -> &'static str {
        match err {
            ConfigError::Invalid { var, .. } => var,
            other => panic!("expected Invalid, got {other:?}"),
        }
    }

    #[test]
    fn loads_a_matching_pair_with_alpn() {
        let ck = self_signed();
        let p = write_pair(&ck.cert.pem(), &ck.signing_key.serialize_pem());
        let cfg = load(&files(&p)).unwrap();
        assert_eq!(
            cfg.get_inner().alpn_protocols,
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        );
    }

    #[test]
    fn missing_cert_file_names_the_var() {
        let ck = self_signed();
        let p = write_pair(&ck.cert.pem(), &ck.signing_key.serialize_pem());
        std::fs::remove_file(&p.cert).unwrap();
        assert_eq!(var_of(&load(&files(&p)).unwrap_err()), "TLS_CERT_FILE");
    }

    #[test]
    fn missing_key_file_names_the_var() {
        let ck = self_signed();
        let p = write_pair(&ck.cert.pem(), &ck.signing_key.serialize_pem());
        std::fs::remove_file(&p.key).unwrap();
        assert_eq!(var_of(&load(&files(&p)).unwrap_err()), "TLS_KEY_FILE");
    }

    #[test]
    fn cert_file_without_certificate_is_refused() {
        let ck = self_signed();
        let key = ck.signing_key.serialize_pem();
        // A key where the chain should be: no CERTIFICATE section.
        let p = write_pair(&key, &key);
        let err = load(&files(&p)).unwrap_err();
        assert_eq!(var_of(&err), "TLS_CERT_FILE");
        assert!(err.to_string().contains("no PEM certificate"), "{err}");
    }

    #[test]
    fn garbage_key_file_is_refused() {
        let ck = self_signed();
        let p = write_pair(&ck.cert.pem(), "not a key\n");
        assert_eq!(var_of(&load(&files(&p)).unwrap_err()), "TLS_KEY_FILE");
    }

    #[test]
    fn key_of_another_certificate_is_refused() {
        let ck = self_signed();
        let other = self_signed();
        let p = write_pair(&ck.cert.pem(), &other.signing_key.serialize_pem());
        let err = load(&files(&p)).unwrap_err();
        assert_eq!(var_of(&err), "TLS_KEY_FILE");
        assert!(err.to_string().contains("does not pair"), "{err}");
    }

    /// Polls until `cond` holds or `secs` pass.
    async fn eventually(secs: u64, cond: impl Fn() -> bool) -> bool {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
        while tokio::time::Instant::now() < deadline {
            if cond() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        cond()
    }

    #[tokio::test]
    async fn reloader_swaps_in_a_renewed_pair() {
        let first = self_signed();
        let p = write_pair(&first.cert.pem(), &first.signing_key.serialize_pem());
        let cfg = load(&files(&p)).unwrap();
        let before = cfg.get_inner();
        let task = spawn_reloader(cfg.clone(), files(&p), Duration::from_millis(50));
        let renewed = self_signed();
        std::fs::write(&p.key, renewed.signing_key.serialize_pem()).unwrap();
        std::fs::write(&p.cert, renewed.cert.pem()).unwrap();
        assert!(eventually(5, || !Arc::ptr_eq(&cfg.get_inner(), &before)).await);
        assert_eq!(
            cfg.get_inner().alpn_protocols,
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        );
        task.abort();
    }

    #[tokio::test]
    async fn reloader_keeps_the_served_pair_when_the_files_stop_loading() {
        let ck = self_signed();
        let p = write_pair(&ck.cert.pem(), &ck.signing_key.serialize_pem());
        let cfg = load(&files(&p)).unwrap();
        let before = cfg.get_inner();
        // A key of another certificate: the pair no longer matches.
        std::fs::write(&p.key, self_signed().signing_key.serialize_pem()).unwrap();
        let task = spawn_reloader(cfg.clone(), files(&p), Duration::from_millis(20));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(Arc::ptr_eq(&cfg.get_inner(), &before));
        // And a pair that loads again is picked up.
        std::fs::write(&p.key, ck.signing_key.serialize_pem()).unwrap();
        assert!(eventually(5, || !Arc::ptr_eq(&cfg.get_inner(), &before)).await);
        task.abort();
    }
}
