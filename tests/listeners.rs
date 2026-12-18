//! The protocol and transfer listeners (`TRANSFER_PORT`) and native TLS
//! (`TLS_CERT_FILE` + `TLS_KEY_FILE`), over real sockets through
//! `server::serve`, the binary's serving path.
//!
//! - With a transfer listener each listener answers the other's paths
//!   404 (`access.not_found` in the `eventemper` profile), the github
//!   profile included, where the protocol listener must not proxy a
//!   transfer path to the results receiver.
//! - Transfer addresses name `API_BASE_URL`, which then names the
//!   transfer listener: a save and restore through both versions works
//!   end to end with the uploads and downloads on the transfer listener.
//! - TLS applies to both listeners; one shutdown drains both.

#![allow(clippy::unwrap_used, clippy::panic, clippy::expect_used)]

#[path = "refusal_codes/harness.rs"]
#[allow(dead_code)]
mod harness;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum_server::tls_rustls::RustlsConfig;
use gha_cache_oxide::auth::JwksCache;
use gha_cache_oxide::config::{
    AppConfig, DbConfig, ServiceProfile, StorageConfig, TlsFiles, TokenConfig,
};
use gha_cache_oxide::db::{Db, SqliteDb};
use gha_cache_oxide::server::{self, Listener};
use gha_cache_oxide::state::AppState;
use gha_cache_oxide::storage::FilesystemAdapter;
use harness::{AUDIENCE, ISSUER, TWIRP, assert_rest, write_token};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, ResponseTemplate};

struct Split {
    protocol: String,
    transfer: String,
    http: reqwest::Client,
    stop: Option<oneshot::Sender<()>>,
    served: tokio::task::JoinHandle<std::io::Result<()>>,
    _tmp: TempDir,
}

impl Split {
    async fn send(
        &self,
        base: &str,
        method: Method,
        path: &str,
        token: Option<&str>,
    ) -> reqwest::Response {
        let mut req = self.http.request(method, format!("{base}{path}"));
        if let Some(t) = token {
            req = req.bearer_auth(t);
        }
        req.send().await.unwrap()
    }

    async fn twirp(&self, method: &str, token: &str, body: &Value) -> Value {
        let resp = self
            .http
            .post(format!("{}{TWIRP}/{method}", self.protocol))
            .bearer_auth(token)
            .json(body)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{method}");
        resp.json().await.unwrap()
    }

    /// Stops both listeners through the shared shutdown and waits for
    /// `serve` to return.
    async fn shutdown(mut self) {
        self.stop.take().unwrap().send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), self.served)
            .await
            .expect("serve returns after shutdown")
            .unwrap()
            .unwrap();
    }
}

struct Options {
    profile: ServiceProfile,
    tls: Option<(RustlsConfig, reqwest::Certificate)>,
    results_receiver: Option<String>,
}

/// The app state for `profile`, advertising `api_base_url`, with a
/// transfer listener on `transfer_port` when given.
async fn app_state(
    opts: &Options,
    tmp: &TempDir,
    api_base_url: &str,
    transfer_port: Option<u16>,
) -> AppState {
    let db = SqliteDb::connect_in_memory().await.unwrap();
    db.migrate().await.unwrap();
    let db: Arc<dyn Db> = Arc::new(db);
    let storage = Arc::new(FilesystemAdapter::new(tmp.path()).unwrap());
    let jwks = Arc::new(JwksCache::new(Arc::new(harness::StaticFetcher)));
    let mut config = AppConfig {
        api_base_url: api_base_url.parse().unwrap(),
        transfer_port,
        ..AppConfig::test_defaults(
            StorageConfig::Filesystem {
                path: tmp.path().to_path_buf(),
            },
            DbConfig::Sqlite {
                path: PathBuf::from(":memory:"),
            },
        )
    };
    if let Some(receiver) = &opts.results_receiver {
        config.default_actions_results_url = receiver.parse().unwrap();
    }
    if opts.profile == ServiceProfile::Eventemper {
        config.service_profile = ServiceProfile::Eventemper;
        config.skip_token_validation = false;
        config.token = TokenConfig {
            issuer: ISSUER.into(),
            jwks_url: format!("{ISSUER}/jwks").parse().unwrap(),
            audience: Some(AUDIENCE.into()),
        };
    }
    AppState::new(db, storage, jwks, config)
}

async fn serve_split(opts: Options) -> Split {
    let tmp = TempDir::new().unwrap();
    let protocol_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let transfer_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scheme = if opts.tls.is_some() { "https" } else { "http" };
    let protocol = format!("{scheme}://{}", protocol_tcp.local_addr().unwrap());
    let transfer = format!("{scheme}://{}", transfer_tcp.local_addr().unwrap());
    let transfer_port = Some(transfer_tcp.local_addr().unwrap().port());
    let state = app_state(&opts, &tmp, &transfer, transfer_port).await;
    let (protocol_app, transfer_app) = server::build_listener_apps(&state);
    let listeners = vec![
        Listener {
            name: "protocol",
            tcp: protocol_tcp,
            app: protocol_app,
        },
        Listener {
            name: "transfer",
            tcp: transfer_tcp,
            app: transfer_app.expect("TRANSFER_PORT set: a transfer router"),
        },
    ];
    let (stop, stopped) = oneshot::channel::<()>();
    let (tls, http) = match opts.tls {
        Some((cfg, root)) => (
            Some(cfg),
            reqwest::Client::builder()
                .tls_certs_only([root])
                .build()
                .unwrap(),
        ),
        None => (None, reqwest::Client::new()),
    };
    let served = tokio::spawn(server::serve(listeners, tls, async {
        let _ = stopped.await;
    }));
    Split {
        protocol,
        transfer,
        http,
        stop: Some(stop),
        served,
        _tmp: tmp,
    }
}

fn plain(profile: ServiceProfile) -> Options {
    Options {
        profile,
        tls: None,
        results_receiver: None,
    }
}

/// A self-signed certificate for `127.0.0.1`, written to PEM files and
/// loaded through `server::tls::load` as the binary does.
fn tls_fixture(dir: &TempDir) -> (RustlsConfig, reqwest::Certificate) {
    let files = tls_files(dir);
    let root = write_self_signed(&files);
    (server::tls::load(&files).unwrap(), root)
}

fn tls_files(dir: &TempDir) -> TlsFiles {
    TlsFiles {
        cert_file: dir.path().join("cert.pem"),
        key_file: dir.path().join("key.pem"),
        reload_every: None,
    }
}

/// Writes a fresh self-signed pair for `127.0.0.1` over `files` and
/// returns its certificate, for a client to trust.
fn write_self_signed(files: &TlsFiles) -> reqwest::Certificate {
    let ck =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into(), "localhost".into()]).unwrap();
    std::fs::write(&files.key_file, ck.signing_key.serialize_pem()).unwrap();
    std::fs::write(&files.cert_file, ck.cert.pem()).unwrap();
    reqwest::Certificate::from_pem(ck.cert.pem().as_bytes()).unwrap()
}

const TRANSFER_PATHS: [(&str, &str); 3] = [
    (
        "PUT",
        "/devstoreaccount1/upload/0123456789abcdef0123456789abcdef",
    ),
    ("PUT", "/upload/0123456789abcdef0123456789abcdef"),
    ("GET", "/download/00000000-0000-4000-8000-000000000000"),
];

fn method(name: &str) -> Method {
    Method::from_bytes(name.as_bytes()).unwrap()
}

#[tokio::test]
async fn both_listeners_serve_health() {
    let srv = serve_split(plain(ServiceProfile::Eventemper)).await;
    for base in [&srv.protocol, &srv.transfer] {
        let resp = srv.send(base, Method::GET, "/health", None).await;
        assert_eq!(resp.status(), StatusCode::OK, "{base}");
        assert_eq!(resp.json::<Value>().await.unwrap(), json!({"ok": true}));
    }
    srv.shutdown().await;
}

#[tokio::test]
async fn eventemper_transfer_paths_are_not_found_on_the_protocol_listener() {
    let srv = serve_split(plain(ServiceProfile::Eventemper)).await;
    for (m, path) in TRANSFER_PATHS {
        let resp = srv.send(&srv.protocol, method(m), path, None).await;
        assert_rest(resp, StatusCode::NOT_FOUND, "access.not_found").await;
    }
    srv.shutdown().await;
}

#[tokio::test]
async fn eventemper_protocol_paths_are_not_found_on_the_transfer_listener() {
    let srv = serve_split(plain(ServiceProfile::Eventemper)).await;
    let token = write_token();
    for (m, path) in [
        ("POST", format!("{TWIRP}/CreateCacheEntry")),
        ("POST", format!("{TWIRP}/GetCacheEntryDownloadURL")),
        ("GET", "/_apis/artifactcache/cache?keys=k&version=v".into()),
        ("POST", "/_apis/artifactcache/caches".into()),
        ("GET", "/management/cache-entries".into()),
        ("POST", "/management-api/_rpc/storage/list".into()),
        ("GET", "/metrics".into()),
        ("GET", "/no/such/path".into()),
    ] {
        let resp = srv
            .send(&srv.transfer, method(m), &path, Some(&token))
            .await;
        assert_rest(resp, StatusCode::NOT_FOUND, "access.not_found").await;
    }
    // A served transfer path with the wrong method: the coded 404 too.
    let resp = srv
        .send(&srv.transfer, Method::DELETE, TRANSFER_PATHS[2].1, None)
        .await;
    assert_rest(resp, StatusCode::NOT_FOUND, "access.not_found").await;
    srv.shutdown().await;
}

#[tokio::test]
async fn github_profile_split_answers_404_and_proxies_nothing() {
    let receiver = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_string("forwarded"))
        .expect(0)
        .mount(&receiver)
        .await;
    let srv = serve_split(Options {
        results_receiver: Some(receiver.uri()),
        ..plain(ServiceProfile::Github)
    })
    .await;
    for (m, path) in TRANSFER_PATHS {
        let resp = srv.send(&srv.protocol, method(m), path, None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{m} {path}");
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["statusCode"], 404, "{body}");
    }
    for path in [format!("{TWIRP}/CreateCacheEntry"), "/anything/else".into()] {
        let resp = srv.send(&srv.transfer, Method::POST, &path, None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{path}");
    }
    srv.shutdown().await;
    receiver.verify().await;
}

/// Second version: reserve and finalize on the protocol listener, the
/// block and the download on the transfer listener named by the
/// addresses; the same addresses on the protocol listener are refused.
async fn save_and_restore_v2(srv: &Split) {
    let token = write_token();
    let reserved = srv
        .twirp(
            "CreateCacheEntry",
            &token,
            &json!({"key": "split", "version": "v1"}),
        )
        .await;
    let upload = reserved["signed_upload_url"].as_str().unwrap();
    let path = upload
        .strip_prefix(&srv.transfer)
        .expect("names the transfer listener");
    let on_protocol = srv.http.put(format!("{}{path}", srv.protocol)).body("x");
    assert_eq!(
        on_protocol.send().await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
    let put = srv
        .http
        .put(upload)
        .body("archive bytes")
        .send()
        .await
        .unwrap();
    assert!(put.status().is_success(), "{}", put.status());
    let done = srv
        .twirp(
            "FinalizeCacheEntryUpload",
            &token,
            &json!({"key": "split", "version": "v1", "size_bytes": "13"}),
        )
        .await;
    assert_eq!(done["ok"], true, "{done}");
    let found = srv
        .twirp(
            "GetCacheEntryDownloadURL",
            &token,
            &json!({"key": "split", "version": "v1"}),
        )
        .await;
    let download = found["signed_download_url"].as_str().unwrap();
    let path = download
        .strip_prefix(&srv.transfer)
        .expect("names the transfer listener");
    let on_protocol = srv.send(&srv.protocol, Method::GET, path, None).await;
    assert_eq!(on_protocol.status(), StatusCode::NOT_FOUND);
    let got = srv.http.get(download).send().await.unwrap();
    assert_eq!(got.status(), StatusCode::OK);
    assert_eq!(got.text().await.unwrap(), "archive bytes");
}

#[tokio::test]
async fn eventemper_v2_round_trip_uses_the_transfer_listener() {
    let srv = serve_split(plain(ServiceProfile::Eventemper)).await;
    save_and_restore_v2(&srv).await;
    srv.shutdown().await;
}

#[tokio::test]
async fn eventemper_v1_archive_location_names_the_transfer_listener() {
    let srv = serve_split(plain(ServiceProfile::Eventemper)).await;
    save_and_restore_v2(&srv).await;
    let resp = srv
        .send(
            &srv.protocol,
            Method::GET,
            "/_apis/artifactcache/cache?keys=split&version=v1",
            Some(&write_token()),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let hit: Value = resp.json().await.unwrap();
    let archive = hit["archiveLocation"].as_str().unwrap();
    assert!(archive.starts_with(&srv.transfer), "{archive}");
    let got = srv.http.get(archive).send().await.unwrap();
    assert_eq!(got.text().await.unwrap(), "archive bytes");
    srv.shutdown().await;
}

#[tokio::test]
async fn tls_serves_both_listeners_over_https() {
    let dir = TempDir::new().unwrap();
    let srv = serve_split(Options {
        tls: Some(tls_fixture(&dir)),
        ..plain(ServiceProfile::Eventemper)
    })
    .await;
    assert!(srv.protocol.starts_with("https://"));
    for base in [&srv.protocol, &srv.transfer] {
        let resp = srv.send(base, Method::GET, "/health", None).await;
        assert_eq!(resp.status(), StatusCode::OK, "{base}");
    }
    save_and_restore_v2(&srv).await;
    // Plain HTTP to a TLS listener gets no HTTP answer.
    let plain_url = srv.protocol.replacen("https://", "http://", 1);
    let plain = reqwest::Client::new()
        .get(format!("{plain_url}/health"))
        .timeout(Duration::from_secs(5))
        .send()
        .await;
    assert!(plain.is_err() || !plain.unwrap().status().is_success());
    srv.shutdown().await;
}

#[tokio::test]
async fn tls_on_a_single_listener_serves_every_path() {
    let dir = TempDir::new().unwrap();
    let (cfg, root) = tls_fixture(&dir);
    let tmp = TempDir::new().unwrap();
    let state = app_state(
        &plain(ServiceProfile::Github),
        &tmp,
        "https://127.0.0.1:1",
        None,
    )
    .await;
    let (app, transfer) = server::build_listener_apps(&state);
    assert!(transfer.is_none(), "no TRANSFER_PORT: one router");
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("https://{}", tcp.local_addr().unwrap());
    let (stop, stopped) = oneshot::channel::<()>();
    let served = tokio::spawn(server::serve(
        vec![Listener {
            name: "protocol",
            tcp,
            app,
        }],
        Some(cfg),
        async {
            let _ = stopped.await;
        },
    ));
    let http = reqwest::Client::builder()
        .tls_certs_only([root])
        .build()
        .unwrap();
    let health = http.get(format!("{base}/health")).send().await.unwrap();
    assert_eq!(health.status(), StatusCode::OK);
    // A transfer path is served here (a miss, not a listener 404).
    let miss = http
        .get(format!("{base}{}", TRANSFER_PATHS[2].1))
        .send()
        .await
        .unwrap();
    assert_eq!(miss.status(), StatusCode::NOT_FOUND);
    let body: Value = miss.json().await.unwrap();
    assert_eq!(body["message"], "Cache file not found", "{body}");
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), served)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// A fresh client trusting only `root` (no pooled connection from an
/// earlier handshake) reaches `/health` on `base`.
async fn health_trusting(base: &str, root: &reqwest::Certificate) -> bool {
    let http = reqwest::Client::builder()
        .tls_certs_only([root.clone()])
        .build()
        .unwrap();
    http.get(format!("{base}/health"))
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .is_ok_and(|r| r.status() == StatusCode::OK)
}

#[tokio::test]
async fn tls_reload_serves_a_renewed_certificate_on_both_listeners() {
    let dir = TempDir::new().unwrap();
    let files = tls_files(&dir);
    let first = write_self_signed(&files);
    let cfg = server::tls::load(&files).unwrap();
    let reloader =
        server::tls::spawn_reloader(cfg.clone(), files.clone(), Duration::from_millis(50));
    let srv = serve_split(Options {
        tls: Some((cfg, first.clone())),
        ..plain(ServiceProfile::Eventemper)
    })
    .await;
    let renewed = write_self_signed(&files);
    for base in [srv.protocol.clone(), srv.transfer.clone()] {
        let mut served = false;
        for _ in 0..100 {
            if health_trusting(&base, &renewed).await {
                served = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(served, "{base} never served the renewed certificate");
        assert!(
            !health_trusting(&base, &first).await,
            "{base} still serves the old one"
        );
    }
    // A file that stops parsing keeps the renewed pair being served.
    std::fs::write(&files.cert_file, "not a certificate").unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(health_trusting(&srv.protocol, &renewed).await);
    reloader.abort();
    srv.shutdown().await;
}

#[tokio::test]
async fn shutdown_closes_both_listeners() {
    let srv = serve_split(plain(ServiceProfile::Eventemper)).await;
    let protocol = srv.protocol.clone();
    let transfer = srv.transfer.clone();
    srv.shutdown().await;
    let http = reqwest::Client::new();
    for base in [protocol, transfer] {
        let resp = http
            .get(format!("{base}/health"))
            .timeout(Duration::from_secs(5))
            .send()
            .await;
        assert!(resp.is_err(), "{base} still answers after shutdown");
    }
}
