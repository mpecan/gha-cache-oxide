//! `SERVICE_PROFILE=eventemper` over real HTTP: the catch-all proxy to
//! `DEFAULT_ACTIONS_RESULTS_URL` is off, so an unmatched path answers
//! 404 `access.not_found` and nothing reaches the results receiver
//! (Eventemper spec, `TransferAddresses`). The `github` profile on the
//! same harness still forwards, pinning that the switch is the profile.

#![allow(clippy::unwrap_used, clippy::panic, clippy::expect_used)]

use std::path::PathBuf;
use std::sync::Arc;

use gha_cache_oxide::auth::{AuthError, JwkEntry, JwksCache, JwksFetcher};
use gha_cache_oxide::config::{AppConfig, DbConfig, ServiceProfile, StorageConfig, TokenConfig};
use gha_cache_oxide::db::{Db, SqliteDb};
use gha_cache_oxide::state::AppState;
use gha_cache_oxide::storage::FilesystemAdapter;
use tempfile::TempDir;
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, ResponseTemplate};

struct NullFetcher;
#[async_trait::async_trait]
impl JwksFetcher for NullFetcher {
    async fn fetch(&self) -> Result<Vec<JwkEntry>, AuthError> {
        Ok(Vec::new())
    }
}

/// Binds the full app on a random port; returns its base URL.
async fn serve(profile: ServiceProfile, upstream: &str) -> (String, TempDir) {
    let tmp = TempDir::new().unwrap();
    let db = SqliteDb::connect_in_memory().await.unwrap();
    db.migrate().await.unwrap();
    let db: Arc<dyn Db> = Arc::new(db);
    let storage = Arc::new(FilesystemAdapter::new(tmp.path()).unwrap());
    let jwks = Arc::new(JwksCache::new(Arc::new(NullFetcher)));
    let token = match profile {
        ServiceProfile::Github => TokenConfig::github_default().unwrap(),
        ServiceProfile::Eventemper => TokenConfig {
            issuer: "https://forge.example/api/v1/actions/cache".into(),
            jwks_url: "https://forge.example/api/v1/actions/cache/jwks"
                .parse()
                .unwrap(),
            audience: Some("http://127.0.0.1".into()),
        },
    };
    let config = AppConfig {
        service_profile: profile,
        token,
        skip_token_validation: false,
        default_actions_results_url: upstream.parse().unwrap(),
        ..AppConfig::test_defaults(
            StorageConfig::Filesystem {
                path: tmp.path().to_path_buf(),
            },
            DbConfig::Sqlite {
                path: PathBuf::from(":memory:"),
            },
        )
    };
    let app = gha_cache_oxide::build_app(AppState::new(db, storage, jwks, config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), tmp)
}

#[tokio::test]
async fn eventemper_profile_does_not_proxy_unmatched_paths() {
    let receiver = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_string("forwarded"))
        .expect(0)
        .mount(&receiver)
        .await;
    let (base, _tmp) = serve(ServiceProfile::Eventemper, &receiver.uri()).await;
    let client = reqwest::Client::new();

    for (method, path) in [
        (reqwest::Method::GET, "/api/v3/runs/123"),
        (reqwest::Method::POST, "/receiver/foo"),
        (
            reqwest::Method::POST,
            "/twirp/github.actions.results.api.v1.ArtifactService/CreateArtifact",
        ),
        // The first version is served here, behind the cache token;
        // its unserved paths answer the same 404.
        (reqwest::Method::GET, "/_apis/artifactcache/artifacts/1"),
    ] {
        let resp = client
            .request(method.clone(), format!("{base}{path}"))
            .body("payload")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::NOT_FOUND,
            "{method} {path}"
        );
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["code"], "access.not_found", "{method} {path}");
        assert!(body["message"].is_string(), "{method} {path}");
    }
    // Dropping the mock server verifies `.expect(0)`; check explicitly
    // so a failure names the forwarded requests.
    assert!(receiver.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn eventemper_profile_still_serves_health() {
    let receiver = MockServer::start().await;
    let (base, _tmp) = serve(ServiceProfile::Eventemper, &receiver.uri()).await;
    let resp = reqwest::get(format!("{base}/health")).await.unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
}

#[tokio::test]
async fn github_profile_still_proxies_unmatched_paths() {
    let receiver = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_string("forwarded"))
        .expect(1)
        .mount(&receiver)
        .await;
    let (base, _tmp) = serve(ServiceProfile::Github, &receiver.uri()).await;
    let resp = reqwest::get(format!("{base}/api/v3/runs/123"))
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert_eq!(resp.text().await.unwrap(), "forwarded");
}

#[tokio::test]
async fn eventemper_twirp_without_cache_token_is_sign_in_required() {
    let receiver = MockServer::start().await;
    let (base, _tmp) = serve(ServiceProfile::Eventemper, &receiver.uri()).await;
    let resp = reqwest::Client::new()
        .post(format!(
            "{base}/twirp/github.actions.results.api.v1.CacheService/CreateCacheEntry"
        ))
        .header("authorization", "Bearer not-a-jwt")
        .json(&serde_json::json!({"key": "k", "version": "v"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["code"], "unauthenticated");
    assert_eq!(body["error_code"], "access.sign_in_required");
}
