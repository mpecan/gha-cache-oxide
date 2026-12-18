//! Fixture for the refusal-body tests: an RS256 key with its JWKS, cache
//! tokens minted like the forge's, a server on a random port, and the
//! body-shape assertions.

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use base64::Engine;
use gha_cache_oxide::auth::{AuthError, JwkEntry, JwksCache, JwksFetcher};
use gha_cache_oxide::config::{AppConfig, DbConfig, ServiceProfile, StorageConfig, TokenConfig};
use gha_cache_oxide::db::{Db, SqliteDb};
use gha_cache_oxide::state::AppState;
use gha_cache_oxide::storage::FilesystemAdapter;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use reqwest::StatusCode;
use rsa::pkcs1::EncodeRsaPrivateKey;
use rsa::{PrivateKey, traits::PublicKeyParts};
use serde_json::{Value, json};
use tempfile::TempDir;

pub const ISSUER: &str = "https://forge.example/api/v1/actions/cache";
pub const AUDIENCE: &str = "https://cache.example";
pub const KID: &str = "refusal-test";
pub const TWIRP: &str = "/twirp/github.actions.results.api.v1.CacheService";

// --- Key fixture and token minting ---------------------------------------

struct KeyFixture {
    private_pem: String,
    jwk: JwkEntry,
}

fn key() -> &'static KeyFixture {
    static KEY: OnceLock<KeyFixture> = OnceLock::new();
    KEY.get_or_init(|| {
        let mut rng = rand::rng();
        let private = PrivateKey::new(&mut rng, 2048).unwrap();
        let public = private.to_public_key();
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        KeyFixture {
            private_pem: private
                .to_pkcs1_pem(rsa::pkcs1::LineEnding::LF)
                .unwrap()
                .to_string(),
            jwk: JwkEntry {
                kid: KID.into(),
                n: b64.encode(public.n_bytes()),
                e: b64.encode(public.e_bytes()),
            },
        }
    })
}

/// The fixture key's JWK, as the forge's key set publishes it.
pub fn fixture_jwk() -> JwkEntry {
    key().jwk.clone()
}

/// Serves the fixture key as the key set.
pub struct StaticFetcher;

#[async_trait::async_trait]
impl JwksFetcher for StaticFetcher {
    async fn fetch(&self) -> Result<Vec<JwkEntry>, AuthError> {
        Ok(vec![key().jwk.clone()])
    }
}

/// A cache token as the forge mints it, with the given `ac` scopes,
/// for task 7.
pub fn cache_token(scopes: &Value) -> String {
    cache_token_for_task(scopes, "7")
}

/// [`cache_token`] for the given `task_id` (decimal text).
pub fn cache_token_for_task(scopes: &Value, task_id: &str) -> String {
    cache_token_with_ids(scopes, task_id, "42")
}

/// [`cache_token`] with the given `task_id` and `repository_id` claims.
pub fn cache_token_with_ids(scopes: &Value, task_id: &str, repository_id: &str) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let claims = json!({
        "iss": ISSUER,
        "aud": AUDIENCE,
        "iat": now,
        "nbf": now,
        "exp": now + 300,
        "jti": "refusal-jti",
        "task_id": task_id,
        "repository_id": repository_id,
        "ac": serde_json::to_string(scopes).unwrap(),
    });
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some(KID.into());
    let key = EncodingKey::from_rsa_pem(key().private_pem.as_bytes()).unwrap();
    encode(&header, &claims, &key).unwrap()
}

pub fn write_token() -> String {
    cache_token(&json!([{"Scope": "refs/heads/main", "Permission": 3}]))
}

pub fn read_only_token() -> String {
    cache_token(&json!([{"Scope": "refs/heads/main", "Permission": 1}]))
}

// --- Server harness ------------------------------------------------------

pub struct Server {
    pub base: String,
    pub http: reqwest::Client,
    /// Not every test binary that includes the harness reads it.
    #[allow(dead_code)]
    pub db: Arc<dyn Db>,
    /// The served state, for [`Server::serve_replica`].
    #[allow(dead_code)]
    state: AppState,
    _tmp: TempDir,
}

pub async fn serve(profile: ServiceProfile) -> Server {
    serve_with(profile, |c| c).await
}

/// [`serve`], with `tweak` applied to the profile's config last.
pub async fn serve_with(
    profile: ServiceProfile,
    tweak: impl FnOnce(AppConfig) -> AppConfig,
) -> Server {
    let jwks = Arc::new(JwksCache::new(Arc::new(StaticFetcher)));
    serve_with_jwks(profile, jwks, tweak).await
}

/// [`serve_with`], verifying tokens against `jwks` instead of the
/// fixture key set.
pub async fn serve_with_jwks(
    profile: ServiceProfile,
    jwks: Arc<JwksCache>,
    tweak: impl FnOnce(AppConfig) -> AppConfig,
) -> Server {
    let tmp = TempDir::new().unwrap();
    let db = SqliteDb::connect_in_memory().await.unwrap();
    db.migrate().await.unwrap();
    let db: Arc<dyn Db> = Arc::new(db);
    let storage = Arc::new(FilesystemAdapter::new(tmp.path()).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let defaults = AppConfig::test_defaults(
        StorageConfig::Filesystem {
            path: tmp.path().to_path_buf(),
        },
        DbConfig::Sqlite {
            path: PathBuf::from(":memory:"),
        },
    );
    let config = match profile {
        // The github profile keeps the fixture defaults
        // (`SKIP_TOKEN_VALIDATION=true`), as the other github-profile
        // integration tests do.
        ServiceProfile::Github => AppConfig {
            api_base_url: base.parse().unwrap(),
            ..defaults
        },
        ServiceProfile::Eventemper => AppConfig {
            service_profile: ServiceProfile::Eventemper,
            skip_token_validation: false,
            api_base_url: base.parse().unwrap(),
            token: TokenConfig {
                issuer: ISSUER.into(),
                jwks_url: format!("{ISSUER}/jwks").parse().unwrap(),
                audience: Some(AUDIENCE.into()),
            },
            ..defaults
        },
    };
    let state = AppState::new(db.clone(), storage, jwks, tweak(config));
    let app = gha_cache_oxide::build_app(state.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Server {
        base,
        http: reqwest::Client::new(),
        db,
        state,
        _tmp: tmp,
    }
}

impl Server {
    /// Starts a second server on a fresh port sharing only this one's
    /// database, storage and configuration: a replica, or this server
    /// after a restart (no in-process state carries over). Returns its
    /// base address.
    #[allow(dead_code)]
    pub async fn serve_replica(&self) -> String {
        let state = AppState::new(
            self.state.db.clone(),
            self.state.storage.clone(),
            Arc::new(JwksCache::new(Arc::new(StaticFetcher))),
            (*self.state.config).clone(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = gha_cache_oxide::build_app(state);
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        base
    }

    pub async fn twirp(&self, method: &str, token: Option<&str>, body: &str) -> reqwest::Response {
        let mut req = self
            .http
            .post(format!("{}{TWIRP}/{method}", self.base))
            .header("content-type", "application/json")
            .body(body.to_owned());
        if let Some(t) = token {
            req = req.bearer_auth(t);
        }
        req.send().await.unwrap()
    }

    /// Any method on any path, with an optional bearer token.
    pub async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        token: Option<&str>,
    ) -> reqwest::Response {
        let mut req = self.http.request(method, format!("{}{path}", self.base));
        if let Some(t) = token {
            req = req.bearer_auth(t);
        }
        req.send().await.unwrap()
    }

    pub async fn put(&self, path: &str) -> reqwest::Response {
        self.put_body(path, "chunk").await
    }

    pub async fn put_body(&self, path: &str, body: &str) -> reqwest::Response {
        self.http
            .put(format!("{}{path}", self.base))
            .body(body.to_owned())
            .send()
            .await
            .unwrap()
    }

    pub async fn get(&self, path: &str) -> reqwest::Response {
        self.http
            .get(format!("{}{path}", self.base))
            .send()
            .await
            .unwrap()
    }

    /// Reserves `key`/`v1` and returns the upload path of the
    /// `signed_upload_url`.
    pub async fn reserve(&self, token: &str, key: &str) -> String {
        let resp = self
            .twirp(
                "CreateCacheEntry",
                Some(token),
                &json!({"key": key, "version": "v1"}).to_string(),
            )
            .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        let url = body["signed_upload_url"].as_str().unwrap();
        url.strip_prefix(&self.base).unwrap().to_owned()
    }
}

// --- Assertions ----------------------------------------------------------

/// The twirp refusal shape: exactly `code`, `msg` and `error_code`.
pub async fn assert_twirp(resp: reqwest::Response, status: StatusCode, twirp: &str, stable: &str) {
    assert_eq!(resp.status(), status);
    let body: Value = resp.json().await.unwrap();
    let obj = body.as_object().unwrap();
    assert_eq!(obj.len(), 3, "unexpected fields in {body}");
    assert_eq!(body["code"], twirp, "{body}");
    assert_eq!(body["error_code"], stable, "{body}");
    assert!(!body["msg"].as_str().unwrap().is_empty(), "{body}");
}

/// The v1 / transfer refusal shape: exactly `code` and `message`.
pub async fn assert_rest(resp: reqwest::Response, status: StatusCode, stable: &str) {
    assert_eq!(resp.status(), status);
    let body: Value = resp.json().await.unwrap();
    let obj = body.as_object().unwrap();
    assert_eq!(obj.len(), 2, "unexpected fields in {body}");
    assert_eq!(body["code"], stable, "{body}");
    assert!(!body["message"].as_str().unwrap().is_empty(), "{body}");
}

pub async fn assert_bytes(resp: reqwest::Response, status: StatusCode, expected: &str) {
    assert_eq!(resp.status(), status);
    assert_eq!(resp.text().await.unwrap(), expected);
}
