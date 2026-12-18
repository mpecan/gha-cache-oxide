//! `eventemper`-profile coverage for the token middleware: the forge's
//! cache token is accepted; the job's runtime token (same `kid`, no
//! `iss`/`aud`) and every token failing `iss`, `aud`, `exp`, `nbf` or
//! the `task_id` claim are refused 401 `access.sign_in_required`.
//!
//! Reuses the key / fetcher fixtures of the parent test module.

use super::*;
use crate::auth::middleware::validation_for;
use crate::config::{ServiceProfile, TokenConfig};

const ISSUER: &str = "https://forge.example/api/v1/actions/cache";
const AUDIENCE: &str = "https://cache.example";

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// Signs `claims` exactly as given (no defaults filled in) with the
/// shared fixture key under its `kid`.
fn sign(claims: &serde_json::Value) -> String {
    let fixture = key_fixture();
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some(fixture.jwk.kid.clone());
    let key = EncodingKey::from_rsa_pem(fixture.private_pem.as_bytes()).unwrap();
    encode(&header, claims, &key).unwrap()
}

fn ac() -> String {
    serde_json::to_string(&json!([
        {"Scope": "refs/pull/7/head", "Permission": 3},
        {"Scope": "refs/heads/main", "Permission": 1},
    ]))
    .unwrap()
}

/// A cache token as the forge mints it (`TheCacheTokenCarriesTheScope`).
fn cache_claims() -> serde_json::Value {
    let t = now();
    json!({
        "iss": ISSUER,
        "aud": AUDIENCE,
        "iat": t,
        "nbf": t,
        "exp": t + 300,
        "jti": "j-1",
        "task_id": "1234",
        "repository_id": "42",
        "ac": ac(),
    })
}

/// A runtime token as the forge mints it (`TwoTokens`): same key and
/// `kid`, `nbf`/`exp`/`ac`/`jti`, no `iss`, no `aud`.
fn runtime_claims() -> serde_json::Value {
    let t = now();
    json!({ "nbf": t, "exp": t + 3600, "ac": ac(), "jti": "r-1" })
}

fn with(mut claims: serde_json::Value, key: &str, value: serde_json::Value) -> serde_json::Value {
    claims[key] = value;
    claims
}

fn without(mut claims: serde_json::Value, key: &str) -> serde_json::Value {
    claims.as_object_mut().unwrap().remove(key);
    claims
}

async fn harness() -> (Router, tempfile::TempDir) {
    harness_for(ServiceProfile::Eventemper).await
}

async fn harness_for(profile: ServiceProfile) -> (Router, tempfile::TempDir) {
    let fixture = key_fixture();
    let tmp = tempfile::TempDir::new().unwrap();
    let db = SqliteDb::connect_in_memory().await.unwrap();
    db.migrate().await.unwrap();
    let db: Arc<dyn Db> = Arc::new(db);
    let storage = Arc::new(FilesystemAdapter::new(tmp.path()).unwrap());
    let jwks = Arc::new(JwksCache::new(StaticFetcher::new(vec![
        fixture.jwk.clone(),
    ])));
    let config = AppConfig {
        service_profile: profile,
        skip_token_validation: false,
        token: TokenConfig {
            issuer: ISSUER.into(),
            jwks_url: "https://forge.example/api/v1/actions/cache/jwks"
                .parse()
                .unwrap(),
            audience: Some(AUDIENCE.into()),
        },
        ..AppConfig::test_defaults(
            StorageConfig::Filesystem {
                path: tmp.path().to_path_buf(),
            },
            DbConfig::Sqlite {
                path: std::path::PathBuf::from(":memory:"),
            },
        )
    };
    let state = AppState::new(db, storage, jwks, config);
    let router = Router::new()
        .route("/echo", get(echo_task))
        .layer(axum_mw::from_fn_with_state(
            state.clone(),
            require_github_token,
        ))
        .with_state(state);
    (router, tmp)
}

async fn echo_task(req: axum::http::Request<axum::body::Body>) -> impl IntoResponse {
    let scope = req.extensions().get::<CacheScope>().cloned().unwrap();
    Json(json!({
        "repo_id": scope.repo_id,
        "task_id": scope.task_id,
        "scopes": scope.scopes.iter().map(|s| s.scope.clone()).collect::<Vec<_>>(),
    }))
}

async fn call(token: &str) -> (StatusCode, serde_json::Value) {
    let (router, _tmp) = harness().await;
    let resp = router
        .oneshot(get_req(
            "/echo",
            &[(header::AUTHORIZATION.as_str(), format!("Bearer {token}"))],
        ))
        .await
        .unwrap();
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

async fn assert_refused(claims: serde_json::Value, why: &str) {
    let (status, body) = call(&sign(&claims)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{why}: {body}");
    assert_eq!(body["error_code"], "access.sign_in_required", "{why}");
    assert_eq!(body["code"], "unauthenticated", "{why}");
    assert!(body["msg"].is_string(), "{why}");
}

#[tokio::test]
async fn cache_token_is_accepted_with_task_id_and_scopes_in_order() {
    let (status, body) = call(&sign(&cache_claims())).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["repo_id"], "42");
    assert_eq!(body["task_id"], 1234);
    assert_eq!(
        body["scopes"],
        json!(["refs/pull/7/head", "refs/heads/main"])
    );
}

#[tokio::test]
async fn runtime_token_with_same_kid_is_refused() {
    assert_refused(runtime_claims(), "runtime token").await;
    // Even dressed with the cache token's other claims, a token
    // without `iss` and `aud` is not a cache token.
    let dressed = without(without(cache_claims(), "iss"), "aud");
    assert_refused(dressed, "no iss/aud").await;
}

#[tokio::test]
async fn missing_iss_or_aud_alone_is_refused() {
    assert_refused(without(cache_claims(), "iss"), "no iss").await;
    assert_refused(without(cache_claims(), "aud"), "no aud").await;
}

#[tokio::test]
async fn wrong_audience_is_refused() {
    let claims = with(cache_claims(), "aud", json!("https://other.example"));
    assert_refused(claims, "wrong aud").await;
    let slash = with(cache_claims(), "aud", json!("https://cache.example/"));
    assert_refused(slash, "aud with final slash").await;
}

#[tokio::test]
async fn wrong_issuer_is_refused() {
    let github = with(cache_claims(), "iss", json!(GITHUB_ISSUER));
    assert_refused(github, "github issuer").await;
    let other = with(cache_claims(), "iss", json!("https://forge.example"));
    assert_refused(other, "other issuer").await;
}

#[tokio::test]
async fn expired_token_is_refused() {
    let t = now();
    let claims = with(
        with(cache_claims(), "nbf", json!(t - 1200)),
        "exp",
        json!(t - 600),
    );
    assert_refused(claims, "expired").await;
    assert_refused(without(cache_claims(), "exp"), "no exp").await;
}

#[tokio::test]
async fn not_before_in_future_is_refused() {
    let claims = with(cache_claims(), "nbf", json!(now() + 600));
    assert_refused(claims, "nbf in future").await;
    assert_refused(without(cache_claims(), "nbf"), "no nbf").await;
}

#[tokio::test]
async fn missing_or_malformed_task_id_is_refused() {
    assert_refused(without(cache_claims(), "task_id"), "no task_id").await;
    for bad in [
        json!(""),
        json!("12a"),
        json!("-5"),
        json!(" 7"),
        json!(7),
        json!("0"),
        json!("+1"),
        json!("9223372036854775808"),
    ] {
        let claims = with(cache_claims(), "task_id", bad.clone());
        assert_refused(claims, &format!("task_id {bad}")).await;
    }
}

#[tokio::test]
async fn non_decimal_repository_id_is_refused() {
    for bad in ["repo-42", "0", "-1", "+1", "9223372036854775808"] {
        let claims = with(cache_claims(), "repository_id", json!(bad));
        assert_refused(claims, &format!("repository_id {bad}")).await;
    }
}

#[tokio::test]
async fn missing_bearer_is_refused_with_stable_code() {
    let (router, _tmp) = harness().await;
    let resp = router.oneshot(get_req("/echo", &[])).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["error_code"], "access.sign_in_required");
}

#[tokio::test]
async fn token_signed_by_another_key_is_refused() {
    // Same kid, different key: the signature check fails.
    let mut rng = rand::rng();
    let other = PrivateKey::new(&mut rng, 2048).unwrap();
    let pem = other
        .to_pkcs1_pem(rsa::pkcs1::LineEnding::LF)
        .unwrap()
        .to_string();
    let token = mint_token_with_key(&key_fixture().jwk.kid, cache_claims(), ISSUER, &pem);
    let (status, body) = call(&token).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error_code"], "access.sign_in_required");
}

async fn call_github(claims: serde_json::Value) -> (StatusCode, serde_json::Value) {
    let (router, _tmp) = harness_for(ServiceProfile::Github).await;
    let resp = router
        .oneshot(get_req(
            "/echo",
            &[(
                header::AUTHORIZATION.as_str(),
                format!("Bearer {}", sign(&claims)),
            )],
        ))
        .await
        .unwrap();
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn github_profile_checks_audience_only_when_configured() {
    // Same harness but the github profile: TOKEN_AUDIENCE set there is
    // enforced, yet task_id is neither required nor read.
    let (ok, body) = call_github(without(cache_claims(), "task_id")).await;
    assert_eq!(ok, StatusCode::OK, "{body}");
    assert!(body["task_id"].is_null());
    let (status, body) =
        call_github(with(cache_claims(), "aud", json!("https://other.example"))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    // github profile keeps upstream's body shape.
    assert_eq!(body["statusCode"], 401);
}

#[tokio::test]
async fn github_profile_ignores_non_string_task_id() {
    // Before the profile existed the github profile ignored `task_id`
    // entirely; a token carrying it as a number must still pass.
    for value in [json!(7), json!(null), json!({"x": 1}), json!([1])] {
        let (status, body) = call_github(with(cache_claims(), "task_id", value.clone())).await;
        assert_eq!(status, StatusCode::OK, "task_id {value}: {body}");
        assert!(body["task_id"].is_null(), "task_id {value}");
    }
}

#[tokio::test]
async fn github_profile_requires_aud_when_audience_configured() {
    let (status, body) = call_github(without(cache_claims(), "aud")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "no aud: {body}");
    assert_eq!(body["statusCode"], 401);
}

#[tokio::test]
async fn github_profile_requires_iss_when_issuer_overridden() {
    // The harness's issuer is not GitHub's, i.e. TOKEN_ISSUER is set.
    let (status, body) = call_github(without(cache_claims(), "iss")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "no iss: {body}");
}

#[test]
fn github_defaults_keep_required_claims_as_today() {
    // No TOKEN_ISSUER / TOKEN_AUDIENCE override: only `exp` is
    // required, exactly as before the profile existed.
    let v = validation_for(&TokenConfig::github_default().unwrap(), false);
    let want: std::collections::HashSet<String> = ["exp".to_string()].into();
    assert_eq!(v.required_spec_claims, want);
    assert!(!v.validate_aud);
}

#[test]
fn eventemper_requires_every_spec_claim() {
    let token = TokenConfig {
        issuer: ISSUER.into(),
        jwks_url: "https://forge.example/jwks".parse().unwrap(),
        audience: Some(AUDIENCE.into()),
    };
    let v = validation_for(&token, true);
    for claim in ["exp", "nbf", "iss", "aud"] {
        assert!(v.required_spec_claims.contains(claim), "{claim}");
    }
}
