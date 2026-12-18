//! `SERVICE_PROFILE=eventemper` over real HTTP: how the cache token is
//! refused (Eventemper spec, `TheCacheTokenCarriesTheScope`, as amended
//! by the maintainer's answers Q1 and Q7).
//!
//! - The forge's key set cannot be fetched (unreachable, non-2xx,
//!   unparseable): 503 `actions.cache_key_set_unavailable` on twirp and
//!   on the first version, the sentence naming the key set's address.
//!   Within the refetch interval of a failed fetch the outage is
//!   answered again without fetching; once the key set is back and the
//!   interval has passed, tokens are accepted.
//! - A token that fails against a key set the service does have (an
//!   unknown `kid` after a fetch that worked) stays 401
//!   `access.sign_in_required`, inside the refetch interval too.
//! - `task_id` and `repository_id` must be positive decimal text that
//!   fits a signed 64-bit integer: `0`, `-1`, `+1` and an overflow are
//!   401 `access.sign_in_required`.

#![allow(clippy::unwrap_used, clippy::panic, clippy::expect_used)]

#[path = "refusal_codes/harness.rs"]
#[allow(dead_code)]
mod harness;

use std::sync::Arc;
use std::time::Duration;

use gha_cache_oxide::auth::{HttpJwksFetcher, JwksCache};
use gha_cache_oxide::config::{AppConfig, ServiceProfile, TokenConfig};
use harness::{
    Server, assert_rest, assert_twirp, cache_token_with_ids, fixture_jwk, serve, serve_with_jwks,
    write_token,
};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use url::Url;
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, ResponseTemplate};

const LOOKUP_V1: &str = "/_apis/artifactcache/cache?keys=k&version=v1";

/// A server whose key set is fetched over HTTP from `jwks_url`, at most
/// once per `refetch`.
async fn serve_fetching(jwks_url: &Url, refetch: Duration) -> Server {
    let fetcher = HttpJwksFetcher::new(jwks_url.clone()).unwrap();
    let jwks = Arc::new(JwksCache::with_refetch_interval(Arc::new(fetcher), refetch));
    let url = jwks_url.clone();
    serve_with_jwks(ServiceProfile::Eventemper, jwks, move |c| AppConfig {
        token: TokenConfig {
            jwks_url: url,
            ..c.token
        },
        ..c
    })
    .await
}

/// The fixture key set, every key's `kid` set to `kid`.
fn key_set(kid: &str) -> Value {
    let jwk = fixture_jwk();
    json!({"keys": [{"kid": kid, "kty": "RSA", "alg": "RS256", "n": jwk.n, "e": jwk.e}]})
}

async fn mount_key_set(server: &MockServer, kid: &str) {
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_json(key_set(kid)))
        .mount(server)
        .await;
}

async fn lookup_v2(srv: &Server, token: &str) -> reqwest::Response {
    srv.twirp(
        "GetCacheEntryDownloadURL",
        Some(token),
        r#"{"key":"k","version":"v1"}"#,
    )
    .await
}

async fn lookup_v1(srv: &Server, token: &str) -> reqwest::Response {
    srv.send(Method::GET, LOOKUP_V1, Some(token)).await
}

/// Both surfaces answer the key-set outage, each in its own shape, the
/// sentence naming `jwks_url`.
async fn assert_key_set_unavailable(srv: &Server, jwks_url: &Url, why: &str) {
    let resp = lookup_v2(srv, &write_token()).await;
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{why}");
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body.as_object().unwrap().len(), 3, "{why}: {body}");
    assert_eq!(body["code"], "unavailable", "{why}: {body}");
    assert_eq!(
        body["error_code"], "actions.cache_key_set_unavailable",
        "{why}: {body}"
    );
    let msg = body["msg"].as_str().unwrap();
    assert!(msg.contains(jwks_url.as_str()), "{why}: {msg}");
    assert!(msg.contains("could not reach"), "{why}: {msg}");

    let resp = lookup_v1(srv, &write_token()).await;
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{why}");
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body.as_object().unwrap().len(), 2, "{why}: {body}");
    assert_eq!(
        body["code"], "actions.cache_key_set_unavailable",
        "{why}: {body}"
    );
    let message = body["message"].as_str().unwrap();
    assert!(message.contains(jwks_url.as_str()), "{why}: {message}");
}

/// An address nothing listens on.
async fn closed_address() -> Url {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    format!("http://{addr}/api/v1/actions/cache/jwks")
        .parse()
        .unwrap()
}

#[tokio::test]
async fn a_key_set_that_cannot_be_fetched_at_first_use_is_503() {
    let unreachable = closed_address().await;
    let srv = serve_fetching(&unreachable, Duration::ZERO).await;
    assert_key_set_unavailable(&srv, &unreachable, "unreachable").await;

    let failing = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(500))
        .mount(&failing)
        .await;
    let url: Url = format!("{}/jwks", failing.uri()).parse().unwrap();
    let srv = serve_fetching(&url, Duration::ZERO).await;
    assert_key_set_unavailable(&srv, &url, "non-2xx").await;

    let garbled = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string("not a key set")
                .insert_header("content-type", "application/json"),
        )
        .mount(&garbled)
        .await;
    let url: Url = format!("{}/jwks", garbled.uri()).parse().unwrap();
    let srv = serve_fetching(&url, Duration::ZERO).await;
    assert_key_set_unavailable(&srv, &url, "unparseable").await;
}

/// A key set the service has, without the token's `kid`: the token is
/// bad, not the key set, inside the refetch interval as well.
#[tokio::test]
async fn an_unknown_kid_after_a_fetch_that_worked_is_401() {
    let forge = MockServer::start().await;
    mount_key_set(&forge, "another-key").await;
    let url: Url = format!("{}/jwks", forge.uri()).parse().unwrap();
    let srv = serve_fetching(&url, Duration::from_secs(60)).await;
    for _ in 0..2 {
        assert_twirp(
            lookup_v2(&srv, &write_token()).await,
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "access.sign_in_required",
        )
        .await;
        assert_rest(
            lookup_v1(&srv, &write_token()).await,
            StatusCode::UNAUTHORIZED,
            "access.sign_in_required",
        )
        .await;
    }
    assert_eq!(
        forge.received_requests().await.unwrap().len(),
        1,
        "the refetch interval held"
    );
}

/// After a failed fetch the outage is answered again, without fetching,
/// until the refetch interval passes; then the key set that came back
/// is fetched and tokens are accepted.
#[tokio::test]
async fn a_key_set_that_comes_back_is_used_after_the_refetch_interval() {
    let forge = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(503))
        .mount(&forge)
        .await;
    let url: Url = format!("{}/jwks", forge.uri()).parse().unwrap();
    let srv = serve_fetching(&url, Duration::from_millis(400)).await;
    assert_key_set_unavailable(&srv, &url, "down").await;

    forge.reset().await;
    mount_key_set(&forge, harness::KID).await;
    assert_key_set_unavailable(&srv, &url, "inside the interval").await;
    assert!(
        forge.received_requests().await.unwrap().is_empty(),
        "no fetch inside the interval"
    );

    tokio::time::sleep(Duration::from_millis(500)).await;
    let resp = lookup_v2(&srv, &write_token()).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body, json!({"ok": false}), "a miss, not a refusal");
    assert_eq!(
        lookup_v1(&srv, &write_token()).await.status(),
        StatusCode::NO_CONTENT
    );
}

/// The `github` profile keeps upstream's answer for a key set it cannot
/// fetch: 401 with `{statusCode, message}`.
#[tokio::test]
async fn github_profile_answers_a_key_set_outage_401() {
    let unreachable = closed_address().await;
    let fetcher = HttpJwksFetcher::new(unreachable).unwrap();
    let jwks = Arc::new(JwksCache::new(Arc::new(fetcher)));
    let srv = serve_with_jwks(ServiceProfile::Github, jwks, |c| AppConfig {
        skip_token_validation: false,
        ..c
    })
    .await;
    let resp = lookup_v2(&srv, &write_token()).await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["statusCode"], 401, "{body}");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .starts_with("JWKS backend error"),
        "{body}"
    );
}

const BAD_IDS: [&str; 5] = [
    "0",
    "-1",
    "+1",
    "9223372036854775808",
    "99999999999999999999",
];

fn scopes() -> Value {
    json!([{"Scope": "refs/heads/main", "Permission": 3}])
}

async fn assert_refused_on_both(srv: &Server, token: &str, why: &str) {
    let resp = lookup_v2(srv, token).await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{why}");
    assert_twirp(
        resp,
        StatusCode::UNAUTHORIZED,
        "unauthenticated",
        "access.sign_in_required",
    )
    .await;
    assert_rest(
        lookup_v1(srv, token).await,
        StatusCode::UNAUTHORIZED,
        "access.sign_in_required",
    )
    .await;
}

#[tokio::test]
async fn task_and_repository_ids_must_be_positive_int64_decimal_text() {
    let srv = serve(ServiceProfile::Eventemper).await;
    for bad in BAD_IDS {
        let token = cache_token_with_ids(&scopes(), bad, "42");
        assert_refused_on_both(&srv, &token, &format!("task_id {bad}")).await;
        let token = cache_token_with_ids(&scopes(), "7", bad);
        assert_refused_on_both(&srv, &token, &format!("repository_id {bad}")).await;
    }
    // The largest id that fits is accepted.
    let max = i64::MAX.to_string();
    let token = cache_token_with_ids(&scopes(), &max, &max);
    assert_eq!(lookup_v2(&srv, &token).await.status(), StatusCode::OK);
    assert_eq!(
        lookup_v1(&srv, &token).await.status(),
        StatusCode::NO_CONTENT
    );
}

/// The 503 names the key set's address without its user name, password,
/// query or fragment: anyone holding a token-shaped string with a `kid`
/// reaches it while the key set is down, before any signature check.
#[tokio::test]
async fn the_key_set_address_is_named_without_credentials_or_query() {
    let failing = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(500))
        .mount(&failing)
        .await;
    let addr = failing.address();
    let configured: Url = format!("http://svc:s3cret@{addr}/jwks?token=abc#frag")
        .parse()
        .unwrap();
    let named: Url = format!("http://{addr}/jwks").parse().unwrap();
    let srv = serve_fetching(&configured, Duration::ZERO).await;
    assert_key_set_unavailable(&srv, &named, "redacted").await;
    for resp in [
        lookup_v2(&srv, &write_token()).await,
        lookup_v1(&srv, &write_token()).await,
    ] {
        let body = resp.text().await.unwrap();
        for secret in ["svc", "s3cret", "token=abc", "frag"] {
            assert!(!body.contains(secret), "{secret} leaked: {body}");
        }
    }
}

/// A key set whose host never answers (packets dropped, no reset) is
/// answered 503 once the fetch times out, not after the OS's TCP
/// timeout.
#[tokio::test]
async fn a_key_set_that_never_answers_is_503_after_the_fetch_timeout() {
    let stalled = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(key_set(harness::KID))
                .set_delay(Duration::from_secs(30)),
        )
        .mount(&stalled)
        .await;
    let url: Url = format!("{}/jwks", stalled.uri()).parse().unwrap();
    let fetcher = HttpJwksFetcher::with_timeouts(
        url.clone(),
        Duration::from_millis(200),
        Duration::from_millis(300),
    )
    .unwrap();
    let jwks = Arc::new(JwksCache::with_refetch_interval(
        Arc::new(fetcher),
        Duration::ZERO,
    ));
    let named = url.clone();
    let srv = serve_with_jwks(ServiceProfile::Eventemper, jwks, move |c| AppConfig {
        token: TokenConfig {
            jwks_url: named,
            ..c.token
        },
        ..c
    })
    .await;
    let started = std::time::Instant::now();
    assert_key_set_unavailable(&srv, &url, "stalled").await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "answered after {:?}",
        started.elapsed()
    );
}
