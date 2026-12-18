#![allow(clippy::unwrap_used, clippy::panic)]

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Fetcher that returns a canned entry list and counts fetch calls.
struct TestFetcher {
    entries: Vec<JwkEntry>,
    calls: AtomicUsize,
}

impl TestFetcher {
    fn new(entries: Vec<JwkEntry>) -> Arc<Self> {
        Arc::new(Self {
            entries,
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl JwksFetcher for TestFetcher {
    async fn fetch(&self) -> Result<Vec<JwkEntry>, AuthError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.entries.clone())
    }
}

// A small pre-built set of RSA components (not a real key — values
// are just valid base64url that round-trips through
// `DecodingKey::from_rsa_components`). Sourced from a discarded
// test RSA public key; trimmed to smallest valid shape.
fn fake_entry(kid: &str) -> JwkEntry {
    JwkEntry {
        kid: kid.to_string(),
        // 2048-bit modulus captured from a throwaway RSA keypair —
        // not tied to any signing key; just needs to be valid base64url.
        n: "sXchDaQebHnPiGvyDOAT4saGEUetSyo9MKLOoWFsueri23bOdgWp4Dy1WlUzewbgBHod5pcM9H95GQRV3JDXboIRROSBigeC5yjU1hGzHHyXss8UDprecbAYxknTcQkhslANGRUZmdTOQ5ZTsSSfIClnYZOHcD_F6q_C9_vB5qfdSwDJkqL7MFKj82NyD8tqNVLUhIDBfZhdJ_HPL0xZT1c3zB_MibHEhzc7mWBlrlfg12PGY0aStYk7qlKm9ydt1f4MsGUGoTrFTYa9ZSwdvwKs0oGWhkafXC6iT2oxcUH9P-z1rUK-Bv17IslFp9JjsWVbWDdnwxTBwR0CNKJDFpw".to_string(),
        e: "AQAB".to_string(),
    }
}

#[tokio::test]
async fn get_fetches_on_miss_and_caches_on_hit() {
    let fetcher = TestFetcher::new(vec![fake_entry("A")]);
    let cache = JwksCache::new(fetcher.clone());

    cache.get("A").await.unwrap();
    assert_eq!(fetcher.calls(), 1);

    cache.get("A").await.unwrap();
    assert_eq!(fetcher.calls(), 1, "second lookup should hit cache");
}

#[tokio::test]
async fn get_refetches_on_kid_miss() {
    let fetcher = TestFetcher::new(vec![fake_entry("A")]);
    let cache = JwksCache::with_refetch_interval(fetcher.clone(), Duration::ZERO);

    cache.get("A").await.unwrap();
    assert_eq!(fetcher.calls(), 1);

    // Different kid — must trigger a second fetch. Fetcher still
    // returns only "A" so the call returns UnknownKey, but the
    // fetch count proves the cache did attempt a refresh.
    match cache.get("B").await {
        Err(AuthError::UnknownKey(ref k)) if k == "B" => {}
        Err(other) => panic!("expected UnknownKey(B), got {other:?}"),
        Ok(_) => panic!("expected Err, got Ok"),
    }
    assert_eq!(fetcher.calls(), 2);
}

#[tokio::test]
async fn get_returns_unknown_after_fetch_without_match() {
    let fetcher = TestFetcher::new(vec![fake_entry("A")]);
    let cache = JwksCache::new(fetcher);
    match cache.get("missing").await {
        Err(AuthError::UnknownKey(ref k)) if k == "missing" => {}
        Err(other) => panic!("expected UnknownKey(missing), got {other:?}"),
        Ok(_) => panic!("expected Err, got Ok"),
    }
}

#[tokio::test]
async fn github_default_url_parses() {
    // Touch the LazyLock to ensure the URL literal parses — if the
    // constant is ever edited to something malformed we want a
    // loud failure at this test's first-access, not at startup.
    let fetcher = HttpJwksFetcher::github_default().unwrap();
    assert!(
        fetcher
            .url
            .as_str()
            .starts_with("https://token.actions.githubusercontent.com/")
    );
}

// -----------------------------------------------------------------
// HttpJwksFetcher tests — cover the happy path plus the error
// branches inside `HttpJwksFetcher::fetch`.
// -----------------------------------------------------------------

#[tokio::test]
async fn http_fetcher_parses_valid_jwks() {
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/.well-known/jwks"))
        .respond_with(
            wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "keys": [
                    {"kid": "A", "n": "bogus-modulus", "e": "AQAB", "kty": "RSA", "alg": "RS256"}
                ]
            })),
        )
        .mount(&server)
        .await;
    let url = format!("{}/.well-known/jwks", server.uri())
        .parse()
        .unwrap();
    let fetcher = HttpJwksFetcher::new(url).unwrap();
    let keys = fetcher.fetch().await.unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].kid, "A");
    assert_eq!(keys[0].e, "AQAB");
}

#[tokio::test]
async fn http_fetcher_surfaces_non_2xx_as_jwks_fetch_error() {
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .respond_with(wiremock::ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let url = format!("{}/.well-known/jwks", server.uri())
        .parse()
        .unwrap();
    let fetcher = HttpJwksFetcher::new(url).unwrap();
    match fetcher.fetch().await {
        Err(AuthError::JwksFetch(msg)) => assert!(
            msg.contains("500") || msg.to_lowercase().contains("server"),
            "expected 500/server marker in error, got: {msg}"
        ),
        Err(other) => panic!("expected JwksFetch, got {other:?}"),
        Ok(keys) => panic!("expected Err, got Ok({keys:?})"),
    }
}

#[tokio::test]
async fn http_fetcher_surfaces_malformed_json_as_jwks_fetch_error() {
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .set_body_string("not a json document")
                .insert_header("content-type", "application/json"),
        )
        .mount(&server)
        .await;
    let url = format!("{}/.well-known/jwks", server.uri())
        .parse()
        .unwrap();
    let fetcher = HttpJwksFetcher::new(url).unwrap();
    match fetcher.fetch().await {
        Err(AuthError::JwksFetch(_)) => {}
        Err(other) => panic!("expected JwksFetch, got {other:?}"),
        Ok(keys) => panic!("expected Err, got Ok({keys:?})"),
    }
}

#[test]
fn scheme_downgrade_is_detected_only_after_https() {
    let https: Url = "https://forge.example/jwks".parse().unwrap();
    let http: Url = "http://forge.example/jwks".parse().unwrap();
    assert!(is_scheme_downgrade(std::slice::from_ref(&https), &http));
    assert!(is_scheme_downgrade(&[http.clone(), https.clone()], &http));
    assert!(!is_scheme_downgrade(std::slice::from_ref(&https), &https));
    assert!(!is_scheme_downgrade(std::slice::from_ref(&http), &http));
    assert!(!is_scheme_downgrade(std::slice::from_ref(&http), &https));
}

#[tokio::test]
async fn http_fetcher_follows_same_scheme_redirect() {
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::path("/old"))
        .respond_with(
            wiremock::ResponseTemplate::new(302)
                .insert_header("location", format!("{}/new", server.uri())),
        )
        .mount(&server)
        .await;
    wiremock::Mock::given(wiremock::matchers::path("/new"))
        .respond_with(
            wiremock::ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"keys": [{"kid": "B", "n": "m", "e": "AQAB"}]})),
        )
        .mount(&server)
        .await;
    let url = format!("{}/old", server.uri()).parse().unwrap();
    let keys = HttpJwksFetcher::new(url).unwrap().fetch().await.unwrap();
    assert_eq!(keys[0].kid, "B");
}

#[tokio::test]
async fn concurrent_misses_share_one_fetch() {
    let fetcher = TestFetcher::new(vec![fake_entry("A")]);
    let cache = Arc::new(JwksCache::new(fetcher.clone()));
    let c1 = cache.clone();
    let c2 = cache.clone();
    let (r1, r2) = tokio::join!(async move { c1.get("A").await }, async move {
        c2.get("A").await
    });
    assert!(r1.is_ok());
    assert!(r2.is_ok());
    assert_eq!(fetcher.calls(), 1);
}

/// Tokens naming made-up `kid`s do not each cost a fetch.
#[tokio::test]
async fn unknown_kids_within_the_interval_do_not_refetch() {
    let fetcher = TestFetcher::new(vec![fake_entry("A")]);
    let cache = JwksCache::with_refetch_interval(fetcher.clone(), Duration::from_millis(200));
    cache.get("A").await.unwrap();
    for kid in ["x", "y", "z"] {
        assert!(matches!(
            cache.get(kid).await,
            Err(AuthError::UnknownKey(_))
        ));
    }
    assert_eq!(fetcher.calls(), 1, "no refetch inside the interval");
    cache.get("A").await.unwrap();

    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(matches!(
        cache.get("x").await,
        Err(AuthError::UnknownKey(_))
    ));
    assert_eq!(fetcher.calls(), 2, "refetched once the interval passed");
}

struct FailingFetcher(AtomicUsize);

#[async_trait::async_trait]
impl JwksFetcher for FailingFetcher {
    async fn fetch(&self) -> Result<Vec<JwkEntry>, AuthError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(AuthError::JwksFetch("down".into()))
    }
}

/// An unreachable key set is reported as such, then not hammered: a
/// miss within the interval reports the same failure again, never an
/// unknown key, so the token is not blamed for the outage.
#[tokio::test]
async fn a_failed_fetch_is_reported_and_also_rate_limited() {
    let fetcher = Arc::new(FailingFetcher(AtomicUsize::new(0)));
    let cache = JwksCache::new(fetcher.clone());
    assert!(matches!(cache.get("A").await, Err(AuthError::JwksFetch(_))));
    match cache.get("B").await {
        Err(AuthError::JwksFetch(reason)) => assert_eq!(reason, "down"),
        Err(other) => panic!("expected JwksFetch, got {other:?}"),
        Ok(_) => panic!("expected Err, got Ok"),
    }
    assert_eq!(fetcher.0.load(Ordering::SeqCst), 1);
}

/// Fails until `up` is set, then serves one key.
struct FlakyFetcher {
    up: std::sync::atomic::AtomicBool,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl JwksFetcher for FlakyFetcher {
    async fn fetch(&self) -> Result<Vec<JwkEntry>, AuthError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.up.load(Ordering::SeqCst) {
            Ok(vec![fake_entry("A")])
        } else {
            Err(AuthError::JwksFetch("down".into()))
        }
    }
}

/// After a failed fetch the key set is fetched again once the interval
/// passes; from then on an unknown `kid` is an unknown key again.
#[tokio::test]
async fn a_key_set_that_comes_back_is_used_after_the_interval() {
    let fetcher = Arc::new(FlakyFetcher {
        up: std::sync::atomic::AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    });
    let cache = JwksCache::with_refetch_interval(fetcher.clone(), Duration::from_millis(200));
    assert!(matches!(cache.get("A").await, Err(AuthError::JwksFetch(_))));
    fetcher.up.store(true, Ordering::SeqCst);
    assert!(
        matches!(cache.get("A").await, Err(AuthError::JwksFetch(_))),
        "still inside the interval of the failed fetch"
    );
    assert_eq!(fetcher.calls.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_millis(250)).await;
    cache.get("A").await.unwrap();
    assert!(matches!(
        cache.get("other").await,
        Err(AuthError::UnknownKey(_))
    ));
    assert_eq!(fetcher.calls.load(Ordering::SeqCst), 2);
}

/// Fails after taking `delay`, longer than the refetch interval: a key
/// set that hangs until the fetch times out.
struct SlowFailingFetcher {
    delay: Duration,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl JwksFetcher for SlowFailingFetcher {
    async fn fetch(&self) -> Result<Vec<JwkEntry>, AuthError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        Err(AuthError::JwksFetch("timed out".into()))
    }
}

/// The refetch interval starts when a failed fetch ends, not when it
/// started: a lookup that waited for a fetch slower than the interval
/// gets the same failure, without a fetch of its own.
#[tokio::test]
async fn the_interval_starts_when_a_slow_failed_fetch_ends() {
    let fetcher = Arc::new(SlowFailingFetcher {
        delay: Duration::from_millis(300),
        calls: AtomicUsize::new(0),
    });
    let cache = JwksCache::with_refetch_interval(fetcher.clone(), Duration::from_millis(200));
    let (a, b) = tokio::join!(cache.get("A"), async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        cache.get("B").await
    });
    assert!(matches!(a, Err(AuthError::JwksFetch(_))), "{a:?}");
    assert!(matches!(b, Err(AuthError::JwksFetch(_))), "{b:?}");
    assert_eq!(fetcher.calls.load(Ordering::SeqCst), 1);
}
