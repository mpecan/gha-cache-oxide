//! JWKS cache + fetcher.
//!
//! The cache is keyed by `kid` (JWT header key ID). On lookup miss, the
//! injected fetcher repopulates the cache from the JWKS source —
//! typically `https://token.actions.githubusercontent.com/.well-known/jwks`,
//! matching upstream `lib/scope.ts`.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use jsonwebtoken::DecodingKey;
use serde::Deserialize;
use tokio::sync::Mutex;
use url::Url;

use super::AuthError;

/// One entry from the remote JWKS document. Fields beyond `kid`/`n`/`e`
/// (kty, alg, use, x5c, ...) are not needed for RS256 verification.
#[derive(Debug, Clone, Deserialize)]
pub struct JwkEntry {
    pub kid: String,
    /// RSA modulus, base64url-encoded.
    pub n: String,
    /// RSA exponent, base64url-encoded.
    pub e: String,
}

#[derive(Debug, Deserialize)]
struct JwksDocument {
    keys: Vec<JwkEntry>,
}

/// Fetches JWKS entries from whatever backing source supplies them.
/// Implementations must be cheap to clone into an `Arc`.
#[async_trait::async_trait]
pub trait JwksFetcher: Send + Sync {
    async fn fetch(&self) -> Result<Vec<JwkEntry>, AuthError>;
}

/// Least time between two fetches of the key set. A token naming an
/// unknown `kid` within this window of the last fetch is refused
/// without fetching, so tokens with made-up `kid`s cannot make the
/// service hammer the key-set endpoint (the forge's, in the
/// `eventemper` profile). A rotated-in key is picked up by the first
/// lookup after the window.
pub const DEFAULT_REFETCH_INTERVAL: Duration = Duration::from_secs(10);

/// `kid` → `DecodingKey` cache. Cheap to clone — the inner `Mutex` is
/// behind an `Arc` supplied by callers.
pub struct JwksCache {
    fetcher: Arc<dyn JwksFetcher>,
    keys: Mutex<HashMap<String, DecodingKey>>,
    /// When the key set was last fetched (attempts that failed
    /// included). Held across a fetch, so concurrent misses share one.
    last_fetch: Mutex<Option<Instant>>,
    refetch_interval: Duration,
}

impl JwksCache {
    /// Constructs a cache backed by `fetcher` that fetches at most once
    /// per `DEFAULT_REFETCH_INTERVAL` (10 s). The cache starts empty; the
    /// first lookup will trigger a fetch.
    #[must_use]
    pub fn new(fetcher: Arc<dyn JwksFetcher>) -> Self {
        Self::with_refetch_interval(fetcher, DEFAULT_REFETCH_INTERVAL)
    }

    /// As [`Self::new`], fetching at most once per `refetch_interval`.
    #[must_use]
    pub fn with_refetch_interval(
        fetcher: Arc<dyn JwksFetcher>,
        refetch_interval: Duration,
    ) -> Self {
        Self {
            fetcher,
            keys: Mutex::new(HashMap::new()),
            last_fetch: Mutex::new(None),
            refetch_interval,
        }
    }

    /// Returns the decoding key for the given `kid`. On miss the entire
    /// JWKS document is re-fetched and every returned key is inserted
    /// (existing entries overwritten), unless the last fetch was less
    /// than the refetch interval ago. Concurrent misses share one fetch.
    /// Returns [`AuthError::UnknownKey`] if `kid` is still absent.
    ///
    /// # Errors
    /// Propagates [`AuthError::JwksFetch`] from the underlying fetcher
    /// or the base64/RSA-component decode of the returned key material,
    /// logged at warn so an unreachable key set is told apart from bad
    /// tokens.
    pub async fn get(&self, kid: &str) -> Result<DecodingKey, AuthError> {
        if let Some(k) = self.cached(kid).await {
            return Ok(k);
        }
        let mut last_fetch = self.last_fetch.lock().await;
        // A fetch that ran while we waited may have brought the key.
        if let Some(k) = self.cached(kid).await {
            return Ok(k);
        }
        if last_fetch.is_some_and(|t| t.elapsed() < self.refetch_interval) {
            tracing::debug!(
                kid,
                "unknown kid within the JWKS refetch interval; not fetching"
            );
            return Err(AuthError::UnknownKey(kid.to_string()));
        }
        *last_fetch = Some(Instant::now());
        let fetched = self.fetch_into_cache().await;
        drop(last_fetch);
        if let Err(e) = &fetched {
            tracing::warn!(error = %e, "fetching the JWKS key set failed");
        }
        fetched?;
        self.cached(kid)
            .await
            .ok_or_else(|| AuthError::UnknownKey(kid.to_string()))
    }

    async fn cached(&self, kid: &str) -> Option<DecodingKey> {
        self.keys.lock().await.get(kid).cloned()
    }

    async fn fetch_into_cache(&self) -> Result<(), AuthError> {
        let entries = self.fetcher.fetch().await?;
        let mut guard = self.keys.lock().await;
        let mut result = Ok(());
        for entry in entries {
            match DecodingKey::from_rsa_components(&entry.n, &entry.e) {
                Ok(key) => {
                    guard.insert(entry.kid, key);
                }
                Err(e) => {
                    result = Err(AuthError::JwksFetch(e.to_string()));
                    break;
                }
            }
        }
        drop(guard);
        result
    }
}

/// Concrete HTTP fetcher hitting a JWKS URL.
#[derive(Debug, Clone)]
pub struct HttpJwksFetcher {
    url: Url,
    client: reqwest::Client,
}

static GITHUB_DEFAULT_URL: LazyLock<Url> = LazyLock::new(|| {
    // Static URL literal — `parse` is infallible here. `LazyLock` panics
    // on first access if this unwrap ever fails, which would be a
    // compile-time-detectable bug rather than a runtime surprise.
    #[allow(clippy::expect_used)]
    Url::parse(crate::config::GITHUB_JWKS_URL).expect("static URL is always parseable")
});

/// Redirects the JWKS fetch follows, as reqwest's default policy does.
const MAX_REDIRECTS: usize = 10;

impl HttpJwksFetcher {
    /// Builds a fetcher for the GitHub Actions default issuer URL.
    ///
    /// Matches the constant upstream uses in `lib/scope.ts`.
    ///
    /// # Errors
    /// As [`Self::new`].
    pub fn github_default() -> Result<Self, AuthError> {
        Self::new(GITHUB_DEFAULT_URL.clone())
    }

    /// Builds a fetcher for an arbitrary JWKS URL.
    ///
    /// The client follows redirects as reqwest's default does, except
    /// that once the chain has used https it refuses a redirect to any
    /// other scheme: the key set is the only trust anchor for tokens,
    /// so it is never fetched over a downgraded connection.
    ///
    /// # Errors
    /// [`AuthError::JwksFetch`] if the HTTP client cannot be built
    /// (e.g. the TLS backend fails to initialise).
    pub fn new(url: Url) -> Result<Self, AuthError> {
        let policy = reqwest::redirect::Policy::custom(|attempt| {
            if attempt.previous().len() > MAX_REDIRECTS {
                attempt.error("too many redirects")
            } else if is_scheme_downgrade(attempt.previous(), attempt.url()) {
                attempt.error("refusing redirect from https to a non-https URL")
            } else {
                attempt.follow()
            }
        });
        let client = reqwest::Client::builder()
            .redirect(policy)
            .build()
            .map_err(|e| AuthError::JwksFetch(e.to_string()))?;
        Ok(Self { url, client })
    }
}

/// True when an earlier URL of the redirect chain was https and the
/// next one is not.
fn is_scheme_downgrade(previous: &[Url], next: &Url) -> bool {
    next.scheme() != "https" && previous.iter().any(|u| u.scheme() == "https")
}

#[async_trait::async_trait]
impl JwksFetcher for HttpJwksFetcher {
    async fn fetch(&self) -> Result<Vec<JwkEntry>, AuthError> {
        let resp = self
            .client
            .get(self.url.clone())
            .send()
            .await
            .map_err(|e| AuthError::JwksFetch(e.to_string()))?
            .error_for_status()
            .map_err(|e| AuthError::JwksFetch(e.to_string()))?;
        let doc: JwksDocument = resp
            .json()
            .await
            .map_err(|e| AuthError::JwksFetch(e.to_string()))?;
        Ok(doc.keys)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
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
                wiremock::ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"keys": [{"kid": "B", "n": "m", "e": "AQAB"}]}),
                ),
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

    /// An unreachable key set is reported as such, then not hammered.
    #[tokio::test]
    async fn a_failed_fetch_is_reported_and_also_rate_limited() {
        let fetcher = Arc::new(FailingFetcher(AtomicUsize::new(0)));
        let cache = JwksCache::new(fetcher.clone());
        assert!(matches!(cache.get("A").await, Err(AuthError::JwksFetch(_))));
        assert!(matches!(
            cache.get("A").await,
            Err(AuthError::UnknownKey(_))
        ));
        assert_eq!(fetcher.0.load(Ordering::SeqCst), 1);
    }
}
