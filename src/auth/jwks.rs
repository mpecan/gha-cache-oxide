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
/// unknown `kid` within this window of the end of the last fetch is
/// refused without fetching, so tokens with made-up `kid`s cannot make
/// the service hammer the key-set endpoint (the forge's, in the
/// `eventemper` profile). A rotated-in key is picked up by the first
/// lookup after the window.
pub const DEFAULT_REFETCH_INTERVAL: Duration = Duration::from_secs(10);

/// `kid` → `DecodingKey` cache. Cheap to clone — the inner `Mutex` is
/// behind an `Arc` supplied by callers.
pub struct JwksCache {
    fetcher: Arc<dyn JwksFetcher>,
    keys: Mutex<HashMap<String, DecodingKey>>,
    /// The last fetch of the key set (attempts that failed included).
    /// Held across a fetch, so concurrent misses share one.
    last_fetch: Mutex<Option<LastFetch>>,
    refetch_interval: Duration,
}

/// When the last fetch of the key set ended, and why it failed, if it
/// did. A miss within the refetch interval answers from this: an
/// unknown `kid` after a fetch that worked, the same failure again
/// after one that did not, so the service keeps reporting the key set
/// as unreachable rather than the token as bad.
struct LastFetch {
    at: Instant,
    error: Option<String>,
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
    /// [`AuthError::JwksFetch`] when the key set cannot be had: the
    /// underlying fetcher failed, or the base64/RSA-component decode of
    /// the returned key material did (logged at warn, so an unreachable
    /// key set is told apart from bad tokens). A miss within the
    /// refetch interval of a failed fetch answers that failure again,
    /// without fetching. [`AuthError::UnknownKey`] when a key set was
    /// had and does not hold `kid`.
    pub async fn get(&self, kid: &str) -> Result<DecodingKey, AuthError> {
        if let Some(k) = self.cached(kid).await {
            return Ok(k);
        }
        let mut last_fetch = self.last_fetch.lock().await;
        // A fetch that ran while we waited may have brought the key.
        if let Some(k) = self.cached(kid).await {
            return Ok(k);
        }
        if let Some(last) = last_fetch
            .as_ref()
            .filter(|l| l.at.elapsed() < self.refetch_interval)
        {
            tracing::debug!(
                kid,
                "unknown kid within the JWKS refetch interval; not fetching"
            );
            return Err(last.error.clone().map_or_else(
                || AuthError::UnknownKey(kid.to_string()),
                AuthError::JwksFetch,
            ));
        }
        let fetched = self.fetch_into_cache().await;
        // The interval runs from when the fetch ended: a fetch that hung
        // until its timeout (as long as the interval by default) would
        // otherwise leave every lookup queued behind it to fetch again.
        *last_fetch = Some(LastFetch {
            at: Instant::now(),
            error: fetched.as_ref().err().map(|e| match e {
                AuthError::JwksFetch(reason) => reason.clone(),
                other => other.to_string(),
            }),
        });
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

/// How long a JWKS fetch waits for the TCP (and TLS) connection.
const JWKS_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a whole JWKS fetch may take, connection included.
const JWKS_FETCH_TIMEOUT: Duration = Duration::from_secs(10);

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
    /// A fetch gives up after 5 s without a connection and after 10 s
    /// in all, so a key set whose host drops packets is reported
    /// unavailable (a failed fetch) in seconds rather than after the
    /// OS's TCP timeout, and the lookups queued behind the fetch are not
    /// held for minutes.
    ///
    /// # Errors
    /// [`AuthError::JwksFetch`] if the HTTP client cannot be built
    /// (e.g. the TLS backend fails to initialise).
    pub fn new(url: Url) -> Result<Self, AuthError> {
        Self::with_timeouts(url, JWKS_CONNECT_TIMEOUT, JWKS_FETCH_TIMEOUT)
    }

    /// As [`Self::new`], with the given connect and whole-fetch
    /// timeouts.
    ///
    /// # Errors
    /// As [`Self::new`].
    pub fn with_timeouts(url: Url, connect: Duration, total: Duration) -> Result<Self, AuthError> {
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
            .connect_timeout(connect)
            .timeout(total)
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
#[path = "jwks_tests.rs"]
mod tests;
