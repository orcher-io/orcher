//! An [`Authenticator`] that remembers the callers it identified.

use super::{AuthError, Authenticator, Credential, Principal};
use async_trait::async_trait;
use moka::future::Cache;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::debug;

/// How long, and how many, identified callers are remembered.
#[derive(Debug, Clone)]
pub struct AuthCacheConfig {
    /// How long an identified caller stays remembered.
    pub ttl: Duration,
    /// Most callers remembered at once.
    pub max_entries: u64,
}

impl Default for AuthCacheConfig {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(300),
            max_entries: 10_000,
        }
    }
}

/// Asks `inner` about a bearer token once, and answers from memory until the
/// answer expires. Refusals are not remembered, so a key issued a moment ago
/// works at once; a revoked key keeps working until its entry expires (the
/// TTL), or until [`invalidate`](Self::invalidate) is called.
pub struct CachedAuthenticator {
    inner: Arc<dyn Authenticator>,
    cache: Cache<String, Principal>,
    /// Whether remembered callers may be answered from memory: false while
    /// the revocations that would make this engine forget one may not reach
    /// it ([`distrust`](Self::distrust)). Then every request is asked about.
    trusted: AtomicBool,
    /// Counts each time callers are forgotten. A lookup that saw it change
    /// while it asked does not remember its answer: a revocation may have
    /// arrived after the answer was read and before it was stored.
    forgotten: AtomicU64,
    /// Sessions told when a credential is forgotten, or every one may be.
    signals: Arc<super::signals::CredentialSignals>,
}

impl CachedAuthenticator {
    /// `inner`, remembered as the default configuration says.
    pub fn new(inner: Arc<dyn Authenticator>) -> Self {
        Self::with_config(inner, AuthCacheConfig::default())
    }

    /// `inner`, remembered as `config` says.
    pub fn with_config(inner: Arc<dyn Authenticator>, config: AuthCacheConfig) -> Self {
        let cache = Cache::builder()
            .max_capacity(config.max_entries)
            .time_to_live(config.ttl)
            .support_invalidation_closures()
            .build();
        Self {
            inner,
            cache,
            trusted: AtomicBool::new(true),
            forgotten: AtomicU64::new(0),
            signals: Arc::default(),
        }
    }

    /// Stop answering from memory, and forget every caller: revocations may
    /// not be reaching this engine. Until [`trust`](Self::trust) is called,
    /// every request is asked about.
    pub fn distrust(&self) {
        let was = self.trusted.swap(false, Ordering::SeqCst);
        self.invalidate_all();
        if was {
            // Revocations may be missed from now: sessions check afresh.
            self.signals.everyone();
        }
    }

    /// Answer from memory again: revocations are shown to reach this engine.
    pub fn trust(&self) {
        let was = self.trusted.swap(true, Ordering::SeqCst);
        if !was {
            // Revocations sent while they were not heard were missed: every
            // session checks afresh.
            self.signals.everyone();
        }
    }

    /// Whether `token`'s caller is remembered.
    #[cfg(test)]
    pub(crate) async fn remembers(&self, token: &str) -> bool {
        self.cache.run_pending_tasks().await;
        self.cache.get(token).await.is_some()
    }

    /// Whether callers are answered from memory.
    pub fn is_trusted(&self) -> bool {
        self.trusted.load(Ordering::SeqCst)
    }

    /// Forget what `token` identified, so the next request asks again.
    pub async fn invalidate(&self, token: &str) {
        self.forgotten.fetch_add(1, Ordering::SeqCst);
        self.cache.invalidate(token).await;
    }

    /// Forget every token that identified `subject`, so a revoked credential
    /// is asked about again, and refused, on its next request.
    pub fn invalidate_subject(&self, subject: &str) {
        let subject_for_signal = subject.to_string();
        self.forgotten.fetch_add(1, Ordering::SeqCst);
        let subject = subject.to_string();
        if let Err(e) = self
            .cache
            .invalidate_entries_if(move |_, principal| principal.subject == subject)
        {
            // Only possible without invalidation closures, which are enabled
            // above; forgetting everything is the safe answer regardless.
            debug!(error = %e, "Forgetting every cached caller instead");
            self.cache.invalidate_all();
        }
        // Once forgotten, so the sessions' checks ask afresh.
        self.signals.revoked(&subject_for_signal);
    }

    /// Forget every caller.
    pub fn invalidate_all(&self) {
        self.forgotten.fetch_add(1, Ordering::SeqCst);
        self.cache.invalidate_all();
    }

    /// Forget every caller, and have every open session check its
    /// credential again now: what vouched for the credentials may have
    /// changed, as when an identity provider withdraws a signing key.
    pub fn check_everyone_again(&self) {
        self.invalidate_all();
        self.signals.everyone();
    }
}

#[async_trait]
impl Authenticator for CachedAuthenticator {
    fn credential_signals(&self) -> Option<Arc<super::signals::CredentialSignals>> {
        Some(self.signals.clone())
    }

    async fn authenticate(&self, credential: Credential<'_>) -> Result<Principal, AuthError> {
        let Credential::Bearer(token) = credential else {
            return self.inner.authenticate(credential).await;
        };
        if !self.is_trusted() {
            return self.inner.authenticate(credential).await;
        }
        if let Some(principal) = self.cache.get(token).await {
            if still_valid(&principal) {
                debug!(subject = %principal.subject, "Auth cache hit");
                return Ok(principal);
            }
            self.cache.invalidate(token).await;
        }
        let forgotten = self.forgotten.load(Ordering::SeqCst);
        let principal = self.inner.authenticate(credential).await?;
        if !still_valid(&principal) {
            return Ok(principal);
        }
        if !self.is_trusted() || self.forgotten.load(Ordering::SeqCst) != forgotten {
            // Callers were forgotten while this one was asked about: the
            // answer may predate a revocation, so it is not remembered.
            return Ok(principal);
        }
        debug!(subject = %principal.subject, "Auth cache miss - cached");
        self.cache
            .insert(token.to_string(), principal.clone())
            .await;
        if self.forgotten.load(Ordering::SeqCst) != forgotten {
            // Forgotten while being stored: forget this one too.
            self.cache.invalidate(token).await;
        }
        Ok(principal)
    }
}

/// Whether `principal`'s credential has not expired.
fn still_valid(principal: &Principal) -> bool {
    principal
        .valid_until
        .is_none_or(|until| until > std::time::SystemTime::now())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Accepts `good`, refuses everything else, and counts what it is asked.
    struct Counting {
        asked: AtomicUsize,
    }

    #[async_trait]
    impl Authenticator for Counting {
        async fn authenticate(&self, credential: Credential<'_>) -> Result<Principal, AuthError> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            match credential {
                Credential::Bearer("good") => Ok(Principal::anonymous()),
                _ => Err(AuthError::Unauthenticated("invalid API key".into())),
            }
        }
    }

    /// Accepts any token, valid until `until`.
    struct ValidUntil(std::time::SystemTime);

    #[async_trait]
    impl Authenticator for ValidUntil {
        async fn authenticate(&self, _credential: Credential<'_>) -> Result<Principal, AuthError> {
            Ok(Principal {
                valid_until: Some(self.0),
                ..Principal::anonymous()
            })
        }
    }

    /// Identifies every token as itself.
    struct Named;

    #[async_trait]
    impl Authenticator for Named {
        async fn authenticate(&self, credential: Credential<'_>) -> Result<Principal, AuthError> {
            let Credential::Bearer(token) = credential else {
                unreachable!()
            };
            Ok(Principal {
                subject: token.to_string(),
                ..Principal::anonymous()
            })
        }
    }

    #[tokio::test]
    async fn forgetting_a_subject_forgets_only_its_tokens() {
        let cached = CachedAuthenticator::new(Arc::new(Named));
        for token in ["key_a", "key_b"] {
            cached
                .authenticate(Credential::Bearer(token))
                .await
                .unwrap();
        }
        cached.invalidate_subject("key_a");
        cached.cache.run_pending_tasks().await;
        assert!(cached.cache.get("key_a").await.is_none());
        assert!(cached.cache.get("key_b").await.is_some());
    }

    #[tokio::test]
    async fn a_token_is_not_remembered_past_its_expiry() {
        let soon = std::time::SystemTime::now() + std::time::Duration::from_millis(200);
        let inner = Arc::new(ValidUntil(soon));
        let cached = CachedAuthenticator::new(inner);
        assert!(cached.authenticate(Credential::Bearer("t")).await.is_ok());
        assert!(cached.cache.get("t").await.is_some());
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        // Expired: forgotten, and asked about again.
        cached.authenticate(Credential::Bearer("t")).await.unwrap();
        assert!(cached.cache.get("t").await.is_none());
    }

    #[tokio::test]
    async fn an_accepted_token_is_asked_about_once_and_a_refused_one_every_time() {
        let inner = Arc::new(Counting {
            asked: AtomicUsize::new(0),
        });
        let cached = CachedAuthenticator::new(inner.clone());

        for _ in 0..3 {
            cached
                .authenticate(Credential::Bearer("good"))
                .await
                .unwrap();
        }
        assert_eq!(inner.asked.load(Ordering::SeqCst), 1);

        for _ in 0..2 {
            assert!(cached
                .authenticate(Credential::Bearer("bad"))
                .await
                .is_err());
        }
        assert_eq!(inner.asked.load(Ordering::SeqCst), 3);

        cached.invalidate("good").await;
        cached
            .authenticate(Credential::Bearer("good"))
            .await
            .unwrap();
        assert_eq!(inner.asked.load(Ordering::SeqCst), 4);
    }

    /// While revocations may not arrive, nothing is answered from memory, and
    /// what was remembered is forgotten.
    #[tokio::test]
    async fn a_distrusted_cache_asks_every_time() {
        let inner = Arc::new(Counting {
            asked: AtomicUsize::new(0),
        });
        let cached = CachedAuthenticator::new(inner.clone());
        cached
            .authenticate(Credential::Bearer("good"))
            .await
            .unwrap();
        cached.distrust();
        for _ in 0..2 {
            cached
                .authenticate(Credential::Bearer("good"))
                .await
                .unwrap();
        }
        assert_eq!(inner.asked.load(Ordering::SeqCst), 3);
        cached.cache.run_pending_tasks().await;
        assert!(cached.cache.get("good").await.is_none());

        cached.trust();
        for _ in 0..2 {
            cached
                .authenticate(Credential::Bearer("good"))
                .await
                .unwrap();
        }
        assert_eq!(inner.asked.load(Ordering::SeqCst), 4);
    }

    /// Revokes while it is asked, as a revocation arriving mid-lookup would.
    struct RevokedWhileAsked(std::sync::OnceLock<Arc<CachedAuthenticator>>);

    #[async_trait]
    impl Authenticator for RevokedWhileAsked {
        async fn authenticate(&self, _credential: Credential<'_>) -> Result<Principal, AuthError> {
            self.0.get().unwrap().invalidate_subject("anyone");
            Ok(Principal::anonymous())
        }
    }

    /// An answer read before a revocation arrived is not remembered after it.
    #[tokio::test]
    async fn an_answer_overtaken_by_a_revocation_is_not_remembered() {
        let inner = Arc::new(RevokedWhileAsked(std::sync::OnceLock::new()));
        let cached = Arc::new(CachedAuthenticator::new(inner.clone()));
        let _ = inner.0.set(cached.clone());
        cached.authenticate(Credential::Bearer("t")).await.unwrap();
        cached.cache.run_pending_tasks().await;
        assert!(cached.cache.get("t").await.is_none());
    }
}
