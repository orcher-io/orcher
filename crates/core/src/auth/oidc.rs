//! Tokens an OpenID Connect identity provider issued.
//!
//! The engine keeps no accounts: a deployment that has an identity provider
//! (Keycloak, Okta, Auth0, Azure AD, Google, ...) points the engine at it, and
//! a caller presents the access token the provider gave it. The engine checks
//! the token against the keys the provider publishes, and that it was issued
//! by that provider, for this engine, and is still current; the caller is the
//! token's subject, acting for the organisation a claim of the token names.

use super::{AuthError, Authenticator, Credential, Principal, Scopes};
use async_trait::async_trait;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{decode, decode_header, Algorithm, DecodingKey, Validation};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
#[cfg(test)]
use std::time::SystemTime;
use std::time::{Duration, Instant, UNIX_EPOCH};
use tokio::sync::{Mutex, RwLock};
use tracing::{debug, warn};
use uuid::Uuid;

/// Which identity provider to trust, and how to read its tokens.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OidcConfig {
    /// The provider's issuer URL, exactly as its tokens' `iss` claim and its
    /// discovery document state it, e.g. `https://idp.example.com/realms/acme`.
    pub issuer: String,
    /// The audience a token must be issued for (its `aud` claim must contain
    /// it): the name this engine is registered under at the provider.
    pub audience: String,
    /// The claim naming the organisation the caller acts for, as an
    /// organisation id (a UUID, optionally `org_`-prefixed). Unset, callers
    /// belong to no organisation: a single-tenant deployment.
    #[serde(default)]
    pub organization_claim: Option<String>,
    /// The claim listing what the caller may do, as scope names
    /// (`workflows:read`, `workers:run`, ... or `*`): a space-separated string,
    /// as OAuth's `scope` claim is, or an array. A token without it may do
    /// nothing. Unset, every token may do everything.
    #[serde(default)]
    pub scopes_claim: Option<String>,
    /// How much clock difference with the provider to allow when checking a
    /// token's expiry and not-before times, in seconds.
    #[serde(default = "default_leeway_secs")]
    pub leeway_secs: u64,
}

fn default_leeway_secs() -> u64 {
    60
}

/// Asymmetric algorithms only: a token signed with a shared secret could be
/// forged by anyone who holds the secret, and the engine is not one of the
/// parties that should.
const ALGORITHMS: [Algorithm; 9] = [
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];

/// The least time between two attempts to fetch the provider's keys: an
/// unknown key id fetches them again (the provider rotated its keys), at
/// most this often.
const MIN_REFETCH: Duration = Duration::from_secs(30);

/// The least time between two attempts while no keys are held at all: every
/// token is refused until a fetch succeeds, so a provider that is back soon
/// is asked again sooner.
const MIN_REFETCH_WITHOUT_KEYS: Duration = Duration::from_secs(5);

/// The provider's published keys, and the last attempt to fetch them.
#[derive(Default)]
struct Keys {
    /// The keys last fetched, if any fetch has succeeded.
    set: Option<JwkSet>,
    /// When a fetch was last attempted, whether or not it succeeded.
    attempted_at: Option<Instant>,
    /// Whether that attempt failed, or has not ended: until the next one, a
    /// token whose key is not held may be signed with a key the provider has
    /// since published, so it is answered "try again", not refused.
    failed: bool,
}

/// Accepts access tokens the configured provider issued for this engine.
///
/// The provider's discovery document and keys are fetched on first use, not
/// at startup, so a provider that is briefly unreachable when the engine
/// starts does not stop it; until the keys can be fetched, callers are told to
/// try again ([`AuthError::Unavailable`]), not that their token is bad.
pub struct OidcAuthenticator {
    config: OidcConfig,
    http: reqwest::Client,
    /// Held only to read or swap in the keys, never across a fetch: a token
    /// whose key is held is checked while the provider is slow.
    keys: RwLock<Keys>,
    /// Held across a fetch, so tokens with a key not held at the same time
    /// wait for one fetch instead of each starting its own.
    refresh: Mutex<()>,
}

impl OidcAuthenticator {
    /// Trust the provider `config` names.
    pub fn new(config: OidcConfig) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            config,
            http,
            keys: RwLock::new(Keys::default()),
            refresh: Mutex::new(()),
        }
    }

    /// The provider's keys, fetched now: its discovery document, which must
    /// name the configured issuer, then the key set it points to.
    async fn fetch_keys(&self) -> Result<JwkSet, String> {
        #[derive(Deserialize)]
        struct Discovery {
            issuer: String,
            jwks_uri: String,
        }
        let url = format!(
            "{}/.well-known/openid-configuration",
            self.config.issuer.trim_end_matches('/')
        );
        let discovery: Discovery = self
            .http
            .get(&url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| format!("fetching {url}: {e}"))?
            .json()
            .await
            .map_err(|e| format!("reading {url}: {e}"))?;
        if discovery.issuer != self.config.issuer {
            return Err(format!(
                "{url} names issuer {}, not the configured {}",
                discovery.issuer, self.config.issuer
            ));
        }
        self.http
            .get(&discovery.jwks_uri)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| format!("fetching {}: {e}", discovery.jwks_uri))?
            .json()
            .await
            .map_err(|e| format!("reading {}: {e}", discovery.jwks_uri))
    }

    /// The key a token signed with `kid` (or with no key id) verifies with,
    /// fetching the provider's keys when none are held or `kid` is not among
    /// them and no fetch was attempted within [`MIN_REFETCH`] (or
    /// [`MIN_REFETCH_WITHOUT_KEYS`] while none are held). When `kid` is
    /// not held and the last fetch failed, the caller is told to try again.
    ///
    /// The keys are fetched with no lock on them held, so tokens whose key is
    /// held are checked meanwhile; tokens that need a fetch at the same time
    /// share one.
    async fn key_for(&self, kid: Option<&str>) -> Result<DecodingKey, AuthError> {
        if let Some(key) = self.held_key(kid).await? {
            return Ok(key);
        }
        {
            // Taken before asking whether one was attempted recently: one under
            // way may be fetching this very key.
            let _refreshing = self.refresh.lock().await;
            // A fetch that ran while this one waited has the keys it would
            // have fetched, or failed just now.
            if self.held_key(kid).await?.is_none() && !self.attempted_recently().await {
                {
                    let mut keys = self.keys.write().await;
                    keys.attempted_at = Some(Instant::now());
                    // Until it succeeds: a fetch whose caller hung up ends here.
                    keys.failed = true;
                }
                let fetched = self.fetch_keys().await;
                let mut keys = self.keys.write().await;
                // From the end of the attempt: a slow provider is not asked
                // again as soon as it answers.
                keys.attempted_at = Some(Instant::now());
                match fetched {
                    Ok(set) => {
                        debug!(
                            keys = set.keys.len(),
                            "Fetched the identity provider's keys"
                        );
                        keys.set = Some(set);
                        keys.failed = false;
                    }
                    Err(e) => {
                        warn!(error = %e, "Could not fetch the identity provider's keys");
                        keys.failed = true;
                    }
                }
            }
        }
        if let Some(key) = self.held_key(kid).await? {
            return Ok(key);
        }
        if self.keys.read().await.failed {
            return Err(AuthError::unavailable());
        }
        Err(AuthError::Unauthenticated(
            "token signed with an unknown key".into(),
        ))
    }

    /// Whether a fetch was attempted too recently to try again: within
    /// [`MIN_REFETCH`], or [`MIN_REFETCH_WITHOUT_KEYS`] while none are held.
    async fn attempted_recently(&self) -> bool {
        let keys = self.keys.read().await;
        let wait = if keys.set.is_some() {
            MIN_REFETCH
        } else {
            MIN_REFETCH_WITHOUT_KEYS
        };
        keys.attempted_at.is_some_and(|at| at.elapsed() < wait)
    }

    /// The held key for `kid`: the one with that id, or, for a token with no
    /// key id, the only key when there is exactly one.
    async fn held_key(&self, kid: Option<&str>) -> Result<Option<DecodingKey>, AuthError> {
        let keys = self.keys.read().await;
        let Some(set) = keys.set.as_ref() else {
            return Ok(None);
        };
        let jwk = match kid {
            Some(kid) => set.find(kid),
            None if set.keys.len() == 1 => set.keys.first(),
            None => None,
        };
        jwk.map(|jwk| {
            DecodingKey::from_jwk(jwk)
                .map_err(|e| AuthError::Unauthenticated(format!("unusable provider key: {e}")))
        })
        .transpose()
    }

    /// The caller a verified token's claims describe.
    fn principal(&self, claims: &serde_json::Value) -> Result<Principal, AuthError> {
        let subject = claims
            .get("sub")
            .and_then(|s| s.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AuthError::Unauthenticated("token has no subject".into()))?;
        let name = ["preferred_username", "email", "client_id", "azp"]
            .iter()
            .find_map(|claim| claims.get(*claim).and_then(|v| v.as_str()))
            .unwrap_or(subject);
        let organization_id = match &self.config.organization_claim {
            None => None,
            Some(claim) => match claims.get(claim) {
                None | Some(serde_json::Value::Null) => None,
                Some(value) => Some(organization_of(value).ok_or_else(|| {
                    AuthError::Unauthenticated(format!(
                        "token's {claim} claim is not an organization id"
                    ))
                })?),
            },
        };
        let scopes = match &self.config.scopes_claim {
            None => Scopes::all(),
            Some(claim) => {
                let names: Vec<&str> = match claims.get(claim) {
                    Some(serde_json::Value::String(s)) => s.split_whitespace().collect(),
                    Some(serde_json::Value::Array(items)) => {
                        items.iter().filter_map(serde_json::Value::as_str).collect()
                    }
                    _ => Vec::new(),
                };
                Scopes::parse(names).0
            }
        };
        let valid_until = claims
            .get("exp")
            .and_then(serde_json::Value::as_u64)
            .map(|exp| UNIX_EPOCH + Duration::from_secs(exp));
        Ok(Principal {
            subject: subject.to_string(),
            name: name.to_string(),
            organization_id,
            scopes,
            valid_until,
            ..Principal::anonymous()
        })
    }
}

/// An organisation id as a claim carries it: a UUID, optionally prefixed
/// `org_`, as a string (or a one-element array of one, as some providers emit
/// a user attribute).
fn organization_of(value: &serde_json::Value) -> Option<Uuid> {
    let text = match value {
        serde_json::Value::String(s) => s.as_str(),
        serde_json::Value::Array(items) if items.len() == 1 => items[0].as_str()?,
        _ => return None,
    };
    Uuid::parse_str(text.strip_prefix("org_").unwrap_or(text)).ok()
}

#[async_trait]
impl Authenticator for OidcAuthenticator {
    async fn authenticate(&self, credential: Credential<'_>) -> Result<Principal, AuthError> {
        let Credential::Bearer(token) = credential else {
            return Err(AuthError::Unauthenticated("no token".to_string()));
        };
        let header = decode_header(token)
            .map_err(|e| AuthError::Unauthenticated(format!("not a token: {e}")))?;
        if !ALGORITHMS.contains(&header.alg) {
            return Err(AuthError::Unauthenticated(format!(
                "token signed with {:?}, which is not accepted",
                header.alg
            )));
        }
        let key = self.key_for(header.kid.as_deref()).await?;
        let mut validation = Validation::new(header.alg);
        validation.set_issuer(&[&self.config.issuer]);
        validation.set_audience(&[&self.config.audience]);
        validation.leeway = self.config.leeway_secs;
        validation.validate_nbf = true;
        validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
        let claims = decode::<serde_json::Value>(token, &key, &validation)
            .map_err(|e| AuthError::Unauthenticated(format!("token refused: {e}")))?
            .claims;
        self.principal(&claims)
    }
}

/// Routes a bearer credential by its shape: a JSON Web Token (three
/// dot-separated parts) to `tokens`, anything else to `keys`. A deployment
/// that issues both API keys (for workers) and provider tokens (for people)
/// accepts each where it belongs.
pub struct KeyOrToken {
    keys: Arc<dyn Authenticator>,
    tokens: Arc<dyn Authenticator>,
}

impl KeyOrToken {
    /// API keys checked by `keys`, tokens by `tokens`.
    pub fn new(keys: Arc<dyn Authenticator>, tokens: Arc<dyn Authenticator>) -> Self {
        Self { keys, tokens }
    }
}

/// Whether `credential` has the shape of a JSON Web Token.
fn looks_like_jwt(credential: &str) -> bool {
    let parts: Vec<&str> = credential.split('.').collect();
    parts.len() == 3
        && parts.iter().take(2).all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        })
}

#[async_trait]
impl Authenticator for KeyOrToken {
    async fn authenticate(&self, credential: Credential<'_>) -> Result<Principal, AuthError> {
        match credential {
            Credential::Bearer(token) if looks_like_jwt(token) => {
                self.tokens.authenticate(credential).await
            }
            _ => self.keys.authenticate(credential).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An unsigned token of the given header and claims: the shape of a JWT,
    /// built here rather than written out.
    fn shaped_token(header: serde_json::Value, claims: serde_json::Value) -> String {
        use base64::Engine as _;
        let part = |value: serde_json::Value| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string())
        };
        format!("{}.{}.c2lnbmF0dXJl", part(header), part(claims))
    }

    fn now_secs() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default()
    }

    #[test]
    fn an_organisation_claim_is_read_as_its_id() {
        let id = Uuid::new_v4();
        assert_eq!(
            organization_of(&serde_json::json!(id.to_string())),
            Some(id)
        );
        assert_eq!(
            organization_of(&serde_json::json!(format!("org_{id}"))),
            Some(id)
        );
        assert_eq!(
            organization_of(&serde_json::json!([id.to_string()])),
            Some(id)
        );
        assert_eq!(organization_of(&serde_json::json!("acme")), None);
        assert_eq!(organization_of(&serde_json::json!(42)), None);
    }

    #[test]
    fn a_token_is_told_from_a_key_by_its_shape() {
        assert!(looks_like_jwt(&shaped_token(
            serde_json::json!({"alg": "RS256"}),
            serde_json::json!({"sub": "x"}),
        )));
        assert!(!looks_like_jwt("orch_live_0123456789abcdef"));
        assert!(!looks_like_jwt("key-alpha"));
        assert!(!looks_like_jwt("a.b"));
        assert!(!looks_like_jwt("a..c"));
        assert!(!looks_like_jwt("a b.c d.e"));
    }

    fn authenticator(organization_claim: Option<&str>) -> OidcAuthenticator {
        OidcAuthenticator::new(OidcConfig {
            issuer: "https://idp.example.com/realms/acme".into(),
            audience: "orcher".into(),
            organization_claim: organization_claim.map(str::to_string),
            scopes_claim: None,
            leeway_secs: 60,
        })
    }

    #[test]
    fn a_tokens_claims_describe_the_caller() {
        let org = Uuid::new_v4();
        let exp = now_secs() + 300;
        let principal = authenticator(Some("org_id"))
            .principal(&serde_json::json!({
                "sub": "u-1", "preferred_username": "ada", "org_id": org.to_string(), "exp": exp,
            }))
            .unwrap();
        assert_eq!(principal.subject, "u-1");
        assert_eq!(principal.name, "ada");
        assert_eq!(principal.organization_id, Some(org));
        assert_eq!(
            principal.valid_until,
            Some(UNIX_EPOCH + Duration::from_secs(exp))
        );
        assert!(!principal.can_act_for_any_organization());

        // Without the claim configured, no organisation whatever the token says.
        let principal = authenticator(None)
            .principal(&serde_json::json!({"sub": "u-1", "org_id": org.to_string()}))
            .unwrap();
        assert_eq!(principal.organization_id, None);

        // A configured claim that is not an organisation id is refused.
        assert!(authenticator(Some("org_id"))
            .principal(&serde_json::json!({"sub": "u-1", "org_id": "acme"}))
            .is_err());
        // And a token without a subject.
        assert!(authenticator(None)
            .principal(&serde_json::json!({"preferred_username": "ada"}))
            .is_err());
    }

    #[tokio::test]
    async fn a_token_signed_with_a_shared_secret_is_refused_before_any_key_is_fetched() {
        let token = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(Algorithm::HS256),
            &serde_json::json!({"sub": "x", "exp": now_secs() + 60}),
            &jsonwebtoken::EncodingKey::from_secret(b"guessable"),
        )
        .unwrap();
        let refused = authenticator(None)
            .authenticate(Credential::Bearer(&token))
            .await
            .unwrap_err();
        assert!(refused.to_string().contains("HS256"), "{refused}");
    }

    /// A provider that cannot be reached says nothing about the token, so the
    /// caller is told to try again, not that its token is bad; and the next
    /// token within [`MIN_REFETCH`] does not try the provider again.
    #[tokio::test]
    async fn without_the_providers_keys_a_caller_is_told_to_try_again() {
        // Nothing answers on this address.
        let unreachable = OidcAuthenticator::new(OidcConfig {
            issuer: "http://127.0.0.1:9/realms/none".into(),
            audience: "orcher".into(),
            organization_claim: None,
            scopes_claim: None,
            leeway_secs: 60,
        });
        let token = shaped_token(
            serde_json::json!({"alg": "RS256", "kid": "k1"}),
            serde_json::json!({"sub": "x"}),
        );
        let refused = unreachable
            .authenticate(Credential::Bearer(&token))
            .await
            .unwrap_err();
        assert!(matches!(refused, AuthError::Unavailable(_)), "{refused:?}");
        assert_eq!(refused.to_string(), AuthError::UNAVAILABLE);
        let attempted = unreachable.keys.read().await.attempted_at;
        assert!(matches!(
            unreachable.authenticate(Credential::Bearer(&token)).await,
            Err(AuthError::Unavailable(_))
        ));
        assert_eq!(
            unreachable.keys.read().await.attempted_at,
            attempted,
            "a failed fetch is not retried within MIN_REFETCH_WITHOUT_KEYS"
        );
        // Holding no keys, the provider is asked again after the shorter wait.
        unreachable.keys.write().await.attempted_at =
            Instant::now().checked_sub(MIN_REFETCH_WITHOUT_KEYS);
        let _ = unreachable.authenticate(Credential::Bearer(&token)).await;
        assert_ne!(unreachable.keys.read().await.attempted_at, attempted);
    }

    /// Holding keys, a failed fetch waits the full [`MIN_REFETCH`]: the held
    /// keys still serve every token signed with them.
    #[tokio::test]
    async fn holding_keys_a_failed_fetch_waits_the_full_interval() {
        let held = holding_the_test_key().await;
        let stale = Instant::now().checked_sub(MIN_REFETCH_WITHOUT_KEYS);
        held.keys.write().await.attempted_at = stale;
        let token = shaped_token(
            serde_json::json!({"alg": "EdDSA", "kid": "never"}),
            serde_json::json!({"sub": "x"}),
        );
        assert!(matches!(
            held.authenticate(Credential::Bearer(&token)).await,
            Err(AuthError::Unauthenticated(_))
        ));
        assert_eq!(
            held.keys.read().await.attempted_at,
            stale,
            "not asked again"
        );
    }

    /// A stand-in provider on a local port: it answers its discovery
    /// document and the test keys after `delay`, and counts the requests.
    async fn provider(delay: Duration) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::new(AtomicUsize::new(0));
        let (served, counted) = (issuer.clone(), asked.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let (issuer, asked) = (served.clone(), counted.clone());
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                    }
                    asked.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(delay).await;
                    let body = if String::from_utf8_lossy(&request).contains("openid-configuration") {
                        serde_json::json!({"issuer": issuer, "jwks_uri": format!("{issuer}/keys")})
                    } else {
                        serde_json::json!({"keys": [{
                            "kty": "OKP", "crv": "Ed25519", "x": TEST_PUBLIC_KEY_X,
                            "kid": "test", "alg": "EdDSA", "use": "sig",
                        }]})
                    }
                    .to_string();
                    let reply = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(reply.as_bytes()).await;
                });
            }
        });
        (issuer, asked)
    }

    fn trusting(issuer: &str) -> OidcAuthenticator {
        OidcAuthenticator::new(OidcConfig {
            issuer: issuer.into(),
            audience: "orcher".into(),
            organization_claim: None,
            scopes_claim: None,
            leeway_secs: 60,
        })
    }

    /// While the provider is slow to send its keys, a token signed with a key
    /// already held is still checked at once.
    #[tokio::test]
    async fn a_held_key_is_used_while_the_provider_is_slow() {
        let (issuer, asked) = provider(Duration::from_secs(60)).await;
        let held = Arc::new(trusting(&issuer));
        *held.keys.write().await = Keys {
            set: holding_the_test_key().await.keys.into_inner().set,
            attempted_at: Instant::now().checked_sub(MIN_REFETCH),
            failed: false,
        };
        let rotated = shaped_token(
            serde_json::json!({"alg": "EdDSA", "kid": "rotated"}),
            serde_json::json!({"sub": "x"}),
        );
        let fetching = {
            let held = held.clone();
            tokio::spawn(async move { held.authenticate(Credential::Bearer(&rotated)).await })
        };
        while asked.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let token = signed(serde_json::json!({"iss": issuer}));
        let checked = tokio::time::timeout(
            Duration::from_secs(2),
            held.authenticate(Credential::Bearer(&token)),
        )
        .await
        .expect("not waiting for the fetch");
        assert_eq!(checked.unwrap().subject, "u-1");
        assert!(!fetching.is_finished(), "the fetch is still under way");
        fetching.abort();
    }

    /// Tokens with a key not held, arriving together, share one fetch; and
    /// once it has run, more of them do not ask the provider again.
    #[tokio::test]
    async fn tokens_with_an_unknown_key_share_one_fetch() {
        let (issuer, asked) = provider(Duration::from_millis(300)).await;
        let authenticator = Arc::new(trusting(&issuer));
        let rotated = shaped_token(
            serde_json::json!({"alg": "EdDSA", "kid": "rotated"}),
            serde_json::json!({"sub": "x"}),
        );
        let checks: Vec<_> = (0..20)
            .map(|_| {
                let (authenticator, rotated) = (authenticator.clone(), rotated.clone());
                tokio::spawn(async move {
                    authenticator
                        .authenticate(Credential::Bearer(&rotated))
                        .await
                })
            })
            .collect();
        for check in checks {
            assert!(matches!(
                check.await.unwrap(),
                Err(AuthError::Unauthenticated(_))
            ));
        }
        // The discovery document and the keys, once.
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 2);
        for _ in 0..20 {
            let _ = authenticator
                .authenticate(Credential::Bearer(&rotated))
                .await;
        }
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 2);
        let token = signed(serde_json::json!({"iss": issuer}));
        assert!(authenticator
            .authenticate(Credential::Bearer(&token))
            .await
            .is_ok());
    }

    /// A good token that arrives while the keys are being fetched waits for
    /// that fetch, rather than being refused for a key not yet held.
    #[tokio::test]
    async fn a_token_arriving_during_a_fetch_waits_for_it() {
        let (issuer, _) = provider(Duration::from_millis(300)).await;
        let authenticator = Arc::new(trusting(&issuer));
        let token = signed(serde_json::json!({"iss": issuer}));
        let check = |after: u64| {
            let (a, t) = (authenticator.clone(), token.clone());
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(after)).await;
                a.authenticate(Credential::Bearer(&t))
                    .await
                    .map(|p| p.subject)
            })
        };
        let (first, second) = (check(0), check(150));
        let (first, second) = (first.await.unwrap(), second.await.unwrap());
        assert!(first.is_ok() && second.is_ok());
    }

    /// When the caller that started a fetch goes away before it ends, the
    /// next token is told to try again, not that its key is unknown.
    #[tokio::test]
    async fn a_fetch_its_caller_left_tells_the_next_token_to_try_again() {
        let (issuer, _) = provider(Duration::from_millis(300)).await;
        let authenticator = Arc::new(trusting(&issuer));
        let token = signed(serde_json::json!({"iss": issuer}));
        let _ = tokio::time::timeout(
            Duration::from_millis(100),
            authenticator.authenticate(Credential::Bearer(&token)),
        )
        .await;
        let next = authenticator
            .authenticate(Credential::Bearer(&token))
            .await
            .map(|p| p.subject);
        assert!(!matches!(next, Err(AuthError::Unauthenticated(_))));
    }

    /// With the provider's keys held, a key id it never published is a bad
    /// token, not a reason to try again.
    #[tokio::test]
    async fn a_key_the_provider_never_published_is_refused() {
        let token = shaped_token(
            serde_json::json!({"alg": "EdDSA", "kid": "never"}),
            serde_json::json!({"sub": "x"}),
        );
        assert!(matches!(
            holding_the_test_key()
                .await
                .authenticate(Credential::Bearer(&token))
                .await,
            Err(AuthError::Unauthenticated(_))
        ));
    }

    #[test]
    fn a_tokens_scopes_come_from_its_claim_when_one_is_configured() {
        use crate::auth::Scope;
        let with_claim = OidcAuthenticator::new(OidcConfig {
            scopes_claim: Some("scope".into()),
            ..authenticator(None).config
        });
        let principal = with_claim
            .principal(&serde_json::json!({"sub": "u", "scope": "openid workflows:read profile"}))
            .unwrap();
        assert!(principal.scopes.allows(Scope::WorkflowsRead));
        assert!(!principal.scopes.allows(Scope::WorkflowsWrite));
        let principal = with_claim
            .principal(&serde_json::json!({"sub": "u", "scope": ["workers:run"]}))
            .unwrap();
        assert_eq!(principal.scopes.names(), ["workers:run"]);
        // No claim: nothing.
        let principal = with_claim
            .principal(&serde_json::json!({"sub": "u"}))
            .unwrap();
        assert_eq!(principal.scopes, Scopes::none());
        // Not configured: everything, as before scopes.
        let principal = authenticator(None)
            .principal(&serde_json::json!({"sub": "u"}))
            .unwrap();
        assert_eq!(principal.scopes, Scopes::all());
    }

    /// A throwaway Ed25519 key, made for these tests and used nowhere else,
    /// and its public half as the provider would publish it.
    // As PKCS #8 DER.
    const TEST_SIGNING_KEY: &str =
        "MC4CAQAwBQYDK2VwBCIEIPLvBwY1R4xipyHqdFr0S7y9nPyyX01fykMHVeGqBdvK"; // gitleaks:allow
    const TEST_PUBLIC_KEY_X: &str = "ptmToIoANdyD7MNSVtc65eM98C3z3wYPgLFbXFlMx4s";

    /// A throwaway 2048-bit RSA key, made for these tests and used nowhere
    /// else, and its public modulus: RS256 is what most providers sign with.
    // As PKCS #1 DER.
    const TEST_RSA_SIGNING_KEY: &str = "MIIEowIBAAKCAQEA+XCXBRf54FomXy8bhN0sdRz8W0FtXj9aufRAn1SZBv5SrLg3mphga25fWjX/jMI66jJbu61NW4Yyf339deZU35N+okoxa3zjCXlLnOxa0ALZQiR54RRrMWZ9tZUfYarLJO7/VRrmPRPr8z8jj10qz1etvveClbcaUDY9E7J2yNurxrJ43i3tyA+vXnqwIJndQ7SusJWh1ihJhwdomudl9KML+aAqMQtgciDAr07AhOVNFhfDf93XrwONL7jD4/fLQoVOXaF2Y6uWnO6JinI7jfsY1fOQ+PAMGDewIt117nd3IqmZTVdNlaQG75at7D3EupNFzOxGegPnmg5AHn7+iQIDAQABAoIBAAVm8NOwFJNNSy4d4Q9cPY2TwSC2JrOMf7SDRlsCWVtov/We+mVODi3ayBSLaCtuPBm9BCDpEex82DR2pWSbm77z0iGa+xMEM2PjIptqwFS88GOZp/domncJbIjgNTvHl9AG9QoCI8uy1hYAig6ddUM5ojj+jJoddbkYU55M69GnFVE6vYBkRSMur3CdrLV0daY0yDtJNclYLEx+mqafYqqXHWJBiweMeR+XmqZ2DK2Ig3RLKulzVA0L5xIbkQQOOynZ+yUJwcsREqsmc1fahvOYVkdiLeY5uR5NS/5eCTpyTwpf/j8NPDhfY4jFjOuBzQuql3V0YYSxac2tDCuc8TkCgYEA/PpvlBjmW0WfUkG1y2URu0kIlaYvSCRuxggiRpoFHHHQA5Bd9DakKs9eulApIkTFbFx5CWM+lyoJtCsfjrqp4TRnFsrZpPRHB60nquh/jnP4hfxouvnznGHuxDaidPp7AE2KkJJPSGTXj2khPZlPdu60hAP9yZTEta1TEpkKikcCgYEA/GtVhRewJkSqVFcghWplizFtAsh8hblOrk1umxvP5dU7K0Z2C3SKcKn2Kss9lPJaI29v+ZwJo0roB8qGm46vkr4wjhXstBE0oO7agC+eevANieHBrSkE+Mk1Y4GRiELUZSdNVhmEPmCbLv0vRZEWXaT5+D9H5PQb/oEUTnglyK8CgYBzb4+Uo5wRz/44WbWr3y2tKVFagB+ZKs7FXJbPYp6scR67UZgdxQU6Z6/REp0CfyEbJkMwznGUJuGQrhDTX0f/dJsJ4nxX8gOrdA7ixP7XsQGZmijsEPxhwqpiLJALEvUnmTp+Z9T3stROI2nAowGIwrnqd6vJ3TG5uSJsHRubJwKBgQDizHohxL/0EnxMnaBN3+RvJbDB8GvaJz8n49D+swWgh2/LmVrVPhhp1HynxMeHPh55elZNG8OZIePLpFBAEvt0SUkNUWvF+zOjahmPVbn60hgIDH1d3d5mvzsmNjQSD6IRZTfapcCp31lv5fOEeTF0YJhtUkaB1EgW69nYC6I/ZwKBgClCo9OBSThS0e1Wqie9KGKXpBB6lfrkUufVjPfF2Eepz961W6pMbU5P+Ahr42XKhAUTyjjcCV+cMC7XBWBQNL7vtGX95MzeSpSB+APTwC+QxqYchd13zoxi+plB+T1OOp6QWvIamlSbJUe8Uq1AclHZ/iBHJ7h7zGXofysdJQBk"; // gitleaks:allow
    const TEST_RSA_MODULUS: &str = "-XCXBRf54FomXy8bhN0sdRz8W0FtXj9aufRAn1SZBv5SrLg3mphga25fWjX_jMI66jJbu61NW4Yyf339deZU35N-okoxa3zjCXlLnOxa0ALZQiR54RRrMWZ9tZUfYarLJO7_VRrmPRPr8z8jj10qz1etvveClbcaUDY9E7J2yNurxrJ43i3tyA-vXnqwIJndQ7SusJWh1ihJhwdomudl9KML-aAqMQtgciDAr07AhOVNFhfDf93XrwONL7jD4_fLQoVOXaF2Y6uWnO6JinI7jfsY1fOQ-PAMGDewIt117nd3IqmZTVdNlaQG75at7D3EupNFzOxGegPnmg5AHn7-iQ";

    fn der(base64: &str) -> Vec<u8> {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD
            .decode(base64)
            .unwrap()
    }

    /// An authenticator holding the test key, as if fetched from the
    /// provider just now.
    async fn holding_the_test_key() -> OidcAuthenticator {
        let authenticator = authenticator(None);
        let set: JwkSet = serde_json::from_value(serde_json::json!({"keys": [{
            "kty": "OKP", "crv": "Ed25519", "x": TEST_PUBLIC_KEY_X,
            "kid": "test", "alg": "EdDSA", "use": "sig",
        }, {
            "kty": "RSA", "n": TEST_RSA_MODULUS, "e": "AQAB",
            "kid": "test-rsa", "alg": "RS256", "use": "sig",
        }]}))
        .unwrap();
        *authenticator.keys.write().await = Keys {
            set: Some(set),
            attempted_at: Some(Instant::now()),
            failed: false,
        };
        authenticator
    }

    /// A token the provider signed with its Ed25519 key, with `extra` claims
    /// beside valid ones.
    fn signed(extra: serde_json::Value) -> String {
        let mut header = jsonwebtoken::Header::new(Algorithm::EdDSA);
        header.kid = Some("test".into());
        let key = jsonwebtoken::EncodingKey::from_ed_der(&der(TEST_SIGNING_KEY));
        signed_with(&header, &key, extra)
    }

    fn signed_with(
        header: &jsonwebtoken::Header,
        key: &jsonwebtoken::EncodingKey,
        extra: serde_json::Value,
    ) -> String {
        let mut claims = serde_json::json!({
            "sub": "u-1",
            "iss": "https://idp.example.com/realms/acme",
            "aud": "orcher",
            "exp": now_secs() + 300,
        });
        claims
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        jsonwebtoken::encode(header, &claims, key).unwrap()
    }

    /// A not-before the token cannot be checked against is refused, not
    /// skipped as if the token had none: a signed token whose `nbf` is not a
    /// number must not pass before its time.
    #[tokio::test]
    async fn a_token_is_used_only_from_its_not_before() {
        let authenticator = holding_the_test_key().await;
        let accepted = |extra| {
            let token = signed(extra);
            let authenticator = &authenticator;
            async move {
                authenticator
                    .authenticate(Credential::Bearer(&token))
                    .await
                    .map(|p| p.subject)
            }
        };
        assert_eq!(accepted(serde_json::json!({})).await.unwrap(), "u-1");
        assert_eq!(
            accepted(serde_json::json!({"nbf": now_secs() - 60}))
                .await
                .unwrap(),
            "u-1"
        );
        let later = now_secs() + 3600;
        assert!(accepted(serde_json::json!({"nbf": later})).await.is_err());
        assert!(
            accepted(serde_json::json!({"nbf": later.to_string()}))
                .await
                .is_err(),
            "a not-before as a string is refused"
        );
        assert!(
            accepted(serde_json::json!({"exp": (now_secs() + 300).to_string()}))
                .await
                .is_err()
        );
    }

    /// A token signed RS256, as most providers sign, is accepted, and one
    /// whose signature does not match is refused.
    #[tokio::test]
    async fn an_rs256_token_is_verified() {
        let authenticator = holding_the_test_key().await;
        let mut header = jsonwebtoken::Header::new(Algorithm::RS256);
        header.kid = Some("test-rsa".into());
        let key = jsonwebtoken::EncodingKey::from_rsa_der(&der(TEST_RSA_SIGNING_KEY));
        let token = signed_with(&header, &key, serde_json::json!({}));
        let principal = authenticator
            .authenticate(Credential::Bearer(&token))
            .await
            .unwrap();
        assert_eq!(principal.subject, "u-1");

        // The same token with another subject, under the original signature.
        let other = signed_with(&header, &key, serde_json::json!({"sub": "u-2"}));
        let mut parts: Vec<&str> = token.split('.').collect();
        parts[1] = other.split('.').nth(1).unwrap();
        assert!(authenticator
            .authenticate(Credential::Bearer(&parts.join(".")))
            .await
            .is_err());
    }
}
