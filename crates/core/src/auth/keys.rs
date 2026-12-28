//! Issuing, listing and revoking the API keys the engine stores.
//!
//! [`ApiKeyAuthenticator`](super::ApiKeyAuthenticator) reads the `api_keys`
//! table; this writes it. A key is `orch_` and 32 random characters; the
//! table holds its SHA-256 and its first characters, never the key, so the
//! key is seen once, when it is issued.
//!
//! Keys are managed within one organisation, or within none on a
//! single-tenant deployment: a caller sees and revokes only the keys of the
//! organisation it acts for. Keys that may act for any organisation are
//! platform credentials, issued by whoever runs the deployment, and are
//! neither listed nor revocable here.
//!
//! A revoked key is refused at once on every node: revoking publishes the
//! key's id on [`REVOKED_CHANNEL`], and each engine forgets what it
//! remembered about the key ([`follow_revocations`]).

use super::{CachedAuthenticator, Scopes};
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::sync::Arc;
use tracing::{info, warn};
use uuid::Uuid;

/// The Postgres notification channel a revoked key's id is published on.
pub const REVOKED_CHANNEL: &str = "orcher_api_key_revoked";

/// What every issued key starts with, so a key is recognisable as one (in a
/// log, or by a secret scanner) without being looked up.
pub const KEY_PREFIX: &str = "orch_";

/// Random characters after [`KEY_PREFIX`]: 32 base-36 characters, about 165
/// bits.
const RANDOM_CHARS: usize = 32;

/// Characters of a key kept in the table to tell keys apart in a listing.
const SHOWN_CHARS: usize = 12;

/// A key as listed: everything but the key itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct ApiKeyInfo {
    /// The key's id; its principal's subject is `key_<id>`.
    pub id: Uuid,
    /// What the key is for.
    pub name: String,
    /// More about what the key is for.
    pub description: Option<String>,
    /// The key's first characters, to tell it apart from others.
    pub key_prefix: String,
    /// The organisation the key acts for; `None` on a single-tenant
    /// deployment.
    pub organization_id: Option<Uuid>,
    /// The scopes the key grants; `None` for a key issued before keys had
    /// scopes, which grants every scope.
    pub scopes: Option<Vec<String>>,
    /// Who issued the key; `None` for a key issued before this was recorded.
    pub created_by: Option<String>,
    /// When the key was issued.
    pub created_at: DateTime<Utc>,
    /// When the key stops being accepted; never, when `None`.
    pub expires_at: Option<DateTime<Utc>>,
    /// When the key was last accepted, roughly.
    pub last_used_at: Option<DateTime<Utc>>,
    /// When the key was revoked; a revoked key is refused.
    pub revoked_at: Option<DateTime<Utc>>,
    /// Who revoked the key.
    pub revoked_by: Option<String>,
}

/// A key just issued: the key itself, shown this once, and its listing.
#[derive(Debug, Clone)]
pub struct IssuedKey {
    /// The key itself. It is not stored, so this is the only time it is seen.
    pub key: String,
    /// The key as it is listed.
    pub info: ApiKeyInfo,
}

/// What to issue.
#[derive(Debug, Clone)]
pub struct NewKey {
    /// What the key is for.
    pub name: String,
    /// More about what the key is for.
    pub description: Option<String>,
    /// The organisation the key acts for; `None` on a single-tenant
    /// deployment.
    pub organization_id: Option<Uuid>,
    /// What the key may do.
    pub scopes: Scopes,
    /// When the key stops being accepted; never, when `None`.
    pub expires_at: Option<DateTime<Utc>>,
    /// Who asked for it: the issuing caller's subject.
    pub created_by: String,
}

const COLUMNS: &str = "id, name, description, key_prefix, organization_id, scopes, created_by, \
                       created_at, expires_at, last_used_at, revoked_at, revoked_by";

/// The `api_keys` table, as one organisation's keys.
#[derive(Clone)]
pub struct ApiKeyStore {
    pool: sqlx::PgPool,
}

impl ApiKeyStore {
    /// The keys in the database `pool` connects to.
    pub fn new(pool: sqlx::PgPool) -> Self {
        Self { pool }
    }

    /// A new random key, in the form the engine issues.
    pub fn generate() -> String {
        use rand::Rng;
        const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
        let mut rng = rand::rngs::OsRng;
        let random: String = (0..RANDOM_CHARS)
            .map(|_| ALPHABET[rng.gen_range(0..ALPHABET.len())] as char)
            .collect();
        format!("{KEY_PREFIX}{random}")
    }

    /// Issue a key.
    pub async fn issue(&self, new: NewKey) -> Result<IssuedKey, sqlx::Error> {
        let key = Self::generate();
        let info = sqlx::query_as::<_, ApiKeyInfo>(sqlx::AssertSqlSafe(format!(
            "INSERT INTO api_keys (name, description, organization_id, key_prefix, key_hash, \
                                   scopes, created_by, expires_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
             RETURNING {COLUMNS}"
        )))
        .bind(&new.name)
        .bind(&new.description)
        .bind(new.organization_id)
        .bind(&key[..SHOWN_CHARS])
        .bind(super::ApiKeyAuthenticator::hash_key(&key))
        .bind(new.scopes.names())
        .bind(&new.created_by)
        .bind(new.expires_at)
        .fetch_one(&self.pool)
        .await?;
        info!(key = %info.id, prefix = %info.key_prefix, organization = ?info.organization_id,
              created_by = %new.created_by, "API key issued");
        Ok(IssuedKey { key, info })
    }

    /// The organisation's keys, newest first, revoked ones included.
    pub async fn list(
        &self,
        organization_id: Option<Uuid>,
    ) -> Result<Vec<ApiKeyInfo>, sqlx::Error> {
        sqlx::query_as::<_, ApiKeyInfo>(sqlx::AssertSqlSafe(format!(
            "SELECT {COLUMNS} FROM api_keys \
             WHERE organization_id IS NOT DISTINCT FROM $1 AND NOT can_delegate_organization \
             ORDER BY created_at DESC, id"
        )))
        .bind(organization_id)
        .fetch_all(&self.pool)
        .await
    }

    /// One of the organisation's keys.
    pub async fn get(
        &self,
        organization_id: Option<Uuid>,
        id: Uuid,
    ) -> Result<Option<ApiKeyInfo>, sqlx::Error> {
        sqlx::query_as::<_, ApiKeyInfo>(sqlx::AssertSqlSafe(format!(
            "SELECT {COLUMNS} FROM api_keys \
             WHERE id = $1 AND organization_id IS NOT DISTINCT FROM $2 \
               AND NOT can_delegate_organization"
        )))
        .bind(id)
        .bind(organization_id)
        .fetch_optional(&self.pool)
        .await
    }

    /// Revoke one of the organisation's keys, and tell every engine to stop
    /// accepting it. Revoking a revoked key changes nothing and answers the
    /// key as it is; `None` if the organisation has no such key.
    pub async fn revoke(
        &self,
        organization_id: Option<Uuid>,
        id: Uuid,
        revoked_by: &str,
    ) -> Result<Option<ApiKeyInfo>, sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        let revoked = sqlx::query_as::<_, ApiKeyInfo>(sqlx::AssertSqlSafe(format!(
            "UPDATE api_keys SET revoked_at = NOW(), revoked_by = $3 \
             WHERE id = $1 AND organization_id IS NOT DISTINCT FROM $2 \
               AND NOT can_delegate_organization AND revoked_at IS NULL \
             RETURNING {COLUMNS}"
        )))
        .bind(id)
        .bind(organization_id)
        .bind(revoked_by)
        .fetch_optional(&mut *tx)
        .await?;
        if revoked.is_none() {
            tx.rollback().await?;
            return self.get(organization_id, id).await;
        }
        // Delivered when the transaction commits, so no engine forgets the
        // key before the row says it is revoked.
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(REVOKED_CHANNEL)
            .bind(id.to_string())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        info!(key = %id, revoked_by, "API key revoked");
        Ok(revoked)
    }
}

/// How often the revocation feed shows it still hears.
const FEED_CHECK_EVERY: std::time::Duration = std::time::Duration::from_secs(5);

/// Forget what `cache` remembers about each key revoked anywhere, as the
/// revocation is published. Runs until the process ends.
///
/// Remembered keys are trusted only while the feed is shown to work: every
/// [`FEED_CHECK_EVERY`] it sends itself a notification on a channel of its
/// own, over another connection, and expects to hear it. Until it does, and
/// whenever one is not heard within
/// [`PROBE_TIMEOUT`](orcher_storage::notifications::PROBE_TIMEOUT), or the
/// connection is lost, the cache forgets every key and asks the database
/// about each request ([`CachedAuthenticator::distrust`]): a revocation may
/// have been missed meanwhile.
///
/// The cache is distrusted before this returns, so nothing is answered from
/// memory before the feed is heard.
pub fn follow_revocations(
    pool: sqlx::PgPool,
    cache: Arc<CachedAuthenticator>,
) -> tokio::task::JoinHandle<()> {
    cache.distrust();
    tokio::spawn(feed_revocations(pool, cache))
}

async fn feed_revocations(pool: sqlx::PgPool, cache: Arc<CachedAuthenticator>) {
    use orcher_storage::notifications::{
        probe_channel, send_probe, CONNECT_DIRECTLY, PROBE_TIMEOUT,
    };
    use tokio::time::{sleep_until, Instant};

    let probe = probe_channel();
    loop {
        let listener = async {
            let mut listener = orcher_storage::notifications::listen_on(&pool).await?;
            // A lost connection is reported as `None` at once, and connected
            // again by the next read: reconnecting inside the read could be
            // cut short by the select below, and the `None` lost with it.
            listener.eager_reconnect(false);
            listener
                .listen_all([REVOKED_CHANNEL, probe.as_str()])
                .await?;
            Ok::<_, sqlx::Error>(listener)
        };
        let mut listener = match listener.await {
            Ok(listener) => listener,
            Err(e) => {
                cache.distrust();
                warn!(error = %e, "Cannot follow API key revocations; retrying");
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                continue;
            }
        };
        // When the next check is sent, and when the one sent is overdue.
        let mut next_check = Instant::now();
        let mut overdue: Option<Instant> = None;
        let mut warned = false;
        loop {
            let wake = overdue.map_or(next_check, |at| at.min(next_check));
            tokio::select! {
                received = listener.try_recv() => match received {
                    Ok(Some(notification)) if notification.channel() == probe => {
                        overdue = None;
                        if !cache.is_trusted() {
                            info!("Following API key revocations");
                        }
                        warned = false;
                        cache.trust();
                    }
                    Ok(Some(notification)) => match notification.payload().parse::<Uuid>() {
                        Ok(id) => cache.invalidate_subject(&format!("key_{id}")),
                        Err(_) => warn!(
                            payload = notification.payload(),
                            "Unreadable API key revocation"
                        ),
                    },
                    // The connection closed. The next call connects again
                    // and listens again; anything sent meanwhile is missed.
                    Ok(None) => {
                        cache.distrust();
                        overdue = None;
                        next_check = Instant::now();
                    }
                    Err(e) => {
                        cache.distrust();
                        warn!(error = %e, "Lost the API key revocation feed; reconnecting");
                        break;
                    }
                },
                () = sleep_until(wake) => {
                    let now = Instant::now();
                    if overdue.is_some_and(|at| at <= now) {
                        overdue = None;
                        if cache.is_trusted() || !warned {
                            warn!(
                                "API key revocations are not being heard, so every request \
                                 is checked against the database until they are; {CONNECT_DIRECTLY}"
                            );
                            warned = true;
                        }
                        cache.distrust();
                    }
                    if next_check <= now {
                        next_check = now + FEED_CHECK_EVERY;
                        overdue.get_or_insert(now + PROBE_TIMEOUT);
                        // Sent beside this loop, never in it: waiting for a
                        // busy pool here would stop revocations being read.
                        let (pool, probe, cache) = (pool.clone(), probe.clone(), cache.clone());
                        tokio::spawn(async move {
                            if let Err(e) = send_probe(&pool, &probe).await {
                                cache.distrust();
                                warn!(error = %e, "Cannot check the API key revocation feed");
                            }
                        });
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_recognisable_and_random() {
        let (a, b) = (ApiKeyStore::generate(), ApiKeyStore::generate());
        assert_ne!(a, b);
        for key in [a, b] {
            assert!(key.starts_with(KEY_PREFIX), "{key}");
            assert_eq!(key.len(), KEY_PREFIX.len() + RANDOM_CHARS);
            assert!(key[KEY_PREFIX.len()..]
                .bytes()
                .all(|c| c.is_ascii_digit() || c.is_ascii_lowercase()));
        }
    }

    /// Issue, list, revoke against a real database: a key is listed only to
    /// its own organisation, revoking it is idempotent, and a revoked key is
    /// refused.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn keys_are_issued_listed_and_revoked_within_their_organisation() {
        use super::super::{ApiKeyAuthenticator, Authenticator, Credential};
        let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        let store = ApiKeyStore::new(pool.clone());
        let (scopes, _) = Scopes::parse(["workflows:read"]);
        let issued = store
            .issue(NewKey {
                name: "keys test".into(),
                description: None,
                organization_id: None,
                scopes,
                expires_at: None,
                created_by: "test".into(),
            })
            .await
            .unwrap();
        assert_eq!(issued.info.key_prefix, issued.key[..SHOWN_CHARS]);
        assert_eq!(issued.info.scopes, Some(vec!["workflows:read".to_string()]));

        let keys = ApiKeyAuthenticator::new(pool.clone());
        let principal = keys
            .authenticate(Credential::Bearer(&issued.key))
            .await
            .unwrap();
        assert_eq!(principal.subject, format!("key_{}", issued.info.id));

        assert!(store
            .list(None)
            .await
            .unwrap()
            .iter()
            .any(|k| k.id == issued.info.id));
        let elsewhere = Some(Uuid::new_v4());
        assert!(store
            .get(elsewhere, issued.info.id)
            .await
            .unwrap()
            .is_none());
        assert!(store
            .revoke(elsewhere, issued.info.id, "test")
            .await
            .unwrap()
            .is_none());

        let revoked = store
            .revoke(None, issued.info.id, "test")
            .await
            .unwrap()
            .unwrap();
        assert!(revoked.revoked_at.is_some());
        let again = store
            .revoke(None, issued.info.id, "other")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(again.revoked_at, revoked.revoked_at);
        assert_eq!(again.revoked_by.as_deref(), Some("test"));
        assert!(keys
            .authenticate(Credential::Bearer(&issued.key))
            .await
            .is_err());

        sqlx::query("DELETE FROM api_keys WHERE id = $1")
            .bind(issued.info.id)
            .execute(&pool)
            .await
            .unwrap();
    }

    /// A remembered key is refused once revoked, also when the revocation was
    /// sent while the feed's connection was lost: on losing it, every key is
    /// forgotten and checked against the database until the feed is heard
    /// again.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn a_revocation_sent_while_the_feed_is_down_is_not_missed() {
        use super::super::{ApiKeyAuthenticator, Authenticator, Credential};
        use std::time::Duration;
        let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        let store = ApiKeyStore::new(pool.clone());
        let issue = || async {
            store
                .issue(NewKey {
                    name: "feed test".into(),
                    description: None,
                    organization_id: None,
                    scopes: Scopes::parse(["workflows:read"]).0,
                    expires_at: None,
                    created_by: "test".into(),
                })
                .await
                .unwrap()
        };
        let (first, second) = (issue().await, issue().await);
        let cache = Arc::new(CachedAuthenticator::new(Arc::new(
            ApiKeyAuthenticator::new(pool.clone()),
        )));
        follow_revocations(pool.clone(), cache.clone());
        let until = |what: &'static str, done: Box<dyn Fn() -> bool>| async move {
            for _ in 0..100 {
                if done() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            panic!("{what}");
        };
        let watched = cache.clone();
        until("the feed is heard", Box::new(move || watched.is_trusted())).await;

        // Remembered, then revoked while the feed hears: refused at once.
        let accepted = |key: String| {
            let cache = cache.clone();
            async move { cache.authenticate(Credential::Bearer(&key)).await.is_ok() }
        };
        assert!(accepted(first.key.clone()).await);
        assert!(accepted(second.key.clone()).await);
        store.revoke(None, first.info.id, "test").await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!accepted(first.key.clone()).await, "refused once revoked");

        // The feed's connection is cut, and the key revoked before it is back.
        let cut: Vec<bool> = sqlx::query_scalar(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE datname = current_database() AND query LIKE 'LISTEN%' \
               AND pid <> pg_backend_pid()",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert!(cut.contains(&true), "the feed's connection was cut");
        store.revoke(None, second.info.id, "test").await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !accepted(second.key.clone()).await,
            "a revocation sent while the feed was down is not missed"
        );
        let watched = cache.clone();
        until(
            "the feed is heard again",
            Box::new(move || watched.is_trusted()),
        )
        .await;

        sqlx::query("DELETE FROM api_keys WHERE id = ANY($1)")
            .bind(vec![first.info.id, second.info.id])
            .execute(&pool)
            .await
            .unwrap();
    }

    /// A revocation is heard at once while the pool is busy: waiting for a
    /// connection to check the feed does not stop the feed being read.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn a_revocation_is_heard_while_the_pool_is_busy() {
        use super::super::ApiKeyAuthenticator;
        use std::time::Duration;
        let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let other = sqlx::PgPool::connect(&url).await.unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(30))
            .connect(&url)
            .await
            .unwrap();
        let issued = ApiKeyStore::new(other.clone())
            .issue(NewKey {
                name: "busy pool test".into(),
                description: None,
                organization_id: None,
                scopes: Scopes::parse(["workflows:read"]).0,
                expires_at: None,
                created_by: "test".into(),
            })
            .await
            .unwrap();
        let cache = Arc::new(CachedAuthenticator::new(Arc::new(
            ApiKeyAuthenticator::new(pool.clone()),
        )));
        follow_revocations(pool.clone(), cache.clone());
        for _ in 0..100 {
            if cache.is_trusted() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(cache.is_trusted(), "the feed is heard");
        use super::super::{Authenticator, Credential};
        cache
            .authenticate(Credential::Bearer(&issued.key))
            .await
            .unwrap();
        assert!(cache.remembers(&issued.key).await);

        // Every connection the pool may open is taken.
        let mut held = Vec::new();
        while let Ok(Ok(conn)) =
            tokio::time::timeout(Duration::from_millis(300), pool.acquire()).await
        {
            held.push(conn);
        }
        // Past the next check, which now waits for a connection.
        tokio::time::sleep(Duration::from_secs(6)).await;
        ApiKeyStore::new(other.clone())
            .revoke(None, issued.info.id, "test")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !cache.remembers(&issued.key).await,
            "the revoked key is forgotten while the pool is busy"
        );
        drop(held);
        sqlx::query("DELETE FROM api_keys WHERE id = $1")
            .bind(issued.info.id)
            .execute(&other)
            .await
            .unwrap();
    }
}
