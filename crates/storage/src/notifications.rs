//! Whether a database connection hears `NOTIFY`.
//!
//! Engines tell each other about changes with `LISTEN`/`NOTIFY`: new work,
//! cache invalidations, schedule changes, a revoked API key. A listener holds
//! one connection and hears what is sent to it. A connection pooler in
//! transaction mode (PgBouncer's `pool_mode = transaction`, for one) hands
//! each statement to whichever server connection is free, so a `LISTEN` is
//! made on a connection the listener does not keep, and nothing comes back.
//! Everything still runs, only nothing is heard: the failure is silent.
//!
//! [`probe`] proves a listener hears: it listens on a channel of its own,
//! sends one notification on it from another connection, and waits for it.

use std::time::Duration;

use sqlx::postgres::PgListener;
use sqlx::PgPool;
use uuid::Uuid;

/// How long a probe waits for its notification. A notification on a working
/// connection comes back in milliseconds.
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// What to do about a connection that does not hear, as the engine says it.
pub const CONNECT_DIRECTLY: &str = "connect the engine to PostgreSQL directly, or through a \
     pooler in session mode: a pooler in transaction mode does not deliver notifications";

/// A channel no other listener uses, for one probe.
pub fn probe_channel() -> String {
    format!("orcher_probe_{}", Uuid::new_v4().simple())
}

/// Send a notification on `channel` from a connection of `pool`, so a
/// listener on `channel` can show that it hears.
pub async fn send_probe(pool: &PgPool, channel: &str) -> sqlx::Result<()> {
    sqlx::query("SELECT pg_notify($1, '')")
        .bind(channel)
        .execute(pool)
        .await
        .map(|_| ())
}

/// Whether `listener` hears a notification sent on `channel` from another of
/// `pool`'s connections within [`PROBE_TIMEOUT`]. `listener` stops listening
/// on `channel` afterwards; whatever else it heard meanwhile is lost, so
/// probe a listener before it listens on anything else.
pub async fn probe(listener: &mut PgListener, pool: &PgPool) -> sqlx::Result<bool> {
    let channel = probe_channel();
    listener.listen(&channel).await?;
    send_probe(pool, &channel).await?;
    let heard = tokio::time::timeout(PROBE_TIMEOUT, async {
        loop {
            match listener.try_recv().await? {
                Some(notification) if notification.channel() == channel => return Ok(true),
                Some(_) => continue,
                // The connection closed: what it listened to is gone.
                None => return Ok(false),
            }
        }
    })
    .await
    .unwrap_or(Ok(false));
    let _ = listener.unlisten(&channel).await;
    heard
}

/// Refuse a database whose connections do not hear notifications. `label`
/// names it in the error (never its URL, which carries credentials).
pub async fn ensure_notifications_heard(label: &str, pool: &PgPool) -> Result<(), String> {
    let mut listener = PgListener::connect_with(pool)
        .await
        .map_err(|e| format!("{label}: cannot open a connection to listen on: {e}"))?;
    match probe(&mut listener, pool).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(format!(
            "{label} does not deliver notifications to a listening connection, so engines \
             would not hear each other's changes; {CONNECT_DIRECTLY}"
        )),
        // Behind a pooler in transaction mode the probe's notification can
        // land on the connection that sent it, which then fails.
        Err(e) => Err(format!(
            "{label}: checking that it delivers notifications failed ({e}); if the engine \
             connects through a connection pooler, {CONNECT_DIRECTLY}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A direct connection hears its probe.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn a_direct_connection_hears_notifications() {
        let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let pool = PgPool::connect(&url).await.unwrap();
        ensure_notifications_heard("database", &pool).await.unwrap();
    }
}
