//! Whether an engine's pools fit the database server's connection limit.
//!
//! An engine's pool may open `ORCHER_PG_MAX_CONNECTIONS` connections (80 by
//! default), and every engine on a server opens its own. Two engines at the
//! default need 160, against PostgreSQL's default `max_connections` of 100,
//! and a rolling restart has the old and the new process at once. Past the
//! limit the server refuses new connections ("sorry, too many clients
//! already"), and the pool retries them without a word until its acquire
//! timeout: requests waited 30 seconds, stops waited on them, and the log
//! said only "pool timed out while waiting for an open connection", never
//! why. So the limit is read at start, against what is in use there already,
//! and watched afterwards, and said in so many words when it is reached.

use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgConnection};
use sqlx::{Connection, PgPool};
use tracing::{info, warn};

/// How often a database's connections are counted.
pub const COUNT_EVERY: Duration = Duration::from_secs(10);

/// How often, at most, a database at its limit is reported.
pub const REPORT_AT_MOST_EVERY: Duration = Duration::from_secs(60);

/// A server's connection limit and what is in use, as read at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Connections {
    /// Connections from clients, this engine's included.
    pub in_use: i64,
    /// Connections the server allows ordinary roles: `max_connections` less
    /// the slots it keeps for superusers and reserved roles.
    pub allowed: i64,
}

impl Connections {
    /// Whether the server is at its limit, or one connection short of it:
    /// then the next connection a pool opens may be refused.
    pub fn at_limit(&self) -> bool {
        self.in_use + 1 >= self.allowed
    }

    /// Whether `more` connections could still be opened.
    pub fn room_for(&self, more: i64) -> bool {
        self.in_use + more <= self.allowed
    }
}

const COUNT: &str = "SELECT \
     (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'), \
     current_setting('max_connections')::int8 \
     - current_setting('superuser_reserved_connections')::int8 \
     - COALESCE(current_setting('reserved_connections', true)::int8, 0)";

/// Read the server's limit and what is in use on `connection`.
pub async fn count(connection: &mut PgConnection) -> Result<Connections, sqlx::Error> {
    let (in_use, allowed): (i64, i64) = sqlx::query_as(COUNT).fetch_one(connection).await?;
    Ok(Connections { in_use, allowed })
}

/// At start, say whether `pool`, which may grow to `max_connections`, fits
/// what the server `label` names has left. A warning only: an engine whose
/// pool never fills works, and the next one started may be what does not fit.
pub async fn check_at_start(label: &str, pool: &PgPool, max_connections: u32) {
    let mut connection = match pool.acquire().await {
        Ok(connection) => connection,
        Err(_) => return,
    };
    let Ok(connections) = count(&mut connection).await else {
        return;
    };
    // This engine's open connections are counted in use already.
    let open = i64::from(pool.size());
    let more = i64::from(max_connections) - open;
    if connections.room_for(more) {
        info!(
            database = label,
            pool_max = max_connections,
            in_use = connections.in_use,
            allowed = connections.allowed,
            "the database server has room for this engine's pool"
        );
    } else {
        warn!(
            database = label,
            pool_max = max_connections,
            in_use = connections.in_use,
            allowed = connections.allowed,
            "this engine's pool may open {max_connections} connections, but the database server \
             allows {} and {} are in use, this engine's {open} among them: once it is full, new \
             connections are refused and requests wait for the pool's timeout. Every engine on \
             the server (and, while one restarts, its old process too) must fit: lower \
             ORCHER_PG_MAX_CONNECTIONS, raise the server's max_connections, or put PgBouncer in \
             front",
            connections.allowed,
            connections.in_use
        );
    }
}

/// Count the connections of the server `label` names every [`COUNT_EVERY`],
/// on a connection of its own, and warn, at most every
/// [`REPORT_AT_MOST_EVERY`], while it is at its limit.
pub fn watch(label: String, options: PgConnectOptions) {
    tokio::spawn(async move {
        let mut every = tokio::time::interval(COUNT_EVERY);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut connection: Option<PgConnection> = None;
        let mut reported: Option<tokio::time::Instant> = None;
        loop {
            every.tick().await;
            if connection.is_none() {
                // Opened while there is room, and kept: the count is most
                // needed when no new connection is let in.
                connection = PgConnection::connect_with(&options).await.ok();
            }
            let Some(open) = connection.as_mut() else {
                continue;
            };
            let counted = tokio::time::timeout(Duration::from_secs(2), count(open)).await;
            let Ok(Ok(connections)) = counted else {
                connection = None;
                continue;
            };
            if !connections.at_limit() {
                continue;
            }
            if reported.is_some_and(|at| at.elapsed() < REPORT_AT_MOST_EVERY) {
                continue;
            }
            reported = Some(tokio::time::Instant::now());
            warn!(
                database = %label,
                in_use = connections.in_use,
                allowed = connections.allowed,
                "the database server is at its connection limit ({} in use, {} allowed): \
                 new connections are refused (\"too many clients\"), and requests wait for a pool \
                 connection until the pool's timeout. Lower ORCHER_PG_MAX_CONNECTIONS on the \
                 engines, raise the server's max_connections, or put PgBouncer in front",
                connections.in_use,
                connections.allowed
            );
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_server_one_short_of_its_limit_is_at_it() {
        let at = |in_use| Connections {
            in_use,
            allowed: 97,
        };
        assert!(!at(90).at_limit());
        assert!(at(96).at_limit());
        assert!(at(97).at_limit());
    }

    #[test]
    fn two_default_pools_do_not_fit_a_default_server() {
        // One engine at its default 80 open, the second starting.
        let server = Connections {
            in_use: 80,
            allowed: 97,
        };
        assert!(!server.room_for(80));
        assert!(server.room_for(17));
    }

    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn the_limit_and_what_is_in_use_are_read() {
        let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let mut connection = PgConnection::connect(&url).await.unwrap();
        let connections = count(&mut connection).await.unwrap();
        assert!(
            connections.in_use >= 1,
            "this one at least: {connections:?}"
        );
        assert!(connections.allowed > connections.in_use, "{connections:?}");
    }
}
