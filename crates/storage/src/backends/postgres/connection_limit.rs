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
//! why. So each server's connections are counted while the engine runs, and
//! its limit said in so many words when it is reached.
//!
//! Not judged at start from the pool's size: behind PgBouncer the pool's
//! connections are not the server's, and a setup that fits would be warned
//! about. A server at its limit is a fact either way.

use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgConnection};
use sqlx::Connection;
use tracing::warn;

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
}

/// Client connections are those of `client backend`s. A role without
/// `pg_read_all_stats` sees no `backend_type` for other roles' sessions, so
/// a session with a role and no type is counted too: a little high (a
/// launcher or a parallel worker of another role), never low, and exact for
/// a role that sees the types.
const COUNT: &str = "SELECT \
     (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' \
        OR (backend_type IS NULL AND usesysid IS NOT NULL)), \
     current_setting('max_connections')::int8 \
     - current_setting('superuser_reserved_connections')::int8 \
     - COALESCE(current_setting('reserved_connections', true)::int8, 0)";

/// Read the server's limit and what is in use on `connection`.
pub async fn count(connection: &mut PgConnection) -> Result<Connections, sqlx::Error> {
    let (in_use, allowed): (i64, i64) = sqlx::query_as(COUNT).fetch_one(connection).await?;
    Ok(Connections { in_use, allowed })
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
                 connection until the pool's timeout. Every engine's pool \
                 (ORCHER_PG_MAX_CONNECTIONS, and the old process too while one restarts), or \
                 PgBouncer's pools where it is in front, must fit in max_connections: lower \
                 them or raise it",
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

    /// A role that may not read other roles' statistics still counts their
    /// connections, not only its own.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL, as a role that may create roles
    async fn a_role_without_statistics_counts_other_roles_connections() {
        let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let mut admin = PgConnection::connect(&url).await.unwrap();
        sqlx::query(
            "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = \
             'orcher_count_probe') THEN CREATE ROLE orcher_count_probe LOGIN PASSWORD \
             'orcher_count_probe'; END IF; END $$",
        )
        .execute(&mut admin)
        .await
        .unwrap();
        let options: PgConnectOptions = url.parse().unwrap();
        let mut plain = PgConnection::connect_with(
            &options
                .username("orcher_count_probe")
                .password("orcher_count_probe"),
        )
        .await
        .unwrap();
        // Others' connections, held open while counting.
        let mut others = Vec::new();
        for _ in 0..3 {
            others.push(PgConnection::connect(&url).await.unwrap());
        }
        let seen_by_admin = count(&mut admin).await.unwrap().in_use;
        let seen_by_plain = count(&mut plain).await.unwrap().in_use;
        assert!(
            seen_by_plain >= seen_by_admin,
            "the plain role sees {seen_by_plain}, an administrator {seen_by_admin}"
        );
        drop(others);
    }
}
