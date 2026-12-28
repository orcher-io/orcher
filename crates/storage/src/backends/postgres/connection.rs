//! # PostgreSQL Connection Management
//!
//! Connection pooling and management for PostgreSQL backend using orcher-common utilities.

use orcher_common::OrcherResult;
use sqlx::postgres::{PgPool, PgPoolOptions};
use std::time::Duration;
use tracing::{debug, info};

/// PostgreSQL connection configuration
#[derive(Debug, Clone)]
pub struct PostgresConfig {
    /// Database connection URL
    pub url: String,
    /// Maximum number of connections in the pool
    pub max_connections: u32,
    /// Minimum number of connections in the pool
    pub min_connections: u32,
    /// Connection timeout
    pub connect_timeout: Duration,
    /// Maximum lifetime of a connection
    pub max_lifetime: Duration,
    /// Idle timeout for connections
    pub idle_timeout: Duration,
}

impl Default for PostgresConfig {
    fn default() -> Self {
        Self {
            url: String::from("postgres://localhost/orcher"),
            max_connections: 10,
            min_connections: 2,
            connect_timeout: Duration::from_secs(30),
            max_lifetime: Duration::from_secs(1800),
            idle_timeout: Duration::from_secs(600),
        }
    }
}

/// PostgreSQL connection wrapper
#[derive(Debug, Clone)]
pub struct PostgresConnection {
    pool: PgPool,
}

impl PostgresConnection {
    /// Get a reference to the connection pool
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// The engine's pools: each connection is set up as below when it opens, and
/// one opened before a schema change is recycled (see
/// [`crate::stale_plan`]).
///
/// JIT compilation is off. The engine's queries are short and run all the
/// time; JIT pays off only for long analytic ones. Its threshold is a planner
/// cost, and the claim queries cost more than it once a queue holds a few
/// thousand open runs, above all while the release tables are still empty and
/// never analyzed: then each claim spent 1.5 to 3 seconds compiling a query
/// that ran in 35 ms, past the engine's wait for it, and abandoned claims
/// piled up until handouts stopped.
///
/// Set with SQL once connected rather than as a startup parameter, which a
/// connection pooler such as PgBouncer refuses, or drops when told to ignore
/// it.
///
/// A connection that comes back to the pool inside a transaction is closed
/// (see [`crate::transactions::close_connections_left_in_a_transaction`]).
pub fn engine_pool_options(options: PgPoolOptions) -> PgPoolOptions {
    let options = crate::transactions::close_connections_left_in_a_transaction(options);
    crate::stale_plan::recycle_stale_connections(options).after_connect(|conn, _meta| {
        Box::pin(async move {
            sqlx::Executor::execute(&mut *conn, "SET jit = off").await?;
            Ok(())
        })
    })
}

/// Create a new PostgreSQL connection pool with the given configuration
pub async fn create_pool(config: &PostgresConfig) -> OrcherResult<PgPool> {
    info!("Creating PostgreSQL connection pool");
    debug!(
        "Config: max_connections={}, min_connections={}, connect_timeout={:?}",
        config.max_connections, config.min_connections, config.connect_timeout
    );

    let pool = engine_pool_options(PgPoolOptions::new())
        .max_connections(config.max_connections)
        .min_connections(config.min_connections)
        .acquire_timeout(config.connect_timeout)
        .max_lifetime(Some(config.max_lifetime))
        .idle_timeout(Some(config.idle_timeout))
        .connect(&config.url)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to create PostgreSQL connection pool: {}",
                e
            ))
        })?;

    info!("PostgreSQL connection pool created successfully");
    Ok(pool)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = PostgresConfig::default();
        assert_eq!(config.max_connections, 10);
        assert_eq!(config.min_connections, 2);
        assert!(config.url.contains("postgres://"));
    }

    #[test]
    fn test_config_timeouts() {
        let config = PostgresConfig::default();
        assert_eq!(config.connect_timeout, Duration::from_secs(30));
        assert_eq!(config.max_lifetime, Duration::from_secs(1800));
        assert_eq!(config.idle_timeout, Duration::from_secs(600));
    }

    /// The engine's connections never JIT-compile a query, whatever the
    /// server's default.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn engine_connections_run_without_jit() {
        let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let pool = create_pool(&PostgresConfig {
            url,
            max_connections: 1,
            min_connections: 0,
            ..PostgresConfig::default()
        })
        .await
        .expect("connect");
        let jit: String = sqlx::query_scalar("SHOW jit")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(jit, "off");
    }
}
