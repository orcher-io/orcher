//! Connections given back to the pool outside any transaction.

use sqlx::postgres::PgPoolOptions;

/// Whether a connection given back to the pool is outside any transaction,
/// as it must be to be handed out again. The pool closes one that is not
/// (see [`close_connections_left_in_a_transaction`]).
///
/// Inside a transaction `now()` is when the transaction began, not when this
/// statement did. Sent as a simple query, outside one they are the same
/// instant: the statement is its own transaction. (Prepared, they are not:
/// the statement's time is taken when it is parsed, its transaction's when
/// it runs.) A transaction that failed refuses the statement, which counts
/// as inside one too.
pub fn outside_any_transaction(
    conn: &mut sqlx::PgConnection,
) -> futures::future::BoxFuture<'_, bool> {
    use sqlx::{Executor as _, Row as _};
    Box::pin(async move {
        match conn
            .fetch_one(sqlx::raw_sql("SELECT now() = statement_timestamp()"))
            .await
        {
            Ok(row) => row.try_get::<bool, _>(0).unwrap_or(false),
            Err(_) => false,
        }
    })
}

static LEFT_IN_A_TRANSACTION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many connections came back to a pool inside a transaction and were
/// closed, since this process started.
pub fn connections_left_in_a_transaction() -> u64 {
    LEFT_IN_A_TRANSACTION.load(std::sync::atomic::Ordering::Relaxed)
}

/// How often a pool checks a connection given back to it, at most: see
/// [`close_connections_left_in_a_transaction`].
pub const RELEASE_CHECK_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// `options`, checking a connection that comes back to the pool, at most once
/// each [`RELEASE_CHECK_INTERVAL`], and closing it instead of handing it out
/// again if it is still inside a transaction. Each connection given back also
/// lets go of buffer space a large statement made it take.
///
/// sqlx ends a transaction whose caller goes away, so this should never
/// find one. Checking every release costs a round trip each time; a sample
/// costs nothing measurable and still says, with a warning and
/// [`connections_left_in_a_transaction`], soon after a change brings such
/// connections back.
pub fn close_connections_left_in_a_transaction(options: PgPoolOptions) -> PgPoolOptions {
    check_released_connections_every(options, RELEASE_CHECK_INTERVAL)
}

/// [`close_connections_left_in_a_transaction`], checking at most once each
/// `interval`; every release when it is zero.
pub fn check_released_connections_every(
    options: PgPoolOptions,
    interval: std::time::Duration,
) -> PgPoolOptions {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    let origin = std::time::Instant::now();
    // When this pool last checked a connection, in nanoseconds since
    // `origin`, plus one; zero for never.
    let last = Arc::new(AtomicU64::new(0));
    let interval = u64::try_from(interval.as_nanos()).unwrap_or(u64::MAX);
    options.after_release(move |conn, _meta| {
        let last = Arc::clone(&last);
        // A statement that carried a large value grew the connection's
        // buffers to its size, and the connection would keep them as long
        // as it lives: every pooled connection holding the largest value it
        // ever carried. Given back, it keeps no more than the default;
        // a no-op for one that never grew.
        sqlx::Connection::shrink_buffers(conn);
        Box::pin(async move {
            let now = u64::try_from(origin.elapsed().as_nanos())
                .unwrap_or(u64::MAX)
                .saturating_add(1);
            let previous = last.load(Ordering::Relaxed);
            let due = previous == 0 || now.saturating_sub(previous) >= interval;
            if !due
                || last
                    .compare_exchange(previous, now, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
            {
                return Ok(true);
            }
            if outside_any_transaction(conn).await {
                return Ok(true);
            }
            let closed = LEFT_IN_A_TRANSACTION.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::warn!(
                closed,
                "Closed a connection given back to the pool inside a transaction"
            );
            Ok(false)
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::PgPool;
    use std::time::Duration;
    use uuid::Uuid;

    /// A pool of one connection, so that the statement after a begin given
    /// up runs on the connection that begin used.
    async fn one_connection(checked: bool) -> PgPool {
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
        let options = PgPoolOptions::new().max_connections(1);
        let options = if checked {
            check_released_connections_every(options, Duration::ZERO)
        } else {
            options
        };
        options
            .connect(&url)
            .await
            .expect("connect to the test database")
    }

    /// Give up `begin` at `steps` points of its round trip, each on a pool of
    /// its own, and after each write a row with one plain statement on that
    /// pool; returns how many of those rows another connection reads once
    /// the pool closes.
    /// Step `n` polls the begin for `n * 2.5` µs, then drops it unless it
    /// finished.
    async fn rows_kept_after_begins_given_up<F, Fut>(steps: u32, begin: F) -> u32
    where
        F: Fn(PgPool) -> Fut,
        Fut: std::future::Future,
    {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return steps;
        };
        let reader = PgPool::connect(&url).await.expect("connect a reader");
        let name = format!("begin_given_up_{}", Uuid::new_v4().simple());
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE {name} (n int primary key)"
        )))
        .execute(&reader)
        .await
        .expect("create the table");
        for step in 0..steps {
            let pool = one_connection(false).await;
            {
                let begin = begin(pool.clone());
                let mut begin = std::pin::pin!(begin);
                let until =
                    std::time::Instant::now() + Duration::from_nanos(u64::from(step) * 2_500);
                while std::time::Instant::now() < until {
                    if futures::poll!(begin.as_mut()).is_ready() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {name} VALUES ({step})"
            )))
            .execute(&pool)
            .await
            .expect("insert");
            pool.close().await;
        }
        let (kept,): (i64,) =
            sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {name}")))
                .fetch_one(&reader)
                .await
                .expect("count");
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP TABLE {name}")))
            .execute(&reader)
            .await
            .expect("drop the table");
        u32::try_from(kept).expect("a count")
    }

    /// A begin given up at any point is still ended, and the statements
    /// after it on that connection commit.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn a_begin_given_up_still_ends() {
        let kept =
            rows_kept_after_begins_given_up(200, |pool| async move { pool.begin().await }).await;
        assert_eq!(kept, 200);
    }

    /// A begin on a held connection given up at any point is still ended.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn a_begin_on_a_held_connection_given_up_still_ends() {
        let kept = rows_kept_after_begins_given_up(200, |pool| async move {
            let mut conn = pool.acquire().await.expect("acquire");
            let _ = sqlx::Connection::begin(&mut *conn).await;
        })
        .await;
        assert_eq!(kept, 200);
    }

    /// A connection given back inside a transaction is closed, so the
    /// statements after it commit; one given back outside is kept.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn a_connection_given_back_inside_a_transaction_is_closed() {
        if std::env::var("TEST_DATABASE_URL").is_err() {
            return;
        }
        let pool = one_connection(true).await;
        let closed = connections_left_in_a_transaction();
        let backend = |pool: PgPool| async move {
            let (pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
                .fetch_one(&pool)
                .await
                .expect("pid");
            pid
        };
        let first = backend(pool.clone()).await;
        assert_eq!(backend(pool.clone()).await, first, "kept when outside");
        {
            let mut conn = pool.acquire().await.expect("acquire");
            // raw-begin: allow
            sqlx::raw_sql("BEGIN")
                .execute(&mut *conn)
                .await
                .expect("begin");
        }
        assert_ne!(backend(pool.clone()).await, first, "closed when inside");
        assert_eq!(connections_left_in_a_transaction(), closed + 1);
    }

    /// A sampling pool checks the first connection given back, then none
    /// until its interval has passed.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn a_sampling_pool_checks_once_per_interval() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return;
        };
        let pool = check_released_connections_every(
            PgPoolOptions::new().max_connections(1),
            Duration::from_secs(3600),
        )
        .connect(&url)
        .await
        .expect("connect");
        let backend = |pool: PgPool| async move {
            let (pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
                .fetch_one(&pool)
                .await
                .expect("pid");
            pid
        };
        let leave_open = |pool: PgPool| async move {
            let mut conn = pool.acquire().await.expect("acquire");
            // raw-begin: allow
            sqlx::raw_sql("BEGIN")
                .execute(&mut *conn)
                .await
                .expect("begin");
        };
        let first = backend(pool.clone()).await;
        let second = backend(pool.clone()).await;
        assert_eq!(first, second, "checked once, and kept");
        leave_open(pool.clone()).await;
        assert_eq!(
            backend(pool.clone()).await,
            first,
            "not checked again within the interval"
        );
    }

    /// A connection is outside any transaction until one begins, and inside
    /// one until it ends.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn the_release_check_sees_an_open_transaction() {
        if std::env::var("TEST_DATABASE_URL").is_err() {
            return;
        }
        let pool = one_connection(false).await;
        let mut conn = pool.acquire().await.expect("acquire");
        for _ in 0..100 {
            assert!(outside_any_transaction(&mut conn).await);
        }
        // raw-begin: allow
        sqlx::raw_sql("BEGIN")
            .execute(&mut *conn)
            .await
            .expect("begin");
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert!(!outside_any_transaction(&mut conn).await);
        sqlx::raw_sql("ROLLBACK")
            .execute(&mut *conn)
            .await
            .expect("rollback");
        assert!(outside_any_transaction(&mut conn).await);
    }
}
