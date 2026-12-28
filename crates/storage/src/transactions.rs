//! Starting a transaction so that it is always ended.

use sqlx::pool::PoolConnection;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Postgres, Transaction};

/// Begin a transaction on a connection from `pool`.
///
/// The connection is taken in the caller's own wait, then the `BEGIN` runs
/// in a task of its own, so it always finishes, even when the caller stops
/// waiting (its request was cancelled, a `select!` took another branch). A
/// transaction its caller no longer waits for is then dropped and rolled
/// back.
///
/// Every transaction in the engine starts here: `clippy.toml` refuses
/// sqlx's own `begin`.
pub async fn begin(pool: &PgPool) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
    // The wait for a connection stays with the caller: a caller that gives
    // up there leaves nothing waiting on its behalf.
    let conn = pool.acquire().await?;
    let started = tokio::spawn(Transaction::begin(conn, None));
    started.await.map_err(|e| {
        sqlx::Error::Io(std::io::Error::other(format!(
            "the task beginning a transaction ended: {e}"
        )))
    })?
}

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

/// `options`, closing a connection that comes back to the pool inside a
/// transaction instead of handing it out again: a second guard, behind
/// [`begin`], for any way a transaction is left without an end.
pub fn close_connections_left_in_a_transaction(options: PgPoolOptions) -> PgPoolOptions {
    options.after_release(|conn, _meta| {
        Box::pin(async move {
            if outside_any_transaction(conn).await {
                return Ok(true);
            }
            let closed =
                LEFT_IN_A_TRANSACTION.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            tracing::warn!(
                closed,
                "Closed a connection given back to the pool inside a transaction"
            );
            Ok(false)
        })
    })
}

/// A pooled connection that a transaction can start on, through
/// [`begin_on`]. One dropped while a `BEGIN` on it was unanswered is closed
/// instead of going back to the pool.
pub struct BeginnableConnection {
    conn: PoolConnection<Postgres>,
    beginning: bool,
}

impl BeginnableConnection {
    /// `conn`, ready for [`begin_on`].
    pub fn new(conn: PoolConnection<Postgres>) -> Self {
        Self {
            conn,
            beginning: false,
        }
    }
}

impl std::ops::Deref for BeginnableConnection {
    type Target = sqlx::PgConnection;
    fn deref(&self) -> &Self::Target {
        &self.conn
    }
}

impl std::ops::DerefMut for BeginnableConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.conn
    }
}

impl Drop for BeginnableConnection {
    fn drop(&mut self) {
        if self.beginning {
            self.conn.close_on_drop();
        }
    }
}

/// Begin a transaction on `conn`. A caller that stops waiting before the
/// `BEGIN` is answered leaves `conn` to be closed when it is dropped.
pub async fn begin_on(
    conn: &mut BeginnableConnection,
) -> Result<Transaction<'_, Postgres>, sqlx::Error> {
    conn.beginning = true;
    #[allow(clippy::disallowed_methods)]
    let tx = sqlx::Connection::begin(&mut *conn.conn).await?;
    conn.beginning = false;
    Ok(tx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use uuid::Uuid;

    /// A pool of one connection, so that the statement after a begin given
    /// up runs on the connection that begin used.
    async fn one_connection(checked: bool) -> PgPool {
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
        let options = PgPoolOptions::new().max_connections(1);
        let options = if checked {
            close_connections_left_in_a_transaction(options)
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
    async fn rows_kept_after_begins_given_up<F, Fut>(checked: bool, steps: u32, begin: F) -> u32
    where
        F: Fn(PgPool) -> Fut,
        Fut: std::future::Future,
    {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return steps;
        };
        let reader = PgPool::connect(&url).await.expect("connect a reader");
        let name = format!("begin_given_up_{}", Uuid::new_v4().simple());
        sqlx::raw_sql(&format!("CREATE TABLE {name} (n int primary key)"))
            .execute(&reader)
            .await
            .expect("create the table");
        for step in 0..steps {
            let pool = one_connection(checked).await;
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
            sqlx::raw_sql(&format!("INSERT INTO {name} VALUES ({step})"))
                .execute(&pool)
                .await
                .expect("insert");
            pool.close().await;
        }
        let (kept,): (i64,) = sqlx::query_as(&format!("SELECT count(*) FROM {name}"))
            .fetch_one(&reader)
            .await
            .expect("count");
        sqlx::raw_sql(&format!("DROP TABLE {name}"))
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
            rows_kept_after_begins_given_up(false, 200, |pool| async move { begin(&pool).await })
                .await;
        assert_eq!(kept, 200);
    }

    /// Without the helper, the release check closes a connection given back
    /// inside a transaction, and only those.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn a_connection_given_back_inside_a_transaction_is_closed() {
        let before = connections_left_in_a_transaction();
        let kept = rows_kept_after_begins_given_up(true, 200, |pool| async move {
            #[allow(clippy::disallowed_methods)]
            pool.begin().await
        })
        .await;
        assert_eq!(kept, 200);
        let closed = connections_left_in_a_transaction() - before;
        // Only the begins given up mid-flight leave one open; the others
        // finish or never start, and their connections are kept.
        assert!(closed > 0 && closed < 150, "closed {closed}");
    }

    /// A begin on a held connection given up at any point closes that
    /// connection instead of giving it back inside a transaction.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn a_begin_on_a_connection_given_up_closes_it() {
        let kept = rows_kept_after_begins_given_up(false, 200, |pool| async move {
            let mut conn = BeginnableConnection::new(pool.acquire().await.expect("acquire"));
            let _ = begin_on(&mut conn).await;
        })
        .await;
        assert_eq!(kept, 200);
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
