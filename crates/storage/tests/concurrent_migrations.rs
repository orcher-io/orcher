//! Replicas that start together each run the migrations. They take turns: each
//! succeeds, and the schema is applied once.
//!
//! Requires PostgreSQL and the right to create a database. Run with:
//!
//! ```bash
//! export DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test concurrent_migrations -- --ignored --test-threads=1
//! ```

use sqlx::{Connection, PgConnection, PgPool};

fn url() -> String {
    std::env::var("DATABASE_URL")
        .or_else(|_| std::env::var("TEST_DATABASE_URL"))
        .unwrap_or_else(|_| "postgresql://postgres:postgres@localhost:5432/orcher_test".into())
}

/// `url` with its database replaced by `database`.
fn on(url: &str, database: &str) -> String {
    let (base, query) = match url.split_once('?') {
        Some((base, query)) => (base, Some(query)),
        None => (url, None),
    };
    let base = &base[..base.rfind('/').expect("a database in the URL")];
    match query {
        Some(query) => format!("{base}/{database}?{query}"),
        None => format!("{base}/{database}"),
    }
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn three_runners_at_once_each_succeed_and_apply_the_schema_once() {
    let url = url();
    let database = format!("orcher_migrate_{}", uuid::Uuid::new_v4().simple());
    let mut admin = PgConnection::connect(&url).await.expect("connect");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {database}")))
        .execute(&mut admin)
        .await
        .expect("create a fresh database");

    let fresh = on(&url, &database);
    let run = || async {
        let pool = PgPool::connect(&fresh).await.expect("connect");
        let result = orcher_storage::setup::run_migrations(&pool).await;
        pool.close().await;
        result
    };
    let (first, second, third) = tokio::join!(run(), run(), run());
    let failures: Vec<String> = [first, second, third]
        .into_iter()
        .filter_map(|result| result.err().map(|e| e.to_string()))
        .collect();

    let pool = PgPool::connect(&fresh).await.expect("connect");
    let applied: i64 = sqlx::query_scalar("SELECT count(*) FROM _sqlx_migrations")
        .fetch_one(&pool)
        .await
        .expect("count applied migrations");
    let distinct: i64 = sqlx::query_scalar("SELECT count(DISTINCT version) FROM _sqlx_migrations")
        .fetch_one(&pool)
        .await
        .expect("count versions");
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {database} WITH (FORCE)"
    )))
    .execute(&mut admin)
    .await
    .expect("drop the database");

    assert!(failures.is_empty(), "every runner succeeds: {failures:?}");
    assert!(applied > 0);
    assert_eq!(applied, distinct, "each migration applied once");
}
