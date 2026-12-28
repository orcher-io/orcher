//! A waiting poll reads only the databases with new runs for its queue.
//!
//! A poll for a queue read every database it claims from on every look, and
//! a woken poll looked everywhere again, though new work is on one database.
//! With four databases, most of a poll's statements found nothing. And a wake
//! reached only the polls of the engine that made the work ready, so work
//! another engine wrote waited for the next timed look (orcher-io/orcher#251).
//!
//! Now each engine marks, per queue, the databases where runs were made ready,
//! and announces with `NOTIFY` those made ready on a database another engine
//! claims from. These tests poll a queue spread over four databases and count
//! the scans of `workflow_executions` each database made: polls with nothing
//! marked read none, and one after a run is made ready reads only its
//! database. And a run made ready by one engine on a database another claims
//! from wakes the other's waiting polls.
//!
//! Requires PostgreSQL 15 or later. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test polls_read_databases_with_new_runs -- --ignored --test-threads=1
//! ```

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use orcher_cluster::{MultiPoolRouter, ShardRouter};
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use orcher_storage::schema::types::execution::WorkflowExecution;
use orcher_storage::sharding::pool_routing::ShardPoolResolver;
use orcher_storage::sharding::work_signals::{WorkKey, WorkSignals};
use orcher_storage::sharding::ClaimScope;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;

const DATABASES: usize = 4;
const NAMESPACE: &str = "polls-read-databases-with-new-runs";
const NAME: &str = "polls_read_databases_with_new_runs";

fn options() -> PgConnectOptions {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    PgConnectOptions::from_str(&url).expect("TEST_DATABASE_URL")
}

/// The name of database `db`: the test database first, then three beside it.
fn database_name(db: usize) -> String {
    let base = options()
        .get_database()
        .unwrap_or("orcher_test")
        .to_string();
    if db == 0 {
        base
    } else {
        format!("{base}_route_shard_{db}")
    }
}

/// Two connections: one for the work listener, one for everything else,
/// whose statistics can then be flushed for reading.
async fn connect(db: usize) -> PgPool {
    PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options().database(&database_name(db)))
        .await
        .expect("connect to a test database")
}

/// Every database, created and migrated on first use.
async fn prepare() {
    let first = connect(0).await;
    for db in 1..DATABASES {
        let name = database_name(db);
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
                .bind(&name)
                .fetch_one(&first)
                .await
                .expect("look for a database");
        if !exists {
            sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
                .execute(&first)
                .await
                .expect("create a database");
        }
    }
    first.close().await;
    for db in 0..DATABASES {
        let pool = connect(db).await;
        orcher_storage::setup::run_migrations(&pool)
            .await
            .expect("migrate a database");
        sqlx::query("DELETE FROM workflow_executions WHERE workflow_name = $1")
            .bind(NAME)
            .execute(&pool)
            .await
            .expect("clear earlier runs");
        pool.close().await;
    }
}

/// An engine's view of the databases: one pool each, a router over them, its
/// marks of where runs are ready, and the repository that reads by them.
struct Engine {
    pools: Vec<PgPool>,
    router: Arc<MultiPoolRouter>,
    signals: Arc<WorkSignals>,
    runs: WorkflowExecutionRepository,
}

impl Engine {
    /// No full look within a test: every read after the first is a marked one.
    async fn new() -> Self {
        let mut pools = Vec::new();
        for db in 0..DATABASES {
            pools.push(connect(db).await);
        }
        let router = Arc::new(MultiPoolRouter::with_vshards(pools.clone(), 64));
        let signals = Arc::new(WorkSignals::new(router.clone(), Duration::from_secs(3600)));
        let runs = WorkflowExecutionRepository::new(pools[0].clone());
        runs.set_shard_resolver(router.clone());
        runs.set_work_signals(signals.clone());
        Self {
            pools,
            router,
            signals,
            runs,
        }
    }

    /// The database the router puts routing id `id` on.
    fn database_of(&self, id: uuid::Uuid) -> usize {
        let pool = ShardRouter::pool_for_workflow(self.router.as_ref(), &id.to_string());
        ShardRouter::all_pools(self.router.as_ref())
            .iter()
            .position(|p| std::ptr::eq(*p, pool))
            .expect("the router picks one of its pools")
    }

    /// A ready run on the queue, on database `db`.
    async fn create_on(&self, db: usize) -> WorkflowExecution {
        loop {
            let run = new_run();
            if self.database_of(run.id.as_uuid()) != db {
                continue;
            }
            self.runs
                .create_with_outbox_task(
                    &run,
                    serde_json::json!({ "execution_id": run.execution_id }),
                    format!("{NAME}:{}", run.execution_id),
                    NAME,
                )
                .await
                .expect("create a run");
            return run;
        }
    }

    async fn poll(&self) -> Option<WorkflowExecution> {
        self.runs
            .claim_next_from(NAME, NAMESPACE, "worker", 60, None, None, None, &[], false)
            .await
            .expect("poll the queue")
    }

    /// Scans of `workflow_executions` each database has made so far. Each
    /// pool's one connection is asked to report its statistics, and they are
    /// read once they stop moving.
    async fn scans(&self) -> Vec<i64> {
        for pool in &self.pools {
            sqlx::query("SELECT pg_stat_force_next_flush()")
                .execute(pool)
                .await
                .expect("flush the statistics");
        }
        let mut readers = Vec::new();
        for db in 0..DATABASES {
            readers.push(
                PgPoolOptions::new()
                    .max_connections(1)
                    .connect_with(options().database(&database_name(db)))
                    .await
                    .expect("connect a reader"),
            );
        }
        let mut last: Vec<i64> = Vec::new();
        let mut steady = 0;
        for _ in 0..40 {
            let mut now = Vec::new();
            for reader in &readers {
                now.push(
                    sqlx::query_scalar(
                        "SELECT COALESCE(idx_scan, 0) + COALESCE(seq_scan, 0) \
                         FROM pg_stat_user_tables WHERE relname = 'workflow_executions'",
                    )
                    .fetch_one(reader)
                    .await
                    .expect("read the run statistics"),
                );
            }
            steady = if now == last { steady + 1 } else { 0 };
            last = now;
            if steady == 3 {
                for reader in readers {
                    reader.close().await;
                }
                return last;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the run statistics never settled");
    }

    async fn close(self) {
        for pool in self.pools {
            pool.close().await;
        }
    }
}

fn new_run() -> WorkflowExecution {
    let mut run = WorkflowExecution::builder()
        .workflow_name(NAME.to_string())
        .workflow_version("1".to_string())
        .namespace(NAMESPACE.to_string())
        .parameters(serde_json::json!({}))
        .build();
    run.task_queue = NAME.to_string();
    run
}

fn key() -> WorkKey {
    WorkKey::runs(NAMESPACE, NAME)
}

fn made(before: &[i64], after: &[i64]) -> Vec<i64> {
    before.iter().zip(after).map(|(b, a)| a - b).collect()
}

/// Polls with nothing marked read no database; a run made ready on one
/// database is claimed by reading that database alone.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_poll_reads_only_the_database_a_run_was_made_ready_on() {
    prepare().await;
    let engine = Engine::new().await;
    // A queue first polled may have work anywhere: this poll reads every
    // database, and finds nothing.
    assert!(engine.poll().await.is_none(), "every database starts empty");

    let before = engine.scans().await;
    for _ in 0..10 {
        assert!(engine.poll().await.is_none());
    }
    let after = engine.scans().await;
    assert_eq!(
        made(&before, &after),
        vec![0; DATABASES],
        "ten polls with nothing marked made scans of the runs table, by database"
    );

    // A run made ready on the last database, and announced as the engine
    // announces it.
    let db = DATABASES - 1;
    let run = engine.create_on(db).await;
    engine.signals.signal(db, key());
    let before = engine.scans().await;
    let claimed = engine.poll().await.expect("the run is claimed");
    assert_eq!(claimed.execution_id, run.execution_id);
    // And once more, finding it empty, after which nothing is marked.
    assert!(engine.poll().await.is_none());
    assert!(engine.poll().await.is_none());
    let after = engine.scans().await;
    let made = made(&before, &after);
    assert!(
        made.iter().enumerate().all(|(d, n)| d == db || *n == 0) && made[db] > 0,
        "claiming a run made ready on database {db} scanned the runs table, by database: {made:?}"
    );
    engine.close().await;
}

/// The shards database 0 holds, and only those, as one engine's claim scope.
#[derive(Debug)]
struct ClaimsFirstDatabase(Vec<(i32, i32)>);

impl ClaimScope for ClaimsFirstDatabase {
    fn owned_ranges(&self) -> Vec<(i32, i32)> {
        self.0.clone()
    }
}

/// A run made ready by one engine on a database another engine claims from
/// wakes the other engine's polls, and only that database is marked there.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_run_made_ready_by_another_engine_wakes_the_polls_that_claim_it() {
    prepare().await;
    let first = Engine::new().await;
    let other = Engine::new().await;
    // The first engine claims only from database 0, so work it makes ready
    // on another database is the other engines' to claim.
    let router: &dyn ShardPoolResolver = first.router.as_ref();
    let own = &router.all_pools()[0];
    let ranges: Vec<(i32, i32)> = (0..64)
        .filter(|shard| {
            router
                .pools_for_shard(*shard)
                .iter()
                .all(|p| std::ptr::eq(*p, *own))
        })
        .map(|shard| (shard, shard))
        .collect();
    assert!(!ranges.is_empty(), "database 0 holds shards");
    first
        .signals
        .set_claim_scope(Arc::new(ClaimsFirstDatabase(ranges)));
    first.signals.start();
    other.signals.start();

    // The other engine's poll has read everything once and now waits.
    assert!(other.poll().await.is_none(), "every database starts empty");
    let waiting = other.signals.waiting(&key());
    let notified = waiting.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    // Its listeners are connected: give them a moment to `LISTEN`.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(other.poll().await.is_none(), "nothing is marked yet");

    let db = 2;
    let run = first.create_on(db).await;
    first.signals.signal(db, key());
    tokio::time::timeout(Duration::from_secs(5), notified)
        .await
        .expect("the other engine's polls are woken by the announcement");

    let before = other.scans().await;
    let claimed = other.poll().await.expect("the run is claimed");
    assert_eq!(claimed.execution_id, run.execution_id);
    let after = other.scans().await;
    let made = made(&before, &after);
    assert!(
        made.iter().enumerate().all(|(d, n)| d == db || *n == 0) && made[db] > 0,
        "the woken poll scanned the runs table, by database: {made:?}"
    );
    first.close().await;
    other.close().await;
}
