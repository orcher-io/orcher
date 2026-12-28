//! A task is found on its own database by its token.
//!
//! A task's row is written beside its run, on the database the run's routing
//! id hashes to. Completions and heartbeats name a task by its token, and the
//! lookup tried every database in turn, from the first, until one held the
//! task: with four databases, a statement on each database before the task's
//! own for every completion and heartbeat (orcher-io/orcher#251).
//!
//! The token carries the routing id of the task's run, and the lookup now
//! reads that run's database first. The test spreads tasks over four
//! databases, looks each up by its token, one at a time and in a batch, and
//! counts the scans of `task_executions` each database made meanwhile: each
//! database scans only for its own tasks. A token whose run id names another
//! database is still found, by trying the others.
//!
//! Requires PostgreSQL 15 or later. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test tasks_found_on_their_own_database -- --ignored --test-threads=1
//! ```

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use orcher_cluster::{MultiPoolRouter, ShardRouter};
use orcher_common::types::identifiers::{ExecutionId, WorkflowId};
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use uuid::Uuid;

const DATABASES: usize = 4;
/// Tasks per database.
const TASKS: usize = 3;
const QUEUE: &str = "tasks_found_on_their_own_database";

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

/// One connection, so its statistics can be flushed for reading.
async fn connect(db: usize) -> PgPool {
    PgPoolOptions::new()
        .max_connections(1)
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
        sqlx::query("DELETE FROM task_executions WHERE task_queue = $1")
            .bind(QUEUE)
            .execute(&pool)
            .await
            .expect("clear earlier tasks");
        pool.close().await;
    }
}

struct Engine {
    pools: Vec<PgPool>,
    router: Arc<MultiPoolRouter>,
    tasks: TaskExecutionRepository,
}

impl Engine {
    async fn new() -> Self {
        let mut pools = Vec::new();
        for db in 0..DATABASES {
            pools.push(connect(db).await);
        }
        let router = Arc::new(MultiPoolRouter::with_vshards(pools.clone(), 64));
        let tasks = TaskExecutionRepository::new(pools[0].clone());
        tasks.set_shard_resolver(router.clone());
        Self {
            pools,
            router,
            tasks,
        }
    }

    fn database_of(&self, id: Uuid) -> usize {
        let pool = ShardRouter::pool_for_workflow(self.router.as_ref(), &id.to_string());
        ShardRouter::all_pools(self.router.as_ref())
            .iter()
            .position(|p| std::ptr::eq(*p, pool))
            .expect("the router picks one of its pools")
    }

    /// A started task of a run on database `db`: its token and run id.
    async fn task_on(&self, db: usize) -> (String, String) {
        let run = loop {
            let id = Uuid::new_v4();
            if self.database_of(id) == db {
                break id;
            }
        };
        let task = self
            .tasks
            .create_scheduled(
                format!("task-{}", Uuid::new_v4().simple()),
                "charge".to_string(),
                WorkflowId::from_uuid(run),
                ExecutionId::from_uuid(run),
                QUEUE.to_string(),
                "default".to_string(),
                1,
                None,
                None,
                None,
                Some(600),
                Some(30),
                None,
                None,
            )
            .await
            .expect("schedule a task");
        let token = format!("{QUEUE}-{}", Uuid::new_v4().simple());
        self.tasks
            .mark_started(task.id, "worker".to_string(), token.clone())
            .await
            .expect("start the task");
        (token, run.to_string())
    }

    /// Scans of `task_executions` each database has made so far.
    async fn scans(&self) -> Vec<i64> {
        for pool in &self.pools {
            sqlx::query("SELECT pg_stat_force_next_flush()")
                .execute(pool)
                .await
                .expect("flush the statistics");
        }
        let mut readers = Vec::new();
        for db in 0..DATABASES {
            readers.push(connect(db).await);
        }
        let mut last: Vec<i64> = Vec::new();
        let mut steady = 0;
        for _ in 0..40 {
            let mut now = Vec::new();
            for reader in &readers {
                now.push(
                    sqlx::query_scalar(
                        "SELECT COALESCE(idx_scan, 0) + COALESCE(seq_scan, 0) \
                         FROM pg_stat_user_tables WHERE relname = 'task_executions'",
                    )
                    .fetch_one(reader)
                    .await
                    .expect("read the task statistics"),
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
        panic!("the task statistics never settled");
    }

    async fn close(self) {
        for pool in self.pools {
            pool.close().await;
        }
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn each_database_scans_only_for_its_own_tasks() {
    prepare().await;
    let engine = Engine::new().await;
    let mut tokens = Vec::new();
    for db in 0..DATABASES {
        for _ in 0..TASKS {
            tokens.push(engine.task_on(db).await);
        }
    }

    // Each database's tasks looked up alone, then together: no other
    // database is read for them. Counted as whether a database scanned at
    // all, which does not hang on how many scans a plan takes.
    for db in 0..DATABASES {
        let own = &tokens[db * TASKS..(db + 1) * TASKS];
        let before = engine.scans().await;
        for (token, run) in own {
            let task = engine
                .tasks
                .find_by_task_token_of(token, run)
                .await
                .expect("look the task up")
                .expect("the task is found by its token");
            assert_eq!(task.task_token.as_deref(), Some(token.as_str()));
        }
        let found = engine
            .tasks
            .find_by_task_tokens_of(own)
            .await
            .expect("look the tasks up together");
        assert_eq!(found.len(), own.len(), "every task is found in the batch");
        let after = engine.scans().await;
        let made: Vec<i64> = before.iter().zip(&after).map(|(b, a)| a - b).collect();
        let scanned: Vec<usize> = (0..DATABASES).filter(|d| made[*d] > 0).collect();
        assert_eq!(
            scanned,
            vec![db],
            "looking up database {db}'s tasks should scan it alone; by database \
             the scans were {made:?}"
        );
    }
    engine.close().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_task_whose_token_names_another_database_is_still_found() {
    prepare().await;
    let engine = Engine::new().await;
    let (token, _) = engine.task_on(DATABASES - 1).await;
    let elsewhere = loop {
        let id = Uuid::new_v4();
        if engine.database_of(id) == 0 {
            break id.to_string();
        }
    };
    let task = engine
        .tasks
        .find_by_task_token_of(&token, &elsewhere)
        .await
        .expect("look the task up");
    assert!(task.is_some(), "found by trying the other databases");
    let found = engine
        .tasks
        .find_by_task_tokens_of(&[(token.clone(), elsewhere)])
        .await
        .expect("look the tasks up together");
    assert_eq!(found.len(), 1, "found in the batch by trying the others");
    engine.close().await;
}
