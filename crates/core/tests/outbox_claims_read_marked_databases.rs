//! Each database's outbox processor claims only when its database has new rows.
//!
//! Every engine runs an outbox processor per database, and each one claimed
//! from its database every 100 ms whether or not a row had been written
//! there, while a new row woke only the first database's processor. With
//! several databases, nearly every outbox claim found nothing
//! (orcher-io/orcher#251).
//!
//! Now a committed outbox row marks its own database, and a processor claims
//! when its database is marked, on a full look, or when woken directly. This
//! test runs a processor on each of four databases polling every 5 ms, makes
//! a run on one of them, and counts the scans of `outbox_queue` each database
//! made: the run's database is read for it, and the others no more than for
//! their first look.
//!
//! Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test outbox_claims_read_marked_databases -- --ignored --test-threads=1
//! ```

use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use orcher_cluster::{MultiPoolRouter, ShardRouter};
use orcher_common::error::OrcherResult;
use orcher_core::engine::processors::{OutboxProcessor, OutboxProcessorConfig};
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::queues::OutboxTask;
use orcher_storage::repositories::domains::coordination::{
    CoordinationRepository, OutboxRepository,
};
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use orcher_storage::schema::types::coordination::OutboxTaskType;
use orcher_storage::schema::types::execution::WorkflowExecution;
use orcher_storage::sharding::work_signals::WorkSignals;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;

const DATABASES: usize = 4;
const NAME: &str = "outbox_claims_read_marked_databases";
/// The task types a claim may read, each with a scan of its own.
const TYPES: i64 = OutboxTaskType::ALL.len() as i64;
/// The database the run is made on.
const RUN_ON: usize = 2;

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

async fn connect(db: usize, connections: u32) -> PgPool {
    PgPoolOptions::new()
        .max_connections(connections)
        .connect_with(options().database(&database_name(db)))
        .await
        .expect("connect to a test database")
}

/// Every database created and migrated, its outbox empty.
async fn prepare() {
    let first = connect(0, 1).await;
    for db in 1..DATABASES {
        let name = database_name(db);
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
                .bind(&name)
                .fetch_one(&first)
                .await
                .expect("look for a database");
        if !exists {
            sqlx::query(&format!("CREATE DATABASE \"{name}\""))
                .execute(&first)
                .await
                .expect("create a database");
        }
    }
    first.close().await;
    for db in 0..DATABASES {
        let pool = connect(db, 1).await;
        orcher_storage::setup::run_migrations(&pool)
            .await
            .expect("migrate a database");
        sqlx::query("DELETE FROM outbox_queue")
            .execute(&pool)
            .await
            .expect("empty the outbox");
        pool.close().await;
    }
}

/// Scans of `outbox_queue` each database has made, once the statistics stop
/// moving: a backend reports what it read when it ends.
async fn scans() -> Vec<i64> {
    let mut readers = Vec::new();
    for db in 0..DATABASES {
        readers.push(connect(db, 1).await);
    }
    let mut last: Vec<i64> = Vec::new();
    let mut steady = 0;
    for _ in 0..60 {
        let mut now = Vec::new();
        for reader in &readers {
            now.push(
                sqlx::query_scalar(
                    "SELECT COALESCE(idx_scan, 0) + COALESCE(seq_scan, 0) \
                     FROM pg_stat_user_tables WHERE relname = 'outbox_queue'",
                )
                .fetch_one(reader)
                .await
                .expect("read the outbox statistics"),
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
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("the outbox statistics never settled");
}

fn new_run() -> WorkflowExecution {
    let mut run = WorkflowExecution::builder()
        .workflow_name(NAME.to_string())
        .workflow_version("1".to_string())
        .namespace("default".to_string())
        .parameters(serde_json::json!({}))
        .build();
    run.task_queue = NAME.to_string();
    run
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_processor_claims_only_when_its_database_has_new_rows() {
    prepare().await;
    let before = scans().await;

    let mut pools = Vec::new();
    for db in 0..DATABASES {
        pools.push(connect(db, 4).await);
    }
    let router = Arc::new(MultiPoolRouter::with_vshards(pools.clone(), 64));
    // No full look within the test: every claim after the first is a marked one.
    let signals = Arc::new(WorkSignals::new(router.clone(), Duration::from_secs(3600)));
    let runs = WorkflowExecutionRepository::new(pools[0].clone());
    runs.set_shard_resolver(router.clone());
    runs.set_work_signals(signals.clone());

    let mut processors = Vec::new();
    let mut handled = Vec::new();
    for (db, pool) in pools.iter().enumerate() {
        let pool = Arc::new(pool.clone());
        let processor = Arc::new(OutboxProcessor::new(
            OutboxQueue::new(Arc::new(OutboxRepository::new(pool.clone()))),
            Arc::new(CoordinationRepository::new(pool)),
            OutboxProcessorConfig {
                batch_size: 10,
                polling_interval: Duration::from_millis(5),
                cleanup_interval: Duration::from_secs(3_600),
                ..Default::default()
            },
        ));
        processor.set_work_signals(signals.clone(), db);
        let count = Arc::new(AtomicUsize::new(0));
        let counter = count.clone();
        processor
            .clone()
            .start(move |_task: OutboxTask| {
                let counter = counter.clone();
                Box::pin(async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
                    as std::pin::Pin<
                        Box<dyn std::future::Future<Output = OrcherResult<()>> + Send>,
                    >
            })
            .await
            .expect("start a processor");
        processors.push(processor);
        handled.push(count);
    }

    // Each processor's first look, then an idle stretch: at a claim every
    // 5 ms that would be some 200 claims a database.
    tokio::time::sleep(Duration::from_secs(1)).await;

    let run = loop {
        let run = new_run();
        let pool = ShardRouter::pool_for_workflow(router.as_ref(), &run.id.as_uuid().to_string());
        let on = ShardRouter::all_pools(router.as_ref())
            .iter()
            .position(|p| std::ptr::eq(*p, pool));
        if on == Some(RUN_ON) {
            break run;
        }
    };
    runs.create_with_outbox_task(
        &run,
        serde_json::json!({ "execution_id": run.execution_id, "task_queue": NAME }),
        format!("{NAME}:{}", run.execution_id),
        NAME,
    )
    .await
    .expect("make a run");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while handled[RUN_ON].load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the run's processor never claimed its dispatch"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    for processor in &processors {
        processor.shutdown().await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    for pool in pools {
        pool.close().await;
    }

    let after = scans().await;
    let made: Vec<i64> = before.iter().zip(&after).map(|(b, a)| a - b).collect();
    let handled: Vec<usize> = handled.iter().map(|h| h.load(Ordering::SeqCst)).collect();
    assert_eq!(
        handled,
        (0..DATABASES)
            .map(|db| usize::from(db == RUN_ON))
            .collect::<Vec<_>>(),
        "only the run's database had a row to hand out"
    );
    for (db, scans) in made.iter().enumerate() {
        if db == RUN_ON {
            assert!(*scans > 0, "the run's database was read for its row");
        } else {
            // Its first look: a claim reads each task type apart, an
            // index scan each. A claim every 5 ms over the test's two
            // seconds would be hundreds of claims.
            assert!(
                *scans <= 2 * TYPES,
                "database {db} made {scans} outbox scans with nothing written to it \
                 (all: {made:?}); a processor reads its database only for its first \
                 look until a row is written there"
            );
        }
    }
}
