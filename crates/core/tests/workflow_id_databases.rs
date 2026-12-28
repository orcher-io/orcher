//! A start under a workflow id reads only the databases the id can be on.
//!
//! Every run of a workflow id is written to the database the id routes to, so
//! that the id's hold, a unique index, sees all of its open runs. Adding a
//! database moves some ids to it, while their earlier runs stay where they
//! were, so a start read every database for the id's runs: with one database
//! down, every start under an id waited for it.
//!
//! The primary now keeps every list of databases engines have run with, and a
//! start reads the database its id routes to under each. These tests check
//! that an id stays held across a database being added, by engines with
//! either list; that a start whose id never routed to a database that does
//! not answer goes on, and one whose id did does not; and that runs written
//! before the lists were kept are read everywhere until a check finds each on
//! its id's database.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test workflow_id_databases -- --ignored --test-threads=1
//! ```

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use orcher_cluster::NamespacePlacement;
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use orcher_storage::schema::types::execution::WorkflowExecution;
use orcher_storage::sharding::database_layouts::{workflow_id_anchor, DatabaseLayouts};
use orcher_storage::sharding::ShardPoolResolver;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use uuid::Uuid;

const NAMESPACE: &str = "workflow-id-databases";
const NAME: &str = "workflow_id_databases";

fn options() -> PgConnectOptions {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    PgConnectOptions::from_str(&url).expect("TEST_DATABASE_URL")
}

/// Database `db` of the set `set`, each set apart from the other tests' and
/// from each other test here, since the primary keeps the lists.
fn database_name(set: &str, db: usize) -> String {
    let base = options()
        .get_database()
        .unwrap_or("orcher_test")
        .to_string();
    format!("{base}_ids_{set}_{db}")
}

async fn connect(set: &str, db: usize) -> PgPool {
    PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options().database(&database_name(set, db)))
        .await
        .expect("connect to a test database")
}

/// A pool to a database that does not answer: nothing listens on port 1.
fn unreachable() -> PgPool {
    PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(2))
        .connect_lazy_with(options().host("127.0.0.1").port(1))
}

/// `count` databases of `set`, created, migrated and emptied of runs and lists.
async fn prepare(set: &str, count: usize) -> Vec<PgPool> {
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options())
        .await
        .expect("connect to the test database");
    for db in 0..count {
        let name = database_name(set, db);
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
                .bind(&name)
                .fetch_one(&admin)
                .await
                .expect("look for a database");
        if !exists {
            sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
                .execute(&admin)
                .await
                .expect("create a database");
        }
    }
    admin.close().await;
    let mut pools = Vec::new();
    for db in 0..count {
        let pool = connect(set, db).await;
        orcher_storage::setup::run_migrations(&pool)
            .await
            .expect("migrate a database");
        for table in [
            "workflow_executions",
            "database_layouts",
            "database_layout_checks",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {table}")))
                .execute(&pool)
                .await
                .expect("empty a table");
        }
        pools.push(pool);
    }
    pools
}

/// An engine over `pools`, the first the primary: its placement, and its
/// runs routed by it.
struct Engine {
    placement: Arc<NamespacePlacement>,
    runs: WorkflowExecutionRepository,
}

impl Engine {
    /// An engine that keeps the lists of databases, as this version does:
    /// it records its own and reads every one.
    async fn recording(pools: Vec<PgPool>) -> (Self, Arc<DatabaseLayouts>, bool) {
        let engine = Self::older(pools.clone());
        let recorded = DatabaseLayouts::record(&pools[0], engine.placement.as_ref())
            .await
            .expect("record the list of databases")
            .expect("lists can be kept");
        let layouts = Arc::new(recorded.layouts);
        engine.placement.set_layouts(layouts.clone());
        (engine, layouts, recorded.new)
    }

    /// An engine with `layouts` read by another: one that cannot read a
    /// database's identity, because the database does not answer.
    fn with_layouts(pools: Vec<PgPool>, layouts: Arc<DatabaseLayouts>) -> Self {
        let engine = Self::older(pools);
        engine.placement.set_layouts(layouts);
        engine
    }

    /// An engine older than the lists: it reads every database.
    fn older(pools: Vec<PgPool>) -> Self {
        let placement = Arc::new(NamespacePlacement::new(pools.clone()));
        let runs = WorkflowExecutionRepository::new(pools[0].clone());
        runs.set_shard_resolver(placement.clone());
        Self { placement, runs }
    }

    /// The position of the database `id` routes to among `databases`.
    fn position(&self, id: Uuid, databases: usize) -> usize {
        let vshards = ShardPoolResolver::vshards(self.placement.as_ref()).expect("one shard space");
        self.placement
            .position_among(id, databases, vshards)
            .expect("the placement places runs")
    }

    /// Start a run holding `workflow_id`, written where this engine writes
    /// it: beside the id.
    async fn hold(&self, workflow_id: &str) -> WorkflowExecution {
        let id = self.runs.new_run_id(None, NAMESPACE, Some(workflow_id));
        let mut run = new_run(workflow_id);
        run.id = orcher_common::types::identifiers::ExecutionId::from_uuid(id);
        run.execution_id = id.to_string();
        self.create(&run).await;
        run
    }

    async fn create(&self, run: &WorkflowExecution) {
        self.runs
            .create_with_outbox_task(
                run,
                serde_json::json!({ "execution_id": run.execution_id }),
                format!("{NAME}:{}", run.execution_id),
                NAME,
            )
            .await
            .expect("create a run");
    }

    async fn holder(&self, workflow_id: &str) -> Option<String> {
        self.runs
            .open_run_holding(None, NAMESPACE, workflow_id)
            .await
            .expect("look up the holder")
            .map(|run| run.execution_id)
    }
}

fn new_run(workflow_id: &str) -> WorkflowExecution {
    let mut run = WorkflowExecution::builder()
        .workflow_name(NAME.to_string())
        .workflow_version("1".to_string())
        .namespace(NAMESPACE.to_string())
        .parameters(serde_json::json!({}))
        .build();
    run.task_queue = NAME.to_string();
    run.workflow_id = Some(workflow_id.to_string());
    run.holds_workflow_id = true;
    run.status = "running".to_string();
    run
}

/// A workflow id whose anchor routes to database `two` of two and `three`
/// of three.
fn id_routed(engine: &Engine, two: usize, three: usize) -> String {
    loop {
        let workflow_id = format!("{NAME}-{}", Uuid::new_v4().simple());
        let anchor = workflow_id_anchor(None, NAMESPACE, &workflow_id);
        if engine.position(anchor, 2) == two && engine.position(anchor, 3) == three {
            return workflow_id;
        }
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_workflow_id_stays_held_when_a_database_is_added() {
    let pools = prepare("added", 3).await;
    let (two, two_layouts, new) = Engine::recording(pools[..2].to_vec()).await;
    assert!(new, "the first list is recorded");
    assert!(two_layouts.complete(), "nothing was written before");

    // A run held on database 1, which its id stops routing to once a third
    // database is added: it routes to database 2 then.
    let moved = id_routed(&two, 1, 2);
    let held = two.hold(&moved).await;

    let (three, three_layouts, new) = Engine::recording(pools.clone()).await;
    assert!(new, "a database added is a new list");
    assert!(
        three_layouts.complete(),
        "every engine since recorded its list"
    );
    assert_eq!(
        three.holder(&moved).await,
        Some(held.execution_id.clone()),
        "an engine with the new list finds the run held under the old one"
    );
    let found = three
        .runs
        .start_lookups(None, NAMESPACE, Some(&moved), None)
        .await
        .expect("look up a start");
    assert_eq!(
        found.holder.map(|r| r.execution_id),
        Some(held.execution_id.clone()),
        "a start under the id sees it held"
    );

    // A run the new list puts on the added database.
    // (Shards are laid out in blocks, so every id on the added database was
    // on database 1 before.)
    let added = id_routed(&two, 1, 2);
    let on_added = three.hold(&added).await;
    assert_eq!(
        three.holder(&added).await,
        Some(on_added.execution_id.clone())
    );

    // An engine not yet restarted with the added database cannot read it:
    // once it has read the new list, it refuses a start under an id that
    // routes there, rather than start a second run of it.
    two_layouts
        .refresh(&pools[0])
        .await
        .expect("read the lists again");
    for id in [&added, &moved] {
        assert!(
            two.runs
                .start_lookups(None, NAMESPACE, Some(id), None)
                .await
                .is_err(),
            "an id on the added database is not taken for free"
        );
    }
    let stayed = id_routed(&two, 0, 0);
    let on_first = two.hold(&stayed).await;
    assert_eq!(three.holder(&stayed).await, Some(on_first.execution_id));

    // An engine older than the lists reads every database, and so finds both.
    let older = Engine::older(pools.clone());
    assert_eq!(older.holder(&moved).await, Some(held.execution_id));
    assert_eq!(older.holder(&added).await, Some(on_added.execution_id));

    // Recording the same list again changes nothing.
    let (_, _, new) = Engine::recording(pools.clone()).await;
    assert!(!new);
    for pool in pools {
        pool.close().await;
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_start_waits_only_for_the_databases_its_id_routes_to() {
    let pools = prepare("down", 3).await;
    let (three, layouts, _) = Engine::recording(pools.clone()).await;
    // Database 2 stops answering.
    let down = Engine::with_layouts(
        vec![pools[0].clone(), pools[1].clone(), unreachable()],
        layouts,
    );

    let elsewhere = id_routed(&three, 0, 0);
    let held = three.hold(&elsewhere).await;
    let started = std::time::Instant::now();
    let found = down
        .runs
        .start_lookups(None, NAMESPACE, Some(&elsewhere), None)
        .await
        .expect("a start whose id never routed to the missing database goes on");
    assert_eq!(
        found.holder.map(|r| r.execution_id),
        Some(held.execution_id)
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "and does not wait for it: {:?}",
        started.elapsed()
    );

    let there = id_routed(&three, 1, 2);
    assert!(
        down.runs
            .start_lookups(None, NAMESPACE, Some(&there), None)
            .await
            .is_err(),
        "a start whose id routes to the missing database cannot tell the id is free"
    );
    for pool in pools {
        pool.close().await;
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn runs_written_before_the_lists_are_read_everywhere_until_checked() {
    let pools = prepare("before", 2).await;
    let older = Engine::older(pools.clone());
    // A run of an id on the database its id does not route to, as one
    // written before runs of an id were kept together can be.
    let workflow_id = format!("{NAME}-{}", Uuid::new_v4().simple());
    let home = older.position(workflow_id_anchor(None, NAMESPACE, &workflow_id), 2);
    let mut misplaced = new_run(&workflow_id);
    while older.position(misplaced.id.as_uuid(), 2) == home {
        misplaced = new_run(&workflow_id);
    }
    older.create(&misplaced).await;
    // And one written beside its id.
    let kept = older
        .hold(&format!("{NAME}-{}", Uuid::new_v4().simple()))
        .await;

    let (engine, layouts, new) = Engine::recording(pools.clone()).await;
    assert!(new);
    assert!(!layouts.complete(), "runs were written before the list");
    assert_eq!(
        engine.holder(&workflow_id).await,
        Some(misplaced.execution_id.clone()),
        "until runs' places are known, every database is read"
    );

    let checked = layouts
        .check_places(&pools[0], engine.placement.as_ref())
        .await
        .expect("check runs' places");
    assert_eq!(checked, Some(1), "the run off its id's database is found");
    assert!(!layouts.complete());
    assert_eq!(
        layouts
            .check_places(&pools[0], engine.placement.as_ref())
            .await
            .expect("check again"),
        None,
        "checked lately: not again until later"
    );

    // Once that run is gone, the next check marks every run's place known.
    sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
        .bind(misplaced.id.as_uuid())
        .execute(&pools[1 - home])
        .await
        .expect("delete the run");
    sqlx::query("DELETE FROM database_layout_checks")
        .execute(&pools[0])
        .await
        .expect("let the check run again");
    assert_eq!(
        layouts
            .check_places(&pools[0], engine.placement.as_ref())
            .await
            .expect("check runs' places"),
        Some(0)
    );
    assert!(layouts.complete());
    assert_eq!(
        engine.holder(kept.workflow_id.as_deref().unwrap()).await,
        Some(kept.execution_id)
    );
    for pool in pools {
        pool.close().await;
    }
}
