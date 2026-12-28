//! A run is found on its own database by its execution id.
//!
//! With more than one database, a run's rows live on the database its routing
//! id hashes to. Requests name a run by its execution id, which used to be a
//! second id with no relation to the routing one, so every statement keyed by
//! it tried each database in turn, starting with the first, until one held
//! the run. A run on the last of four databases cost a statement on all four,
//! and the first database ran a statement for every run in the cluster
//! (orcher-io/orcher#245).
//!
//! A new run's execution id is now its routing id, and those statements try
//! the run's own database first. The test spreads runs over four databases,
//! runs a few of those statements for each, and counts the scans of
//! `workflow_executions` each database made meanwhile: each database scans
//! only for its own runs. A run made before, whose execution id is not its
//! routing id, is still found by trying the others.
//!
//! Requires PostgreSQL. The statistics are reported when a connection ends, so
//! the engine's pools are closed before they are read. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test runs_found_on_their_own_database -- --ignored --test-threads=1
//! ```

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use orcher_cluster::{MultiPoolRouter, ShardRouter};
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use orcher_storage::schema::types::execution::WorkflowExecution;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use uuid::Uuid;

const DATABASES: usize = 4;
/// Runs spread over the databases; with this many, each database holds some
/// but for a vanishing chance, which the test reports rather than passes.
const RUNS: usize = 24;
const NAMESPACE: &str = "runs-found-on-their-own-database";
const NAME: &str = "runs_found_on_their_own_database";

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

async fn connect(db: usize) -> PgPool {
    PgPoolOptions::new()
        .max_connections(4)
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

/// The engine's view of the databases: one pool each, a router over them and
/// the repository routed by it.
struct Engine {
    pools: Vec<PgPool>,
    router: Arc<MultiPoolRouter>,
    runs: WorkflowExecutionRepository,
}

impl Engine {
    async fn new() -> Self {
        let mut pools = Vec::new();
        for db in 0..DATABASES {
            pools.push(connect(db).await);
        }
        let router = Arc::new(MultiPoolRouter::with_vshards(pools.clone(), 64));
        let runs = WorkflowExecutionRepository::new(pools[0].clone());
        runs.set_shard_resolver(router.clone());
        Self {
            pools,
            router,
            runs,
        }
    }

    /// The database the router puts routing id `id` on.
    fn database_of(&self, id: Uuid) -> usize {
        let pool = ShardRouter::pool_for_workflow(self.router.as_ref(), &id.to_string());
        ShardRouter::all_pools(self.router.as_ref())
            .iter()
            .position(|p| std::ptr::eq(*p, pool))
            .expect("the router picks one of its pools")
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

    async fn close(self) {
        for pool in self.pools {
            pool.close().await;
        }
    }
}

/// [`RUNS`] new runs, or a few more, so that every database holds at least
/// one: a run's database follows from its random id, so 24 of them missed
/// one of four databases now and then, and the test failed by chance.
fn spread(engine: &Engine) -> Vec<WorkflowExecution> {
    let mut runs = Vec::new();
    let mut held = [0usize; DATABASES];
    while runs.len() < RUNS || held.contains(&0) {
        let run = new_run();
        let db = engine.database_of(run.id.as_uuid());
        if runs.len() >= RUNS && held[db] > 0 {
            continue;
        }
        held[db] += 1;
        runs.push(run);
    }
    runs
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

/// Scans of `workflow_executions` database `db` has made so far.
async fn scans(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT COALESCE(idx_scan, 0) + COALESCE(seq_scan, 0) \
         FROM pg_stat_user_tables WHERE relname = 'workflow_executions'",
    )
    .fetch_one(pool)
    .await
    .expect("read the run statistics")
}

/// [`scans`] of every database once they have stopped moving: a backend
/// reports what it did when it ends, a moment after it closes.
async fn settled_scans() -> Vec<i64> {
    let mut readers = Vec::new();
    for db in 0..DATABASES {
        readers.push(connect(db).await);
    }
    let mut last = Vec::new();
    for reader in &readers {
        last.push(scans(reader).await);
    }
    let mut steady = 0;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let mut now = Vec::new();
        for reader in &readers {
            now.push(scans(reader).await);
        }
        steady = if now == last { steady + 1 } else { 0 };
        last = now;
        if steady == 3 {
            for reader in readers {
                reader.close().await;
            }
            return last;
        }
    }
    panic!("the run statistics never settled");
}

/// The statements this test runs for each run, all keyed by its execution id.
const STATEMENTS: i64 = 5;

async fn address(runs: &WorkflowExecutionRepository, execution_id: &str) {
    let found = runs
        .find_by_execution_id(execution_id)
        .await
        .expect("look the run up");
    assert!(
        found.is_some(),
        "run {execution_id} is found by its execution id"
    );
    runs.update_progress(execution_id, serde_json::json!({ "step": 1 }))
        .await
        .expect("record progress");
    runs.update_duration(execution_id, 5)
        .await
        .expect("record a duration");
    runs.release_claim_to_resume(execution_id)
        .await
        .expect("wake the run");
    runs.release_claim(execution_id)
        .await
        .expect("release the run's claim");
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn each_database_scans_only_for_its_own_runs() {
    prepare().await;

    let engine = Engine::new().await;
    let mut runs = Vec::new();
    let mut held = [0i64; DATABASES];
    for run in spread(&engine) {
        let id = run.id.as_uuid();
        assert_eq!(
            id.to_string(),
            run.execution_id,
            "a new run's routing id is its execution id"
        );
        let db = engine.database_of(id);
        held[db] += 1;
        engine.create(&run).await;
        runs.push(run.execution_id);
    }
    assert!(
        held.iter().all(|&n| n > 0),
        "every database should hold a run, but the runs landed {held:?}"
    );
    engine.close().await;

    let before = settled_scans().await;
    let engine = Engine::new().await;
    for execution_id in &runs {
        address(&engine.runs, execution_id).await;
    }
    engine.close().await;
    let after = settled_scans().await;

    let made: Vec<i64> = before.iter().zip(&after).map(|(b, a)| a - b).collect();
    for db in 0..DATABASES {
        let own = held[db] * STATEMENTS;
        assert!(
            made[db] <= own,
            "database {db} made {} scans of the runs table for {} runs of its own, \
             {STATEMENTS} statements each, so at most {own} were expected; by database \
             the scans were {made:?} for runs {held:?}",
            made[db],
            held[db],
        );
    }
}

/// A worker's poll for one of the runs it holds reads only those runs'
/// databases, when it may not take another run instead.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_poll_for_held_runs_reads_only_their_databases() {
    prepare().await;

    let engine = Engine::new().await;
    let mut held: Vec<Vec<String>> = vec![Vec::new(); DATABASES];
    for run in spread(&engine) {
        held[engine.database_of(run.id.as_uuid())].push(run.execution_id.clone());
        engine.create(&run).await;
    }
    assert!(
        held.iter().all(|runs| !runs.is_empty()),
        "every database should hold a run"
    );
    engine.close().await;

    const POLLS: i64 = 3;
    let before = settled_scans().await;
    let engine = Engine::new().await;
    // Each poll names the runs of one database only.
    for runs in &held {
        for _ in 0..POLLS {
            engine
                .runs
                .claim_one_of_from(
                    runs,
                    0,
                    NAME,
                    NAMESPACE,
                    "worker",
                    60,
                    None,
                    None,
                    None,
                    &[],
                )
                .await
                .expect("poll for held runs");
        }
    }
    engine.close().await;
    let after = settled_scans().await;

    let made: Vec<i64> = before.iter().zip(&after).map(|(b, a)| a - b).collect();
    for (db, scans) in made.iter().enumerate() {
        // A claimed run is read again by the claim's own lookups, so allow
        // a few scans per poll; a poll that read another database's runs
        // would add the polls of the other three databases.
        let bound = POLLS * 3;
        assert!(
            *scans <= bound,
            "database {db} made {scans} scans of the runs table for {POLLS} polls naming \
             its own runs, so at most {bound} were expected; by database the scans were \
             {made:?}"
        );
    }
}

/// A claim of one run that is not claimable, as when another poll took it
/// first, reads only the run's own database: the claim and a look for the
/// run there, not a claim on every other database (#266).
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_claim_of_a_run_already_taken_reads_only_its_database() {
    prepare().await;

    let engine = Engine::new().await;
    let mut runs = Vec::new();
    let mut held = [0i64; DATABASES];
    for run in spread(&engine) {
        let on = engine.database_of(run.id.as_uuid());
        held[on] += 1;
        engine.create(&run).await;
        let claimed = engine
            .runs
            .claim_execution_by_id_from(&run.execution_id, "first", 60, None, None, None, &[])
            .await
            .expect("claim the run");
        assert!(claimed.is_some(), "a new run is claimed");
        runs.push((run.execution_id, on));
    }
    assert!(
        held.iter().all(|&n| n > 0),
        "every database should hold a run, but the runs landed {held:?}"
    );
    engine.close().await;

    // Each database's runs claimed again, one database at a time: no other
    // database is read for them. Counted as whether a database scanned at
    // all, which does not hang on how many scans a plan takes.
    for db in 0..DATABASES {
        let before = settled_scans().await;
        let engine = Engine::new().await;
        for (execution_id, _) in runs.iter().filter(|(_, on)| *on == db) {
            let claimed = engine
                .runs
                .claim_execution_by_id_from(execution_id, "second", 60, None, None, None, &[])
                .await
                .expect("claim the run again");
            assert!(claimed.is_none(), "a run claimed is not claimed again");
        }
        engine.close().await;
        let after = settled_scans().await;
        let made: Vec<i64> = before.iter().zip(&after).map(|(b, a)| a - b).collect();
        let scanned: Vec<usize> = (0..DATABASES).filter(|d| made[*d] > 0).collect();
        assert_eq!(
            scanned,
            vec![db],
            "claims of database {db}'s runs should read it alone; by database the \
             scans were {made:?}"
        );
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_run_whose_execution_id_is_not_its_routing_id_is_still_found() {
    prepare().await;

    let engine = Engine::new().await;
    let mut run = new_run();
    let home = engine.database_of(run.id.as_uuid());
    // A routing id on another database than its execution id points to, as
    // a run made before runs were routed by their execution id has.
    let elsewhere = std::iter::repeat_with(Uuid::new_v4)
        .find(|id| engine.database_of(*id) != home)
        .expect("an id on another database");
    run.id = orcher_common::types::identifiers::ExecutionId::from_uuid(elsewhere);
    engine.create(&run).await;

    address(&engine.runs, &run.execution_id).await;
    let found = engine
        .runs
        .find_by_execution_id(&run.execution_id)
        .await
        .expect("look the run up")
        .expect("the run is found");
    assert_eq!(found.progress, Some(serde_json::json!({ "step": 1 })));
    // And claimed by its execution id: not on the database that id names,
    // so the claim goes on to the others.
    let claimed = engine
        .runs
        .claim_execution_by_id_from(&run.execution_id, "worker", 60, None, None, None, &[])
        .await
        .expect("claim the run");
    assert!(claimed.is_some(), "the run is claimed where it is");
    engine.close().await;
}

/// A start's lookups, made together in one statement a database, find what
/// they found made one at a time: the run of an earlier start with the same
/// request id, the open run holding the workflow id, and its latest run,
/// wherever each is (#266).
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_starts_lookups_together_find_what_they_find_apart() {
    prepare().await;
    let engine = Engine::new().await;
    let workflow_id = format!("{NAME}-{}", Uuid::new_v4().simple());
    let request_id = format!("request-{}", Uuid::new_v4().simple());

    // An earlier run of the workflow id, closed, on a database of its own,
    // as a run from before runs of an id were kept together could be.
    let mut earlier = new_run();
    earlier.workflow_id = Some(workflow_id.clone());
    earlier.status = "completed".to_string();
    engine.create(&earlier).await;
    // The run holding the id now, beside the id.
    let mut holder = new_run();
    let id = engine.runs.new_run_id(None, NAMESPACE, Some(&workflow_id));
    holder.id = orcher_common::types::identifiers::ExecutionId::from_uuid(id);
    holder.execution_id = id.to_string();
    holder.workflow_id = Some(workflow_id.clone());
    holder.holds_workflow_id = true;
    engine.create(&holder).await;
    // A run another start made with the request id.
    let mut requested = new_run();
    requested.start_request_id = Some(request_id.clone());
    engine.create(&requested).await;

    let together = engine
        .runs
        .start_lookups(None, NAMESPACE, Some(&workflow_id), Some(&request_id))
        .await
        .expect("look up the start");
    let by_request = engine
        .runs
        .find_by_start_request(None, NAMESPACE, &request_id)
        .await
        .expect("look up the request");
    let holding = engine
        .runs
        .open_run_holding(None, NAMESPACE, &workflow_id)
        .await
        .expect("look up the holder");
    let latest = engine
        .runs
        .latest_run_named(None, NAMESPACE, &workflow_id)
        .await
        .expect("look up the latest run");
    let id = |run: &Option<WorkflowExecution>| run.as_ref().map(|r| r.execution_id.clone());
    assert_eq!(
        id(&together.by_request),
        Some(requested.execution_id.clone())
    );
    assert_eq!(id(&together.by_request), id(&by_request));
    assert_eq!(id(&together.holder), Some(holder.execution_id.clone()));
    assert_eq!(id(&together.holder), id(&holding));
    assert_eq!(id(&together.latest), Some(holder.execution_id.clone()));
    assert_eq!(id(&together.latest), id(&latest));

    // Only what is given is looked up.
    let request_only = engine
        .runs
        .start_lookups(None, NAMESPACE, None, Some(&request_id))
        .await
        .expect("look up the request alone");
    assert_eq!(id(&request_only.by_request), Some(requested.execution_id));
    assert!(request_only.holder.is_none() && request_only.latest.is_none());
    let id_only = engine
        .runs
        .start_lookups(None, NAMESPACE, Some(&workflow_id), None)
        .await
        .expect("look up the workflow id alone");
    assert!(id_only.by_request.is_none());
    assert_eq!(id(&id_only.holder), Some(holder.execution_id));
    engine.close().await;
}
