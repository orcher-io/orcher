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
            "database_layout_active",
            "engine_database_lists",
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
        self.try_create(run).await.expect("create a run");
    }

    async fn try_create(&self, run: &WorkflowExecution) -> orcher_common::error::OrcherResult<()> {
        self.runs
            .create_with_outbox_task(
                run,
                serde_json::json!({ "execution_id": run.execution_id }),
                format!("{NAME}:{}", run.execution_id),
                NAME,
            )
            .await
            .map(|_| ())
    }

    /// A run holding `workflow_id` as this engine makes one, not written.
    fn holding(&self, workflow_id: &str) -> WorkflowExecution {
        let id = self.runs.new_run_id(None, NAMESPACE, Some(workflow_id));
        let mut run = new_run(workflow_id);
        run.id = orcher_common::types::identifiers::ExecutionId::from_uuid(id);
        run.execution_id = id.to_string();
        run
    }

    /// Start a run with no workflow id, as this engine makes one.
    async fn start(&self) -> WorkflowExecution {
        let id = self.runs.new_run_id(None, NAMESPACE, None);
        let mut run = new_run("");
        run.workflow_id = None;
        run.holds_workflow_id = false;
        run.id = orcher_common::types::identifiers::ExecutionId::from_uuid(id);
        run.execution_id = id.to_string();
        self.create(&run).await;
        run
    }

    /// The position among `pools` of the database this engine routes `id` to.
    fn database_of(&self, id: Uuid) -> usize {
        let pool = ShardPoolResolver::pool_for_workflow(self.placement.as_ref(), None, id);
        ShardPoolResolver::all_pools(self.placement.as_ref())
            .iter()
            .position(|p| std::ptr::eq(*p, pool))
            .expect("routed to one of the engine's databases")
    }

    /// Whether this engine finds run `id` by its id, where it routes it.
    async fn finds(&self, id: Uuid) -> bool {
        self.runs
            .find_by_id(id)
            .await
            .expect("look up a run")
            .is_some()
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

    // A run held on database 1, which its id routes to database 2 under a
    // list of three.
    let moved = id_routed(&two, 1, 2);
    let held = two.hold(&moved).await;

    // An engine restarted with a third database, while the first still runs.
    let (three, three_layouts, new) = Engine::recording(pools.clone()).await;
    assert!(new, "a database added is a new list");
    assert_eq!(
        three_layouts.active_epoch(),
        0,
        "new runs keep the old list while an engine with it runs"
    );
    assert!(three_layouts.switching());
    assert_eq!(three.holder(&moved).await, Some(held.execution_id.clone()));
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

    // Meanwhile the new engine makes runs under the old list, which the old
    // engine finds where it looks.
    let early = id_routed(&two, 1, 2);
    let early_run = three.hold(&early).await;
    let plain = three.start().await;
    two_layouts
        .refresh(&pools[0])
        .await
        .expect("read the lists");
    for run in [&early_run, &plain] {
        assert!(two.finds(run.id.as_uuid()).await, "the old engine finds it");
        assert!(three.finds(run.id.as_uuid()).await);
    }
    assert_eq!(
        two.holder(&early).await,
        Some(early_run.execution_id.clone())
    );

    // A shard's generation is published, before the switch, to the database
    // its runs will go to after it: a shard held from before still takes
    // their writes then.
    let after_switch = loop {
        let id = orcher_storage::sharding::database_layouts::stamp(Uuid::now_v7(), 1);
        if three.database_of(id) == 2 {
            break id;
        }
    };
    let shard = ShardPoolResolver::shard_of(three.placement.as_ref(), after_switch);
    let all = ShardPoolResolver::all_pools(three.placement.as_ref());
    assert!(
        ShardPoolResolver::pools_for_shard(three.placement.as_ref(), shard)
            .iter()
            .any(|p| std::ptr::eq(*p, all[2])),
        "the added database holds the shard's generation before the switch"
    );

    // The old engine stops: new runs move to the new list.
    two_layouts.leave(&pools[0]).await;
    three_layouts
        .say_list(&pools[0])
        .await
        .expect("say the list");
    three_layouts
        .refresh(&pools[0])
        .await
        .expect("read the lists");
    assert_eq!(three_layouts.active_epoch(), 1);

    let added = id_routed(&two, 1, 2);
    let on_added = three.hold(&added).await;
    assert_eq!(
        three.database_of(on_added.id.as_uuid()),
        2,
        "on the added database"
    );
    assert_eq!(
        three.holder(&added).await,
        Some(on_added.execution_id.clone())
    );
    // Every run made before is still found where it was written.
    for run in [&held, &early_run, &plain] {
        assert!(
            three.finds(run.id.as_uuid()).await,
            "{} found",
            run.execution_id
        );
    }
    assert_eq!(three.holder(&moved).await, Some(held.execution_id.clone()));
    // A second start under an id held under the old list is refused.
    assert!(three
        .runs
        .start_lookups(None, NAMESPACE, Some(&moved), None)
        .await
        .expect("look up a start")
        .holder
        .is_some());

    // An engine with the old list cannot read the added database: it
    // refuses a start under an id that routes there rather than start a
    // second run of it, and it cannot start again with that list.
    two_layouts
        .refresh(&pools[0])
        .await
        .expect("read the lists");
    assert!(two
        .runs
        .start_lookups(None, NAMESPACE, Some(&added), None)
        .await
        .is_err());
    assert!(DatabaseLayouts::record(&pools[0], two.placement.as_ref())
        .await
        .is_err());

    // An engine older than the lists reads every database, and so finds both.
    let older = Engine::older(pools.clone());
    assert_eq!(older.holder(&moved).await, Some(held.execution_id));
    assert_eq!(older.holder(&added).await, Some(on_added.execution_id));

    // Recording the same list again changes nothing.
    let (_, _, new) = Engine::recording(pools.clone()).await;
    assert!(!new);

    // A list that leaves out or reorders a database is refused, names it,
    // and records nothing, so the right list still starts after it.
    for (wrong, names) in [
        (vec![pools[0].clone()], "shard database"),
        (
            vec![pools[0].clone(), pools[2].clone(), pools[1].clone()],
            "order",
        ),
    ] {
        let engine = Engine::older(wrong);
        let refused = DatabaseLayouts::record(&pools[0], engine.placement.as_ref())
            .await
            .expect_err("refused");
        assert!(refused.to_string().contains(names), "{refused}");
    }
    let (_, _, new) = Engine::recording(pools.clone()).await;
    assert!(!new, "the right list still starts");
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

/// Docs' case: runs open before the list of databases grows, from one to two
/// and from two to three, are all found after it, with every engine stopped
/// for the change or with engines restarted one at a time.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn runs_open_before_the_list_grows_are_found_after_it() {
    for (from, to, one_at_a_time) in [(1, 2, false), (2, 3, false), (1, 2, true), (2, 3, true)] {
        let set = format!("grow{from}{to}{}", if one_at_a_time { "r" } else { "s" });
        let pools = prepare(&set, to).await;
        let (old, old_layouts, _) = Engine::recording(pools[..from].to_vec()).await;
        let mut runs = Vec::new();
        for n in 0..60 {
            runs.push(match n % 2 {
                0 => old.start().await,
                _ => {
                    old.hold(&format!("{NAME}-{}", Uuid::new_v4().simple()))
                        .await
                }
            });
        }
        if !one_at_a_time {
            old_layouts.leave(&pools[0]).await;
        }
        let (new, new_layouts, _) = Engine::recording(pools.clone()).await;
        if one_at_a_time {
            // Both run for a while: runs either makes are found by both.
            for _ in 0..10 {
                runs.push(new.start().await);
            }
            old_layouts
                .refresh(&pools[0])
                .await
                .expect("read the lists");
            for run in &runs {
                assert!(
                    old.finds(run.id.as_uuid()).await,
                    "{set}: old engine finds it"
                );
            }
            new_layouts.say_list(&pools[0]).await.expect("say the list");
            assert_eq!(
                new_layouts.active_epoch(),
                0,
                "{set}: the old engine still runs"
            );
            old_layouts.leave(&pools[0]).await;
        }
        new_layouts.say_list(&pools[0]).await.expect("say the list");
        new_layouts
            .refresh(&pools[0])
            .await
            .expect("read the lists");
        assert_eq!(
            new_layouts.active_epoch(),
            1,
            "{set}: no engine has the old list"
        );
        for run in &runs {
            assert!(
                new.finds(run.id.as_uuid()).await,
                "{set}: {} found",
                run.execution_id
            );
            if let Some(workflow_id) = run.workflow_id.as_deref() {
                assert_eq!(
                    new.holder(workflow_id).await,
                    Some(run.execution_id.clone()),
                    "{set}: its id still held"
                );
            }
        }
        // New runs spread over the added database too.
        let mut on_added = 0;
        for _ in 0..60 {
            let run = new.start().await;
            assert!(new.finds(run.id.as_uuid()).await);
            on_added += usize::from(new.database_of(run.id.as_uuid()) == to - 1);
        }
        assert!(on_added > 0, "{set}: new runs reach the added database");
        for pool in pools {
            pool.close().await;
        }
    }
}

/// A cluster whose runs were written before this version, started with a
/// list that would look for them elsewhere, refuses to start, rather than
/// lose them; started with their list first, it keeps them.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_grown_list_over_older_runs_is_refused_until_their_list_is_recorded() {
    for (from, to) in [(1, 2), (2, 3)] {
        let set = format!("first{from}{to}");
        let pools = prepare(&set, to).await;
        let older = Engine::older(pools[..from].to_vec());
        let mut runs = Vec::new();
        for _ in 0..40 {
            runs.push(older.start().await);
        }
        let grown = Engine::older(pools.clone());
        assert!(
            DatabaseLayouts::record(&pools[0], grown.placement.as_ref())
                .await
                .is_err(),
            "{set}: refused"
        );
        let (_, first, _) = Engine::recording(pools[..from].to_vec()).await;
        first.leave(&pools[0]).await;
        let (new, layouts, _) = Engine::recording(pools.clone()).await;
        layouts.say_list(&pools[0]).await.expect("say the list");
        for run in &runs {
            assert!(new.finds(run.id.as_uuid()).await, "{set}: found");
        }
        for pool in pools {
            pool.close().await;
        }
    }
}

/// Engines that disagree on the list new runs are made under, as they can
/// for a few seconds after it changes, start one run per workflow id
/// between them, though each writes it to another database.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn starts_racing_across_a_switch_hold_one_run() {
    let pools = prepare("race", 3).await;
    let (two, two_layouts, _) = Engine::recording(pools[..2].to_vec()).await;
    let (behind, behind_layouts, _) = Engine::recording(pools.clone()).await;
    let (ahead, ahead_layouts, _) = Engine::recording(pools.clone()).await;
    two_layouts.leave(&pools[0]).await;
    ahead_layouts
        .say_list(&pools[0])
        .await
        .expect("say the list");
    ahead_layouts
        .refresh(&pools[0])
        .await
        .expect("read the lists");
    // One engine has read the switch, the other not yet.
    assert_eq!(ahead_layouts.active_epoch(), 1);
    assert_eq!(behind_layouts.active_epoch(), 0);

    let mut held = 0;
    for _ in 0..20 {
        let workflow_id = id_routed(&two, 1, 2);
        let a = behind.holding(&workflow_id);
        let b = ahead.holding(&workflow_id);
        assert_eq!(behind.database_of(a.id.as_uuid()), 1);
        assert_eq!(ahead.database_of(b.id.as_uuid()), 2);
        let (ra, rb) = tokio::join!(behind.try_create(&a), ahead.try_create(&b));
        assert_eq!(
            usize::from(ra.is_ok()) + usize::from(rb.is_ok()),
            1,
            "one run holds {workflow_id}: {ra:?} {rb:?}"
        );
        for refused in [ra, rb].into_iter().filter_map(Result::err) {
            assert!(
                orcher_storage::repositories::domains::workflow_execution::is_workflow_id_held(
                    &refused
                ),
                "refused as held: {refused}"
            );
        }
        held += 1;
    }
    assert_eq!(held, 20);
    for pool in pools {
        pool.close().await;
    }
}

/// A run's database comes from the list number in its id, not from any
/// clock: engines whose clocks are hours apart make ids every engine routes
/// alike, before and after the list changes.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn engines_with_skewed_clocks_route_every_run_alike() {
    use orcher_storage::sharding::database_layouts::epoch_of;
    use uuid::{NoContext, Timestamp};
    let pools = prepare("clocks", 3).await;
    let (two, two_layouts, _) = Engine::recording(pools[..2].to_vec()).await;
    let (a, a_layouts, _) = Engine::recording(pools.clone()).await;
    let (b, b_layouts, _) = Engine::recording(pools.clone()).await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // Ids as engines with clocks a day behind, on time, and a day ahead make
    // them.
    let at = |skew: i64| {
        Uuid::new_v7(Timestamp::from_unix(
            NoContext,
            (now as i64 + skew) as u64,
            0,
        ))
    };
    let skews = [-86_400, -3_600, 0, 3_600, 86_400];
    let before: Vec<Uuid> = skews.iter().map(|&s| a_layouts.mint(at(s))).collect();
    let made_by_old: Vec<Uuid> = skews.iter().map(|&s| at(s)).collect();

    two_layouts.leave(&pools[0]).await;
    a_layouts.say_list(&pools[0]).await.expect("say the list");
    a_layouts.refresh(&pools[0]).await.expect("read the lists");
    // b reads the switch late, as an engine can.
    let after: Vec<Uuid> = skews
        .iter()
        .flat_map(|&s| (0..20).map(move |_| s))
        .map(|s| a_layouts.mint(at(s)))
        .collect();
    b_layouts.refresh(&pools[0]).await.expect("read the lists");

    for id in before.iter().chain(&made_by_old) {
        assert_eq!(epoch_of(*id), 0);
        assert_eq!(a.database_of(*id), b.database_of(*id));
        assert_eq!(
            a.database_of(*id),
            two.database_of(*id),
            "as the old engine did"
        );
    }
    let mut on_added = 0;
    for id in &after {
        assert_eq!(epoch_of(*id), 1);
        assert_eq!(a.database_of(*id), b.database_of(*id));
        on_added += usize::from(a.database_of(*id) == 2);
    }
    assert!(on_added > 0);
    for pool in pools {
        pool.close().await;
    }
}

/// Many starts at once all go through while a database is added.
///
/// Each holds its workflow id with a connection of the primary and writes its
/// run with another, so the holds must leave room in the pool for the writes.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn many_starts_at_once_while_a_database_is_added() {
    let pools = prepare("probe_many", 2).await;
    let (_old, _l, _) = Engine::recording(vec![pools[0].clone()]).await;
    let new_pools = vec![
        PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(10))
            .connect_with(options().database(&database_name("probe_many", 0)))
            .await
            .unwrap(),
        PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(10))
            .connect_with(options().database(&database_name("probe_many", 1)))
            .await
            .unwrap(),
    ];
    let (new, layouts, _) = Engine::recording(new_pools).await;
    assert!(layouts.switching(), "a database is being added");
    let new = Arc::new(new);
    for n in [2usize, 4, 16, 40] {
        let at = std::time::Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..n {
            let new = new.clone();
            set.spawn(async move {
                let run = new.holding(&format!("p-{}", Uuid::new_v4()));
                new.try_create(&run).await.map_err(|e| e.to_string())
            });
        }
        let (mut ok, mut bad, mut text) = (0, 0, String::new());
        while let Some(r) = set.join_next().await {
            match r.unwrap() {
                Ok(()) => ok += 1,
                Err(e) => {
                    bad += 1;
                    text = e
                }
            }
        }
        assert_eq!(
            (ok, bad),
            (n, 0),
            "{n} starts at once, in {:?}: {text}",
            at.elapsed()
        );
    }
}

/// Starts through the gRPC service, on the engine's databases.
mod batches {
    use super::*;
    use orcher_core::engine::queues::outbox::OutboxQueue;
    use orcher_core::events::EventBus;
    use orcher_core::grpc::services::WorkflowService;
    use orcher_core::workflows::{JournalService, WorkflowExecutionService};
    use orcher_events::bus::EventBusConfig;
    use orcher_proto::orcher::v1::workflow_service_server::WorkflowService as _;
    use orcher_proto::orcher::v1::{BatchStartWorkflowRequest, StartWorkflowRequest};
    use orcher_storage::repositories::domains::{
        coordination::OutboxRepository, journal::JournalRepository,
    };
    use tonic::Request;

    fn service(engine: &Engine, pool: &PgPool) -> WorkflowService {
        let repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
        repo.set_shard_resolver(engine.placement.clone());
        let outbox = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
            pool.clone(),
        )))));
        let runs = Arc::new(WorkflowExecutionService::new(
            repo.clone(),
            Arc::new(JournalService::new(Arc::new(JournalRepository::new(
                pool.clone(),
            )))),
            outbox,
            EventBus::new(EventBusConfig::default()),
            pool.clone(),
        ));
        WorkflowService::new(runs, repo)
    }

    fn start(workflow_id: &str) -> StartWorkflowRequest {
        StartWorkflowRequest {
            workflow_id: workflow_id.to_string(),
            workflow_type: NAME.into(),
            task_queue: NAME.into(),
            namespace: NAMESPACE.into(),
            ..Default::default()
        }
    }

    async fn runs_of(pools: &[PgPool], workflow_id: &str) -> i64 {
        let mut runs = 0;
        for pool in pools {
            runs += sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM workflow_executions WHERE workflow_id = $1",
            )
            .bind(workflow_id)
            .fetch_one(pool)
            .await
            .expect("count runs");
        }
        runs
    }

    /// A batch whose ids are on two databases, one of them refused: the
    /// refusal names that id, and no run of the batch is left on the other
    /// database, which would otherwise have committed first.
    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn a_batch_refused_on_one_database_starts_nothing_on_another() {
        let pools = prepare("batch-refused", 2).await;
        let (engine, _, _) = Engine::recording(pools.clone()).await;
        let service = service(&engine, &pools[0]);
        for _ in 0..5 {
            let done = id_routed(&engine, 1, 1);
            service
                .start_workflow(Request::new(start(&done)))
                .await
                .expect("the first start");
            for pool in &pools {
                sqlx::query(
                    "UPDATE workflow_executions SET status = 'completed', completed_at = NOW() \
                     WHERE workflow_id = $1",
                )
                .bind(&done)
                .execute(pool)
                .await
                .expect("complete it");
            }
            let fresh: Vec<String> = (0..4).map(|_| id_routed(&engine, 0, 0)).collect();
            let mut workflows: Vec<_> = fresh.iter().map(|id| start(id)).collect();
            workflows.push(start(&done));
            let refused = service
                .batch_start_workflow(Request::new(BatchStartWorkflowRequest { workflows }))
                .await
                .expect_err("the completed id is refused");
            assert_eq!(refused.code(), tonic::Code::AlreadyExists, "{refused:?}");
            assert!(refused.message().starts_with("workflow[4]"), "{refused:?}");
            for id in &fresh {
                assert_eq!(runs_of(&pools, id).await, 0, "a run of {id} was left");
            }
            assert_eq!(runs_of(&pools, &done).await, 1);
        }
    }
}
