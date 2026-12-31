//! What the task queue endpoint reads: who polls a queue, and what waits on
//! it.
//!
//! A run on a queue nobody polls sits open with nothing to say why. Every
//! engine records the queues the processes it sees poll (V103), and a queue's
//! backlog is its claimable runs and its ready tasks.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test task_queue_view -- --ignored --test-threads=1
//! ```

use orcher_storage::repositories::domains::matching::{MatchTask, MatchingStore, PgMatchingStore};
use orcher_storage::repositories::domains::worker::{
    PollKind, SeenPoller, WorkerInstanceRepository,
};
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use sqlx::PgPool;
use uuid::Uuid;

const NAMESPACE: &str = "default";

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let pool = PgPool::connect(&url)
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    pool
}

/// A run on `task_queue` submitted `age_secs` ago at `priority`, claimable
/// unless `claimed`.
async fn run(pool: &PgPool, task_queue: &str, priority: i32, age_secs: f64, claimed: bool) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, priority, submitted_at,
            claimed_at
        )
        VALUES ($1, $2, $1, 'queued-up', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5,
                NOW() - make_interval(secs => $6),
                CASE WHEN $7 THEN NOW() END)
        "#,
    )
    .bind(id)
    .bind(Uuid::new_v4().to_string())
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(priority)
    .bind(age_secs)
    .bind(claimed)
    .execute(pool)
    .await
    .expect("insert a run");
    id
}

async fn clean(pool: &PgPool, task_queue: &str) {
    for q in [
        "DELETE FROM matching_partitions WHERE task_queue = $1",
        "DELETE FROM workflow_executions WHERE task_queue = $1",
        "DELETE FROM task_queue_pollers WHERE task_queue = $1",
    ] {
        let _ = sqlx::query(q).bind(task_queue).execute(pool).await;
    }
}

fn poller(task_queue: &str, kind: PollKind, instance: &str) -> SeenPoller {
    SeenPoller {
        organization_id: Uuid::nil(),
        namespace: NAMESPACE.to_string(),
        task_queue: task_queue.to_string(),
        kind,
        worker_instance_id: instance.to_string(),
        identity: format!("{instance}@host"),
    }
}

/// A queue's pollers are the processes recorded polling it, by kind; a queue
/// nobody polls has none, and a poller recorded long ago is not listed.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_queue_lists_the_processes_that_poll_it_and_nobody_else() {
    let pool = pool().await;
    let polled = format!("e2e-{}", Uuid::new_v4());
    let unpolled = format!("nobody-polls-{}", Uuid::new_v4());
    let repo = WorkerInstanceRepository::new(pool.clone());

    repo.record_pollers(&[
        poller(&polled, PollKind::Workflow, "process-a"),
        poller(&polled, PollKind::Task, "process-a"),
        poller(&polled, PollKind::Workflow, "process-b"),
        // The same one twice in a write is one row.
        poller(&polled, PollKind::Workflow, "process-b"),
    ])
    .await
    .expect("record pollers");
    // process-c polled the queue, but long ago.
    repo.record_pollers(&[poller(&polled, PollKind::Task, "process-c")])
        .await
        .expect("record an old poller");
    sqlx::query(
        "UPDATE task_queue_pollers SET last_seen = NOW() - interval '10 minutes' \
         WHERE task_queue = $1 AND worker_instance_id = 'process-c'",
    )
    .bind(&polled)
    .execute(&pool)
    .await
    .expect("age a poller");

    let pollers = repo
        .pollers_of(None, NAMESPACE, &polled, 60)
        .await
        .expect("read pollers");
    let mut seen: Vec<(String, String)> = pollers
        .iter()
        .map(|p| (p.worker_instance_id.clone(), p.kind.clone()))
        .collect();
    seen.sort();
    assert_eq!(
        seen,
        vec![
            ("process-a".to_string(), "task".to_string()),
            ("process-a".to_string(), "workflow".to_string()),
            ("process-b".to_string(), "workflow".to_string()),
        ]
    );
    assert!(pollers.iter().all(|p| p.identity.ends_with("@host")));

    // Another organization's view of the queue sees none of them.
    let other = repo
        .pollers_of(Some(Uuid::new_v4()), NAMESPACE, &polled, 60)
        .await
        .expect("read another organization's pollers");
    assert!(other.is_empty());

    let nobody = repo
        .pollers_of(None, NAMESPACE, &unpolled, 60)
        .await
        .expect("read an unpolled queue's pollers");
    assert!(nobody.is_empty());

    // Forgetting old processes forgets their queues too.
    repo.forget_older_than(300).await.expect("forget");
    let left: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM task_queue_pollers WHERE task_queue = $1")
            .bind(&polled)
            .fetch_one(&pool)
            .await
            .expect("count pollers");
    assert_eq!(left, 3);

    clean(&pool, &polled).await;
}

/// The runs a poller could claim are counted, claimed ones not, and the
/// oldest is the oldest of every priority, not of the highest.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_queues_claimable_runs_are_counted_with_the_oldest_of_any_priority() {
    let pool = pool().await;
    let task_queue = format!("nobody-polls-{}", Uuid::new_v4());
    let executions = WorkflowExecutionRepository::new(pool.clone());

    let empty = executions
        .claimable_backlog(&task_queue, NAMESPACE, None)
        .await
        .expect("read an empty backlog");
    assert_eq!(empty.waiting, 0);
    assert!(empty.oldest.is_none());

    run(&pool, &task_queue, 50, 10.0, false).await;
    run(&pool, &task_queue, 0, 300.0, false).await;
    run(&pool, &task_queue, 0, 20.0, false).await;
    // Claimed, and older than all: not waiting.
    run(&pool, &task_queue, 0, 3600.0, true).await;

    let backlog = executions
        .claimable_backlog(&task_queue, NAMESPACE, None)
        .await
        .expect("read the backlog");
    assert_eq!(backlog.waiting, 3);
    assert!(!backlog.capped);
    let oldest = backlog.oldest.expect("an oldest run");
    let age = orcher_common::types::time::Timestamptz::now().signed_duration_since(oldest);
    assert!(
        (290..=400).contains(&age.as_secs()),
        "the oldest is the 300 s old run at priority 0, read {}s old",
        age.as_secs()
    );

    let elsewhere = executions
        .claimable_backlog(&task_queue, NAMESPACE, Some(Uuid::new_v4()))
        .await
        .expect("read another organization's backlog");
    assert_eq!(elsewhere.waiting, 0);

    clean(&pool, &task_queue).await;
}

/// A queue's ready tasks are counted, a claimed one not.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_queues_ready_tasks_are_counted() {
    let pool = pool().await;
    let task_queue = format!("tasks-{}", Uuid::new_v4());
    let store = PgMatchingStore::new(pool.clone());
    let workflow = run(&pool, &format!("{task_queue}-runs"), 0, 1.0, true).await;

    let empty = store
        .ready_backlog(NAMESPACE, &task_queue, None)
        .await
        .expect("read an empty backlog");
    assert_eq!(empty, Default::default());

    for _ in 0..3 {
        store
            .enqueue(&MatchTask {
                task_id: Uuid::new_v4(),
                namespace: NAMESPACE.to_string(),
                task_queue: task_queue.clone(),
                workflow_id: workflow,
                payload: serde_json::json!({}),
                organization_id: None,
            })
            .await
            .expect("enqueue a task");
    }
    store
        .claim(
            NAMESPACE,
            &task_queue,
            "owner",
            std::time::Duration::from_secs(30),
            None,
        )
        .await
        .expect("claim one")
        .expect("a task to claim");

    let backlog = store
        .ready_backlog(NAMESPACE, &task_queue, None)
        .await
        .expect("read the backlog");
    assert_eq!(backlog.waiting, 2);
    assert!(backlog.oldest.is_some());

    clean(&pool, &task_queue).await;
    clean(&pool, &format!("{task_queue}-runs")).await;
}

/// Asked for one organization, a queue's backlog counts that organization's
/// ready tasks and the unstamped ones of its runs, and no other
/// organization's; asked for none, it counts them all.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_queues_backlog_for_an_organization_counts_only_its_own_tasks() {
    let pool = pool().await;
    let task_queue = format!("tasks-{}", Uuid::new_v4());
    let runs = format!("{task_queue}-runs");
    let store = PgMatchingStore::new(pool.clone());
    let (ours, theirs) = (Uuid::new_v4(), Uuid::new_v4());
    let our_run = run(&pool, &runs, 0, 1.0, true).await;
    sqlx::query("UPDATE workflow_executions SET organization_id = $2 WHERE id = $1")
        .bind(our_run)
        .bind(ours)
        .execute(&pool)
        .await
        .expect("give the run its organization");
    let their_run = run(&pool, &runs, 0, 1.0, true).await;

    let enqueue = |workflow_id: Uuid, organization_id: Option<Uuid>| {
        let store = store.clone();
        let task_queue = task_queue.clone();
        async move {
            store
                .enqueue(&MatchTask {
                    task_id: Uuid::new_v4(),
                    namespace: NAMESPACE.to_string(),
                    task_queue,
                    workflow_id,
                    payload: serde_json::json!({}),
                    organization_id,
                })
                .await
                .expect("enqueue a task");
        }
    };
    // Two of ours, stamped; one of ours from before rows were stamped; three
    // of theirs.
    enqueue(our_run, Some(ours)).await;
    enqueue(our_run, Some(ours)).await;
    enqueue(our_run, None).await;
    for _ in 0..3 {
        enqueue(their_run, Some(theirs)).await;
    }

    let backlog = |organization: Option<Uuid>| {
        let store = store.clone();
        let task_queue = task_queue.clone();
        async move {
            store
                .ready_backlog(NAMESPACE, &task_queue, organization)
                .await
                .expect("read the backlog")
        }
    };
    let our_backlog = backlog(Some(ours)).await;
    assert_eq!(
        our_backlog.waiting, 3,
        "ours, and the unstamped one of our run"
    );
    assert!(our_backlog.oldest.is_some());
    assert_eq!(backlog(Some(theirs)).await.waiting, 3);
    let nobodys = backlog(Some(Uuid::new_v4())).await;
    assert_eq!(nobodys.waiting, 0);
    assert!(nobodys.oldest.is_none());
    assert_eq!(backlog(None).await.waiting, 6);

    clean(&pool, &task_queue).await;
    clean(&pool, &runs).await;
}
