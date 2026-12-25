//! Priority on every handout path, and the starvation guard.
//!
//! A run's priority is what its tasks take when their command asks for none.
//! Every claim that hands work out by priority (a queue's matching
//! partition, its workflow activations, the actor operations waiting for a
//! worker) takes the highest first, and one claim in
//! [`OLDEST_FIRST_EVERY`] takes from the tier holding the oldest work, so a
//! lower priority is never starved by a steady stream of higher ones.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test dispatch_priority -- --ignored --test-threads=1
//! ```

use std::time::Duration;

use orcher_common::types::identifiers::{ExecutionId, WorkflowId};
use orcher_storage::repositories::domains::actor::{
    ActorReadyOperationRepository, ReadyOperationRow,
};
use orcher_storage::repositories::domains::matching::{MatchTask, MatchingStore, PgMatchingStore};
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use orcher_storage::repositories::starvation::OLDEST_FIRST_EVERY;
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

fn queue(prefix: &str) -> String {
    format!("{prefix}-{}", Uuid::new_v4().simple())
}

/// A running workflow of `priority` on `task_queue`, not yet claimed,
/// submitted `age_secs` ago: its row id and execution id.
async fn workflow(pool: &PgPool, task_queue: &str, priority: i32, age_secs: i64) -> (Uuid, Uuid) {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, priority, submitted_at
        )
        VALUES ($1, $2, $1, 'prioritised', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5,
                NOW() - make_interval(secs => $6))
        "#,
    )
    .bind(id)
    .bind(execution_id.to_string())
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(priority)
    .bind(age_secs as f64)
    .execute(pool)
    .await
    .expect("insert workflow");
    (id, execution_id)
}

async fn cleanup(pool: &PgPool, task_queue: &str) {
    for q in [
        "DELETE FROM matching_partitions WHERE task_queue = $1",
        "DELETE FROM task_executions WHERE task_queue = $1",
        "DELETE FROM workflow_executions WHERE task_queue = $1",
    ] {
        let _ = sqlx::query(q).bind(task_queue).execute(pool).await;
    }
}

/// A task whose command asks for no priority takes its workflow's; one that
/// asks for its own keeps it; a retry keeps its first attempt's.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_task_takes_its_workflows_priority_unless_it_asks_for_its_own() {
    let pool = pool().await;
    let task_queue = queue("inherit");
    let (id, execution_id) = workflow(&pool, &task_queue, 7, 0).await;
    let repo = TaskExecutionRepository::new(pool.clone());
    let schedule = |task_id: &'static str, priority: i32| {
        let repo = repo.clone();
        let task_queue = task_queue.clone();
        async move {
            repo.create_scheduled_once(
                task_id.to_string(),
                "Work".to_string(),
                WorkflowId::from_uuid(id),
                ExecutionId::from_uuid(execution_id),
                task_queue,
                NAMESPACE.to_string(),
                1,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                priority,
            )
            .await
            .expect("schedule")
            .expect("scheduled once")
        }
    };

    assert_eq!(schedule("inherits", 0).await.priority, 7);
    assert_eq!(schedule("own", 3).await.priority, 3);

    let retry = repo
        .create_scheduled(
            "own".to_string(),
            "Work".to_string(),
            WorkflowId::from_uuid(id),
            ExecutionId::from_uuid(execution_id),
            task_queue.clone(),
            NAMESPACE.to_string(),
            2,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("schedule the retry");
    assert_eq!(retry.priority, 3, "a retry keeps its first attempt's");

    cleanup(&pool, &task_queue).await;
}

/// A queue's tasks are claimed highest priority first, and one claim in N
/// takes from the tier holding the oldest task, however many higher ones
/// wait.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn one_matching_claim_in_n_takes_the_oldest_tier() {
    let pool = pool().await;
    let task_queue = queue("matching-guard");
    let (id, _) = workflow(&pool, &task_queue, 0, 0).await;
    let store = PgMatchingStore::new(pool.clone());
    let enqueue = |priority: i32| {
        let store = store.clone();
        let task_queue = task_queue.clone();
        async move {
            let task_id = Uuid::new_v4();
            store
                .enqueue(&MatchTask {
                    task_id,
                    namespace: NAMESPACE.to_string(),
                    task_queue,
                    workflow_id: id,
                    payload: serde_json::json!({ "priority": priority }),
                    organization_id: None,
                })
                .await
                .expect("enqueue");
            task_id
        }
    };

    // The low-priority task first, so it is the oldest.
    let low = enqueue(0).await;
    for _ in 0..2 * OLDEST_FIRST_EVERY {
        enqueue(10).await;
    }

    let mut claimed = Vec::new();
    for _ in 0..OLDEST_FIRST_EVERY {
        let task = store
            .claim(NAMESPACE, &task_queue, "w", Duration::from_secs(30), None)
            .await
            .expect("claim")
            .expect("a task");
        claimed.push(task.task_id);
    }
    let at = claimed.iter().position(|t| *t == low);
    assert_eq!(
        at,
        Some(OLDEST_FIRST_EVERY as usize - 1),
        "the low-priority task was not taken by the guarded claim"
    );

    cleanup(&pool, &task_queue).await;
}

/// A queue's runs are claimed highest priority first, and one claim in N
/// takes from the tier holding the oldest run.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn one_workflow_claim_in_n_takes_the_oldest_tier() {
    let pool = pool().await;
    let task_queue = queue("workflow-guard");
    let (low, _) = workflow(&pool, &task_queue, 0, 60).await;
    for _ in 0..2 * OLDEST_FIRST_EVERY {
        workflow(&pool, &task_queue, 10, 0).await;
    }
    let repo = WorkflowExecutionRepository::new(pool.clone());

    let mut claimed = Vec::new();
    for _ in 0..OLDEST_FIRST_EVERY {
        let run = repo
            .claim_next_from(
                &task_queue,
                NAMESPACE,
                "w",
                30,
                None,
                None,
                None,
                &[],
                false,
            )
            .await
            .expect("claim")
            .expect("a run");
        claimed.push((run.id.as_uuid(), run.priority));
    }
    assert!(
        claimed[..OLDEST_FIRST_EVERY as usize - 1]
            .iter()
            .all(|(_, priority)| *priority == 10),
        "a claim before the guarded one took a lower priority: {claimed:?}"
    );
    assert_eq!(
        claimed[OLDEST_FIRST_EVERY as usize - 1].0,
        low,
        "the low-priority run was not taken by the guarded claim"
    );

    cleanup(&pool, &task_queue).await;
}

/// Actor operations waiting for a worker are claimed highest priority
/// first, and one claim in N takes the oldest.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn actor_operations_are_claimed_by_priority_with_a_guard() {
    let pool = pool().await;
    let actor = queue("actor");
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let offer = |priority: i32| {
        let repo = repo.clone();
        let actor = actor.clone();
        async move {
            let operation_id = Uuid::new_v4().to_string();
            repo.offer(&ReadyOperationRow {
                operation_id: operation_id.clone(),
                owner_node: "node".to_string(),
                organization_id: None,
                namespace: "default".to_string(),
                actor_name: actor,
                operation: "op".to_string(),
                key: "k".to_string(),
                payload: Vec::new(),
                mode: 0,
                execution_id: Uuid::new_v4().to_string(),
                metadata: Default::default(),
                priority,
                seq: None,
            })
            .await
            .expect("offer");
            operation_id
        }
    };

    let low = offer(0).await;
    for _ in 0..2 * OLDEST_FIRST_EVERY {
        offer(5).await;
    }
    let handlers = vec![(actor.clone(), "op".to_string())];

    let mut claimed = Vec::new();
    for _ in 0..OLDEST_FIRST_EVERY {
        let [row] = repo
            .claim(None, "default", &handlers, &[], 1)
            .await
            .expect("claim")
            .try_into()
            .expect("one operation");
        claimed.push((row.operation_id, row.priority));
    }
    assert!(
        claimed[..OLDEST_FIRST_EVERY as usize - 1]
            .iter()
            .all(|(_, priority)| *priority == 5),
        "a claim before the guarded one took a lower priority: {claimed:?}"
    );
    assert_eq!(claimed[OLDEST_FIRST_EVERY as usize - 1].0, low);

    let _ = sqlx::query("DELETE FROM actor_ready_operations WHERE actor_name = $1")
        .bind(&actor)
        .execute(&pool)
        .await;
}
