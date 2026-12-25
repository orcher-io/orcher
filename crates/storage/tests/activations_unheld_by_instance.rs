//! The activations a worker process was handed before its session resumed
//! and does not hold are released, and only those: a resuming worker session
//! lists the runs whose activation it holds.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test activations_unheld_by_instance -- --ignored --test-threads=1
//! ```

use orcher_common::types::time::Timestamptz;
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use sqlx::PgPool;
use uuid::Uuid;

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

/// A running workflow claimed `seconds_ago` by `instance`, its activation
/// answered or not; returns its id and execution id.
async fn claimed(
    pool: &PgPool,
    organization: Option<Uuid>,
    instance: &str,
    seconds_ago: i32,
    answered: bool,
) -> (Uuid, String) {
    let id = Uuid::new_v4();
    let execution_id = format!("unheld-{id}");
    sqlx::query(
        "INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, organization_id,
            claimed_by, claimed_at, claim_timeout_at, claimed_by_instance,
            activation_seq, completed_activation
        )
        VALUES ($1, $2, $1::text, 'unheld', '1.0.0', 'default', 'unheld', 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $3,
                'worker@host', NOW() - make_interval(secs => $4),
                NOW() + interval '1 hour', $5, 2, $6)",
    )
    .bind(id)
    .bind(&execution_id)
    .bind(organization)
    .bind(seconds_ago)
    .bind(instance)
    .bind(if answered { 2 } else { 1 })
    .execute(pool)
    .await
    .expect("insert the workflow");
    (id, execution_id)
}

async fn claim_of(pool: &PgPool, id: Uuid) -> (Option<String>, i64) {
    sqlx::query_as(
        "SELECT claimed_by_instance, activation_seq FROM workflow_executions WHERE id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .expect("read the claim")
}

/// Of the process's earlier activations still out, those of runs it does
/// not list are released and voided; a listed one, one claimed since, one
/// already answered and another process's are kept.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn only_the_unheld_earlier_activations_are_released() {
    let pool = pool().await;
    let repository = WorkflowExecutionRepository::new(pool.clone());
    let instance = format!("instance-{}", Uuid::new_v4());
    let other = format!("instance-{}", Uuid::new_v4());

    let lost = claimed(&pool, None, &instance, 60, false).await;
    let held = claimed(&pool, None, &instance, 60, false).await;
    let since = claimed(&pool, None, &instance, -60, false).await;
    let answered = claimed(&pool, None, &instance, 60, true).await;
    let others = claimed(&pool, None, &other, 60, false).await;

    let released = repository
        .release_unheld_claims_of_instance(
            Uuid::nil(),
            "default",
            &instance,
            Timestamptz::now(),
            std::slice::from_ref(&held.1),
        )
        .await
        .expect("release the unheld activations");
    let ids: Vec<&str> = released.iter().map(|c| c.execution_id.as_str()).collect();
    assert_eq!(ids, vec![lost.1.as_str()]);
    assert_eq!(
        claim_of(&pool, lost.0).await,
        (None, 3),
        "released and voided"
    );
    for (kept, process) in [
        (&held, &instance),
        (&since, &instance),
        (&answered, &instance),
        (&others, &other),
    ] {
        assert_eq!(claim_of(&pool, kept.0).await, (Some(process.clone()), 2));
    }

    for (id, _) in [lost, held, since, answered, others] {
        let _ = sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await;
    }
}
