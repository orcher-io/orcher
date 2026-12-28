//! The workflow coordinator, as the engine uses it.
//!
//! The coordinator keeps a cached view of each run, rebuilt from the run's
//! row and journal when it is missing, and writes the run's timers and outbox
//! dispatches. Runs are started by the execution service, not here, so each
//! test seeds its runs as that service leaves them: a row, and the journal
//! events that came after.
//!
//! Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test coordination_integration -- --ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::Duration;

use jiff::SignedDuration;
use orcher_core::engine::{
    CoordinatorConfig, OrchestrationConfig, OrchestrationSystem, OutboxTaskType,
    WorkflowCoordinator,
};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

/// The workflow name every run of this suite carries, so cleanup finds them.
const NAME: &str = "coordination_it";

async fn pool() -> Arc<PgPool> {
    let url = std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:postgres@localhost:5432/orcher_test".into());
    let pool = PgPool::connect(&url)
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    Arc::new(pool)
}

/// A running run, as the execution service writes one.
async fn running_run(pool: &PgPool, namespace: &str, input: serde_json::Value) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_name, workflow_version, namespace, task_queue,
            status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps,
            submitted_at, started_at
        )
        VALUES ($1, $1::text, $2, '1.0.0', $3, 'coordination-q', 'running', $4,
                '{}', '{}', '{}', 0, 0, 0, 0, NOW(), NOW())
        "#,
    )
    .bind(id)
    .bind(NAME)
    .bind(namespace)
    .bind(input)
    .execute(pool)
    .await
    .expect("seed a running run");
    id
}

/// Append a journal event to a run, next in its order.
async fn journal(pool: &PgPool, run: Uuid, event_type: &str, payload: serde_json::Value) {
    sqlx::query(
        r#"
        INSERT INTO workflow_execution_journal
            (workflow_id, execution_id, event_id, event_type, timestamp, payload)
        VALUES ($1::text, $1::text,
                (SELECT COALESCE(MAX(event_id), 0) + 1 FROM workflow_execution_journal
                 WHERE execution_id = $1::text),
                $2, NOW(), $3)
        "#,
    )
    .bind(run)
    .bind(event_type)
    .bind(payload)
    .execute(pool)
    .await
    .expect("append a journal event");
}

/// Remove this suite's runs and everything written for them.
async fn cleanup(pool: &PgPool) {
    let runs = "SELECT id FROM workflow_executions WHERE workflow_name = $1";
    for table in ["outbox_queue", "timer_queue"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {table} WHERE workflow_id IN ({runs})"
        )))
        .bind(NAME)
        .execute(pool)
        .await
        .expect("clean up the run's queues");
    }
    sqlx::query(
        "DELETE FROM workflow_execution_journal WHERE execution_id IN \
         (SELECT execution_id FROM workflow_executions WHERE workflow_name = $1)",
    )
    .bind(NAME)
    .execute(pool)
    .await
    .expect("clean up the run's journal");
    sqlx::query("DELETE FROM workflow_executions WHERE workflow_name = $1")
        .bind(NAME)
        .execute(pool)
        .await
        .expect("clean up the runs");
}

async fn coordinator(pool: &Arc<PgPool>, instance: &str) -> WorkflowCoordinator {
    let mut config = CoordinatorConfig {
        instance_id: instance.to_string(),
        // Recovery reads every running run of the database; the test that
        // is about recovery turns it on.
        enable_recovery: false,
        ..Default::default()
    };
    config.invalidation.coordinator_id = instance.to_string();
    WorkflowCoordinator::new(pool.clone(), config)
        .await
        .expect("create a coordinator")
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_runs_state_is_rebuilt_from_its_row_and_journal() {
    let pool = pool().await;
    cleanup(&pool).await;
    let run = running_run(&pool, "orders", json!({"order": "ORD-1"})).await;
    journal(&pool, run, "WorkflowStarted", json!({})).await;
    journal(&pool, run, "StepStarted", json!({"step_id": "validate"})).await;
    journal(&pool, run, "StepCompleted", json!({"step_id": "validate"})).await;
    journal(&pool, run, "StepStarted", json!({"step_id": "charge"})).await;

    let coordinator = coordinator(&pool, "coordination-it-rebuild").await;
    let state = coordinator.get_state(run).await.expect("read the run");

    assert_eq!(state.workflow_id, run);
    assert_eq!(state.workflow_name, NAME);
    assert_eq!(state.namespace, "orders");
    assert_eq!(state.input, Some(json!({"order": "ORD-1"})));
    assert!(state.completed_steps.contains("validate"));
    assert_eq!(state.current_step.as_deref(), Some("charge"));
    assert!(!state.is_terminal());
    assert_eq!(coordinator.get_metrics().await.state_reconstructions, 1);

    cleanup(&pool).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_run_that_ended_reads_as_ended() {
    let pool = pool().await;
    cleanup(&pool).await;
    let run = running_run(&pool, "orders", json!({})).await;
    journal(&pool, run, "WorkflowStarted", json!({})).await;
    journal(
        &pool,
        run,
        "WorkflowFailed",
        json!({"error": "card declined"}),
    )
    .await;

    let coordinator = coordinator(&pool, "coordination-it-ended").await;
    let state = coordinator.get_state(run).await.expect("read the run");

    assert!(state.is_terminal());
    assert_eq!(state.last_error.as_deref(), Some("card declined"));

    cleanup(&pool).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn repeated_reads_come_from_the_cache() {
    let pool = pool().await;
    cleanup(&pool).await;
    let run = running_run(&pool, "orders", json!({})).await;

    let coordinator = coordinator(&pool, "coordination-it-cache").await;
    for _ in 0..100 {
        coordinator.get_state(run).await.expect("read the run");
    }

    let metrics = coordinator.get_metrics().await;
    assert_eq!(metrics.cache_misses, 1, "only the first read rebuilds");
    assert_eq!(metrics.cache_hits, 99);
    assert_eq!(metrics.state_reconstructions, 1);

    cleanup(&pool).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_timer_is_scheduled_once_and_cancelled_once() {
    let pool = pool().await;
    cleanup(&pool).await;
    let run = running_run(&pool, "orders", json!({})).await;
    let coordinator = coordinator(&pool, "coordination-it-timer").await;

    let first = coordinator
        .schedule_timer_once(run, "fulfilment".into(), SignedDuration::from_hours(2))
        .await
        .expect("schedule the timer");
    assert!(first.is_some());
    // A replay emits the same StartTimer again.
    let again = coordinator
        .schedule_timer_once(run, "fulfilment".into(), SignedDuration::from_hours(2))
        .await
        .expect("schedule the timer again");
    assert_eq!(again, None, "a replay does not schedule a second copy");

    let timers: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM timer_queue WHERE workflow_id = $1")
        .bind(run)
        .fetch_one(&*pool)
        .await
        .expect("count the run's timers");
    assert_eq!(timers, 1);
    let state = coordinator.get_state(run).await.expect("read the run");
    assert!(state.pending_timers.contains_key("fulfilment"));

    assert!(coordinator
        .cancel_timer(run, "fulfilment")
        .await
        .expect("cancel the timer"));
    assert!(
        !coordinator
            .cancel_timer(run, "fulfilment")
            .await
            .expect("cancel the timer again"),
        "a replay's cancel finds nothing to do"
    );
    let state = coordinator.get_state(run).await.expect("read the run");
    assert!(state.pending_timers.is_empty());
    assert_eq!(coordinator.get_metrics().await.timers_scheduled, 1);

    cleanup(&pool).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_dispatch_is_written_to_the_outbox() {
    let pool = pool().await;
    cleanup(&pool).await;
    let run = running_run(&pool, "orders", json!({})).await;
    let coordinator = coordinator(&pool, "coordination-it-dispatch").await;

    coordinator
        .dispatch_task(
            run,
            OutboxTaskType::DispatchTask,
            json!({"task": "charge_payment", "amount": 99.99}),
        )
        .await
        .expect("dispatch a task");

    let pending: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM outbox_queue WHERE workflow_id = $1 AND status = 'pending'",
    )
    .bind(run)
    .fetch_one(&*pool)
    .await
    .expect("count the run's outbox rows");
    assert_eq!(pending, 1);
    assert_eq!(coordinator.get_metrics().await.tasks_dispatched, 1);

    cleanup(&pool).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn an_update_on_one_coordinator_invalidates_the_others_cache() {
    let pool = pool().await;
    cleanup(&pool).await;
    let run = running_run(&pool, "orders", json!({})).await;
    let writer = coordinator(&pool, "coordination-it-writer").await;
    let reader = coordinator(&pool, "coordination-it-reader").await;

    reader.get_state(run).await.expect("read the run");
    reader.get_state(run).await.expect("read the run again");
    assert_eq!(reader.get_metrics().await.state_reconstructions, 1);

    writer
        .schedule_timer_once(run, "reminder".into(), SignedDuration::from_mins(10))
        .await
        .expect("schedule a timer");

    // The invalidation reaches the reader through the database.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        reader.get_state(run).await.expect("read the run");
        if reader.get_metrics().await.state_reconstructions > 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the reader kept its cached state after the writer's update"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    cleanup(&pool).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_new_coordinator_recovers_the_running_runs() {
    let pool = pool().await;
    cleanup(&pool).await;
    let mut runs = Vec::new();
    for _ in 0..3 {
        let run = running_run(&pool, "orders", json!({})).await;
        journal(&pool, run, "StepCompleted", json!({"step_id": "step1"})).await;
        runs.push(run);
    }

    let config = CoordinatorConfig {
        enable_recovery: true,
        instance_id: "coordination-it-recovery".to_string(),
        ..Default::default()
    };
    let recovered = WorkflowCoordinator::new(pool.clone(), config)
        .await
        .expect("create a recovering coordinator");

    // Recovery rebuilt them; the reads are served from the cache.
    let rebuilt = recovered.get_metrics().await.state_reconstructions;
    for run in &runs {
        let state = recovered.get_state(*run).await.expect("read the run");
        assert!(state.completed_steps.contains("step1"));
    }
    assert_eq!(
        recovered.get_metrics().await.state_reconstructions,
        rebuilt,
        "recovered runs are read without being rebuilt again"
    );

    cleanup(&pool).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn the_orchestration_system_starts_serves_and_shuts_down() {
    let pool = pool().await;
    cleanup(&pool).await;
    let run = running_run(&pool, "orders", json!({})).await;

    let mut config = OrchestrationConfig::default();
    config.coordinator.enable_recovery = false;
    let system = OrchestrationSystem::new(pool.clone(), config)
        .await
        .expect("create the orchestration system");
    assert!(system.health().await.healthy);

    let state = system
        .coordinator()
        .get_state(run)
        .await
        .expect("read the run");
    assert_eq!(state.workflow_id, run);
    system
        .coordinator()
        .dispatch_task(run, OutboxTaskType::DispatchTask, json!({"task": "ship"}))
        .await
        .expect("dispatch a task");
    assert_eq!(system.summary().await.tasks_dispatched, 1);

    // Shutting down closes the pool the system was given.
    cleanup(&pool).await;
    system.shutdown().await.expect("shut down");
}
