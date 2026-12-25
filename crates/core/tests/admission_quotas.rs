//! Quotas at admission (#12, fairness step 4): a namespace's starts are
//! spread at its start rate, held over its open-run cap and released oldest
//! first as its runs make room, or refused with the time to retry after when
//! it is set to refuse.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test admission_quotas -- --ignored --test-threads=1
//! ```

use std::sync::Arc;

use orcher_common::error::OrcherError;
use orcher_core::admission::refresh::{release_and_count, AdmissionSources};
use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::events::EventBus;
use orcher_core::workflows::{JournalService, RunStart, RunTimeouts, WorkflowExecutionService};
use orcher_events::bus::EventBusConfig;
use orcher_storage::repositories::admission::NamespaceQuotas;
use orcher_storage::repositories::domains::{
    coordination::OutboxRepository, journal::JournalRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use sqlx::PgPool;
use uuid::Uuid;

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let pool = PgPool::connect(&url)
        .await
        .expect("connect to the test database");
    static MIGRATED: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    MIGRATED
        .get_or_init(|| async {
            orcher_storage::setup::run_migrations(&pool)
                .await
                .expect("apply migrations");
        })
        .await;
    pool
}

struct Engine {
    pool: PgPool,
    namespace: String,
    service: WorkflowExecutionService,
    sources: AdmissionSources,
}

impl Engine {
    async fn new(quotas: NamespaceQuotas) -> Self {
        let pool = pool().await;
        let namespace = format!("quota-{}", Uuid::new_v4().simple());
        let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
        let executions = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
        let polling = Arc::new(PollingManager::new(
            executions.clone(),
            journal_repo.clone(),
            300,
        ));
        let service = WorkflowExecutionService::new(
            executions.clone(),
            Arc::new(JournalService::new(journal_repo)),
            Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
                pool.clone(),
            ))))),
            EventBus::new(EventBusConfig::default()),
            pool.clone(),
        )
        .with_polling_manager(polling.clone());
        service
            .admission()
            .set_quotas(vec![(None, namespace.clone(), quotas)]);
        let sources = AdmissionSources {
            pool: pool.clone(),
            executions,
            polling,
            live_engines: Arc::new(|| 1),
        };
        Self {
            pool,
            namespace,
            service,
            sources,
        }
    }

    fn run(&self) -> RunStart {
        RunStart {
            workflow_name: "orders".to_string(),
            workflow_version: "1.0".to_string(),
            namespace: self.namespace.clone(),
            task_queue: self.namespace.clone(),
            input: serde_json::Value::Null,
            workflow_id: None,
            labels: None,
            max_retries: None,
            retry_policy: None,
            timeouts: RunTimeouts {
                execution_secs: Some(3600),
                ..Default::default()
            },
            annotations: None,
            start_delay: None,
            request_id: None,
            priority: 0,
            fairness: Default::default(),
        }
    }

    async fn start(&self) -> Result<String, OrcherError> {
        self.service
            .start_workflow(self.run(), None, None)
            .await
            .map(|run| run.execution_id)
    }

    /// `(awaiting_start, has a due time)` of the run.
    async fn state(&self, execution_id: &str) -> (bool, bool) {
        sqlx::query_as(
            "SELECT awaiting_start, start_after IS NOT NULL FROM workflow_executions \
             WHERE execution_id = $1",
        )
        .bind(execution_id)
        .fetch_one(&self.pool)
        .await
        .expect("read the run")
    }

    async fn release(&self) {
        release_and_count(&self.service.admission(), &self.sources).await;
    }

    async fn close(&self, execution_id: &str, status: &str) {
        sqlx::query("UPDATE workflow_executions SET status = $2 WHERE execution_id = $1")
            .bind(execution_id)
            .bind(status)
            .execute(&self.pool)
            .await
            .expect("close the run");
    }

    async fn cleanup(&self) {
        for q in [
            "DELETE FROM workflow_execution_journal WHERE execution_id IN \
             (SELECT execution_id FROM workflow_executions WHERE namespace = $1)",
            "DELETE FROM workflow_execution_logs WHERE execution_id IN \
             (SELECT execution_id FROM workflow_executions WHERE namespace = $1)",
            "DELETE FROM outbox_queue WHERE workflow_id IN \
             (SELECT id FROM workflow_executions WHERE namespace = $1)",
            "DELETE FROM workflow_executions WHERE namespace = $1",
        ] {
            let _ = sqlx::query(q)
                .bind(&self.namespace)
                .execute(&self.pool)
                .await;
        }
    }
}

/// Starts past a second's burst of the rate are given later slots, one
/// interval apart, as start delays. Slots count from the first start, so the
/// due times are measured from it: a run's own delay is shorter by however
/// long the starts before it took.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn starts_over_the_rate_are_spread_at_it() {
    let engine = Engine::new(NamespaceQuotas {
        max_starts_per_second: Some(2.0),
        ..Default::default()
    })
    .await;
    for _ in 0..5 {
        engine.start().await.expect("start");
    }
    let due: Vec<Option<f64>> = sqlx::query_scalar(
        "SELECT EXTRACT(EPOCH FROM (start_after - MIN(submitted_at) OVER ()))::float8 \
         FROM workflow_executions WHERE namespace = $1 ORDER BY submitted_at",
    )
    .bind(&engine.namespace)
    .fetch_all(&engine.pool)
    .await
    .unwrap();
    engine.cleanup().await;

    // A second's worth (two) at once, then one every 500 ms after them.
    assert_eq!(due[..2], [None, None], "{due:?}");
    for (due_at, expected) in due[2..].iter().zip([0.5, 1.0, 1.5]) {
        let due_at = due_at.unwrap_or_else(|| panic!("not delayed: {due:?}"));
        assert!((due_at - expected).abs() < 0.1, "{due:?}");
    }
}

/// Starts over the open-run cap are written held and released oldest first
/// as runs close; a held run closed meanwhile is let go without taking room,
/// and a released run's execution deadline moves on by the time it was held.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn starts_over_the_open_cap_are_held_then_released_in_order() {
    let engine = Engine::new(NamespaceQuotas {
        max_open_runs: Some(2),
        ..Default::default()
    })
    .await;
    engine.release().await;
    let a = engine.start().await.unwrap();
    let _b = engine.start().await.unwrap();
    let c = engine.start().await.unwrap();
    let d = engine.start().await.unwrap();
    let e = engine.start().await.unwrap();
    assert_eq!(engine.state(&a).await, (false, false));
    for held in [&c, &d, &e] {
        assert_eq!(engine.state(held).await, (true, false), "held");
    }
    let deadline_before: f64 = sqlx::query_scalar(
        "SELECT EXTRACT(EPOCH FROM execution_deadline)::float8 FROM workflow_executions \
         WHERE execution_id = $1",
    )
    .bind(&c)
    .fetch_one(&engine.pool)
    .await
    .unwrap();

    // Nothing closed: nothing released.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    engine.release().await;
    assert_eq!(engine.state(&c).await, (true, false));

    // One run closes and a held one is cancelled: the oldest held run takes
    // the room, the cancelled one is let go, the newest still waits.
    engine.close(&a, "completed").await;
    engine.close(&d, "cancelled").await;
    engine.release().await;
    let released = engine.state(&c).await;
    let let_go = engine.state(&d).await;
    let waiting = engine.state(&e).await;
    let deadline_after: f64 = sqlx::query_scalar(
        "SELECT EXTRACT(EPOCH FROM execution_deadline)::float8 FROM workflow_executions \
         WHERE execution_id = $1",
    )
    .bind(&c)
    .fetch_one(&engine.pool)
    .await
    .unwrap();
    engine.cleanup().await;

    assert_eq!(released, (false, true), "the oldest held run is released");
    assert!(!let_go.0, "a closed held run is let go");
    assert_eq!(waiting, (true, false), "the newest stays held: no room");
    assert!(
        deadline_after - deadline_before >= 0.2,
        "the deadline moves on by the time held: {deadline_before} -> {deadline_after}"
    );
}

/// A namespace set to refuse answers a start over its cap with the time to
/// retry after, and writes nothing.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_refusing_namespace_refuses_over_the_cap() {
    let engine = Engine::new(NamespaceQuotas {
        max_open_runs: Some(1),
        refuse: true,
        ..Default::default()
    })
    .await;
    engine.release().await;
    engine.start().await.expect("the first start fits");
    let refused = engine.start().await;
    let written: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM workflow_executions WHERE namespace = $1")
            .bind(&engine.namespace)
            .fetch_one(&engine.pool)
            .await
            .unwrap();
    engine.cleanup().await;

    match refused {
        Err(OrcherError::RateLimit {
            retry_after_secs: Some(secs),
            message,
        }) => {
            assert!(secs >= 1, "{secs}");
            assert!(message.contains("open runs"), "{message}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert_eq!(written, 1);
}
