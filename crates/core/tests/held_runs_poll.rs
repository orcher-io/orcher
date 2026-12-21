//! A poll that takes only the runs its worker holds live
//! (`PollWorkflowExecutionRequest.only_held_runs`, orcher-io/orcher#208).
//!
//! A worker with every live-run place taken would have to replay the whole
//! journal of any other run it were handed, on every step. It asks only for
//! the runs it holds; every other run stays queued for a worker with room.
//!
//! Requires PostgreSQL. The schema is created by the engine's own migration
//! runner. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test held_runs_poll -- --ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::Duration;

use orcher_common::types::dispatch::polling::{HeldRuns, PollExecutionRequest};
use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::events::EventBus;
use orcher_core::workflows::{JournalService, WorkflowExecutionService};
use orcher_events::bus::EventBusConfig;
use orcher_storage::repositories::domains::{
    coordination::OutboxRepository, journal::JournalRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use sqlx::PgPool;
use uuid::Uuid;

const NAMESPACE: &str = "default";
const CLAIM_TIMEOUT_SECS: i64 = 300;
/// A poll that nothing wakes looks again only after this long.
const RETRY_INTERVAL: Duration = Duration::from_secs(60);
/// A woken poll answers after one claim query, nowhere near the retry
/// interval.
const WOKEN_WITHIN: Duration = Duration::from_secs(5);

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

async fn cleanup(db: &PgPool, task_queue: &str) {
    for q in [
        "DELETE FROM workflow_execution_journal WHERE execution_id IN \
         (SELECT execution_id FROM workflow_executions WHERE task_queue = $1)",
        "DELETE FROM workflow_execution_logs WHERE execution_id IN \
         (SELECT execution_id FROM workflow_executions WHERE task_queue = $1)",
        "DELETE FROM outbox_queue WHERE workflow_id IN \
         (SELECT id FROM workflow_executions WHERE task_queue = $1)",
        "DELETE FROM workflow_executions WHERE task_queue = $1",
    ] {
        let _ = sqlx::query(q).bind(task_queue).execute(db).await;
    }
}

struct Fixture {
    pool: PgPool,
    task_queue: String,
    polling: Arc<PollingManager>,
    executions: WorkflowExecutionService,
}

impl Fixture {
    async fn new() -> Self {
        let pool = pool().await;
        let task_queue = format!("held-runs-{}", Uuid::new_v4().simple());
        let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
        let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
        let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
            pool.clone(),
        )))));
        let polling = Arc::new(
            PollingManager::new(exec_repo.clone(), journal_repo.clone(), CLAIM_TIMEOUT_SECS)
                .with_retry_interval(RETRY_INTERVAL),
        );
        let executions = WorkflowExecutionService::new(
            exec_repo,
            Arc::new(JournalService::new(journal_repo)),
            outbox_queue,
            EventBus::new(EventBusConfig::default()),
            pool.clone(),
        )
        .with_polling_manager(polling.clone());
        Self {
            pool,
            task_queue,
            polling,
            executions,
        }
    }

    async fn start(&self) -> String {
        self.executions
            .start_workflow(
                orcher_core::workflows::RunStart {
                    workflow_name: "orders".to_string(),
                    workflow_version: "1.0".to_string(),
                    namespace: NAMESPACE.to_string(),
                    task_queue: self.task_queue.clone(),
                    input: serde_json::Value::Null,
                    workflow_id: None,
                    labels: None,
                    max_retries: None,
                    retry_policy: None,
                    timeouts: orcher_core::workflows::RunTimeouts::default(),
                    annotations: None,
                    start_delay: None,
                    request_id: None,
                    priority: 0,
                    fairness: Default::default(),
                },
                None,
                None,
            )
            .await
            .expect("start a run")
            .execution_id
    }

    fn poll(&self, held: Option<Vec<String>>, timeout: Duration) -> PollExecutionRequest {
        self.poll_or_short(held, 0, timeout)
    }

    /// A held poll that also takes a run whose journal has at most
    /// `or_journal_up_to` entries.
    fn poll_or_short(
        &self,
        held: Option<Vec<String>>,
        or_journal_up_to: u32,
        timeout: Duration,
    ) -> PollExecutionRequest {
        PollExecutionRequest::new(self.task_queue.clone(), NAMESPACE, "worker-a", timeout)
            .with_only_held_runs(held.map(|execution_ids| HeldRuns {
                execution_ids,
                or_journal_up_to,
            }))
    }

    /// Grows the run's journal to `entries` entries, as its steps would.
    async fn grow_journal(&self, execution_id: &str, entries: i64) {
        sqlx::query(
            "INSERT INTO workflow_execution_journal \
             (workflow_id, execution_id, event_id, event_type, payload) \
             SELECT w.id::text, w.execution_id, n, 'StepCompleted', '{}' \
             FROM workflow_executions w, generate_series( \
                 (SELECT COALESCE(MAX(event_id), 0) + 1 FROM workflow_execution_journal \
                  WHERE execution_id = $1), $2) AS n \
             WHERE w.execution_id = $1",
        )
        .bind(execution_id)
        .bind(entries)
        .execute(&self.pool)
        .await
        .expect("grow the run's journal");
    }

    async fn queued(&self) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT execution_id FROM workflow_executions \
             WHERE task_queue = $1 AND claimed_at IS NULL ORDER BY execution_id",
        )
        .bind(&self.task_queue)
        .fetch_all(&self.pool)
        .await
        .expect("read the queued runs")
    }
}

/// Of three ready runs, a held poll takes only the one it lists, though it
/// is not the oldest; the other two stay queued.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_held_poll_takes_only_a_run_it_holds() {
    let f = Fixture::new().await;
    let oldest = f.start().await;
    let held = f.start().await;
    let other = f.start().await;

    let response = f
        .polling
        .poll_execution(f.poll(
            Some(vec![held.clone(), "not-a-run".to_string()]),
            Duration::from_millis(100),
        ))
        .await
        .expect("poll");
    let queued = f.queued().await;
    cleanup(&f.pool, &f.task_queue).await;

    let response = response.expect("the held run is handed out");
    assert_eq!(response.execution_id, held);
    let mut expected = vec![oldest, other];
    expected.sort();
    assert_eq!(
        queued, expected,
        "a run the worker does not hold was claimed"
    );
}

/// A held poll listing no runs claims nothing, and answers at its timeout.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_held_poll_listing_no_runs_takes_nothing() {
    let f = Fixture::new().await;
    let run = f.start().await;

    let response = f
        .polling
        .poll_execution(f.poll(Some(Vec::new()), Duration::from_millis(100)))
        .await
        .expect("poll");
    let queued = f.queued().await;
    cleanup(&f.pool, &f.task_queue).await;

    assert!(
        response.is_none(),
        "a held poll listing no runs was handed one"
    );
    assert_eq!(queued, vec![run]);
}

/// A held poll waiting for its run is woken when the run becomes ready, and
/// a run it does not hold, made ready first, is left for others.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_waiting_held_poll_is_woken_by_its_run() {
    let f = Fixture::new().await;
    // The run's id is known before it is ready: held runs are ones the
    // worker already has, and wait between their activations.
    let held = f.start().await;
    sqlx::query(
        "UPDATE workflow_executions SET claimed_by = 'elsewhere', claimed_at = NOW() \
         WHERE execution_id = $1",
    )
    .bind(&held)
    .execute(&f.pool)
    .await
    .expect("hold the run elsewhere for now");

    let poll = {
        let polling = f.polling.clone();
        let request = f.poll(Some(vec![held.clone()]), RETRY_INTERVAL * 2);
        tokio::spawn(async move { polling.poll_execution(request).await })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Another run arrives first: it wakes the poll, which leaves it.
    let other = f.start().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !poll.is_finished(),
        "the held poll took a run it does not hold"
    );

    // Then the held run is ready again, as when its activation is released.
    sqlx::query(
        "UPDATE workflow_executions SET claimed_by = NULL, claimed_at = NULL \
         WHERE execution_id = $1",
    )
    .bind(&held)
    .execute(&f.pool)
    .await
    .expect("make the run ready");
    f.polling
        .notify_work_available(&f.task_queue, NAMESPACE)
        .await;

    let answered = tokio::time::timeout(WOKEN_WITHIN, poll).await;
    let queued = f.queued().await;
    cleanup(&f.pool, &f.task_queue).await;

    let response = answered
        .expect("the held poll was not woken by its run")
        .expect("poll task")
        .expect("poll")
        .expect("the held run is handed out");
    assert_eq!(response.execution_id, held);
    assert_eq!(queued, vec![other]);
}

/// With no run it holds ready, a held poll that allows short journals takes
/// the run whose journal is short, though it is not the longest waiting, and
/// leaves the run that would be dear to replay.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_held_poll_takes_a_run_cheap_to_replay() {
    let f = Fixture::new().await;
    let long = f.start().await;
    f.grow_journal(&long, 50).await;
    let short = f.start().await;

    let response = f
        .polling
        .poll_execution(f.poll_or_short(
            Some(vec!["not-a-run".to_string()]),
            10,
            Duration::from_millis(100),
        ))
        .await
        .expect("poll");
    let queued = f.queued().await;
    cleanup(&f.pool, &f.task_queue).await;

    let response = response.expect("the run cheap to replay is handed out");
    assert_eq!(response.execution_id, short);
    assert_eq!(queued, vec![long], "a run dear to replay was claimed");
}

/// A run held that is ready comes before a run cheap to replay, though that
/// one has waited longer.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_held_run_comes_before_one_cheap_to_replay() {
    let f = Fixture::new().await;
    let short = f.start().await;
    let held = f.start().await;
    f.grow_journal(&held, 50).await;

    let response = f
        .polling
        .poll_execution(f.poll_or_short(Some(vec![held.clone()]), 10, Duration::from_millis(100)))
        .await
        .expect("poll");
    let queued = f.queued().await;
    cleanup(&f.pool, &f.task_queue).await;

    let response = response.expect("the held run is handed out");
    assert_eq!(response.execution_id, held);
    assert_eq!(queued, vec![short]);
}

/// A held poll that allows short journals, waiting with nothing to take, is
/// woken by a new run and takes it at once rather than leaving it for a turn.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_new_run_is_taken_by_a_waiting_held_poll() {
    let f = Fixture::new().await;
    let poll = {
        let polling = f.polling.clone();
        let request = f.poll_or_short(Some(Vec::new()), 10, RETRY_INTERVAL * 2);
        tokio::spawn(async move { polling.poll_execution(request).await })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;

    let run = f.start().await;
    let answered = tokio::time::timeout(WOKEN_WITHIN, poll).await;
    let queued = f.queued().await;
    cleanup(&f.pool, &f.task_queue).await;

    let response = answered
        .expect("the held poll was not woken by the new run")
        .expect("poll task")
        .expect("poll")
        .expect("the new run is handed out");
    assert_eq!(response.execution_id, run);
    assert!(queued.is_empty());
}
