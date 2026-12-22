//! Runs moving to a queue's current release (V117). A run bound to an older
//! release is handed, at its next activation, to a worker of the current
//! release that answers candidate activations. The activation names the
//! release the run is on and carries the whole history. Applying it moves
//! the run; a refusal pins the run to its release, which takes the activation
//! back at once and keeps the run for good. A run is never offered to a
//! release a check found it diverges on. Under `pinned` nothing moves, and
//! under `manual` only the runs a finished check found replay move, when an
//! operator moves them. While no worker of the current release answers
//! candidates, the run's own release keeps serving it.
//!
//! Requires PostgreSQL. The schema is created by the engine's own migration
//! runner. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test run_migration -- --ignored --test-threads=1
//! ```

use std::sync::Arc;

use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::grpc::services::ExecutionService;
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::execution_service_server::ExecutionService as ExecutionServiceTrait;
use orcher_proto::orcher::v1::{
    PollWorkflowExecutionRequest, PollWorkflowExecutionResponse, ReleaseWorkflowExecutionRequest,
    ReplayDiverged,
};
use orcher_storage::repositories::domains::workflow_execution::{MovePolicy, ReplayJudgement};
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use orcher_storage::schema::types::journal::JournalEntry;
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

const NAMESPACE: &str = "default";
const CLAIM_TIMEOUT_SECS: i64 = 300;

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
    service: Arc<ExecutionService>,
    repo: Arc<WorkflowExecutionRepository>,
}

async fn engine(pool: &PgPool) -> Engine {
    let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
    let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
    let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let task_execution_repo = Arc::new(TaskExecutionRepository::new(pool.clone()));
    let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
        pool.clone(),
    )))));
    let event_bus = EventBus::new(EventBusConfig::default());
    let execution_log_repo = Arc::new(PostgresExecutionLogRepository::new(pool.clone()));
    let child_workflow_manager = Arc::new(ChildWorkflowManager::new(
        Arc::new(ChildWorkflowRepository::new(pool.clone())),
        journal_service.clone(),
        Arc::new(WorkflowExecutionService::new(
            exec_repo.clone(),
            journal_service.clone(),
            outbox_queue,
            event_bus.clone(),
            pool.clone(),
        )),
    ));
    let polling_manager = Arc::new(PollingManager::new(
        exec_repo.clone(),
        journal_repo.clone(),
        CLAIM_TIMEOUT_SECS,
    ));
    let coordinator = Arc::new(
        WorkflowCoordinator::new(
            Arc::new(pool.clone()),
            orcher_core::engine::CoordinatorConfig::default(),
        )
        .await
        .expect("create coordinator"),
    );
    let command_processor = CommandProcessor::new(
        journal_service,
        child_workflow_manager,
        event_bus,
        execution_log_repo.clone(),
        task_execution_repo.clone(),
        exec_repo.clone(),
        Arc::new(pool.clone()),
    )
    .with_coordinator(coordinator)
    .with_polling_manager(polling_manager.clone());
    let service = Arc::new(ExecutionService::new(
        Arc::new(command_processor),
        polling_manager,
        execution_log_repo as Arc<dyn ExecutionLogRepository>,
        journal_repo,
        exec_repo.clone(),
        task_execution_repo,
        pool.clone(),
    ));
    Engine {
        service,
        repo: exec_repo,
    }
}

fn queue() -> String {
    format!("moves-{}", Uuid::new_v4().simple())
}

/// A running run on `task_queue`, bound to `release`, unclaimed, with one
/// entry of history.
async fn run(pool: &PgPool, task_queue: &str, release: &str) -> String {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
            namespace, task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, bound_version_id
        )
        VALUES ($1, $2, $1, 'checkout', 'checkout', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(release)
    .execute(pool)
    .await
    .expect("insert run");
    JournalRepository::new(pool.clone())
        .append_next(JournalEntry::new(
            id.to_string(),
            execution_id.clone(),
            0,
            "WorkflowExecutionStarted".to_string(),
            serde_json::json!({ "workflow_type": "checkout", "input": {} }),
        ))
        .await
        .expect("append history");
    execution_id
}

/// A poll by a worker of `release`; `candidates` if it answers candidate
/// activations. `None` when nothing was handed out.
async fn poll(
    engine: &Engine,
    task_queue: &str,
    release: &str,
    candidates: bool,
) -> Option<PollWorkflowExecutionResponse> {
    let activation = engine
        .service
        .poll_workflow_execution(Request::new(PollWorkflowExecutionRequest {
            task_queue: task_queue.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: format!("worker-{release}"),
            poll_timeout: Some(orcher_proto::prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            worker_instance_id: Uuid::new_v4().to_string(),
            version_id: release.to_string(),
            candidate_activations: candidates,
            ..Default::default()
        }))
        .await
        .expect("poll")
        .into_inner();
    (!activation.execution_id.is_empty()).then_some(activation)
}

async fn promote(engine: &Engine, task_queue: &str, release: &str) {
    engine
        .repo
        .set_current_release(task_queue, NAMESPACE, Some(release), None)
        .await
        .expect("set the current release");
}

async fn bound(engine: &Engine, execution_id: &str) -> Option<String> {
    engine
        .repo
        .find_by_execution_id(execution_id)
        .await
        .expect("read the run")
        .expect("the run exists")
        .bound_version_id
}

/// Apply `activation` as a completion is applied: through the fence.
async fn apply(engine: &Engine, activation: &PollWorkflowExecutionResponse) {
    let fence = engine
        .repo
        .enter_activation(&activation.workflow_id, &activation.execution_id)
        .await
        .expect("enter the fence")
        .expect("the run exists");
    let seq = orcher_core::grpc::activation_token::decode(activation.stream_entry_id.as_bytes())
        .expect("an activation token")
        .expect("a valid activation token")
        .activation_seq;
    fence.applied(seq).await.expect("record the activation");
}

async fn refuse(engine: &Engine, activation: &PollWorkflowExecutionResponse, release: &str) {
    engine
        .service
        .release_workflow_execution(Request::new(ReleaseWorkflowExecutionRequest {
            workflow_id: activation.workflow_id.clone(),
            execution_id: activation.execution_id.clone(),
            namespace: NAMESPACE.to_string(),
            identity: format!("worker-{release}"),
            task_token: activation.stream_entry_id.as_bytes().to_vec(),
            refused: Some(ReplayDiverged {
                kind: "task type".to_string(),
                step_id: "task-0".to_string(),
                entry_id: 2,
                description: "the code schedules `check_fraud` where the history has `charge`"
                    .to_string(),
                expected: "charge".to_string(),
                actual: "check_fraud".to_string(),
            }),
            version_id: release.to_string(),
            ..Default::default()
        }))
        .await
        .expect("the release is acknowledged");
}

/// Let a run's claim go, as the end of an activation that recorded nothing
/// new would, so the next poll may take it.
async fn unclaim(pool: &PgPool, execution_id: &str) {
    sqlx::query(
        "UPDATE workflow_executions SET claimed_by = NULL, claimed_at = NULL, \
         claim_timeout_at = NULL WHERE execution_id = $1",
    )
    .bind(execution_id)
    .execute(pool)
    .await
    .expect("release the claim");
}

#[tokio::test]
#[ignore = "requires PostgreSQL (TEST_DATABASE_URL)"]
async fn a_run_moves_to_the_current_release_when_its_worker_completes_the_activation() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let execution_id = run(&pool, &task_queue, "v1").await;
    promote(&engine, &task_queue, "v2").await;

    // A v2 worker that does not answer candidates is never handed it.
    assert!(poll(&engine, &task_queue, "v2", false).await.is_none());

    let activation = poll(&engine, &task_queue, "v2", true)
        .await
        .expect("a candidate activation");
    assert_eq!(activation.execution_id, execution_id);
    assert_eq!(activation.candidate_from, "v1");
    assert_eq!(activation.history_after_entry_id, 0, "the whole history");
    assert_eq!(
        bound(&engine, &execution_id).await.as_deref(),
        Some("v1"),
        "not moved until the activation is applied"
    );

    apply(&engine, &activation).await;
    assert_eq!(bound(&engine, &execution_id).await.as_deref(), Some("v2"));

    // From then on it is an ordinary run of v2.
    unclaim(&pool, &execution_id).await;
    let next = poll(&engine, &task_queue, "v2", true)
        .await
        .expect("handed out");
    assert!(next.candidate_from.is_empty());
    assert!(poll(&engine, &task_queue, "v1", false).await.is_none());
}

#[tokio::test]
#[ignore = "requires PostgreSQL (TEST_DATABASE_URL)"]
async fn a_refused_candidate_is_pinned_and_goes_straight_back_to_its_release() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let execution_id = run(&pool, &task_queue, "v1").await;
    promote(&engine, &task_queue, "v2").await;

    // A v2 candidate worker is polling: v1 waits for it.
    poll(&engine, &task_queue, "v2", true)
        .await
        .expect("a candidate activation");
    unclaim(&pool, &execution_id).await;
    assert!(
        poll(&engine, &task_queue, "v1", false).await.is_none(),
        "the run's own release leaves it to the current one"
    );

    let candidate = poll(&engine, &task_queue, "v2", true)
        .await
        .expect("offered again");
    refuse(&engine, &candidate, "v2").await;

    // Not a blocked run: nothing is shown as refused.
    let execution = engine
        .repo
        .find_by_execution_id(&execution_id)
        .await
        .expect("read")
        .expect("exists");
    assert!(engine
        .repo
        .activation_refusal(&execution)
        .await
        .expect("read")
        .is_none());

    // Never offered to v2 again; v1 takes it at once.
    assert!(poll(&engine, &task_queue, "v2", true).await.is_none());
    let back = poll(&engine, &task_queue, "v1", false)
        .await
        .expect("its own release takes it");
    assert_eq!(back.execution_id, execution_id);
    assert!(back.candidate_from.is_empty());
    apply(&engine, &back).await;
    assert_eq!(bound(&engine, &execution_id).await.as_deref(), Some("v1"));
}

#[tokio::test]
#[ignore = "requires PostgreSQL (TEST_DATABASE_URL)"]
async fn with_no_candidate_worker_polling_the_runs_own_release_serves_it() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let execution_id = run(&pool, &task_queue, "v1").await;
    promote(&engine, &task_queue, "v2").await;

    let taken = poll(&engine, &task_queue, "v1", false)
        .await
        .expect("no v2 worker answers candidates, so v1 serves it");
    assert_eq!(taken.execution_id, execution_id);
    assert!(taken.candidate_from.is_empty());
}

#[tokio::test]
#[ignore = "requires PostgreSQL (TEST_DATABASE_URL)"]
async fn a_new_current_release_starts_without_its_predecessors_candidate_workers() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let execution_id = run(&pool, &task_queue, "v1").await;
    promote(&engine, &task_queue, "v2").await;
    poll(&engine, &task_queue, "v2", true)
        .await
        .expect("a candidate activation");
    unclaim(&pool, &execution_id).await;
    assert!(poll(&engine, &task_queue, "v1", false).await.is_none());

    // v3 is promoted and none of its workers poll yet: v2's polls no longer
    // count, so v1 serves its run rather than leave it waiting.
    promote(&engine, &task_queue, "v3").await;
    let taken = poll(&engine, &task_queue, "v1", false)
        .await
        .expect("its own release serves it");
    assert_eq!(taken.execution_id, execution_id);
}

#[tokio::test]
#[ignore = "requires PostgreSQL (TEST_DATABASE_URL)"]
async fn under_pinned_nothing_moves_and_a_workflow_type_can_override_its_queue() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let execution_id = run(&pool, &task_queue, "v1").await;
    promote(&engine, &task_queue, "v2").await;

    let policies = engine
        .repo
        .set_move_policy(&task_queue, NAMESPACE, None, Some(MovePolicy::Pinned), None)
        .await
        .expect("set the policy");
    assert_eq!(policies.queue, MovePolicy::Pinned);
    assert!(poll(&engine, &task_queue, "v2", true).await.is_none());
    assert!(poll(&engine, &task_queue, "v1", false).await.is_some());
    unclaim(&pool, &execution_id).await;

    // The workflow type moves although its queue does not.
    let policies = engine
        .repo
        .set_move_policy(
            &task_queue,
            NAMESPACE,
            Some("checkout"),
            Some(MovePolicy::Checked),
            None,
        )
        .await
        .expect("set the type's policy");
    assert_eq!(policies.workflow_types["checkout"], MovePolicy::Checked);
    let moved = poll(&engine, &task_queue, "v2", true)
        .await
        .expect("a candidate");
    assert_eq!(moved.candidate_from, "v1");

    // Cleared, the queue's applies again.
    let policies = engine
        .repo
        .set_move_policy(&task_queue, NAMESPACE, Some("checkout"), None, None)
        .await
        .expect("clear the type's policy");
    assert!(policies.workflow_types.is_empty());
}

#[tokio::test]
#[ignore = "requires PostgreSQL (TEST_DATABASE_URL)"]
async fn a_check_that_finds_a_run_diverges_keeps_it_off_that_release() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let diverges = run(&pool, &task_queue, "v1").await;
    let replays = run(&pool, &task_queue, "v1").await;

    engine
        .repo
        .start_release_check(&task_queue, NAMESPACE, "v2", None, None)
        .await
        .expect("start a check");
    for _ in 0..2 {
        let lease = engine
            .repo
            .lease_verify_activation(&task_queue, NAMESPACE, "v2", "worker-v2", None)
            .await
            .expect("lease")
            .expect("a run to verify");
        let judgement = if lease.execution_id == diverges {
            ReplayJudgement::Diverged {
                detail: serde_json::json!({ "kind": "task type" }),
            }
        } else {
            ReplayJudgement::Replays {
                old_branch_patches: Vec::new(),
            }
        };
        assert!(engine
            .repo
            .record_replay_verdict(&lease.lease_token, &judgement)
            .await
            .expect("record"));
    }

    promote(&engine, &task_queue, "v2").await;
    let offered = poll(&engine, &task_queue, "v2", true)
        .await
        .expect("a candidate");
    assert_eq!(offered.execution_id, replays, "only the run that replays");
    assert!(poll(&engine, &task_queue, "v2", true).await.is_none());
}

#[tokio::test]
#[ignore = "requires PostgreSQL (TEST_DATABASE_URL)"]
async fn under_manual_an_operator_moves_the_runs_a_check_found_replay() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let unchanged = run(&pool, &task_queue, "v1").await;
    let changed = run(&pool, &task_queue, "v1").await;
    engine
        .repo
        .set_move_policy(&task_queue, NAMESPACE, None, Some(MovePolicy::Manual), None)
        .await
        .expect("set the policy");

    // Not checked yet: nothing to move by.
    assert!(engine
        .repo
        .move_checked_runs(&task_queue, NAMESPACE, "v2", None)
        .await
        .expect("move")
        .is_none());

    engine
        .repo
        .start_release_check(&task_queue, NAMESPACE, "v2", None, None)
        .await
        .expect("start a check");
    for _ in 0..2 {
        let lease = engine
            .repo
            .lease_verify_activation(&task_queue, NAMESPACE, "v2", "worker-v2", None)
            .await
            .expect("lease")
            .expect("a run to verify");
        // The verify activation carried the run's history up to its last
        // entry: the verdict holds for that.
        let last: i64 = sqlx::query_scalar(
            "SELECT MAX(event_id) FROM workflow_execution_journal WHERE execution_id = $1",
        )
        .bind(&lease.execution_id)
        .fetch_one(&pool)
        .await
        .expect("read the history");
        engine
            .repo
            .note_verify_position(&lease.lease_token, last)
            .await
            .expect("note the position");
        engine
            .repo
            .record_replay_verdict(
                &lease.lease_token,
                &ReplayJudgement::Replays {
                    old_branch_patches: Vec::new(),
                },
            )
            .await
            .expect("record");
    }
    promote(&engine, &task_queue, "v2").await;
    assert!(
        poll(&engine, &task_queue, "v2", true).await.is_none(),
        "manual: no candidate activations"
    );

    // One run records more history after its check.
    let workflow_id: Uuid =
        sqlx::query_scalar("SELECT id FROM workflow_executions WHERE execution_id = $1")
            .bind(&changed)
            .fetch_one(&pool)
            .await
            .expect("read");
    JournalRepository::new(pool.clone())
        .append_next(JournalEntry::new(
            workflow_id.to_string(),
            changed.clone(),
            0,
            "WorkflowExecutionSignaled".to_string(),
            serde_json::json!({}),
        ))
        .await
        .expect("append");

    let moved = engine
        .repo
        .move_checked_runs(&task_queue, NAMESPACE, "v2", None)
        .await
        .expect("move")
        .expect("a finished check");
    assert_eq!(moved.moved, 1);
    assert_eq!(moved.changed_since_check, 1);
    assert_eq!(bound(&engine, &unchanged).await.as_deref(), Some("v2"));
    assert_eq!(bound(&engine, &changed).await.as_deref(), Some("v1"));
}
