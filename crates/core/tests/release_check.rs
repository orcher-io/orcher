//! A release check: before a release takes over a queue's open runs, each run
//! bound to another release is replayed by a worker of the new one, without
//! running anything, and judged.
//!
//! A worker of the checked release that asks for verify activations is sent
//! one per run the check covers, with the run's whole history and a verify
//! token in place of an activation token. Nothing is claimed: the run stays
//! with its own release while it is checked. The worker answers with a
//! verdict (`RecordReplayVerdict`), which is kept once. A run that ended
//! before its turn came is judged `ended`. A lease that runs out unanswered is
//! offered again, and a newer check of the same release supersedes an older.
//!
//! Requires PostgreSQL. The schema is created by the engine's own migration
//! runner. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test release_check -- --ignored --test-threads=1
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
    replay_verdict, PollWorkflowExecutionRequest, PollWorkflowExecutionResponse,
    RecordReplayVerdictRequest, ReplayClean, ReplayDiverged, ReplayVerdict,
};
use orcher_storage::repositories::domains::workflow_execution::ReleaseCheck;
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
const OLD: &str = "release-1";
const NEW: &str = "release-2";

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
    format!("release-check-{}", Uuid::new_v4().simple())
}

/// A running run on `task_queue`, bound to `bound` (`None`: never
/// activated), unclaimed, with one entry of history.
async fn run(pool: &PgPool, task_queue: &str, bound: Option<&str>) -> (Uuid, String) {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
            namespace, task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, bound_version_id
        )
        VALUES ($1, $2, $1, 'release-check', 'release-check', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(bound)
    .execute(pool)
    .await
    .expect("insert run");
    JournalRepository::new(pool.clone())
        .append_next(JournalEntry::new(
            id.to_string(),
            execution_id.clone(),
            0,
            "WorkflowExecutionStarted".to_string(),
            serde_json::json!({ "workflow_type": "release-check", "input": {} }),
        ))
        .await
        .expect("append history");
    (id, execution_id)
}

async fn poll(
    engine: &Engine,
    task_queue: &str,
    version_id: &str,
    verify: bool,
) -> PollWorkflowExecutionResponse {
    engine
        .service
        .poll_workflow_execution(Request::new(PollWorkflowExecutionRequest {
            task_queue: task_queue.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: format!("worker-{}", Uuid::new_v4().simple()),
            poll_timeout: Some(orcher_proto::prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            worker_instance_id: Uuid::new_v4().to_string(),
            version_id: version_id.to_string(),
            verify_activations: verify,
            ..Default::default()
        }))
        .await
        .expect("poll")
        .into_inner()
}

async fn answer(
    engine: &Engine,
    activation: &PollWorkflowExecutionResponse,
    verdict: ReplayVerdict,
) {
    engine
        .service
        .record_replay_verdict(Request::new(RecordReplayVerdictRequest {
            namespace: NAMESPACE.to_string(),
            identity: "worker".to_string(),
            verify_token: activation.verify_token.clone(),
            workflow_id: activation.workflow_id.clone(),
            execution_id: activation.execution_id.clone(),
            verdict: Some(verdict),
        }))
        .await
        .expect("a verdict is answered");
}

fn replays(old_branch_patches: &[&str]) -> ReplayVerdict {
    ReplayVerdict {
        outcome: Some(replay_verdict::Outcome::Replays(ReplayClean {
            old_branch_patches: old_branch_patches.iter().map(|p| p.to_string()).collect(),
        })),
    }
}

fn diverged() -> ReplayVerdict {
    ReplayVerdict {
        outcome: Some(replay_verdict::Outcome::Diverged(ReplayDiverged {
            kind: "task type".to_string(),
            step_id: "3".to_string(),
            entry_id: 4,
            description: "the code schedules a different task".to_string(),
            expected: "charge".to_string(),
            actual: "reserve".to_string(),
        })),
    }
}

async fn check_of(engine: &Engine, task_queue: &str) -> ReleaseCheck {
    engine
        .repo
        .latest_release_check(task_queue, NAMESPACE, NEW, None)
        .await
        .expect("read the check")
        .expect("the release was checked")
}

fn verdict_of<'a>(check: &'a ReleaseCheck, execution_id: &str) -> Option<&'a str> {
    check
        .runs
        .iter()
        .find(|run| run.execution_id == execution_id)
        .and_then(|run| run.verdict.as_deref())
}

async fn claimed_by(pool: &PgPool, id: Uuid) -> Option<String> {
    sqlx::query_scalar("SELECT claimed_by FROM workflow_executions WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("read the claim")
}

/// Every run bound to another release is checked once, by a worker of the
/// checked release, and stays with its own release meanwhile. Runs never
/// activated, and runs already on the checked release, are not checked.
#[tokio::test]
#[ignore = "requires a live database"]
async fn each_run_on_another_release_is_sent_once_as_a_verify_activation() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let (first, first_execution) = run(&pool, &task_queue, Some(OLD)).await;
    let (_, second_execution) = run(&pool, &task_queue, Some(OLD)).await;
    run(&pool, &task_queue, None).await;
    run(&pool, &task_queue, Some(NEW)).await;

    let started = engine
        .repo
        .start_release_check(&task_queue, NAMESPACE, NEW, None, None)
        .await
        .expect("start a check");
    assert_eq!(
        started.selected, 2,
        "only the runs bound to the old release"
    );

    let mut seen = Vec::new();
    for _ in 0..2 {
        let activation = poll(&engine, &task_queue, NEW, true).await;
        assert!(!activation.verify_token.is_empty(), "a verify activation");
        assert!(
            activation.stream_entry_id.is_empty(),
            "a verify activation carries no activation token"
        );
        assert_eq!(activation.journal.len(), 1, "the run's whole history");
        seen.push(activation.execution_id.clone());
        let verdict = if activation.execution_id == first_execution {
            replays(&["new-pricing"])
        } else {
            diverged()
        };
        answer(&engine, &activation, verdict).await;
    }
    seen.sort();
    let mut expected = vec![first_execution.clone(), second_execution.clone()];
    expected.sort();
    assert_eq!(seen, expected);
    assert_eq!(
        claimed_by(&pool, first).await,
        None,
        "checking a run does not claim it"
    );

    let check = check_of(&engine, &task_queue).await;
    assert_eq!(verdict_of(&check, &first_execution), Some("replays"));
    assert_eq!(verdict_of(&check, &second_execution), Some("diverged"));
    let clean = check
        .runs
        .iter()
        .find(|run| run.execution_id == first_execution)
        .unwrap();
    assert_eq!(clean.old_branch_patches, vec!["new-pricing".to_string()]);
    assert!(
        clean.checked_entry_id.is_some(),
        "the position checked is kept"
    );
    let detail = check
        .runs
        .iter()
        .find(|run| run.execution_id == second_execution)
        .and_then(|run| run.detail.clone())
        .unwrap();
    assert_eq!(detail["kind"], "task type");
    assert_eq!(detail["expected"], "charge");

    // Nothing is left to check: the next poll is an ordinary one, and may
    // claim only what the new release may run, never a run of the old.
    let activation = poll(&engine, &task_queue, NEW, true).await;
    assert!(activation.verify_token.is_empty());
    assert!(
        !activation.stream_entry_id.is_empty(),
        "an ordinary activation"
    );
    assert!(!expected.contains(&activation.execution_id));
}

/// A worker that does not ask for verify activations, or that runs another
/// release, is never sent one.
#[tokio::test]
#[ignore = "requires a live database"]
async fn only_a_worker_of_the_release_that_asks_is_sent_verify_activations() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let (_, execution_id) = run(&pool, &task_queue, Some(OLD)).await;
    engine
        .repo
        .start_release_check(&task_queue, NAMESPACE, NEW, None, None)
        .await
        .expect("start a check");

    let not_asking = poll(&engine, &task_queue, NEW, false).await;
    assert!(not_asking.verify_token.is_empty());
    let other_release = poll(&engine, &task_queue, "release-3", true).await;
    assert!(other_release.verify_token.is_empty());

    let asking = poll(&engine, &task_queue, NEW, true).await;
    assert_eq!(asking.execution_id, execution_id);
    assert!(!asking.verify_token.is_empty());
}

/// A run that finished before its turn came has nothing to move: it is
/// judged `ended` without asking a worker.
#[tokio::test]
#[ignore = "requires a live database"]
async fn a_run_that_ended_before_its_turn_is_judged_ended() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let (ended, ended_execution) = run(&pool, &task_queue, Some(OLD)).await;
    engine
        .repo
        .start_release_check(&task_queue, NAMESPACE, NEW, None, None)
        .await
        .expect("start a check");
    sqlx::query("UPDATE workflow_executions SET status = 'completed' WHERE id = $1")
        .bind(ended)
        .execute(&pool)
        .await
        .expect("end the run");

    let activation = poll(&engine, &task_queue, NEW, true).await;
    assert!(activation.verify_token.is_empty(), "nothing left to verify");
    let check = check_of(&engine, &task_queue).await;
    assert_eq!(verdict_of(&check, &ended_execution), Some("ended"));
}

/// A verdict is kept once: the same answer sent again, or an answer under a
/// token the engine never gave, changes nothing.
#[tokio::test]
#[ignore = "requires a live database"]
async fn a_verdict_is_kept_once() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let (_, execution_id) = run(&pool, &task_queue, Some(OLD)).await;
    engine
        .repo
        .start_release_check(&task_queue, NAMESPACE, NEW, None, None)
        .await
        .expect("start a check");

    let activation = poll(&engine, &task_queue, NEW, true).await;
    answer(&engine, &activation, replays(&[])).await;
    answer(&engine, &activation, diverged()).await;
    let mut forged = activation.clone();
    forged.verify_token = Uuid::new_v4().to_string();
    answer(&engine, &forged, diverged()).await;

    let check = check_of(&engine, &task_queue).await;
    assert_eq!(verdict_of(&check, &execution_id), Some("replays"));
}

/// A worker that took a run to check and never answered does not hold it:
/// once the lease runs out, the run is offered again, and only the new
/// lease's verdict counts.
#[tokio::test]
#[ignore = "requires a live database"]
async fn an_unanswered_lease_is_offered_again() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let (_, execution_id) = run(&pool, &task_queue, Some(OLD)).await;
    engine
        .repo
        .start_release_check(&task_queue, NAMESPACE, NEW, None, None)
        .await
        .expect("start a check");

    let first = poll(&engine, &task_queue, NEW, true).await;
    assert_eq!(first.execution_id, execution_id);
    let while_leased = poll(&engine, &task_queue, NEW, true).await;
    assert!(
        while_leased.verify_token.is_empty(),
        "a leased run is not offered twice at once"
    );

    sqlx::query(
        "UPDATE release_check_runs SET leased_until = now() - interval '1 second' \
         WHERE lease_token = $1",
    )
    .bind(&first.verify_token)
    .execute(&pool)
    .await
    .expect("let the lease run out");

    let again = poll(&engine, &task_queue, NEW, true).await;
    assert_eq!(again.execution_id, execution_id);
    assert_ne!(again.verify_token, first.verify_token);

    answer(&engine, &first, diverged()).await;
    answer(&engine, &again, replays(&[])).await;
    let check = check_of(&engine, &task_queue).await;
    assert_eq!(verdict_of(&check, &execution_id), Some("replays"));
}

/// Checking a release again starts over: the runs of the older check are no
/// longer offered, and the report is the newer check's.
#[tokio::test]
#[ignore = "requires a live database"]
async fn a_newer_check_supersedes_an_older_one() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let (_, execution_id) = run(&pool, &task_queue, Some(OLD)).await;
    let older = engine
        .repo
        .start_release_check(&task_queue, NAMESPACE, NEW, None, None)
        .await
        .expect("start a check");
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let newer = engine
        .repo
        .start_release_check(&task_queue, NAMESPACE, NEW, None, None)
        .await
        .expect("start another check");

    let activation = poll(&engine, &task_queue, NEW, true).await;
    answer(&engine, &activation, replays(&[])).await;
    let nothing = poll(&engine, &task_queue, NEW, true).await;
    assert!(
        nothing.verify_token.is_empty(),
        "the older check's runs are not offered"
    );

    let check = check_of(&engine, &task_queue).await;
    assert_eq!(check.check_id, newer.check_id);
    assert_ne!(check.check_id, older.check_id);
    assert_eq!(verdict_of(&check, &execution_id), Some("replays"));
}

/// A sample checks that many of the runs, picked at random.
#[tokio::test]
#[ignore = "requires a live database"]
async fn a_sample_checks_that_many_runs() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    for _ in 0..5 {
        run(&pool, &task_queue, Some(OLD)).await;
    }
    let started = engine
        .repo
        .start_release_check(&task_queue, NAMESPACE, NEW, Some(2), None)
        .await
        .expect("start a check");
    assert_eq!(started.selected, 2);
    assert_eq!(check_of(&engine, &task_queue).await.runs.len(), 2);
}

/// The release service starts a check and reports it, and promoting the
/// release makes it the queue's current release.
#[tokio::test]
#[ignore = "requires a live database"]
async fn the_release_service_checks_and_promotes_a_release() {
    use orcher_core::grpc::services::ReleaseServiceImpl;
    use orcher_proto::orcher::v1::release_service_server::ReleaseService as _;
    use orcher_proto::orcher::v1::{
        GetCurrentReleaseRequest, GetReleaseCheckRequest, ReleaseRunVerdict,
        SetCurrentReleaseRequest, StartReleaseCheckRequest,
    };

    let pool = pool().await;
    let engine = engine(&pool).await;
    let releases = ReleaseServiceImpl::new(engine.repo.clone());
    let task_queue = queue();
    let (_, clean) = run(&pool, &task_queue, Some(OLD)).await;
    let (_, bad) = run(&pool, &task_queue, Some(OLD)).await;

    let started = releases
        .start_release_check(Request::new(StartReleaseCheckRequest {
            namespace: NAMESPACE.to_string(),
            task_queue: task_queue.clone(),
            version_id: NEW.to_string(),
            sample: 0,
        }))
        .await
        .expect("start a check")
        .into_inner();
    assert_eq!(started.runs, 2);

    for _ in 0..2 {
        let activation = poll(&engine, &task_queue, NEW, true).await;
        let verdict = if activation.execution_id == clean {
            replays(&[])
        } else {
            diverged()
        };
        answer(&engine, &activation, verdict).await;
    }

    let check = releases
        .get_release_check(Request::new(GetReleaseCheckRequest {
            namespace: NAMESPACE.to_string(),
            task_queue: task_queue.clone(),
            version_id: NEW.to_string(),
        }))
        .await
        .expect("read the check")
        .into_inner()
        .check
        .expect("a check");
    assert_eq!(check.check_id, started.check_id);
    assert!(check.complete);
    assert!(!check.safe, "a run diverged");
    assert_eq!(check.divergences.len(), 1);
    assert_eq!(
        check.divergences[0].example_execution_ids,
        vec![bad.clone()]
    );
    let verdict = |id: &str| {
        check
            .runs
            .iter()
            .find(|run| run.execution_id == id)
            .unwrap()
            .verdict()
    };
    assert_eq!(verdict(&clean), ReleaseRunVerdict::Replays);
    assert_eq!(verdict(&bad), ReleaseRunVerdict::Diverged);

    let promoted = releases
        .set_current_release(Request::new(SetCurrentReleaseRequest {
            namespace: NAMESPACE.to_string(),
            task_queue: task_queue.clone(),
            version_id: NEW.to_string(),
        }))
        .await
        .expect("promote")
        .into_inner();
    assert_eq!(promoted.version_id, NEW);
    let current = releases
        .get_current_release(Request::new(GetCurrentReleaseRequest {
            namespace: NAMESPACE.to_string(),
            task_queue: task_queue.clone(),
        }))
        .await
        .expect("read the current release")
        .into_inner();
    assert_eq!(current.version_id, NEW);

    let missing = releases
        .get_release_check(Request::new(GetReleaseCheckRequest {
            namespace: NAMESPACE.to_string(),
            task_queue,
            version_id: "never-checked".to_string(),
        }))
        .await
        .expect_err("no check");
    assert_eq!(missing.code(), tonic::Code::NotFound);
}
