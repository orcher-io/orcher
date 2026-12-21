//! A worker renews the claim of an activation it is still running, and the
//! run stays with it.
//!
//! A claim was set once, when the activation was handed out, and nothing
//! renewed it. An activation that ran longer than the claim's term was taken
//! back by the reclaimer and handed out again while the first still ran beside
//! it; the first's completion was then discarded, and the second did the same
//! work and met the same end — a run that never finished. A wake-up arriving
//! after the in-flight bound released the claim the same way, and a worker
//! whose every slot was running an activation had no poll open and was taken
//! for dead. A worker now renews each activation it holds
//! (`CheckpointWorkflowExecution`): the claim's term starts again, a wake-up
//! counts the activation from its last renewal, and the renewal counts as a
//! sighting of the worker. A renewal never applies the activation, is refused
//! for an activation that no longer holds the claim, and stops being granted
//! once the activation has run longer than the engine allows; when renewals
//! stop, the claim runs out as before.
//!
//! Requires PostgreSQL. The schema is created by the engine's own migration
//! runner. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test activation_claim_renewal -- --ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use orcher_core::engine::dispatch::{LapsedWorkerClaims, LivenessSettings, PollingManager};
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
    command, journal_entry, ActivationCheckpoint, ActivationCheckpointAnswer,
    CheckpointWorkflowExecutionRequest, Command, CommandType, CompleteWorkflowCommandAttributes,
    CompleteWorkflowExecutionRequest, PollWorkflowExecutionRequest, PollWorkflowExecutionResponse,
    RecordStepResultCommandAttributes, StepType,
};
use orcher_storage::repositories::domains::worker::WorkerInstanceRepository;
use orcher_storage::repositories::domains::workflow_execution::Resume;
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use sqlx::PgPool;
use tonic::{Code, Request};
use uuid::Uuid;

const NAMESPACE: &str = "default";
/// The engine's claim timeout, for runs without a task timeout of their own.
const CLAIM_TIMEOUT_SECS: i64 = 300;
/// The term for a worker that says it renews its claims, where the run sets
/// none.
const RENEWING_TERM_SECS: i64 = 30;
/// Each engine records what it sees every second here, and a process unseen
/// for three of those has lapsed.
const REFRESH: Duration = Duration::from_secs(1);
const MISSED_REFRESHES: u32 = 3;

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

fn lapse() -> Duration {
    REFRESH * MISSED_REFRESHES
}

/// One engine: its polls, completions and checkpoints, and, when asked for,
/// its release of what lapsed worker processes held, running as `main` runs
/// it until this is dropped.
struct Engine {
    service: Arc<ExecutionService>,
    repo: Arc<WorkflowExecutionRepository>,
    _stop: Option<tokio::sync::oneshot::Sender<()>>,
}

/// `max_activation`: how long one activation may keep renewing.
/// `release_lapsed`: run the release of lapsed workers' claims.
async fn engine(pool: &PgPool, max_activation: Duration, release_lapsed: bool) -> Engine {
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
    let service = Arc::new(
        ExecutionService::new(
            Arc::new(command_processor),
            polling_manager.clone(),
            execution_log_repo as Arc<dyn ExecutionLogRepository>,
            journal_repo,
            exec_repo.clone(),
            task_execution_repo,
            pool.clone(),
        )
        .with_claim_renewal(CLAIM_TIMEOUT_SECS, max_activation)
        .with_renewing_claim_term(Duration::from_secs(RENEWING_TERM_SECS as u64)),
    );

    let stop = release_lapsed.then(|| {
        let release = LapsedWorkerClaims::new(
            service.worker_liveness(),
            WorkerInstanceRepository::new(pool.clone()),
            exec_repo.clone(),
            polling_manager,
            LivenessSettings {
                refresh: REFRESH,
                missed_refreshes: MISSED_REFRESHES,
                claim_timeout_secs: CLAIM_TIMEOUT_SECS,
            },
        );
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(Arc::new(release).run(async move {
            let _ = stopped.await;
        }));
        stop
    });
    Engine {
        service,
        repo: exec_repo,
        _stop: stop,
    }
}

/// A worker process: the identity its poller sends, and the id it names its
/// process by.
struct Process {
    identity: String,
    instance: String,
}

fn process() -> Process {
    Process {
        identity: format!("worker-{}-wf-driver-poller-0", Uuid::new_v4().simple()),
        instance: Uuid::new_v4().to_string(),
    }
}

/// A running workflow, unclaimed, alone on a task queue of its own, under
/// the task timeout `task_timeout_secs` when it has one.
async fn workflow(pool: &PgPool, task_timeout_secs: Option<i32>) -> (Uuid, String, String) {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    let task_queue = format!("renew-{}", Uuid::new_v4().simple());
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, task_timeout_secs
        )
        VALUES ($1, $2, $1, 'activation-claim-renewal', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(NAMESPACE)
    .bind(&task_queue)
    .bind(task_timeout_secs)
    .execute(pool)
    .await
    .expect("insert workflow");
    (id, execution_id, task_queue)
}

/// A workflow poll from `process`, as its SDK sends it.
async fn poll(
    service: &ExecutionService,
    task_queue: &str,
    process: &Process,
) -> PollWorkflowExecutionResponse {
    service
        .poll_workflow_execution(Request::new(PollWorkflowExecutionRequest {
            task_queue: task_queue.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: process.identity.clone(),
            poll_timeout: Some(orcher_proto::prost_types::Duration {
                seconds: 5,
                nanos: 0,
            }),
            worker_instance_id: process.instance.clone(),
            ..Default::default()
        }))
        .await
        .expect("poll")
        .into_inner()
}

/// Poll as a worker that says it renews its claims.
async fn poll_renewing(
    service: &ExecutionService,
    task_queue: &str,
    process: &Process,
) -> PollWorkflowExecutionResponse {
    service
        .poll_workflow_execution(Request::new(PollWorkflowExecutionRequest {
            task_queue: task_queue.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: process.identity.clone(),
            poll_timeout: Some(orcher_proto::prost_types::Duration {
                seconds: 5,
                nanos: 0,
            }),
            worker_instance_id: process.instance.clone(),
            renews_claims: true,
            ..Default::default()
        }))
        .await
        .expect("poll")
        .into_inner()
}

fn seconds(secs: i64) -> Option<orcher_proto::prost_types::Duration> {
    Some(orcher_proto::prost_types::Duration {
        seconds: secs,
        nanos: 0,
    })
}

/// Renew the activation `activation` was handed in, as `process`, and
/// return the answer.
async fn checkpoint(
    service: &ExecutionService,
    process: &Process,
    activation: &PollWorkflowExecutionResponse,
) -> ActivationCheckpointAnswer {
    checkpoint_with(
        service,
        process,
        activation,
        &activation.stream_entry_id,
        vec![],
    )
    .await
}

async fn checkpoint_with(
    service: &ExecutionService,
    process: &Process,
    activation: &PollWorkflowExecutionResponse,
    token: &str,
    commands: Vec<Command>,
) -> ActivationCheckpointAnswer {
    let mut answers = service
        .checkpoint_workflow_execution(Request::new(CheckpointWorkflowExecutionRequest {
            namespace: NAMESPACE.to_string(),
            identity: process.identity.clone(),
            worker_instance_id: process.instance.clone(),
            checkpoints: vec![ActivationCheckpoint {
                workflow_id: activation.workflow_id.clone(),
                execution_id: activation.execution_id.clone(),
                stream_entry_id: token.to_string(),
                commands,
            }],
        }))
        .await
        .expect("a checkpoint is answered")
        .into_inner()
        .answers;
    assert_eq!(answers.len(), 1, "one answer per checkpoint");
    answers.remove(0)
}

fn complete(
    process: &Process,
    activation: &PollWorkflowExecutionResponse,
) -> Request<CompleteWorkflowExecutionRequest> {
    Request::new(CompleteWorkflowExecutionRequest {
        workflow_id: activation.workflow_id.clone(),
        execution_id: activation.execution_id.clone(),
        namespace: NAMESPACE.to_string(),
        identity: process.identity.clone(),
        stream_entry_id: activation.stream_entry_id.clone(),
        commands: vec![Command {
            command_type: CommandType::CompleteWorkflow as i32,
            attributes: Some(command::Attributes::CompleteWorkflow(
                CompleteWorkflowCommandAttributes {
                    result: br#"{"ok":true}"#.to_vec(),
                },
            )),
        }],
        ..Default::default()
    })
}

/// The claim as the row holds it.
#[derive(Debug, Clone, PartialEq)]
struct Claim {
    claimed_by: Option<String>,
    activation_seq: i64,
    completed_activation: Option<i64>,
    /// Seconds from now until the claim runs out; negative once it has.
    expires_in: Option<f64>,
    renewed: bool,
}

async fn claim_of(pool: &PgPool, id: Uuid) -> Claim {
    let (claimed_by, activation_seq, completed_activation, expires_in, renewed): (
        Option<String>,
        i64,
        Option<i64>,
        Option<f64>,
        bool,
    ) = sqlx::query_as(
        "SELECT claimed_by, activation_seq, completed_activation, \
                EXTRACT(EPOCH FROM claim_timeout_at - NOW())::float8, \
                claim_renewed_at IS NOT NULL \
         FROM workflow_executions WHERE id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .expect("read the claim");
    Claim {
        claimed_by,
        activation_seq,
        completed_activation,
        expires_in,
        renewed,
    }
}

/// The claim's holder, activation and term exactly as stored.
async fn term_of(pool: &PgPool, id: Uuid) -> (Option<String>, i64, Option<String>, bool) {
    sqlx::query_as(
        "SELECT claimed_by, activation_seq, claim_timeout_at::text, \
                claim_renewed_at IS NOT NULL \
         FROM workflow_executions WHERE id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .expect("read the claim")
}

/// Put the activation of `id` as claimed `ago_secs` ago, its claim's term
/// left running from now as it was.
async fn claimed_ago(pool: &PgPool, id: Uuid, ago_secs: i64) {
    sqlx::query(
        "UPDATE workflow_executions SET claimed_at = NOW() - make_interval(secs => $2) \
         WHERE id = $1",
    )
    .bind(id)
    .bind(ago_secs as f64)
    .execute(pool)
    .await
    .expect("age the claim");
}

/// Wait up to `within` for the claim on `id` to be released.
async fn released_within(pool: &PgPool, id: Uuid, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        if claim_of(pool, id).await.claimed_by.is_none() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

async fn cleanup(pool: &PgPool, id: Uuid, processes: &[&Process]) {
    for q in [
        "DELETE FROM outbox_queue WHERE workflow_id = $1",
        "DELETE FROM execution_log WHERE workflow_id = $1",
        "DELETE FROM workflow_execution_journal WHERE execution_id IN \
         (SELECT execution_id FROM workflow_executions WHERE id = $1)",
        "DELETE FROM workflow_execution_logs WHERE execution_id IN \
         (SELECT execution_id FROM workflow_executions WHERE id = $1)",
        "DELETE FROM workflow_executions WHERE id = $1",
    ] {
        let _ = sqlx::query(q).bind(id).execute(pool).await;
    }
    for process in processes {
        let _ = sqlx::query("DELETE FROM worker_instances WHERE worker_instance_id = $1")
            .bind(&process.instance)
            .execute(pool)
            .await;
    }
}

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// A poll tells the worker its claim's term, and a checkpoint starts the term
/// again without applying anything: the activation is still the current one,
/// uncompleted, and its completion is applied afterwards as it would have been.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_renewal_extends_the_claim() {
    let pool = pool().await;
    let engine = engine(&pool, DAY, false).await;
    let (id, _execution_id, task_queue) = workflow(&pool, Some(20)).await;
    let a = process();

    let activation = poll(&engine.service, &task_queue, &a).await;
    assert_eq!(
        activation.claim_term,
        Some(orcher_proto::prost_types::Duration {
            seconds: 20,
            nanos: 0
        }),
        "the poll carries the run's task timeout as the claim's term"
    );
    // Most of the term gone.
    sqlx::query(
        "UPDATE workflow_executions SET claim_timeout_at = NOW() + INTERVAL '2 seconds' \
         WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    let before = claim_of(&pool, id).await;
    assert!(!before.renewed);

    let answer = checkpoint(&engine.service, &a, &activation).await;
    assert_eq!(
        answer.refused_code, 0,
        "refused: {}",
        answer.refused_message
    );
    assert!(answer.claim_expires_at.is_some());
    assert!(!answer.cancel_requested);

    let after = claim_of(&pool, id).await;
    let expires_in = after.expires_in.unwrap();
    assert!(
        (18.0..=20.5).contains(&expires_in),
        "the term starts again: {expires_in}s left"
    );
    assert!(after.renewed);
    assert_eq!(after.claimed_by, before.claimed_by);
    assert_eq!(
        after.activation_seq, before.activation_seq,
        "not a new activation"
    );
    assert_eq!(after.completed_activation, None, "nothing was applied");

    engine
        .service
        .complete_workflow_execution(complete(&a, &activation))
        .await
        .expect("the renewed activation completes");
    let done: String = sqlx::query_scalar("SELECT status FROM workflow_executions WHERE id = $1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(done, "completed");
    let completed = claim_of(&pool, id).await;
    assert_eq!(completed.completed_activation, Some(before.activation_seq));

    cleanup(&pool, id, &[&a]).await;
}

/// A step's result, as the worker sends it on a checkpoint.
fn step_result(step: &str, result: &str) -> Command {
    Command {
        command_type: CommandType::RecordStepResult as i32,
        attributes: Some(command::Attributes::RecordStepResult(
            RecordStepResultCommandAttributes {
                step_name: step.to_string(),
                step_type: StepType::Closure as i32,
                result: result.as_bytes().to_vec(),
                failure: None,
                execution_attempt: 1,
            },
        )),
    }
}

/// The results the run's journal holds, by step, in the order written.
async fn journaled_steps(pool: &PgPool, execution_id: &str) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT payload->>'step_name', COALESCE(payload->>'result', '') \
         FROM workflow_execution_journal \
         WHERE execution_id = $1 AND event_type = 'StepCompleted' ORDER BY id",
    )
    .bind(execution_id)
    .fetch_all(pool)
    .await
    .expect("read the journal")
}

/// The results of steps an activation has finished, sent on a checkpoint, are
/// recorded at once and the claim renewed, so a worker that dies later in the
/// activation does not run them again. The completion carrying them again
/// records nothing more. An activation that no longer holds the claim records
/// nothing: its results are the newer activation's to send.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_checkpoint_records_the_steps_an_activation_has_finished() {
    let pool = pool().await;
    let engine = engine(&pool, DAY, false).await;
    let (id, execution_id, task_queue) = workflow(&pool, None).await;
    let a = process();
    let b = process();

    let first = poll(&engine.service, &task_queue, &a).await;
    assert!(
        first.checkpoint_commands_accepted,
        "the poll says step results may ride on a checkpoint"
    );
    let answer = checkpoint_with(
        &engine.service,
        &a,
        &first,
        &first.stream_entry_id,
        vec![step_result("step-1", "1"), step_result("step-2", "2")],
    )
    .await;
    assert_eq!(
        answer.refused_code, 0,
        "refused: {}",
        answer.refused_message
    );
    assert!(
        claim_of(&pool, id).await.renewed,
        "and the claim is renewed"
    );
    let recorded = journaled_steps(&pool, &execution_id).await;
    assert_eq!(
        recorded
            .iter()
            .map(|(step, _)| step.as_str())
            .collect::<Vec<_>>(),
        ["step-1", "step-2"],
        "recorded at once, in the order sent: {recorded:?}"
    );
    assert_eq!(claim_of(&pool, id).await.completed_activation, None);

    // The same results again, with the next one: only the new one is added.
    let again = checkpoint_with(
        &engine.service,
        &a,
        &first,
        &first.stream_entry_id,
        vec![step_result("step-2", "22"), step_result("step-3", "3")],
    )
    .await;
    assert_eq!(again.refused_code, 0, "refused: {}", again.refused_message);
    assert_eq!(
        journaled_steps(&pool, &execution_id).await,
        [
            ("step-1".to_string(), "1".to_string()),
            ("step-2".to_string(), "2".to_string()),
            ("step-3".to_string(), "3".to_string()),
        ],
        "a step already recorded keeps its first result"
    );

    // The worker dies; the claim runs out and the run goes to another.
    sqlx::query(
        "UPDATE workflow_executions SET claim_timeout_at = NOW() - INTERVAL '1 second' \
         WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    engine.repo.reclaim_expired().await.unwrap();
    let second = poll(&engine.service, &task_queue, &b).await;
    assert_eq!(second.execution_id, first.execution_id);
    let replayed: Vec<String> = second
        .journal
        .iter()
        .filter_map(|entry| match &entry.attributes {
            Some(journal_entry::Attributes::StepCompleted(step)) => Some(step.step_name.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        replayed,
        ["step-1", "step-2", "step-3"],
        "the next activation is handed the finished steps"
    );

    // The old activation's late results record nothing.
    let late = checkpoint_with(
        &engine.service,
        &a,
        &first,
        &first.stream_entry_id,
        vec![step_result("step-4", "4")],
    )
    .await;
    assert_eq!(late.refused_code, Code::FailedPrecondition as i32);
    assert_eq!(journaled_steps(&pool, &execution_id).await.len(), 3);

    // The new one completes, carrying the results again among its commands.
    let mut completion = complete(&b, &second);
    completion.get_mut().commands.splice(
        0..0,
        [step_result("step-1", "1"), step_result("step-4", "4")],
    );
    engine
        .service
        .complete_workflow_execution(completion)
        .await
        .expect("the completion repeating recorded results is applied");
    assert_eq!(
        journaled_steps(&pool, &execution_id)
            .await
            .iter()
            .map(|(step, _)| step.as_str())
            .collect::<Vec<_>>(),
        ["step-1", "step-2", "step-3", "step-4"],
        "each step recorded once"
    );

    cleanup(&pool, id, &[&a, &b]).await;
}

/// A checkpoint for an activation that no longer holds the claim renews
/// nothing: not once the claim has run out and been taken back, not for an
/// activation superseded by a newer one, and not once it has completed. A
/// malformed one — no token, a token for another run, a command other than
/// a step's result — is refused
/// as such, and one for a run the caller cannot see is not found.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_stale_or_malformed_checkpoint_is_refused() {
    let pool = pool().await;
    let engine = engine(&pool, DAY, false).await;
    let (id, _execution_id, task_queue) = workflow(&pool, None).await;
    let a = process();
    let b = process();

    let first = poll(&engine.service, &task_queue, &a).await;

    // Malformed.
    let no_token = checkpoint_with(&engine.service, &a, &first, "", vec![]).await;
    assert_eq!(no_token.refused_code, Code::InvalidArgument as i32);
    let other_run = orcher_core::grpc::activation_token::encode("someone-else", 1);
    let wrong_run = checkpoint_with(&engine.service, &a, &first, &other_run, vec![]).await;
    assert_eq!(wrong_run.refused_code, Code::InvalidArgument as i32);
    let with_commands = checkpoint_with(
        &engine.service,
        &a,
        &first,
        &first.stream_entry_id,
        vec![Command::default()],
    )
    .await;
    assert_eq!(with_commands.refused_code, Code::InvalidArgument as i32);
    assert!(!claim_of(&pool, id).await.renewed, "nothing renewed so far");

    // Another namespace's run is not found.
    let elsewhere = engine
        .service
        .checkpoint_workflow_execution(Request::new(CheckpointWorkflowExecutionRequest {
            namespace: "another-namespace".to_string(),
            identity: a.identity.clone(),
            worker_instance_id: a.instance.clone(),
            checkpoints: vec![ActivationCheckpoint {
                workflow_id: first.workflow_id.clone(),
                execution_id: first.execution_id.clone(),
                stream_entry_id: first.stream_entry_id.clone(),
                commands: vec![],
            }],
        }))
        .await
        .unwrap()
        .into_inner()
        .answers;
    assert_eq!(elsewhere[0].refused_code, Code::NotFound as i32);

    // The claim runs out and the reclaimer takes it back.
    sqlx::query(
        "UPDATE workflow_executions SET claim_timeout_at = NOW() - INTERVAL '1 second' \
         WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    engine.repo.reclaim_expired().await.unwrap();
    let lapsed = checkpoint(&engine.service, &a, &first).await;
    assert_eq!(lapsed.refused_code, Code::FailedPrecondition as i32);
    let after = claim_of(&pool, id).await;
    assert_eq!(after.claimed_by, None, "a refused renewal does not reclaim");
    assert!(!after.renewed);

    // Handed out again: the old activation cannot renew the new one's claim.
    let second = poll(&engine.service, &task_queue, &b).await;
    assert_eq!(second.execution_id, first.execution_id);
    let held = term_of(&pool, id).await;
    let superseded = checkpoint(&engine.service, &a, &first).await;
    assert_eq!(superseded.refused_code, Code::FailedPrecondition as i32);
    assert_eq!(
        term_of(&pool, id).await,
        held,
        "the newer claim is untouched"
    );

    // Completed: nothing left to renew.
    engine
        .service
        .complete_workflow_execution(complete(&b, &second))
        .await
        .unwrap();
    let completed = checkpoint(&engine.service, &b, &second).await;
    assert_eq!(completed.refused_code, Code::FailedPrecondition as i32);

    cleanup(&pool, id, &[&a, &b]).await;
}

/// An activation that has run longer than the engine lets one run is not
/// renewed: a workflow handler that never returns does not hold its run for
/// good. Its claim keeps the term it had, and runs out with it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_activation_past_the_cap_is_not_renewed() {
    let pool = pool().await;
    let engine = engine(&pool, Duration::from_secs(60), false).await;
    let (id, _execution_id, task_queue) = workflow(&pool, None).await;
    let a = process();

    let activation = poll(&engine.service, &task_queue, &a).await;
    // Within the cap: renewed.
    claimed_ago(&pool, id, 30).await;
    let within = checkpoint(&engine.service, &a, &activation).await;
    assert_eq!(
        within.refused_code, 0,
        "refused: {}",
        within.refused_message
    );

    // Past it: refused, and the claim left as it was.
    claimed_ago(&pool, id, 90).await;
    sqlx::query(
        "UPDATE workflow_executions SET claim_timeout_at = NOW() + INTERVAL '5 seconds' \
         WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    let past = checkpoint(&engine.service, &a, &activation).await;
    assert_eq!(past.refused_code, Code::DeadlineExceeded as i32);
    assert!(past.claim_expires_at.is_none());
    let claim = claim_of(&pool, id).await;
    assert!(
        claim.expires_in.unwrap() <= 5.0,
        "the claim was not renewed: {:?}",
        claim.expires_in
    );
    assert_eq!(claim.claimed_by.as_deref(), Some(a.identity.as_str()));

    cleanup(&pool, id, &[&a]).await;
}

/// The reclaimer leaves a claim alone for as long as its worker renews it,
/// however far past its first term the activation runs, and takes it back
/// once the renewals stop.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn the_reclaimer_skips_a_renewed_claim() {
    let pool = pool().await;
    let engine = engine(&pool, DAY, false).await;
    // A two-second term, renewed about every third of it.
    let (id, _execution_id, task_queue) = workflow(&pool, Some(2)).await;
    let a = process();

    let activation = poll(&engine.service, &task_queue, &a).await;
    let first = claim_of(&pool, id).await;
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(6) {
        tokio::time::sleep(Duration::from_millis(600)).await;
        let answer = checkpoint(&engine.service, &a, &activation).await;
        assert_eq!(
            answer.refused_code, 0,
            "refused: {}",
            answer.refused_message
        );
        engine.repo.reclaim_expired().await.unwrap();
        let claim = claim_of(&pool, id).await;
        assert_eq!(
            claim.claimed_by,
            first.claimed_by,
            "the reclaimer took a renewed claim {:?} in",
            started.elapsed()
        );
        assert_eq!(claim.activation_seq, first.activation_seq);
    }

    // Renewals stop: the claim runs out and is taken back, as before.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let reclaimed = engine.repo.reclaim_expired().await.unwrap();
    assert!(reclaimed.contains(&activation.execution_id));
    assert_eq!(claim_of(&pool, id).await.claimed_by, None);

    cleanup(&pool, id, &[&a]).await;
}

/// A wake-up — a task finishing, a timer firing — that arrives after the
/// in-flight bound keeps the claim of an activation its worker has renewed
/// since, and defers to it; one whose activation is as old and unrenewed is
/// released, as before.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_wake_up_keeps_a_renewed_claim_past_the_in_flight_bound() {
    let pool = pool().await;
    let engine = engine(&pool, DAY, false).await;
    engine
        .repo
        .set_activation_in_flight_bound(Duration::from_secs(60));
    let a = process();

    let (renewed, renewed_execution, renewed_queue) = workflow(&pool, None).await;
    let (unrenewed, unrenewed_execution, unrenewed_queue) = workflow(&pool, None).await;
    let activation = poll(&engine.service, &renewed_queue, &a).await;
    poll(&engine.service, &unrenewed_queue, &a).await;
    // Both handed out two minutes ago, past the minute's bound, their claims'
    // terms still running.
    claimed_ago(&pool, renewed, 120).await;
    claimed_ago(&pool, unrenewed, 120).await;

    let answer = checkpoint(&engine.service, &a, &activation).await;
    assert_eq!(
        answer.refused_code, 0,
        "refused: {}",
        answer.refused_message
    );

    assert_eq!(
        engine
            .repo
            .release_claim_to_resume(&renewed_execution)
            .await
            .unwrap(),
        Resume::Deferred,
        "a renewed activation is still in flight"
    );
    assert_eq!(
        claim_of(&pool, renewed).await.claimed_by.as_deref(),
        Some(a.identity.as_str())
    );
    assert_eq!(
        engine
            .repo
            .release_claim_to_resume(&unrenewed_execution)
            .await
            .unwrap(),
        Resume::Released,
        "an unrenewed activation past the bound is taken for lost"
    );

    cleanup(&pool, renewed, &[&a]).await;
    cleanup(&pool, unrenewed, &[]).await;
}

/// A worker whose every slot is running an activation has no poll open; its
/// renewals are what show it is there. It keeps its activation through many
/// lapses for as long as it renews, and once it stops — it died — the sweep
/// for lapsed workers releases the activation within seconds, as for any
/// worker that stopped being seen.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_renewal_counts_as_a_sighting_until_renewals_stop() {
    let pool = pool().await;
    let engine = engine(&pool, DAY, true).await;
    let (id, _execution_id, task_queue) = workflow(&pool, None).await;
    let a = process();

    // Its one poll, and no other: every slot is now busy.
    let activation = poll(&engine.service, &task_queue, &a).await;
    let first = claim_of(&pool, id).await;
    // Renewing from the start, through the release's warm-up and then two
    // lapses past it.
    let renewing = Instant::now();
    let warm_up = lapse() + REFRESH * 2;
    while renewing.elapsed() < warm_up + lapse() * 2 + REFRESH * 3 {
        let answer = checkpoint(&engine.service, &a, &activation).await;
        assert_eq!(
            answer.refused_code, 0,
            "refused: {}",
            answer.refused_message
        );
        tokio::time::sleep(REFRESH / 2).await;
    }
    let held = claim_of(&pool, id).await;
    assert_eq!(
        (held.claimed_by, held.activation_seq),
        (first.claimed_by, first.activation_seq),
        "a worker renewing its activation was taken for dead"
    );

    // It dies: no polls, no renewals.
    let stopped = Instant::now();
    let bound = lapse() + REFRESH * 3;
    assert!(
        released_within(&pool, id, bound + Duration::from_secs(5)).await,
        "the activation of a worker that stopped renewing was not released"
    );
    let waited = stopped.elapsed();
    eprintln!("released {waited:?} after the renewals stopped");
    assert!(
        waited <= bound,
        "released {waited:?} after; expected within {bound:?}"
    );
    // Voided, so a late renewal or completion from it is stale.
    let late = checkpoint(&engine.service, &a, &activation).await;
    assert_eq!(late.refused_code, Code::FailedPrecondition as i32);

    cleanup(&pool, id, &[&a]).await;
}

/// A worker that says it renews its claims is given a short term where the
/// run sets none, and each renewal gives it that term again: an activation it
/// never answers is handed out again within it, not after the claim timeout
/// (orcher-io/orcher#223). Any other worker keeps the claim timeout, renewed
/// or not, and a run's own task timeout is its term whoever polls.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_worker_that_renews_is_given_a_short_term() {
    let pool = pool().await;
    let engine = engine(&pool, DAY, false).await;

    // Renewing, no task timeout: the short term, kept on renewal.
    let (id, _, task_queue) = workflow(&pool, None).await;
    let a = process();
    let activation = poll_renewing(&engine.service, &task_queue, &a).await;
    assert_eq!(activation.claim_term, seconds(RENEWING_TERM_SECS));
    let expires_in = claim_of(&pool, id).await.expires_in.unwrap();
    assert!(
        (RENEWING_TERM_SECS as f64 - 2.0..=RENEWING_TERM_SECS as f64 + 0.5).contains(&expires_in),
        "{expires_in}s left"
    );
    // Most of the term gone, then renewed: the short term again.
    sqlx::query(
        "UPDATE workflow_executions SET claimed_at = NOW() - INTERVAL '28 seconds', \
                claim_timeout_at = NOW() + INTERVAL '2 seconds' WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    let answer = checkpoint(&engine.service, &a, &activation).await;
    assert_eq!(
        answer.refused_code, 0,
        "refused: {}",
        answer.refused_message
    );
    let expires_in = claim_of(&pool, id).await.expires_in.unwrap();
    assert!(
        (RENEWING_TERM_SECS as f64 - 2.0..=RENEWING_TERM_SECS as f64 + 0.5).contains(&expires_in),
        "renewed for the short term: {expires_in}s left"
    );
    // And again: a renewal keeps the term the last one gave.
    let answer = checkpoint(&engine.service, &a, &activation).await;
    assert_eq!(
        answer.refused_code, 0,
        "refused: {}",
        answer.refused_message
    );
    let expires_in = claim_of(&pool, id).await.expires_in.unwrap();
    assert!(
        (RENEWING_TERM_SECS as f64 - 2.0..=RENEWING_TERM_SECS as f64 + 0.5).contains(&expires_in),
        "{expires_in}s left"
    );
    cleanup(&pool, id, &[&a]).await;

    // Not renewing: the claim timeout, kept on renewal.
    let (id, _, task_queue) = workflow(&pool, None).await;
    let b = process();
    let activation = poll(&engine.service, &task_queue, &b).await;
    assert_eq!(activation.claim_term, seconds(CLAIM_TIMEOUT_SECS));
    let answer = checkpoint(&engine.service, &b, &activation).await;
    assert_eq!(
        answer.refused_code, 0,
        "refused: {}",
        answer.refused_message
    );
    let expires_in = claim_of(&pool, id).await.expires_in.unwrap();
    assert!(
        (CLAIM_TIMEOUT_SECS as f64 - 2.0..=CLAIM_TIMEOUT_SECS as f64 + 0.5).contains(&expires_in),
        "{expires_in}s left"
    );
    cleanup(&pool, id, &[&b]).await;

    // Renewing, with a task timeout of the run's own: that is its term.
    let (id, _, task_queue) = workflow(&pool, Some(120)).await;
    let c = process();
    let activation = poll_renewing(&engine.service, &task_queue, &c).await;
    assert_eq!(activation.claim_term, seconds(120));
    cleanup(&pool, id, &[&c]).await;
}
