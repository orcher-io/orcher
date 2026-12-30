//! A worker's answer to a query or update reaches only the run it was asked
//! of, and only from a caller who acts for that run.
//!
//! Waiting queries and updates were kept by their id alone, and an update's
//! id is the client's to choose. An answer sent by one organization reached
//! another's update with the same id, which then returned that answer and
//! journaled it; two runs waiting on one id replaced each other's entry.
//! Answers are now kept by run and id, and taken only from the completion of
//! an admitted activation of that run, or with an activation token naming a
//! run the caller may act on.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test workflow_answers -- --ignored --test-threads=1
//! ```
#![allow(clippy::result_large_err)]

use std::sync::Arc;
use std::time::Duration;

use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::grpc::services::{ExecutionService, WorkflowService};
use orcher_core::grpc::tenant::ORGANIZATION_METADATA_KEY;
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::execution_service_server::ExecutionService as ExecutionServiceTrait;
use orcher_proto::orcher::v1::workflow_service_server::WorkflowService as WorkflowServiceTrait;
use orcher_proto::orcher::v1::{
    query_result, update_result, update_workflow_response, CompleteWorkflowExecutionRequest,
    QueryResult, QueryWorkflowRequest, RespondQueryTaskRequest, RespondUpdateTaskRequest,
    UpdateResult, UpdateWorkflowRequest, UpdateWorkflowResponse,
};
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use sqlx::PgPool;
use tonic::{Code, Request, Status};
use uuid::Uuid;

const NAMESPACE: &str = "default";
const WORKER: &str = "worker";

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    PgPool::connect(&url)
        .await
        .expect("connect to the test database")
}

/// One engine's poll and completion paths, and its execution repository.
async fn engine(
    pool: &PgPool,
) -> (
    Arc<ExecutionService>,
    Arc<WorkflowService>,
    Arc<WorkflowExecutionRepository>,
) {
    let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
    let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
    let child_repo = Arc::new(ChildWorkflowRepository::new(pool.clone()));
    let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let outbox_repo = Arc::new(OutboxRepository::new(Arc::new(pool.clone())));
    let outbox_queue = Arc::new(OutboxQueue::new(outbox_repo));
    let event_bus = EventBus::new(EventBusConfig::default());
    let execution_log_repo = Arc::new(PostgresExecutionLogRepository::new(pool.clone()));
    let task_execution_repo = Arc::new(TaskExecutionRepository::new(pool.clone()));
    let workflow_execution_service = Arc::new(WorkflowExecutionService::new(
        exec_repo.clone(),
        journal_service.clone(),
        outbox_queue,
        event_bus.clone(),
        pool.clone(),
    ));
    let child_workflow_manager = Arc::new(ChildWorkflowManager::new(
        child_repo,
        journal_service.clone(),
        workflow_execution_service,
    ));
    let polling_manager = Arc::new(PollingManager::new(
        exec_repo.clone(),
        journal_repo.clone(),
        300,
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

    let workflows = WorkflowService::new(
        Arc::new(WorkflowExecutionService::new(
            exec_repo.clone(),
            Arc::new(JournalService::new(journal_repo.clone())),
            Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
                pool.clone(),
            ))))),
            EventBus::new(EventBusConfig::default()),
            pool.clone(),
        )),
        exec_repo.clone(),
    )
    .with_event_support(journal_repo.clone(), polling_manager.clone());
    let service = ExecutionService::new(
        Arc::new(command_processor),
        polling_manager,
        execution_log_repo as Arc<dyn ExecutionLogRepository>,
        journal_repo,
        exec_repo.clone(),
        task_execution_repo,
        pool.clone(),
    )
    .with_pending_queries(workflows.pending_queries())
    .with_pending_updates(workflows.pending_updates());
    (Arc::new(service), Arc::new(workflows), exec_repo)
}

async fn organization(pool: &PgPool) -> Uuid {
    let owner = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO users (id, email, password_hash, hash_algorithm, password_changed_at) \
         VALUES ($1, $2, 'x', 'argon2', NOW())",
    )
    .bind(owner)
    .bind(format!("owner-{owner}@workflow-answers.test"))
    .execute(pool)
    .await
    .expect("seed user");
    let organization = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO organizations (id, name, display_name, slug, owner_id) \
         VALUES ($1, $2, $2, $2, $3)",
    )
    .bind(organization)
    .bind(format!("org-{organization}"))
    .bind(owner)
    .execute(pool)
    .await
    .expect("seed organization");
    organization
}

/// A run of `organization`.
struct Run {
    organization: Uuid,
    id: Uuid,
    execution_id: String,
    task_queue: String,
}

/// A running workflow of `organization`, alone on a task queue of its own.
async fn run(pool: &PgPool, organization: Uuid) -> Run {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    let task_queue = format!("answers-{}", Uuid::new_v4().simple());
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, organization_id
        )
        VALUES ($1, $2, $1, 'workflow-answers', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(NAMESPACE)
    .bind(&task_queue)
    .bind(organization)
    .execute(pool)
    .await
    .expect("insert workflow");
    Run {
        organization,
        id,
        execution_id,
        task_queue,
    }
}

/// Hand the run to a worker, as a poll does; the activation token it gets.
///
/// A question is registered before its asker releases the run to resume, so
/// a claim made as soon as the question shows can meet the row locked by
/// that release and skip it (`FOR UPDATE SKIP LOCKED`). A worker's poll is
/// woken again by the notice that follows the release; this claim tries
/// again, as that poll would, for up to a few seconds.
async fn claim(repo: &WorkflowExecutionRepository, run: &Run) -> Vec<u8> {
    let mut claimed = None;
    for _ in 0..200 {
        claimed = repo
            .claim_and_get_next(&run.task_queue, NAMESPACE, WORKER, 300, None, None)
            .await
            .expect("claim");
        if claimed.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let seq = claimed.expect("the workflow is claimable").activation_seq;
    orcher_core::grpc::activation_token::encode(&run.execution_id, seq).into_bytes()
}

/// `message` sent as `organization`.
fn as_org<T>(organization: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        ORGANIZATION_METADATA_KEY,
        organization.to_string().parse().unwrap(),
    );
    request
}

/// Ask `run` for update `update_id`, in the background.
fn ask(
    workflows: &Arc<WorkflowService>,
    run: &Run,
    update_id: &str,
) -> tokio::task::JoinHandle<Result<tonic::Response<UpdateWorkflowResponse>, Status>> {
    let workflows = workflows.clone();
    let request = as_org(
        run.organization,
        UpdateWorkflowRequest {
            workflow_id: run.id.to_string(),
            execution_id: run.execution_id.clone(),
            namespace: NAMESPACE.to_string(),
            update_type: "approve".to_string(),
            update_id: update_id.to_string(),
            args: b"{}".to_vec(),
        },
    );
    tokio::spawn(async move { workflows.update_workflow(request).await })
}

/// Wait until `run` has `count` updates waiting.
async fn updates_waiting(workflows: &WorkflowService, run: &Run, count: usize) {
    for _ in 0..200 {
        if workflows
            .pending_updates()
            .questions_for(&run.execution_id, i64::MAX)
            .0
            .len()
            == count
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{count} updates of {} never waited", run.execution_id);
}

fn answer(update_id: &str, answer: &str) -> UpdateResult {
    UpdateResult {
        update_id: update_id.to_string(),
        result_type: 1,
        result: Some(update_result::Result::Answer(answer.as_bytes().to_vec())),
    }
}

fn respond(run_token: &[u8], results: Vec<UpdateResult>) -> RespondUpdateTaskRequest {
    RespondUpdateTaskRequest {
        task_token: run_token.to_vec(),
        namespace: NAMESPACE.to_string(),
        update_results: results,
    }
}

/// What the update returned to its client.
async fn returned(
    asked: tokio::task::JoinHandle<Result<tonic::Response<UpdateWorkflowResponse>, Status>>,
) -> Vec<u8> {
    match tokio::time::timeout(Duration::from_secs(5), asked)
        .await
        .expect("the update is answered")
        .expect("update task")
        .expect("update answered")
        .into_inner()
        .outcome
    {
        Some(update_workflow_response::Outcome::Result(answer)) => answer,
        other => panic!("not an answer: {other:?}"),
    }
}

async fn journaled_answers(pool: &PgPool, run: &Run) -> Vec<String> {
    let rows: Vec<serde_json::Value> = sqlx::query_scalar(
        "SELECT payload FROM workflow_execution_journal \
         WHERE execution_id = $1 AND event_type = 'UpdateCompleted' ORDER BY event_id",
    )
    .bind(&run.execution_id)
    .fetch_all(pool)
    .await
    .expect("read journal");
    rows.iter()
        .map(|attributes| {
            let encoded = attributes["result"].as_str().unwrap_or_default();
            String::from_utf8(
                base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded)
                    .unwrap_or_default(),
            )
            .unwrap_or_default()
        })
        .collect()
}

/// Another organization's answer, by `RespondUpdateTask`, reaches nothing of
/// the run that asked, though it names the same update id; the run's own
/// worker's answer does. Before, the other organization's answer was returned
/// to the client and journaled as the update's.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn another_organizations_answer_reaches_no_update_of_this_run() {
    let pool = pool().await;
    let (executions, workflows, repo) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let theirs = run(&pool, organization(&pool).await).await;

    let asked = ask(&workflows, &ours, "approve-1");
    updates_waiting(&workflows, &ours, 1).await;
    let our_token = claim(&repo, &ours).await;
    let their_token = claim(&repo, &theirs).await;

    // With a token for a run of theirs: their run has no such update.
    executions
        .respond_update_task(as_org(
            theirs.organization,
            respond(&their_token, vec![answer("approve-1", "FORGED")]),
        ))
        .await
        .expect("answers for their own run are taken");
    // With our run's token: not a run they may act on.
    let refused = executions
        .respond_update_task(as_org(
            theirs.organization,
            respond(&our_token, vec![answer("approve-1", "FORGED")]),
        ))
        .await
        .expect_err("our run is not theirs to answer for");
    assert_eq!(refused.code(), Code::NotFound, "{refused:?}");
    // With a token of their own making.
    let refused = executions
        .respond_update_task(as_org(
            theirs.organization,
            respond(b"x", vec![answer("approve-1", "FORGED")]),
        ))
        .await
        .expect_err("a made-up token names no run");
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    assert_eq!(
        workflows
            .pending_updates()
            .questions_for(&ours.execution_id, i64::MAX)
            .0
            .len(),
        1,
        "our update still waits"
    );

    executions
        .respond_update_task(as_org(
            ours.organization,
            respond(&our_token, vec![answer("approve-1", "approved")]),
        ))
        .await
        .expect("our worker answers");
    assert_eq!(returned(asked).await, b"approved");
    assert_eq!(journaled_answers(&pool, &ours).await, vec!["approved"]);
    assert!(journaled_answers(&pool, &theirs).await.is_empty());
}

/// Two runs waiting on the same update id each keep their own, and an answer
/// on one run's completion reaches only that run's. Before, the second
/// replaced the first, which then timed out.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_completion_answers_only_its_own_runs_updates() {
    let pool = pool().await;
    let (executions, workflows, repo) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let theirs = run(&pool, organization(&pool).await).await;

    let ours_asked = ask(&workflows, &ours, "approve");
    let theirs_asked = ask(&workflows, &theirs, "approve");
    updates_waiting(&workflows, &ours, 1).await;
    updates_waiting(&workflows, &theirs, 1).await;
    let our_token = claim(&repo, &ours).await;
    let their_token = claim(&repo, &theirs).await;

    let complete = |run: &Run, token: &[u8], said: &str| {
        as_org(
            run.organization,
            CompleteWorkflowExecutionRequest {
                workflow_id: run.id.to_string(),
                execution_id: run.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                stream_entry_id: String::from_utf8(token.to_vec()).unwrap(),
                update_results: vec![answer("approve", said)],
                ..Default::default()
            },
        )
    };
    executions
        .complete_workflow_execution(complete(&theirs, &their_token, "theirs"))
        .await
        .expect("their completion");
    assert_eq!(returned(theirs_asked).await, b"theirs");
    assert_eq!(
        workflows
            .pending_updates()
            .questions_for(&ours.execution_id, i64::MAX)
            .0
            .len(),
        1,
        "our update still waits"
    );

    executions
        .complete_workflow_execution(complete(&ours, &our_token, "ours"))
        .await
        .expect("our completion");
    assert_eq!(returned(ours_asked).await, b"ours");
    assert_eq!(journaled_answers(&pool, &ours).await, vec!["ours"]);
    assert_eq!(journaled_answers(&pool, &theirs).await, vec!["theirs"]);
}

/// The same update asked again while it waits joins it: both callers get the
/// one answer, and it is journaled once.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn an_update_asked_again_joins_the_first() {
    let pool = pool().await;
    let (executions, workflows, repo) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;

    let first = ask(&workflows, &ours, "approve");
    updates_waiting(&workflows, &ours, 1).await;
    let again = ask(&workflows, &ours, "approve");
    tokio::time::sleep(Duration::from_millis(200)).await;
    updates_waiting(&workflows, &ours, 1).await;
    let token = claim(&repo, &ours).await;

    executions
        .respond_update_task(as_org(
            ours.organization,
            respond(&token, vec![answer("approve", "approved")]),
        ))
        .await
        .expect("our worker answers");
    assert_eq!(returned(first).await, b"approved");
    assert_eq!(returned(again).await, b"approved");
    assert_eq!(journaled_answers(&pool, &ours).await, vec!["approved"]);
}

/// A query answer, too, reaches only a run its sender acts for.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn another_organizations_query_answer_is_refused() {
    let pool = pool().await;
    let (executions, workflows, repo) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let theirs = run(&pool, organization(&pool).await).await;

    let queried = {
        let workflows = workflows.clone();
        let request = as_org(
            ours.organization,
            QueryWorkflowRequest {
                workflow_id: ours.id.to_string(),
                execution_id: ours.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                query_type: "state".to_string(),
                ..Default::default()
            },
        );
        tokio::spawn(async move { workflows.query_workflow(request).await })
    };
    let mut query_id = None;
    for _ in 0..200 {
        query_id = workflows
            .pending_queries()
            .questions_for(&ours.execution_id, i64::MAX)
            .0
            .first()
            .map(|q| q.query_id.clone());
        if query_id.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let query_id = query_id.expect("the query waits");
    let our_token = claim(&repo, &ours).await;
    let their_token = claim(&repo, &theirs).await;
    let result = |said: &str| QueryResult {
        query_id: query_id.clone(),
        result_type: 1,
        result: Some(query_result::Result::Answer(said.as_bytes().to_vec())),
    };
    let respond = |token: &[u8], said: &str| RespondQueryTaskRequest {
        task_token: token.to_vec(),
        namespace: NAMESPACE.to_string(),
        query_results: vec![result(said)],
    };

    let refused = executions
        .respond_query_task(as_org(theirs.organization, respond(&our_token, "FORGED")))
        .await
        .expect_err("our run is not theirs to answer for");
    assert_eq!(refused.code(), Code::NotFound, "{refused:?}");
    executions
        .respond_query_task(as_org(theirs.organization, respond(&their_token, "FORGED")))
        .await
        .expect("answers for their own run are taken");

    executions
        .respond_query_task(as_org(ours.organization, respond(&our_token, "state")))
        .await
        .expect("our worker answers");
    let answered = tokio::time::timeout(Duration::from_secs(5), queried)
        .await
        .expect("the query is answered")
        .expect("query task")
        .expect("query answered")
        .into_inner();
    assert_eq!(answered.result, b"state");
}
