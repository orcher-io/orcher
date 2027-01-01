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

use orcher_cluster::{Membership, NodeId, PeerDirectory, ShardId, ShardMap, StaticCluster};
use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::grpc::forward::{ForwardConfig, OwnerForwarder};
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
    engine_relaying(pool, None).await
}

/// [`engine`], relaying queries and updates to their run's owner through
/// `forwarder`.
async fn engine_relaying(
    pool: &PgPool,
    forwarder: Option<Arc<OwnerForwarder>>,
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
    let workflows = match &forwarder {
        Some(forwarder) => workflows.with_owner_forwarder(forwarder.clone()),
        None => workflows,
    };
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
    let service = match forwarder {
        Some(forwarder) => service.with_owner_forwarder(forwarder),
        None => service,
    };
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
#[derive(Clone)]
struct Run {
    organization: Uuid,
    id: Uuid,
    /// The client's name for the workflow.
    workflow_id: String,
    execution_id: String,
    task_queue: String,
}

/// A running workflow of `organization`, alone on a task queue of its own.
async fn run(pool: &PgPool, organization: Uuid) -> Run {
    let id = Uuid::new_v4();
    run_with_id(pool, organization, id, &id.to_string()).await
}

/// [`run`], with internal id `id`, named `workflow_id` by its client.
async fn run_with_id(pool: &PgPool, organization: Uuid, id: Uuid, workflow_id: &str) -> Run {
    let execution_id = Uuid::new_v4().to_string();
    let task_queue = format!("answers-{}", Uuid::new_v4().simple());
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, organization_id
        )
        VALUES ($1, $2, $6, 'workflow-answers', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(NAMESPACE)
    .bind(&task_queue)
    .bind(organization)
    .bind(workflow_id)
    .execute(pool)
    .await
    .expect("insert workflow");
    Run {
        organization,
        id,
        workflow_id: workflow_id.to_string(),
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
            workflow_id: run.workflow_id.clone(),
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

fn failed(update_id: &str, message: &str) -> UpdateResult {
    UpdateResult {
        update_id: update_id.to_string(),
        result_type: orcher_proto::orcher::v1::UpdateResultType::Failed as i32,
        result: Some(update_result::Result::ErrorMessage(message.to_string())),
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

/// Two engines, as `this` sees them, splitting the shards by range, with the
/// second reachable at `b_address`.
struct TwoEngines {
    view: StaticCluster,
    b: NodeId,
    b_address: String,
}

impl Membership for TwoEngines {
    fn this_node(&self) -> &NodeId {
        self.view.this_node()
    }
    fn live_nodes(&self) -> Vec<NodeId> {
        self.view.live_nodes()
    }
}
impl ShardMap for TwoEngines {
    fn shard_of(&self, workflow_id: &str) -> ShardId {
        self.view.shard_of(workflow_id)
    }
    fn owner_of(&self, shard: ShardId) -> Option<NodeId> {
        self.view.owner_of(shard)
    }
    fn owns(&self, shard: ShardId) -> bool {
        self.view.owns(shard)
    }
}
impl PeerDirectory for TwoEngines {
    fn address_of(&self, node: &NodeId) -> Option<String> {
        (node == &self.b).then(|| self.b_address.clone())
    }
}

/// Engine `b`, serving its workflow service on a local port, and engine `a`,
/// which relays to it; and a running workflow of a new organization on a
/// shard `b` owns. Returns a's workflow service, b's engine, and the run.
async fn two_engines_and_a_run_owned_by_b(
    pool: &PgPool,
) -> (
    Arc<WorkflowService>,
    (
        Arc<ExecutionService>,
        Arc<WorkflowService>,
        Arc<WorkflowExecutionRepository>,
    ),
    Run,
) {
    use orcher_proto::orcher::v1::workflow_service_server::WorkflowServiceServer;
    let names = Uuid::new_v4().simple().to_string();
    let (a, b) = (
        NodeId::new(format!("answers-{names}-a")),
        NodeId::new(format!("answers-{names}-b")),
    );
    let b_engine = engine(pool).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a local port");
    let b_address = listener.local_addr().unwrap().to_string();
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
        .expect("incoming");
    let served = b_engine.1.clone();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(WorkflowServiceServer::from_arc(served))
            .serve_with_incoming(incoming)
            .await
            .expect("engine b's server");
    });
    let a_view = Arc::new(TwoEngines {
        view: StaticCluster::new(
            a.clone(),
            vec![a.clone(), b.clone()],
            orcher_cluster::DEFAULT_VSHARDS,
        ),
        b: b.clone(),
        b_address,
    });
    let (_, a_workflows, _) = engine_relaying(
        pool,
        Some(Arc::new(OwnerForwarder::new(
            a_view.clone(),
            ForwardConfig::default(),
        ))),
    )
    .await;
    let id = loop {
        let id = Uuid::new_v4();
        if a_view.owner_of(a_view.shard_of(&id.to_string())) == Some(b.clone()) {
            break id;
        }
    };
    // Named by its client with a name of its own, as a client names a run,
    // one that falls on a's shards: the run's shard comes from its id.
    let name = loop {
        let name = format!("answers-{}", Uuid::new_v4().simple());
        if a_view.owner_of(a_view.shard_of(&name)) == Some(a.clone()) {
            break name;
        }
    };
    let run = run_with_id(pool, organization(pool).await, id, &name).await;
    (a_workflows, b_engine, run)
}

/// An update asked on an engine that does not own its run waits on the
/// owner, the only engine that hands out the run's activations, and the
/// owner's worker answers it. Before, it waited on the engine it reached,
/// where no activation ever carried it, until it timed out.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn an_update_asked_of_another_engine_is_answered_by_the_runs_owner() {
    let pool = pool().await;
    let (a_workflows, (b_executions, b_workflows, b_repo), run) =
        two_engines_and_a_run_owned_by_b(&pool).await;

    let asked = ask(&a_workflows, &run, "relayed");
    updates_waiting(&b_workflows, &run, 1).await;
    assert!(
        a_workflows
            .pending_updates()
            .questions_for(&run.execution_id, i64::MAX)
            .0
            .is_empty(),
        "the update also waits on the engine it reached"
    );
    let token = claim(&b_repo, &run).await;
    b_executions
        .respond_update_task(as_org(
            run.organization,
            respond(&token, vec![answer("relayed", "approved")]),
        ))
        .await
        .expect("the owner's worker answers");
    assert_eq!(returned(asked).await, b"approved");
}

/// A query, too, is asked of the run's owner and answered there.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_query_asked_of_another_engine_is_answered_by_the_runs_owner() {
    let pool = pool().await;
    let (a_workflows, (b_executions, b_workflows, b_repo), run) =
        two_engines_and_a_run_owned_by_b(&pool).await;

    let queried = {
        let request = as_org(
            run.organization,
            QueryWorkflowRequest {
                workflow_id: run.workflow_id.clone(),
                execution_id: run.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                query_type: "state".to_string(),
                ..Default::default()
            },
        );
        tokio::spawn(async move { a_workflows.query_workflow(request).await })
    };
    let mut query_id = None;
    for _ in 0..200 {
        query_id = b_workflows
            .pending_queries()
            .questions_for(&run.execution_id, i64::MAX)
            .0
            .first()
            .map(|q| q.query_id.clone());
        if query_id.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let query_id = query_id.expect("the query waits on the owner");
    let token = claim(&b_repo, &run).await;
    b_executions
        .respond_query_task(as_org(
            run.organization,
            RespondQueryTaskRequest {
                task_token: token,
                namespace: NAMESPACE.to_string(),
                query_results: vec![QueryResult {
                    query_id,
                    result_type: 1,
                    result: Some(query_result::Result::Answer(b"state".to_vec())),
                }],
            },
        ))
        .await
        .expect("the owner's worker answers");
    let answered = tokio::time::timeout(Duration::from_secs(5), queried)
        .await
        .expect("the query is answered")
        .expect("query task")
        .expect("query answered")
        .into_inner();
    assert_eq!(answered.result, b"state");
}

/// An update waiting on the run's engine, and an activation of the run that
/// did not carry it, as another engine's sweep hands one out: once that
/// activation completes, the run is handed out again, so a worker is shown
/// the update. Before, the run kept its claim with nothing to wake it, and
/// the update waited out its timeout.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_run_is_handed_out_again_for_an_update_its_activation_did_not_carry() {
    let pool = pool().await;
    let (executions, workflows, repo) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;

    let asked = ask(&workflows, &ours, "missed");
    updates_waiting(&workflows, &ours, 1).await;
    // Claimed as another engine claims it: without this engine's questions.
    let token = claim(&repo, &ours).await;
    executions
        .complete_workflow_execution(as_org(
            ours.organization,
            CompleteWorkflowExecutionRequest {
                workflow_id: ours.id.to_string(),
                execution_id: ours.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                stream_entry_id: String::from_utf8(token).unwrap(),
                ..Default::default()
            },
        ))
        .await
        .expect("the completion of an activation without the update");

    // Handed out again, and this time the update can go with it.
    let token = claim(&repo, &ours).await;
    executions
        .respond_update_task(as_org(
            ours.organization,
            respond(&token, vec![answer("missed", "seen")]),
        ))
        .await
        .expect("the worker answers");
    assert_eq!(returned(asked).await, b"seen");
}

/// Two engines, `a` and `b`, as `a` sees them, where the run's owner is
/// whichever `b_owns` says: ownership moves while a question waits, as it
/// does while engines start, stop and come back.
struct Moving {
    a: NodeId,
    b: NodeId,
    b_address: String,
    b_owns: std::sync::atomic::AtomicBool,
}

impl Membership for Moving {
    fn this_node(&self) -> &NodeId {
        &self.a
    }
    fn live_nodes(&self) -> Vec<NodeId> {
        vec![self.a.clone(), self.b.clone()]
    }
}
impl ShardMap for Moving {
    fn shard_of(&self, _: &str) -> ShardId {
        ShardId(0)
    }
    fn owner_of(&self, _: ShardId) -> Option<NodeId> {
        Some(if self.b_owns.load(std::sync::atomic::Ordering::Relaxed) {
            self.b.clone()
        } else {
            self.a.clone()
        })
    }
    fn owns(&self, shard: ShardId) -> bool {
        self.owner_of(shard).as_ref() == Some(&self.a)
    }
}
impl PeerDirectory for Moving {
    fn address_of(&self, node: &NodeId) -> Option<String> {
        (node == &self.b).then(|| self.b_address.clone())
    }
}

/// Engine `b`, serving its workflow and execution services on a local port,
/// which relays nothing; and engine `a`, relaying to it by `a`'s view of who
/// owns the run, which starts with `a`.
async fn engines_whose_owner_moves(
    pool: &PgPool,
) -> (
    (
        Arc<ExecutionService>,
        Arc<WorkflowService>,
        Arc<WorkflowExecutionRepository>,
    ),
    (
        Arc<ExecutionService>,
        Arc<WorkflowService>,
        Arc<WorkflowExecutionRepository>,
    ),
    Arc<Moving>,
) {
    use orcher_proto::orcher::v1::execution_service_server::ExecutionServiceServer;
    use orcher_proto::orcher::v1::workflow_service_server::WorkflowServiceServer;
    let names = Uuid::new_v4().simple().to_string();
    let b_engine = engine(pool).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a local port");
    let b_address = listener.local_addr().unwrap().to_string();
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
        .expect("incoming");
    let (executions, workflows) = (b_engine.0.clone(), b_engine.1.clone());
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(WorkflowServiceServer::from_arc(workflows))
            .add_service(ExecutionServiceServer::from_arc(executions))
            .serve_with_incoming(incoming)
            .await
            .expect("engine b's server");
    });
    let view = Arc::new(Moving {
        a: NodeId::new(format!("answers-{names}-a")),
        b: NodeId::new(format!("answers-{names}-b")),
        b_address,
        b_owns: std::sync::atomic::AtomicBool::new(false),
    });
    let a_engine = engine_relaying(
        pool,
        Some(Arc::new(OwnerForwarder::new(
            view.clone(),
            ForwardConfig::default(),
        ))),
    )
    .await;
    (a_engine, b_engine, view)
}

/// Two engines that each take themselves for the run's owner, as they do for
/// a moment while engines start, stop and come back: `a` and `b`, neither
/// seeing the other.
struct SelfOwner(NodeId);
impl Membership for SelfOwner {
    fn this_node(&self) -> &NodeId {
        &self.0
    }
    fn live_nodes(&self) -> Vec<NodeId> {
        vec![self.0.clone()]
    }
}
impl ShardMap for SelfOwner {
    fn shard_of(&self, _: &str) -> ShardId {
        ShardId(0)
    }
    fn owner_of(&self, _: ShardId) -> Option<NodeId> {
        Some(self.0.clone())
    }
    fn owns(&self, _: ShardId) -> bool {
        true
    }
}
impl PeerDirectory for SelfOwner {
    fn address_of(&self, _: &NodeId) -> Option<String> {
        None
    }
}

/// Engines `a` and `b`, on one database, each the run's owner as it sees it.
async fn engines_that_disagree(
    pool: &PgPool,
) -> (
    (Arc<ExecutionService>, Arc<WorkflowService>),
    (Arc<ExecutionService>, Arc<WorkflowService>),
) {
    let names = Uuid::new_v4().simple().to_string();
    let engine_as = |name: &str| {
        Some(Arc::new(OwnerForwarder::new(
            Arc::new(SelfOwner(NodeId::new(format!("answers-{names}-{name}")))),
            ForwardConfig::default(),
        )))
    };
    let (a_executions, a_workflows, _) = engine_relaying(pool, engine_as("a")).await;
    let (b_executions, b_workflows, _) = engine_relaying(pool, engine_as("b")).await;
    ((a_executions, a_workflows), (b_executions, b_workflows))
}

/// The worker's poll for `run`'s next activation, on `engine`.
async fn poll(
    engine: &ExecutionService,
    run: &Run,
) -> orcher_proto::orcher::v1::PollWorkflowExecutionResponse {
    engine
        .poll_workflow_execution(as_org(
            run.organization,
            orcher_proto::orcher::v1::PollWorkflowExecutionRequest {
                task_queue: run.task_queue.clone(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                poll_timeout: Some(prost_types::Duration {
                    seconds: 4,
                    nanos: 0,
                }),
                ..Default::default()
            },
        ))
        .await
        .expect("poll")
        .into_inner()
}

/// The ids of the updates an activation carries.
fn carried(activation: &orcher_proto::orcher::v1::PollWorkflowExecutionResponse) -> Vec<String> {
    activation
        .updates
        .iter()
        .map(|update| update.update_id.clone())
        .collect()
}

/// A worker's answer that reaches an engine with no question waiting for it
/// reaches the question where it waits. While engines disagree on who owns
/// a run, the engine that handed out the activation carrying the question
/// and the one the worker's answer is sent to are not the same, and the
/// answer was dropped there: the update timed out.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_answer_that_reaches_another_engine_goes_on_to_the_question() {
    let pool = pool().await;
    let ((a_executions, _), (b_executions, b_workflows)) = engines_that_disagree(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;

    // Waiting on b, which hands out the activation carrying it.
    let asked = ask(&b_workflows, &ours, "elsewhere");
    updates_waiting(&b_workflows, &ours, 1).await;
    let activation = poll(&b_executions, &ours).await;
    assert_eq!(carried(&activation), vec!["elsewhere"]);

    // The worker's answer reaches a.
    a_executions
        .respond_update_task(as_org(
            ours.organization,
            respond(
                activation.stream_entry_id.as_bytes(),
                vec![answer("elsewhere", "found")],
            ),
        ))
        .await
        .expect("a takes the answer");
    assert_eq!(returned(asked).await, b"found");
    assert_eq!(
        journaled_answers(&pool, &ours).await.len(),
        1,
        "journaled once, where it waited"
    );
}

/// An update whose activation completed on another engine is not sent out
/// again: its worker ran it there. Its answer, whether the completion
/// carries its activation's token or only its stream entry, reaches the
/// caller, and the update is journaled once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_completed_on_another_engine_is_not_sent_out_again() {
    for with_token in [false, true] {
        let pool = pool().await;
        let ((a_executions, _), (b_executions, b_workflows)) = engines_that_disagree(&pool).await;
        let ours = run(&pool, organization(&pool).await).await;

        let asked = ask(&b_workflows, &ours, "add-10");
        updates_waiting(&b_workflows, &ours, 1).await;
        let first = poll(&b_executions, &ours).await;
        assert_eq!(carried(&first), vec!["add-10"]);

        // The worker runs it, and its completion reaches a.
        a_executions
            .complete_workflow_execution(as_org(
                ours.organization,
                CompleteWorkflowExecutionRequest {
                    workflow_id: ours.id.to_string(),
                    execution_id: ours.execution_id.clone(),
                    namespace: NAMESPACE.to_string(),
                    identity: WORKER.to_string(),
                    stream_entry_id: first.stream_entry_id.clone(),
                    task_token: if with_token {
                        first.stream_entry_id.clone().into_bytes()
                    } else {
                        Vec::new()
                    },
                    update_results: vec![answer("add-10", "ran once")],
                    ..Default::default()
                },
            ))
            .await
            .expect("completion applied on a");
        // b hears that the activation's permit came back elsewhere.
        let settled: i64 = sqlx::query_scalar(
            "SELECT completed_activation FROM workflow_executions WHERE execution_id = $1",
        )
        .bind(&ours.execution_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        b_executions.return_permits_completed_elsewhere()(&ours.execution_id, settled);

        assert_eq!(returned(asked).await, b"ran once", "token: {with_token}");
        let next = poll(&b_executions, &ours).await;
        assert!(
            carried(&next).is_empty(),
            "sent out again after it ran (token: {with_token})"
        );
        assert_eq!(journaled_answers(&pool, &ours).await.len(), 1);
    }
}

/// An update whose activation was handed back unrun on another engine goes
/// out again, with the run's next activation.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_handed_back_on_another_engine_goes_out_again() {
    let pool = pool().await;
    let ((a_executions, _), (b_executions, b_workflows)) = engines_that_disagree(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;

    let asked = ask(&b_workflows, &ours, "again");
    updates_waiting(&b_workflows, &ours, 1).await;
    let first = poll(&b_executions, &ours).await;
    assert_eq!(carried(&first), vec!["again"]);

    // The worker hands it back unrun, to a.
    a_executions
        .release_workflow_execution(as_org(
            ours.organization,
            orcher_proto::orcher::v1::ReleaseWorkflowExecutionRequest {
                workflow_id: ours.id.to_string(),
                execution_id: ours.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                task_token: first.stream_entry_id.clone().into_bytes(),
                ..Default::default()
            },
        ))
        .await
        .expect("handed back on a");

    assert_eq!(
        recorded_carried(&pool, &ours).await,
        0,
        "forgotten as handed back"
    );

    let second = poll(&b_executions, &ours).await;
    assert_eq!(carried(&second), vec!["again"], "goes out again");
    b_executions
        .respond_update_task(as_org(
            ours.organization,
            respond(
                second.stream_entry_id.as_bytes(),
                vec![answer("again", "ran")],
            ),
        ))
        .await
        .expect("answered");
    assert_eq!(returned(asked).await, b"ran");
}

/// An update waiting on the engine that owned its run, and sent out in no
/// activation yet, moves to the run's new owner when ownership moves, and is
/// answered there. Before, it waited where it was asked, where no
/// activation would carry it, until it timed out.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn an_update_not_sent_out_yet_moves_to_the_runs_new_owner() {
    let pool = pool().await;
    let ((_, a_workflows, _), (b_executions, b_workflows, b_repo), view) =
        engines_whose_owner_moves(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;

    let asked = ask(&a_workflows, &ours, "moving");
    updates_waiting(&a_workflows, &ours, 1).await;
    view.b_owns
        .store(true, std::sync::atomic::Ordering::Relaxed);

    // Within the recheck, it waits on b instead.
    for _ in 0..300 {
        if !b_workflows
            .pending_updates()
            .questions_for(&ours.execution_id, i64::MAX)
            .0
            .is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    updates_waiting(&b_workflows, &ours, 1).await;
    updates_waiting(&a_workflows, &ours, 0).await;

    let token = claim(&b_repo, &ours).await;
    b_executions
        .respond_update_task(as_org(
            ours.organization,
            respond(&token, vec![answer("moving", "moved")]),
        ))
        .await
        .expect("the new owner's worker answers");
    assert_eq!(returned(asked).await, b"moved");
}

/// Complete `activation` of `run` on `engine`, answering `updates`.
async fn complete_answering(
    engine: &ExecutionService,
    run: &Run,
    activation: &orcher_proto::orcher::v1::PollWorkflowExecutionResponse,
    updates: Vec<UpdateResult>,
) {
    engine
        .complete_workflow_execution(as_org(
            run.organization,
            CompleteWorkflowExecutionRequest {
                workflow_id: run.id.to_string(),
                execution_id: run.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                stream_entry_id: activation.stream_entry_id.clone(),
                task_token: activation.stream_entry_id.clone().into_bytes(),
                update_results: updates,
                ..Default::default()
            },
        ))
        .await
        .expect("completion applied");
}

/// Make `run` claimable again, as a wake-up does once its activation
/// completed.
async fn wake(pool: &PgPool, run: &Run) {
    sqlx::query(
        "UPDATE workflow_executions SET claimed_by = NULL, claimed_at = NULL, \
         claim_timeout_at = NULL WHERE execution_id = $1",
    )
    .bind(&run.execution_id)
    .execute(pool)
    .await
    .unwrap();
}

/// An update whose activation completed on another engine is not carried by
/// the run's next activation, however soon that is handed out: its answer
/// is looked for first. Woken 50 ms after the completion, the next
/// activation carried it again, though its answer was kept.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_answered_elsewhere_is_not_carried_by_the_next_activation() {
    let pool = pool().await;
    let ((a_executions, _), (b_executions, b_workflows)) = engines_that_disagree(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;

    let asked = ask(&b_workflows, &ours, "once");
    updates_waiting(&b_workflows, &ours, 1).await;
    let first = poll(&b_executions, &ours).await;
    assert_eq!(carried(&first), vec!["once"]);
    complete_answering(&a_executions, &ours, &first, vec![answer("once", "ran")]).await;

    tokio::time::sleep(Duration::from_millis(50)).await;
    wake(&pool, &ours).await;
    let next = poll(&b_executions, &ours).await;
    assert!(
        carried(&next).is_empty(),
        "carried again: {:?}",
        carried(&next)
    );
    assert_eq!(returned(asked).await, b"ran");
    assert_eq!(journaled_answers(&pool, &ours).await.len(), 1);
}

/// How many `UpdateAccepted` entries `run`'s journal has.
async fn journaled_accepted(pool: &PgPool, run: &Run) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM workflow_execution_journal \
         WHERE execution_id = $1 AND event_type = 'UpdateAccepted'",
    )
    .bind(&run.execution_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// How many updates of `run` are recorded as carried.
async fn recorded_carried(pool: &PgPool, run: &Run) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM carried_updates WHERE execution_id = $1")
        .bind(&run.execution_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Large answers to updates an activation carried, answered on another
/// engine, are all journaled there, accepted and completed, and reach their
/// callers: none is refused for room.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn large_answers_to_carried_updates_are_all_journaled() {
    let pool = pool().await;
    let ((a_executions, _), (b_executions, b_workflows)) = engines_that_disagree(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;

    let ids: Vec<String> = (0..10).map(|i| format!("big-{i}")).collect();
    let asked: Vec<_> = ids.iter().map(|id| ask(&b_workflows, &ours, id)).collect();
    updates_waiting(&b_workflows, &ours, ids.len()).await;
    let first = poll(&b_executions, &ours).await;
    assert_eq!(carried(&first).len(), ids.len());
    assert_eq!(recorded_carried(&pool, &ours).await, ids.len() as i64);
    // 10 MiB of answers.
    let big = "x".repeat(1 << 20);
    complete_answering(
        &a_executions,
        &ours,
        &first,
        ids.iter().map(|id| answer(id, &big)).collect(),
    )
    .await;
    assert_eq!(journaled_answers(&pool, &ours).await.len(), ids.len());
    assert_eq!(journaled_accepted(&pool, &ours).await, ids.len() as i64);
    assert_eq!(
        recorded_carried(&pool, &ours).await,
        0,
        "taken as journaled"
    );

    for call in asked {
        assert_eq!(returned(call).await.len(), big.len());
    }
    wake(&pool, &ours).await;
    let next = poll(&b_executions, &ours).await;
    assert!(
        carried(&next).is_empty(),
        "sent out again: {:?}",
        carried(&next)
    );
    assert_eq!(journaled_answers(&pool, &ours).await.len(), ids.len());
}

/// The completion that answers an update journals it, from the record its
/// activation made, whether its caller still waits, hung up or timed out:
/// a replay runs it again.
async fn journaled_with_caller(how: &str) {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "u1");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    assert_eq!(carried(&first), vec!["u1"]);
    match how {
        "hangs up" => {
            asked.abort();
            let _ = asked.await;
        }
        "times out" => {
            let left = asked.await.expect("update task").expect_err("timed out");
            assert_eq!(left.code(), Code::DeadlineExceeded, "{left:?}");
        }
        _ => {}
    }
    complete_answering(&executions, &ours, &first, vec![answer("u1", "ran")]).await;
    assert_eq!(
        journaled_answers(&pool, &ours).await,
        vec!["ran"],
        "caller {how}"
    );
    assert_eq!(journaled_accepted(&pool, &ours).await, 1, "caller {how}");
}

/// Whatever characters a handler's failure holds, the completion that
/// carries it is applied and journals it, and its caller is answered: text
/// Postgres cannot keep is kept with a replacement character instead.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn any_text_in_an_update_failure_is_journaled_and_answered() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "u1");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    complete_answering(
        &executions,
        &ours,
        &first,
        vec![failed("u1", "bad input: a\0b")],
    )
    .await;
    let answered = tokio::time::timeout(Duration::from_secs(5), asked)
        .await
        .expect("the update is answered")
        .expect("update task")
        .expect("update answered")
        .into_inner();
    let Some(update_workflow_response::Outcome::Failure(failure)) = answered.outcome else {
        panic!("not a failure: {answered:?}");
    };
    assert!(
        failure.message.starts_with("bad input: a"),
        "{}",
        failure.message
    );
    let journaled: String = sqlx::query_scalar(
        "SELECT payload->'failure'->>'message' FROM workflow_execution_journal \
         WHERE execution_id = $1 AND event_type = 'UpdateCompleted'",
    )
    .bind(&ours.execution_id)
    .fetch_one(&pool)
    .await
    .expect("journaled");
    assert_eq!(journaled, "bad input: a\u{FFFD}b");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn the_completion_journals_an_update_whose_caller_waits() {
    journaled_with_caller("waits").await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn the_completion_journals_an_update_whose_caller_hung_up() {
    journaled_with_caller("hangs up").await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn the_completion_journals_an_update_whose_caller_timed_out() {
    journaled_with_caller("times out").await;
}

/// An update one activation carried, answered with a later one that another
/// engine handed out without it, is journaled there and reaches its caller,
/// and is not sent out again: its handler may finish in any later
/// activation of the worker that has it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_answered_in_a_later_activation_handed_out_elsewhere_reaches_its_caller() {
    let pool = pool().await;
    let ((a_executions, _), (b_executions, b_workflows)) = engines_that_disagree(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;

    let asked = ask(&b_workflows, &ours, "slow");
    updates_waiting(&b_workflows, &ours, 1).await;
    let first = poll(&b_executions, &ours).await;
    assert_eq!(carried(&first), vec!["slow"]);
    // Its handler waits on: the completion does not answer it. b sees the
    // activation over and the update carried by none now.
    complete_answering(&a_executions, &ours, &first, Vec::new()).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    wake(&pool, &ours).await;
    // a hands out the next activation, without it, and the handler finishes.
    let second = poll(&a_executions, &ours).await;
    assert!(carried(&second).is_empty());
    complete_answering(
        &a_executions,
        &ours,
        &second,
        vec![answer("slow", "done later")],
    )
    .await;
    assert_eq!(returned(asked).await, b"done later");
    assert_eq!(journaled_answers(&pool, &ours).await, vec!["done later"]);
    wake(&pool, &ours).await;
    let third = poll(&b_executions, &ours).await;
    assert!(
        carried(&third).is_empty(),
        "sent out again: {:?}",
        carried(&third)
    );
}

/// Answers nobody took are swept once old.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn kept_answers_nobody_takes_are_swept() {
    use orcher_storage::repositories::domains::workflow_execution::sweep_kept_answers;
    let pool = pool().await;
    let execution_id = format!("swept-{}", Uuid::new_v4());
    for (id, age) in [("old", "1 hour"), ("new", "1 second")] {
        sqlx::query(
            "INSERT INTO question_answers (execution_id, kind, question_id, activation, answer, saved_at) \
             VALUES ($1, 2, $2, 1, 'a', NOW() - $3::interval)",
        )
        .bind(&execution_id)
        .bind(id)
        .bind(age)
        .execute(&pool)
        .await
        .unwrap();
    }
    sweep_kept_answers(&pool, 100000).await.expect("swept");
    let left: Vec<String> =
        sqlx::query_scalar("SELECT question_id FROM question_answers WHERE execution_id = $1")
            .bind(&execution_id)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(left, vec!["new"]);
}

/// An update whose activation completed without answering it goes out again
/// with a later activation, which answers it: its handler may wait across
/// activations, and a worker whose cache was evicted or that restarted has
/// nothing else to answer it from.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_a_completion_left_unanswered_is_answered_by_a_later_activation() {
    let pool = pool().await;
    let ((a_executions, _), (b_executions, b_workflows)) = engines_that_disagree(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;

    let asked = ask(&b_workflows, &ours, "later");
    updates_waiting(&b_workflows, &ours, 1).await;
    let first = poll(&b_executions, &ours).await;
    assert_eq!(carried(&first), vec!["later"]);
    // Completed on a, without an answer to it.
    complete_answering(&a_executions, &ours, &first, Vec::new()).await;

    wake(&pool, &ours).await;
    let second = poll(&b_executions, &ours).await;
    assert_eq!(carried(&second), vec!["later"], "goes out again");
    complete_answering(
        &a_executions,
        &ours,
        &second,
        vec![answer("later", "at last")],
    )
    .await;
    assert_eq!(returned(asked).await, b"at last");
    assert_eq!(journaled_answers(&pool, &ours).await.len(), 1);
}

/// An update id no answer could be kept for is refused before anything is
/// asked: past 1 KiB it does not fit the kept answers' key, and a NUL is no
/// database text. Asked, its kept answer failed the completion, and every
/// retry of it, for good.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_id_no_answer_can_be_kept_for_is_refused() {
    let pool = pool().await;
    let (_, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    for id in ["x".repeat(1025), "a\0b".to_string()] {
        let refused = tokio::time::timeout(Duration::from_secs(5), ask(&workflows, &ours, &id))
            .await
            .expect("answered at once")
            .expect("update task")
            .expect_err("refused");
        assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    }
    updates_waiting(&workflows, &ours, 0).await;
    // 1 KiB is taken.
    let _asked = ask(&workflows, &ours, &"x".repeat(1024));
    updates_waiting(&workflows, &ours, 1).await;
}

/// A completion's answers whose ids no question can have are left out of
/// those kept: nothing waits for them, and keeping them failed the
/// completion.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn answers_for_ids_no_question_can_have_do_not_fail_the_completion() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let _asked = ask(&workflows, &ours, "real");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    complete_answering(
        &executions,
        &ours,
        &first,
        vec![
            answer(&"y".repeat(6400), "long"),
            answer("a\0b", "nul"),
            answer("stray", "kept"),
        ],
    )
    .await;
    let kept: Vec<String> =
        sqlx::query_scalar("SELECT question_id FROM question_answers WHERE execution_id = $1")
            .bind(&ours.execution_id)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(kept, vec!["stray"]);
}

/// Many answers nobody asked for are kept in one statement, no more than a
/// run may keep, without holding the completion.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn many_stray_answers_are_kept_up_to_the_runs_limit_at_once() {
    let pool = pool().await;
    let (executions, _, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let first = poll(&executions, &ours).await;
    let started = std::time::Instant::now();
    complete_answering(
        &executions,
        &ours,
        &first,
        (0..5000)
            .map(|i| answer(&format!("stray-{i}"), "a"))
            .collect(),
    )
    .await;
    let took = started.elapsed();
    let kept: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM question_answers WHERE execution_id = $1")
            .bind(&ours.execution_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(kept, 1024, "the most rows a run keeps");
    assert!(took < Duration::from_secs(5), "took {took:?}");
}

/// An update an activation carried stays where it was asked when the run's
/// owner moves, once no activation carries it: its worker may still run
/// it, and moved, it could go out again. Its answer, journaled wherever
/// the completion lands, reaches its caller there.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_carried_once_stays_when_the_owner_moves() {
    let pool = pool().await;
    let ((a_executions, a_workflows, _), (b_executions, b_workflows, b_repo), view) =
        engines_whose_owner_moves(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;

    let asked = ask(&a_workflows, &ours, "stays");
    updates_waiting(&a_workflows, &ours, 1).await;
    let first = poll(&a_executions, &ours).await;
    assert_eq!(carried(&first), vec!["stays"]);
    // Its handler waits on: the completion does not answer it.
    complete_answering(&a_executions, &ours, &first, Vec::new()).await;
    view.b_owns
        .store(true, std::sync::atomic::Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    updates_waiting(&a_workflows, &ours, 1).await;
    updates_waiting(&b_workflows, &ours, 0).await;

    // The new owner's worker finishes it.
    wake(&pool, &ours).await;
    let token = claim(&b_repo, &ours).await;
    b_executions
        .respond_update_task(as_org(
            ours.organization,
            respond(&token, vec![answer("stays", "finished")]),
        ))
        .await
        .expect("the new owner's worker answers");
    assert_eq!(returned(asked).await, b"finished");
    assert_eq!(journaled_answers(&pool, &ours).await, vec!["finished"]);
}

/// Make recording `run`'s carried updates fail, until the returned name is
/// dropped with [`allow_records`].
async fn refuse_records(pool: &PgPool, run: &Run) -> String {
    let name = format!("refuse_{}", Uuid::new_v4().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         IF NEW.execution_id = '{}' THEN RAISE EXCEPTION 'refused'; END IF; \
         RETURN NEW; END $$",
        run.execution_id
    )))
    .execute(pool)
    .await
    .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE TRIGGER {name} BEFORE INSERT ON carried_updates \
         FOR EACH ROW EXECUTE FUNCTION {name}()"
    )))
    .execute(pool)
    .await
    .unwrap();
    name
}

async fn allow_records(pool: &PgPool, name: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP TRIGGER {name} ON carried_updates"
    )))
    .execute(pool)
    .await
    .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP FUNCTION {name}()")))
        .execute(pool)
        .await
        .unwrap();
}

/// An update that could not be recorded as carried is left out of the
/// activation, not carried without a record, and goes out with a later one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_not_recorded_does_not_go_out() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let refusing = refuse_records(&pool, &ours).await;

    let asked = ask(&workflows, &ours, "unrecorded");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    allow_records(&pool, &refusing).await;
    assert!(carried(&first).is_empty(), "carried without a record");
    assert!(workflows
        .pending_updates()
        .waits_uncarried(&ours.execution_id, "unrecorded"));
    assert_eq!(recorded_carried(&pool, &ours).await, 0);

    complete_answering(&executions, &ours, &first, Vec::new()).await;
    let second = poll(&executions, &ours).await;
    assert_eq!(carried(&second), vec!["unrecorded"], "goes out later");
    complete_answering(
        &executions,
        &ours,
        &second,
        vec![answer("unrecorded", "ran")],
    )
    .await;
    assert_eq!(returned(asked).await, b"ran");
}

/// An update past what a run keeps records of waits for a later activation,
/// and goes out once the run's other records are gone.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_past_the_records_a_run_keeps_waits() {
    use orcher_storage::repositories::domains::workflow_execution::MAX_CARRIED_UPDATES;
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    sqlx::query(
        "INSERT INTO carried_updates (execution_id, update_id, activation, update_type, args) \
         SELECT $1, 'other-' || n, 0, 'approve', '' FROM generate_series(1, $2) AS n",
    )
    .bind(&ours.execution_id)
    .bind(MAX_CARRIED_UPDATES)
    .execute(&pool)
    .await
    .unwrap();

    let asked = ask(&workflows, &ours, "over");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    assert!(carried(&first).is_empty(), "past the records a run keeps");

    sqlx::query("DELETE FROM carried_updates WHERE execution_id = $1")
        .bind(&ours.execution_id)
        .execute(&pool)
        .await
        .unwrap();
    complete_answering(&executions, &ours, &first, Vec::new()).await;
    let second = poll(&executions, &ours).await;
    assert_eq!(carried(&second), vec!["over"]);
    complete_answering(&executions, &ours, &second, vec![answer("over", "ran")]).await;
    assert_eq!(returned(asked).await, b"ran");
}

/// An update asked again under the id of one an activation carried goes out
/// as first recorded, and its history entry says what the worker was sent:
/// one update id is one update. Sent with the new arguments while the
/// history kept the first, a fresh worker's replay differed.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_asked_again_under_its_id_goes_out_as_first_asked() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let ask_with = |args: &str| {
        let workflows = workflows.clone();
        let request = as_org(
            ours.organization,
            UpdateWorkflowRequest {
                workflow_id: ours.id.to_string(),
                execution_id: ours.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                update_type: "approve".into(),
                update_id: "u1".into(),
                args: args.as_bytes().to_vec(),
            },
        );
        tokio::spawn(async move { workflows.update_workflow(request).await })
    };
    let one = ask_with("FIRST");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    one.abort();
    let _ = one.await;
    complete_answering(&executions, &ours, &first, Vec::new()).await;

    let two = ask_with("SECOND");
    updates_waiting(&workflows, &ours, 1).await;
    wake(&pool, &ours).await;
    let second = poll(&executions, &ours).await;
    let sent: Vec<&[u8]> = second.updates.iter().map(|u| u.args.as_slice()).collect();
    assert_eq!(
        sent,
        vec![b"FIRST".as_slice()],
        "goes out as first recorded"
    );
    complete_answering(&executions, &ours, &second, vec![answer("u1", "ok")]).await;
    assert_eq!(returned(two).await, b"ok");
    let accepted: Vec<serde_json::Value> = sqlx::query_scalar(
        "SELECT payload FROM workflow_execution_journal \
         WHERE execution_id = $1 AND event_type = 'UpdateAccepted'",
    )
    .bind(&ours.execution_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    let journaled: Vec<Vec<u8>> = accepted
        .iter()
        .map(|p| {
            base64::Engine::decode(
                &base64::engine::general_purpose::STANDARD,
                p["args"].as_str().unwrap(),
            )
            .unwrap()
        })
        .collect();
    assert_eq!(
        journaled,
        vec![b"FIRST".to_vec()],
        "the history says what was sent"
    );
}

/// Hand `activation` of `run` back unrun, on `engine`.
async fn hand_back(
    engine: &ExecutionService,
    run: &Run,
    activation: &orcher_proto::orcher::v1::PollWorkflowExecutionResponse,
) {
    engine
        .release_workflow_execution(as_org(
            run.organization,
            orcher_proto::orcher::v1::ReleaseWorkflowExecutionRequest {
                workflow_id: run.id.to_string(),
                execution_id: run.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                task_token: activation.stream_entry_id.clone().into_bytes(),
                ..Default::default()
            },
        ))
        .await
        .expect("handed back");
}

/// An update one activation carried and left running, carried again by a
/// second that was handed back unrun, is journaled when the first one's
/// handler answers it in a third, though its caller has gone: the hand-back
/// of the second does not forget what the first may still run.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_a_hand_back_carried_again_is_journaled_when_answered_later() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "long");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    assert_eq!(carried(&first), vec!["long"]);
    complete_answering(&executions, &ours, &first, Vec::new()).await;
    wake(&pool, &ours).await;
    let second = poll(&executions, &ours).await;
    assert_eq!(carried(&second), vec!["long"]);
    hand_back(&executions, &ours, &second).await;
    assert_eq!(
        recorded_carried(&pool, &ours).await,
        1,
        "the first may run it"
    );
    asked.abort();
    let _ = asked.await;

    let third = poll(&executions, &ours).await;
    complete_answering(&executions, &ours, &third, vec![answer("long", "at last")]).await;
    assert_eq!(journaled_answers(&pool, &ours).await, vec!["at last"]);
}

/// The same hand-back twice changes nothing the first did not: an update
/// whose only activation was handed back goes out once more, and one an
/// earlier activation may run keeps its record.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn the_same_hand_back_twice_changes_nothing_more() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "twice");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    hand_back(&executions, &ours, &first).await;
    hand_back(&executions, &ours, &first).await;
    assert_eq!(recorded_carried(&pool, &ours).await, 0);
    let second = poll(&executions, &ours).await;
    assert_eq!(carried(&second), vec!["twice"]);
    complete_answering(&executions, &ours, &second, Vec::new()).await;
    wake(&pool, &ours).await;
    let third = poll(&executions, &ours).await;
    assert_eq!(carried(&third), vec!["twice"]);
    hand_back(&executions, &ours, &third).await;
    hand_back(&executions, &ours, &third).await;
    assert_eq!(
        recorded_carried(&pool, &ours).await,
        1,
        "the second may run it"
    );
    let fourth = poll(&executions, &ours).await;
    complete_answering(&executions, &ours, &fourth, vec![answer("twice", "ran")]).await;
    assert_eq!(returned(asked).await, b"ran");
    assert_eq!(journaled_answers(&pool, &ours).await, vec!["ran"]);
}

/// An activation taken from its worker, its claim run out, may still have
/// run the update: a hand-back of the one after it does not forget it, and
/// the first worker's late answer is journaled, though the caller has gone.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_late_answer_after_a_claim_timeout_is_journaled() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "late");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    assert_eq!(carried(&first), vec!["late"]);
    // Its claim runs out, and the run is handed out again.
    wake(&pool, &ours).await;
    let second = poll(&executions, &ours).await;
    hand_back(&executions, &ours, &second).await;
    asked.abort();
    let _ = asked.await;
    executions
        .respond_update_task(as_org(
            ours.organization,
            respond(
                first.stream_entry_id.as_bytes(),
                vec![answer("late", "ran")],
            ),
        ))
        .await
        .expect("the first worker answers late");
    assert_eq!(journaled_answers(&pool, &ours).await, vec!["ran"]);
}

/// An update whose activation was handed back unrun on the engine where it
/// waits moves to the run's new owner when ownership moves, and is answered
/// there: no worker has it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_handed_back_update_moves_to_the_runs_new_owner() {
    let pool = pool().await;
    let ((a_executions, a_workflows, _), (b_executions, b_workflows, b_repo), view) =
        engines_whose_owner_moves(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&a_workflows, &ours, "moves");
    updates_waiting(&a_workflows, &ours, 1).await;
    let first = poll(&a_executions, &ours).await;
    assert_eq!(carried(&first), vec!["moves"]);
    hand_back(&a_executions, &ours, &first).await;
    view.b_owns
        .store(true, std::sync::atomic::Ordering::Relaxed);
    for _ in 0..300 {
        if !b_workflows
            .pending_updates()
            .questions_for(&ours.execution_id, i64::MAX)
            .0
            .is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    updates_waiting(&b_workflows, &ours, 1).await;
    let token = claim(&b_repo, &ours).await;
    b_executions
        .respond_update_task(as_org(
            ours.organization,
            respond(&token, vec![answer("moves", "moved")]),
        ))
        .await
        .expect("the new owner's worker answers");
    assert_eq!(returned(asked).await, b"moved");
}

/// A hand-back on another engine, seen both by the next poll where the
/// update waits and by its caller's check there, lets the update go out
/// once more, and once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_hand_back_seen_by_both_paths_sends_the_update_once_more() {
    let pool = pool().await;
    let ((a_executions, _), (b_executions, b_workflows)) = engines_that_disagree(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&b_workflows, &ours, "both");
    updates_waiting(&b_workflows, &ours, 1).await;
    let first = poll(&b_executions, &ours).await;
    assert_eq!(carried(&first), vec!["both"]);
    hand_back(&a_executions, &ours, &first).await;
    // The caller's check sees it, as the next poll does.
    let (second, _) = tokio::join!(
        poll(&b_executions, &ours),
        tokio::time::sleep(Duration::from_millis(1100))
    );
    assert_eq!(carried(&second), vec!["both"], "once more");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    complete_answering(&b_executions, &ours, &second, vec![answer("both", "ran")]).await;
    assert_eq!(returned(asked).await, b"ran");
    wake(&pool, &ours).await;
    let third = poll(&b_executions, &ours).await;
    assert!(carried(&third).is_empty(), "sent out again");
    assert_eq!(journaled_answers(&pool, &ours).await, vec!["ran"]);
}

/// An answer committed between the two reads that tell what became of an
/// update carried once is found: its record, seen there, keeps it where it
/// is; once the answer is committed the record is gone and the journal read
/// after has the answer. The update neither moves nor goes out again.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_answer_committed_between_the_two_reads_is_found() {
    use orcher_core::grpc::services::update_dispatch::{
        settle_carried_once, settle_record_gone, CarriedOnce,
    };
    let pool = pool().await;
    let (executions, workflows, repo) = engine(&pool).await;
    let journal = JournalRepository::new(pool.clone());
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "between");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    complete_answering(&executions, &ours, &first, Vec::new()).await;
    let registry = workflows.pending_updates();
    registry.uncarry(&ours.execution_id, 1);
    let internal = ours.id.to_string();
    let read = || {
        settle_carried_once(
            &registry,
            &repo,
            &journal,
            &ours.execution_id,
            &internal,
            "between",
        )
    };
    assert_eq!(read().await, CarriedOnce::MayRun, "its record is there");

    // Answered meanwhile, with an activation the waiter knows nothing of.
    wake(&pool, &ours).await;
    let token = claim(&repo, &ours).await;
    let journaled = executions
        .respond_update_task(as_org(
            ours.organization,
            respond(&token, vec![answer("between", "found")]),
        ))
        .await;
    journaled.expect("answered");
    assert_eq!(
        settle_record_gone(
            &registry,
            &journal,
            &ours.execution_id,
            &ours.id.to_string(),
            "between",
        )
        .await,
        CarriedOnce::Answered
    );
    assert_eq!(returned(asked).await, b"found");
}

/// A journal read that fails, once an update's record is gone, tells
/// nothing: the update neither moves nor goes out again until a read tells.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_failed_journal_read_keeps_an_update_where_it_is() {
    use orcher_core::grpc::services::update_dispatch::{settle_carried_once, CarriedOnce};
    let pool = pool().await;
    let (executions, workflows, repo) = engine(&pool).await;
    let broken = JournalRepository::new(
        sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(200))
            .connect_lazy("postgresql://postgres@127.0.0.1:1/none")
            .unwrap(),
    );
    let ours = run(&pool, organization(&pool).await).await;
    let _asked = ask(&workflows, &ours, "unread");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    hand_back(&executions, &ours, &first).await;
    assert_eq!(recorded_carried(&pool, &ours).await, 0);
    assert_eq!(
        settle_carried_once(
            &workflows.pending_updates(),
            &repo,
            &broken,
            &ours.execution_id,
            &ours.id.to_string(),
            "unread",
        )
        .await,
        CarriedOnce::Unknown
    );
    assert!(
        workflows
            .pending_updates()
            .waits_carried_once(&ours.execution_id, "unread"),
        "still counted as carried once, so it does not move"
    );
}

/// A completion of more than one command whose update answer could not be
/// journaled is saved, not lost: the sweep applies it whole once the journal
/// takes writes again, and the update is journaled once and answered.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_saved_completion_whose_answer_failed_is_applied_whole_later() {
    use orcher_proto::orcher::v1::{
        command, Command, CommandType, RecordStepResultCommandAttributes, StepType,
    };
    let value = |step: &str| Command {
        command_type: CommandType::RecordStepResult as i32,
        attributes: Some(command::Attributes::RecordStepResult(
            RecordStepResultCommandAttributes {
                step_name: step.to_string(),
                step_type: StepType::Closure as i32,
                result: b"1".to_vec(),
                failure: None,
                execution_attempt: 1,
            },
        )),
    };
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "u1");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    assert_eq!(carried(&first), vec!["u1"]);

    let name = format!("refuse_{}", Uuid::new_v4().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         IF NEW.execution_id = '{}' AND NEW.event_type = 'UpdateAccepted' \
         THEN RAISE EXCEPTION 'refused'; END IF; RETURN NEW; END $$; \
         CREATE TRIGGER {name} BEFORE INSERT ON workflow_execution_journal \
         FOR EACH ROW EXECUTE FUNCTION {name}()",
        ours.execution_id
    )))
    .execute(&pool)
    .await
    .unwrap();
    let refused = executions
        .complete_workflow_execution(as_org(
            ours.organization,
            CompleteWorkflowExecutionRequest {
                workflow_id: ours.id.to_string(),
                execution_id: ours.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                stream_entry_id: first.stream_entry_id.clone(),
                task_token: first.stream_entry_id.clone().into_bytes(),
                commands: vec![value("value-0"), value("value-1")],
                update_results: vec![answer("u1", "ran")],
                ..Default::default()
            },
        ))
        .await;
    let saved: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM unfinished_completions WHERE execution_id = $1")
            .bind(&ours.execution_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP TRIGGER {name} ON workflow_execution_journal; DROP FUNCTION {name}()"
    )))
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "UPDATE unfinished_completions SET saved_at = NOW() - interval '1 minute', \
         next_attempt_at = NOW() WHERE execution_id = $1",
    )
    .bind(&ours.execution_id)
    .execute(&pool)
    .await
    .unwrap();
    let applied = executions.finish_unfinished_completions().await;
    let left: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM unfinished_completions WHERE execution_id = $1")
            .bind(&ours.execution_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let values: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM workflow_execution_journal \
         WHERE execution_id = $1 AND event_type = 'StepCompleted'",
    )
    .bind(&ours.execution_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    let refused = refused.expect_err("the answer could not be journaled");
    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
    assert_eq!(saved, 1, "the completion was saved");
    assert_eq!(applied, 1, "the sweep applied it");
    assert_eq!(left, 0, "and forgot it");
    assert_eq!(values, 2, "both commands, once each");
    assert_eq!(journaled_answers(&pool, &ours).await, vec!["ran"]);
    assert_eq!(journaled_accepted(&pool, &ours).await, 1);
    assert_eq!(returned(asked).await, b"ran");
}

/// The caller has gone, and the completion's update answer cannot be
/// journaled the first time: the completion, of `values` recorded values
/// and the answer, fails, and its worker hands the activation back when
/// `handed_back`. The sweep applies it whole: every value once, and the
/// update journaled once.
async fn an_answer_that_fails_part_way(values: usize, handed_back: bool) {
    use orcher_proto::orcher::v1::{
        command, Command, CommandType, RecordStepResultCommandAttributes, StepType,
    };
    let value = |step: String| Command {
        command_type: CommandType::RecordStepResult as i32,
        attributes: Some(command::Attributes::RecordStepResult(
            RecordStepResultCommandAttributes {
                step_name: step,
                step_type: StepType::Closure as i32,
                result: b"1".to_vec(),
                failure: None,
                execution_attempt: 1,
            },
        )),
    };
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "u1");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    assert_eq!(carried(&first), vec!["u1"]);
    asked.abort();
    let _ = asked.await;

    let name = format!("refuse_{}", Uuid::new_v4().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         IF NEW.execution_id = '{}' AND NEW.event_type = 'UpdateAccepted' \
         THEN RAISE EXCEPTION 'refused'; END IF; RETURN NEW; END $$; \
         CREATE TRIGGER {name} BEFORE INSERT ON workflow_execution_journal \
         FOR EACH ROW EXECUTE FUNCTION {name}()",
        ours.execution_id
    )))
    .execute(&pool)
    .await
    .unwrap();
    let refused = executions
        .complete_workflow_execution(as_org(
            ours.organization,
            CompleteWorkflowExecutionRequest {
                workflow_id: ours.id.to_string(),
                execution_id: ours.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                stream_entry_id: first.stream_entry_id.clone(),
                task_token: first.stream_entry_id.clone().into_bytes(),
                commands: (0..values).map(|i| value(format!("value-{i}"))).collect(),
                update_results: vec![answer("u1", "ran")],
                ..Default::default()
            },
        ))
        .await;
    if handed_back {
        hand_back(&executions, &ours, &first).await;
    }
    let records = recorded_carried(&pool, &ours).await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP TRIGGER {name} ON workflow_execution_journal; DROP FUNCTION {name}()"
    )))
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "UPDATE unfinished_completions SET saved_at = NOW() - interval '1 minute', \
         next_attempt_at = NOW() WHERE execution_id = $1",
    )
    .bind(&ours.execution_id)
    .execute(&pool)
    .await
    .unwrap();
    let applied = executions.finish_unfinished_completions().await;
    let recorded: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM workflow_execution_journal \
         WHERE execution_id = $1 AND event_type = 'StepCompleted'",
    )
    .bind(&ours.execution_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    let case = format!("{values} values, handed back: {handed_back}");
    let refused = refused.expect_err("the answer could not be journaled");
    assert_eq!(refused.code(), Code::Unavailable, "{case}: {refused:?}");
    assert_eq!(records, 1, "{case}: the update's record is kept");
    assert_eq!(applied, 1, "{case}: the sweep applied the completion");
    assert_eq!(recorded, values as i64, "{case}: every value, once each");
    assert_eq!(journaled_answers(&pool, &ours).await, vec!["ran"], "{case}");
    assert_eq!(journaled_accepted(&pool, &ours).await, 1, "{case}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn one_value_and_an_answer_that_fails_are_applied_together_later() {
    an_answer_that_fails_part_way(1, false).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_hand_back_after_a_saved_completion_keeps_its_updates_for_the_sweep() {
    an_answer_that_fails_part_way(2, true).await;
}

/// What `asked` ended with, within `within`.
async fn ended_with(
    asked: tokio::task::JoinHandle<Result<tonic::Response<impl Sized>, Status>>,
    within: Duration,
) -> Result<(), Code> {
    tokio::time::timeout(within, asked)
        .await
        .expect("the caller hears back in time")
        .expect("task")
        .map(|_| ())
        .map_err(|status| status.code())
}

/// A query or update waiting on an engine that starts stopping, carried by
/// no activation, is answered UNAVAILABLE at once, so the client asks
/// another engine: stopping, this engine hands out no more activations.
/// One asked of it while it stops is answered so too. Before, they waited
/// out their timeout, or until the engine exited under them.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn questions_waiting_on_a_stopping_engine_are_told_to_ask_again() {
    let pool = pool().await;
    let (_, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let query = {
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
    let update = ask(&workflows, &ours, "waiting");
    updates_waiting(&workflows, &ours, 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    workflows.result_waits_stopper()(std::time::Instant::now() + Duration::from_secs(30));
    assert_eq!(
        ended_with(query, Duration::from_secs(3)).await,
        Err(Code::Unavailable)
    );
    assert_eq!(
        ended_with(update, Duration::from_secs(3)).await,
        Err(Code::Unavailable)
    );
    updates_waiting(&workflows, &ours, 0).await;
    assert_eq!(
        ended_with(ask(&workflows, &ours, "late"), Duration::from_secs(3)).await,
        Err(Code::Unavailable),
        "asked while it stops"
    );
}

/// An update an activation carried, which its worker may still run, keeps
/// waiting on a stopping engine for that answer, and gets it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_a_worker_may_run_waits_on_a_stopping_engine_for_its_answer() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "running");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    assert_eq!(carried(&first), vec!["running"]);

    workflows.result_waits_stopper()(std::time::Instant::now() + Duration::from_secs(30));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!asked.is_finished(), "still waiting for its worker");
    complete_answering(&executions, &ours, &first, vec![answer("running", "done")]).await;
    assert_eq!(returned(asked).await, b"done");
}

/// With other engines, an update waiting on one that starts stopping is not
/// refused while its run's new owner is not known yet, as for a moment after
/// the stop it is not: it moves there once it is, and is answered there.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_waiting_update_moves_to_the_new_owner_when_its_engine_stops() {
    let pool = pool().await;
    let ((_, a_workflows, _), (b_executions, b_workflows, b_repo), view) =
        engines_whose_owner_moves(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&a_workflows, &ours, "moving");
    updates_waiting(&a_workflows, &ours, 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    a_workflows.result_waits_stopper()(std::time::Instant::now() + Duration::from_secs(30));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !asked.is_finished(),
        "refused before the new owner was known"
    );
    view.b_owns
        .store(true, std::sync::atomic::Ordering::Relaxed);
    updates_waiting(&b_workflows, &ours, 1).await;
    let token = claim(&b_repo, &ours).await;
    b_executions
        .respond_update_task(as_org(
            ours.organization,
            respond(&token, vec![answer("moving", "moved")]),
        ))
        .await
        .expect("answers");
    assert_eq!(returned(asked).await, b"moved");
}

/// A query asked of a stopping engine, with other engines, waits for the
/// run's new owner as one asked before the stop does; with none known by the
/// time the engine is to leave, it is refused, to be asked again elsewhere.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_query_asked_of_a_stopping_engine_waits_for_the_new_owner_until_it_leaves() {
    let pool = pool().await;
    let ((_, a_workflows, _), _, _) = engines_whose_owner_moves(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    a_workflows.result_waits_stopper()(std::time::Instant::now() + Duration::from_millis(800));
    let queried = {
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
        let a_workflows = a_workflows.clone();
        tokio::spawn(async move { a_workflows.query_workflow(request).await })
    };
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!queried.is_finished(), "refused while it could still move");
    assert_eq!(
        ended_with(queried, Duration::from_secs(2)).await,
        Err(Code::Unavailable)
    );
}

/// An update a worker has, asked again under its id of an engine that is
/// stopping, joins the first caller rather than being refused: refused, it
/// would be asked of the next engine and sent to a worker again.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_at_its_worker_asked_again_of_a_stopping_engine_joins_it() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let first = ask(&workflows, &ours, "pay");
    updates_waiting(&workflows, &ours, 1).await;
    let activation = poll(&executions, &ours).await;
    assert_eq!(carried(&activation), vec!["pay"]);
    workflows.result_waits_stopper()(std::time::Instant::now() + Duration::from_secs(30));
    let again = ask(&workflows, &ours, "pay");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!again.is_finished(), "the second caller was refused");
    complete_answering(&executions, &ours, &activation, vec![answer("pay", "done")]).await;
    assert_eq!(returned(first).await, b"done");
    assert_eq!(returned(again).await, b"done");
}

/// Two callers of one update no activation has carried are both refused
/// when their one engine stops, not left to wait out the stop.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn every_caller_of_a_waiting_update_is_refused_when_its_one_engine_stops() {
    let pool = pool().await;
    let (_, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let first = ask(&workflows, &ours, "twice");
    let second = ask(&workflows, &ours, "twice");
    updates_waiting(&workflows, &ours, 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    workflows.result_waits_stopper()(std::time::Instant::now() + Duration::from_secs(30));
    assert_eq!(
        ended_with(first, Duration::from_secs(3)).await,
        Err(Code::Unavailable)
    );
    assert_eq!(
        ended_with(second, Duration::from_secs(3)).await,
        Err(Code::Unavailable)
    );
    updates_waiting(&workflows, &ours, 0).await;
}

/// The refusal of a question no worker has carries the marker that lets the
/// client ask it again, also through the engine that relayed it to the
/// run's owner; an id that waits there already joins it instead.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_refused_question_is_marked_not_delivered_through_a_relay() {
    use orcher_core::grpc::services::workflow::{NOT_DELIVERED, RETRY_MARKER};
    let pool = pool().await;
    let (a_workflows, (_, b_workflows, _), run) = two_engines_and_a_run_owned_by_b(&pool).await;
    b_workflows.result_waits_stopper()(std::time::Instant::now());
    let marker = |status: &Status| {
        status
            .metadata()
            .get(RETRY_MARKER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
    };

    let queried = a_workflows
        .query_workflow(as_org(
            run.organization,
            QueryWorkflowRequest {
                workflow_id: run.workflow_id.clone(),
                execution_id: run.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                query_type: "state".to_string(),
                ..Default::default()
            },
        ))
        .await
        .expect_err("refused");
    assert_eq!(queried.code(), Code::Unavailable);
    assert_eq!(marker(&queried).as_deref(), Some(NOT_DELIVERED));

    let updated = ask(&a_workflows, &run, "refused")
        .await
        .unwrap()
        .expect_err("refused");
    assert_eq!(updated.code(), Code::Unavailable);
    assert_eq!(marker(&updated).as_deref(), Some(NOT_DELIVERED));
}

/// The most times any step of `sql`'s plan ran, made generic while
/// `tables` were empty and kept, then run once `fill` has filled them, on
/// copies of the tables of a schema of its own; the most times a step that
/// reads a whole table or set of rows (a sequential, subquery or CTE scan)
/// ran; and the rows of each table left after. Nothing is kept.
async fn loops_of_a_plan_made_while_empty(
    pool: &PgPool,
    tables: &[&str],
    sql: &str,
    types: &str,
    args: &str,
    fill: &str,
) -> (u64, u64, Vec<i64>) {
    fn most_loops(plan: &serde_json::Value, whole: bool) -> u64 {
        let reads_whole = matches!(
            plan["Node Type"].as_str(),
            Some("Seq Scan" | "Subquery Scan" | "CTE Scan")
        );
        let here = if whole && !reads_whole {
            0
        } else {
            plan["Actual Loops"].as_u64().unwrap_or(0)
        };
        plan["Plans"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|step| most_loops(step, whole))
            .fold(here, u64::max)
    }
    // One transaction, rolled back at the end: nothing is kept.
    let mut conn = pool.begin().await.unwrap();
    let schema = format!("plan_{}", Uuid::new_v4().simple());
    let mut setup = format!("CREATE SCHEMA {schema};");
    for table in tables {
        setup += &format!(
            "CREATE TABLE {schema}.{table} (LIKE public.{table} INCLUDING ALL); \
             ANALYZE {schema}.{table};"
        );
    }
    setup += &format!(
        "SET LOCAL search_path = {schema}, public; \
         SET LOCAL plan_cache_mode = force_generic_plan; \
         PREPARE planned({types}) AS {sql}; \
         EXECUTE planned({args}); EXECUTE planned({args}); EXECUTE planned({args});"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(setup))
        .execute(&mut *conn)
        .await
        .expect("prepared while empty");
    sqlx::raw_sql(sqlx::AssertSqlSafe(fill.to_string()))
        .execute(&mut *conn)
        .await
        .expect("filled");
    let explained: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE planned({args})"
    )))
    .fetch_one(&mut *conn)
    .await
    .expect("explained");
    let mut left = Vec::new();
    for table in tables {
        left.push(
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT COUNT(*) FROM {schema}.{table}"
            )))
            .fetch_one(&mut *conn)
            .await
            .unwrap(),
        );
    }
    sqlx::raw_sql("DEALLOCATE planned")
        .execute(&mut *conn)
        .await
        .unwrap();
    conn.rollback().await.unwrap();
    let plan = &explained[0]["Plan"];
    (most_loops(plan, false), most_loops(plan, true), left)
}

/// The age sweeps of kept answers and carried updates choose their rows
/// once, with a plan made while their tables were empty, as a plan kept from
/// an engine's first minutes is, and delete no more than their limit.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn the_kept_answers_sweeps_choose_their_rows_once_whatever_the_plan() {
    use orcher_storage::repositories::domains::workflow_execution::repository::{
        CARRIED_UPDATES_SWEEP, KEPT_ANSWERS_SWEEP,
    };
    let pool = pool().await;
    let (loops, _, left) = loops_of_a_plan_made_while_empty(
        &pool,
        &["carried_updates"],
        CARRIED_UPDATES_SWEEP,
        "float8, bigint",
        "60, 1000",
        "INSERT INTO carried_updates (execution_id, update_id, activation, update_type, args, carried_at) \
         SELECT 'run-' || (g % 200), 'u-' || g, 1, 'add', 'x', \
                NOW() - CASE WHEN g % 4 = 0 THEN interval '1 hour' ELSE interval '0' END \
         FROM generate_series(1, 6000) g",
    )
    .await;
    assert_eq!(loops, 1, "carried updates: chosen more than once");
    assert_eq!(left, vec![5000], "carried updates: past the limit");

    let (loops, _, left) = loops_of_a_plan_made_while_empty(
        &pool,
        &["question_answers"],
        KEPT_ANSWERS_SWEEP,
        "float8, bigint",
        "60, 1000",
        "INSERT INTO question_answers (execution_id, kind, question_id, activation, answer, saved_at) \
         SELECT 'run-' || (g % 200), 1, 'q-' || g, 1, 'a', \
                NOW() - CASE WHEN g % 4 = 0 THEN interval '1 hour' ELSE interval '0' END \
         FROM generate_series(1, 6000) g",
    )
    .await;
    assert_eq!(loops, 1, "kept answers: chosen more than once");
    assert_eq!(left, vec![5000], "kept answers: past the limit");
}

/// The sweep that takes saved completions due to be applied again chooses
/// them once, with a plan made while its tables were empty: its steps run
/// at most once for each completion taken, however many are saved.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn the_unfinished_completions_sweep_chooses_its_rows_once_whatever_the_plan() {
    use orcher_storage::repositories::domains::workflow_execution::repository::take_unfinished_completions_sql;
    let pool = pool().await;
    let (loops, _, left) = loops_of_a_plan_made_while_empty(
        &pool,
        &["workflow_executions", "unfinished_completions"],
        &take_unfinished_completions_sql(),
        "bigint, float8, int[], int[], int, int",
        "64, 5, NULL, NULL, NULL, NULL",
        "INSERT INTO workflow_executions (execution_id, workflow_name, status) \
         SELECT 'run-' || g, 'wf', 'running' FROM generate_series(1, 20000) g; \
         INSERT INTO unfinished_completions (execution_id, activation_seq, request, saved_at, next_attempt_at) \
         SELECT 'run-' || g, 1, 'r', NOW() - interval '1 hour', \
                NOW() + CASE WHEN g % 100 = 0 THEN interval '0' ELSE interval '1 hour' END \
         FROM generate_series(1, 20000) g",
    )
    .await;
    assert!(loops <= 64, "chosen again for each row: {loops} times");
    assert_eq!(left, vec![20000, 20000]);
}

/// A run's kept answers and records of carried updates go a minute after it
/// closes, past the longest a question waits, not days later; an open run's,
/// or one closed a moment ago, stay.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_closed_runs_kept_answers_go_soon_after_it() {
    use orcher_storage::repositories::domains::workflow_execution::sweep_kept_answers;
    let pool = pool().await;
    let org = organization(&pool).await;
    let (long_closed, just_closed, open) = (
        run(&pool, org).await,
        run(&pool, org).await,
        run(&pool, org).await,
    );
    for (closed, ago) in [(&long_closed, "2 minutes"), (&just_closed, "5 seconds")] {
        sqlx::query(
            "UPDATE workflow_executions SET status = 'completed', \
             completed_at = NOW() - $2::interval WHERE id = $1",
        )
        .bind(closed.id)
        .bind(ago)
        .execute(&pool)
        .await
        .unwrap();
    }
    for ours in [&long_closed, &just_closed, &open] {
        sqlx::query(
            "INSERT INTO question_answers (execution_id, kind, question_id, activation, answer) \
             VALUES ($1, 1, 'q', 1, 'a')",
        )
        .bind(&ours.execution_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO carried_updates (execution_id, update_id, activation, update_type, args) \
             VALUES ($1, 'u', 1, 'add', 'x')",
        )
        .bind(&ours.execution_id)
        .execute(&pool)
        .await
        .unwrap();
    }
    sweep_kept_answers(&pool, 100000).await.expect("swept");
    for (ours, left) in [(&long_closed, 0), (&just_closed, 2), (&open, 2)] {
        let kept: i64 = sqlx::query_scalar(
            "SELECT (SELECT COUNT(*) FROM question_answers WHERE execution_id = $1) \
                  + (SELECT COUNT(*) FROM carried_updates WHERE execution_id = $1)",
        )
        .bind(&ours.execution_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(kept, left, "{}", ours.execution_id);
    }
}

/// The sweep of a closed run's kept answers and carried updates chooses its
/// rows once, with a plan made while those tables were empty, reading each
/// row's run by its id, and deletes no more than its limit.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn the_closed_run_sweep_chooses_its_rows_once_whatever_the_plan() {
    use orcher_storage::repositories::domains::workflow_execution::repository::closed_run_answers_sweep;
    let pool = pool().await;
    let runs = format!("plan-{}", Uuid::new_v4().simple());
    for (table, fill) in [
        (
            "carried_updates",
            "INSERT INTO carried_updates (execution_id, update_id, activation, update_type, args) \
             SELECT '{runs}-' || g, 'u', 1, 'add', 'x' FROM generate_series(1, 6000) g",
        ),
        (
            "question_answers",
            "INSERT INTO question_answers (execution_id, kind, question_id, activation, answer) \
             SELECT '{runs}-' || g, 1, 'q', 1, 'a' FROM generate_series(1, 6000) g",
        ),
    ] {
        // Runs of the main table, every other one closed an hour ago.
        let fill = format!(
            "INSERT INTO workflow_executions (execution_id, workflow_name, status, completed_at) \
             SELECT '{runs}-' || g, 'wf', CASE WHEN g % 2 = 0 THEN 'running' ELSE 'completed' END, \
                    CASE WHEN g % 2 = 0 THEN NULL ELSE NOW() - interval '1 hour' END \
             FROM generate_series(1, 6000) g; {}",
            fill.replace("{runs}", &runs)
        );
        let (_, whole, left) = loops_of_a_plan_made_while_empty(
            &pool,
            &[table],
            &closed_run_answers_sweep(table),
            "float8, bigint",
            "60, 1000",
            &fill,
        )
        .await;
        assert!(
            whole <= 1,
            "{table}: a table read again for each row: {whole} times"
        );
        assert_eq!(left, vec![5000], "{table}: past the limit");
    }
}

/// Kept answers and carried updates of a run no longer there, as retention
/// deletes runs, are swept too, a minute after they were written, chosen
/// once with a plan made while those tables were empty; an open run's stay.
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn kept_answers_of_a_deleted_run_are_swept_whatever_the_plan() {
    use orcher_storage::repositories::domains::workflow_execution::repository::gone_run_answers_sweep;
    let pool = pool().await;
    let runs = format!("gone-{}", Uuid::new_v4().simple());
    for (table, written, fill) in [
        (
            "carried_updates",
            "carried_at",
            "INSERT INTO carried_updates (execution_id, update_id, activation, update_type, args, carried_at) \
             SELECT '{runs}-' || g, 'u', 1, 'add', 'x', \
                    NOW() - CASE WHEN g % 6 = 3 THEN interval '0' ELSE interval '2 minutes' END \
             FROM generate_series(1, 6000) g",
        ),
        (
            "question_answers",
            "saved_at",
            "INSERT INTO question_answers (execution_id, kind, question_id, activation, answer, saved_at) \
             SELECT '{runs}-' || g, 1, 'q', 1, 'a', \
                    NOW() - CASE WHEN g % 6 = 3 THEN interval '0' ELSE interval '2 minutes' END \
             FROM generate_series(1, 6000) g",
        ),
    ] {
        // Every other run is there, open.
        let fill = format!(
            "INSERT INTO workflow_executions (execution_id, workflow_name, status) \
             SELECT '{runs}-' || g, 'wf', 'running' FROM generate_series(2, 6000, 2) g; {}",
            fill.replace("{runs}", &runs)
        );
        let (_, whole, left) = loops_of_a_plan_made_while_empty(
            &pool,
            &[table],
            &gone_run_answers_sweep(table, written),
            "float8, bigint",
            "60, 1000",
            &fill,
        )
        .await;
        assert!(
            whole <= 1,
            "{table}: a table read again for each row: {whole} times"
        );
        assert_eq!(left, vec![5000], "{table}: past the limit");

        let (_, _, left) = loops_of_a_plan_made_while_empty(
            &pool,
            &[table],
            &gone_run_answers_sweep(table, written),
            "float8, bigint",
            "60, 100000",
            &fill,
        )
        .await;
        // 3000 of runs not there, of which 1000 written a moment ago.
        assert_eq!(left, vec![4000], "{table}: an open run's, or a new one's, went");
    }
}

/// A poll of `run`'s queue by the test's worker, waiting up to `seconds`.
fn poll_for(
    engine: &Arc<ExecutionService>,
    run: &Run,
    seconds: i64,
) -> tokio::task::JoinHandle<()> {
    let engine = engine.clone();
    let request = as_org(
        run.organization,
        orcher_proto::orcher::v1::PollWorkflowExecutionRequest {
            task_queue: run.task_queue.clone(),
            namespace: NAMESPACE.to_string(),
            identity: WORKER.to_string(),
            poll_timeout: Some(prost_types::Duration { seconds, nanos: 0 }),
            ..Default::default()
        },
    );
    tokio::spawn(async move {
        let _ = engine.poll_workflow_execution(request).await;
    })
}

/// A worker on `run`'s queue, every permit taken when `full`, with nothing
/// to hand out.
async fn worker_with_nothing_to_do(full: bool) -> (Arc<ExecutionService>, Run) {
    let pool = pool().await;
    let (engine, _, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    sqlx::query(
        "UPDATE workflow_executions SET status = 'completed', completed_at = NOW() WHERE id = $1",
    )
    .bind(ours.id)
    .execute(&pool)
    .await
    .unwrap();
    let permits = engine.capacity_registry().get_or_register(
        Some(ours.organization),
        &ours.task_queue,
        NAMESPACE,
        WORKER,
        100,
    );
    if full {
        assert_eq!(permits.try_acquire_many(1000), permits.capacity());
    }
    (engine, ours)
}

/// A poll ends as the engine stops, whether it waits for work or, from a
/// worker with every permit taken, for a permit to come back.
async fn a_poll_ends_at_the_stop(full: bool) {
    let (engine, ours) = worker_with_nothing_to_do(full).await;
    let polled = poll_for(&engine, &ours, 8);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let stop = std::time::Instant::now();
    engine.poll_stopper()();
    polled.await.unwrap();
    assert!(
        stop.elapsed() < Duration::from_secs(2),
        "full: {full}: the poll held the stop for {:?}",
        stop.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_poll_waiting_for_work_ends_at_the_stop() {
    a_poll_ends_at_the_stop(false).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_full_workers_poll_ends_at_the_stop() {
    a_poll_ends_at_the_stop(true).await;
}

/// A poll that asks to wait a negative time is answered, not left to
/// overflow its deadline, from an idle worker and from a full one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn a_poll_asking_a_negative_wait_is_answered() {
    for full in [false, true] {
        let (engine, ours) = worker_with_nothing_to_do(full).await;
        tokio::time::timeout(Duration::from_secs(3), poll_for(&engine, &ours, -1))
            .await
            .unwrap_or_else(|_| panic!("full: {full}: still waiting"))
            .unwrap_or_else(|e| panic!("full: {full}: {e}"));
    }
}

/// What an update asked again returned to its client, or why it failed.
async fn outcome(
    asked: tokio::task::JoinHandle<Result<tonic::Response<UpdateWorkflowResponse>, Status>>,
) -> Result<Vec<u8>, Status> {
    match tokio::time::timeout(Duration::from_secs(5), asked)
        .await
        .expect("the update is answered")
        .expect("update task")?
        .into_inner()
        .outcome
    {
        Some(update_workflow_response::Outcome::Result(answer)) => Ok(answer),
        other => panic!("not an answer: {other:?}"),
    }
}

/// An update asked again under its id after it was answered is answered
/// from the run's journal, however its first call ended: it does not wait
/// for the run, and it does not go out with another activation.
async fn answered_again_from_the_journal(first_call_ended_early: bool) {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "u1");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    let waiting = if first_call_ended_early {
        asked.abort();
        let _ = asked.await;
        None
    } else {
        Some(asked)
    };
    complete_answering(&executions, &ours, &first, vec![answer("u1", "ran")]).await;
    if let Some(asked) = waiting {
        assert_eq!(returned(asked).await, b"ran");
    }

    let again = ask(&workflows, &ours, "u1");
    assert_eq!(outcome(again).await.expect("answered"), b"ran");
    assert_eq!(
        workflows
            .pending_updates()
            .questions_for(&ours.execution_id, i64::MAX)
            .0
            .len(),
        0,
        "nothing waits to go out"
    );
    assert_eq!(journaled_accepted(&pool, &ours).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_answered_update_asked_again_is_answered_from_the_journal() {
    answered_again_from_the_journal(false).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_answered_update_asked_again_is_answered_from_the_journal_2() {
    answered_again_from_the_journal(true).await;
}

/// A run that has ended since still answers an update it answered, asked
/// again under its id, rather than refusing it as not running.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_ended_run_answers_an_update_it_answered() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "u1");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    complete_answering(&executions, &ours, &first, vec![answer("u1", "ran")]).await;
    assert_eq!(returned(asked).await, b"ran");
    sqlx::query("UPDATE workflow_executions SET status = 'completed' WHERE execution_id = $1")
        .bind(&ours.execution_id)
        .execute(&pool)
        .await
        .unwrap();

    assert_eq!(
        outcome(ask(&workflows, &ours, "u1"))
            .await
            .expect("answered"),
        b"ran"
    );
    let unknown = outcome(ask(&workflows, &ours, "u2"))
        .await
        .expect_err("refused");
    assert_eq!(unknown.code(), Code::FailedPrecondition, "{unknown:?}");
}

/// An update asked again under its id while the activation that carried it
/// is still out, with no call of it waiting here, waits for that
/// activation's answer.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_still_out_asked_again_waits_for_its_answer() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "u1");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    assert_eq!(carried(&first), vec!["u1"]);
    asked.abort();
    let _ = asked.await;
    assert_eq!(recorded_carried(&pool, &ours).await, 1);

    let again = ask(&workflows, &ours, "u1");
    for _ in 0..200 {
        if workflows
            .pending_updates()
            .carried_in(&ours.execution_id, "u1")
            .is_some()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        workflows
            .pending_updates()
            .carried_in(&ours.execution_id, "u1")
            .is_some(),
        "joined as carried by the activation out"
    );
    complete_answering(&executions, &ours, &first, vec![answer("u1", "ran")]).await;
    assert_eq!(returned(again).await, b"ran");
    assert_eq!(journaled_accepted(&pool, &ours).await, 1);
}

/// Write `run`'s journal entry `event_id` of type `event_type`.
async fn journal(
    pool: &PgPool,
    run: &Run,
    event_id: i64,
    event_type: &str,
    payload: serde_json::Value,
) {
    sqlx::query(
        "INSERT INTO workflow_execution_journal \
             (workflow_id, execution_id, event_id, event_type, payload, organization_id) \
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(run.id.to_string())
    .bind(&run.execution_id)
    .bind(event_id)
    .bind(event_type)
    .bind(payload)
    .bind(run.organization)
    .execute(pool)
    .await
    .unwrap();
}

/// A run that answered `u1` with "ran" and then ended with `last`, and its
/// successor, which names it as the run it came from.
async fn answered_then_succeeded(pool: &PgPool, last: &str) -> (Run, Run) {
    let organization = organization(pool).await;
    let name = format!("chain-{}", Uuid::new_v4().simple());
    let earlier = run_with_id(pool, organization, Uuid::new_v4(), &name).await;
    journal(
        pool,
        &earlier,
        2,
        "UpdateCompleted",
        serde_json::json!({"update_id": "u1", "update_type": "approve",
            "result": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b"ran")}),
    )
    .await;
    journal(pool, &earlier, 3, last, serde_json::json!({})).await;
    sqlx::query(
        "UPDATE workflow_executions SET status = 'restarted_fresh', completed_at = NOW() \
         WHERE execution_id = $1",
    )
    .bind(&earlier.execution_id)
    .execute(pool)
    .await
    .unwrap();
    let later = run_with_id(pool, organization, Uuid::new_v4(), &name).await;
    sqlx::query("UPDATE workflow_executions SET parent_execution_id = $2 WHERE execution_id = $1")
        .bind(&later.execution_id)
        .bind(&earlier.execution_id)
        .execute(pool)
        .await
        .unwrap();
    (earlier, later)
}

/// An update answered by a run that continued as new, asked again of its
/// successor under its id, is answered from the earlier run's journal: the
/// successor carries on from what the update did.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_answered_before_continuing_as_new_is_answered_after() {
    let pool = pool().await;
    let (_, workflows, _) = engine(&pool).await;
    let (_, later) = answered_then_succeeded(&pool, "WorkflowExecutionRestartedFresh").await;
    assert_eq!(
        outcome(ask(&workflows, &later, "u1"))
            .await
            .expect("answered"),
        b"ran"
    );
    assert_eq!(journaled_accepted(&pool, &later).await, 0);
}

/// A retry starts its successor from the workflow's start, without what the
/// failed run did: an update that run answered runs again in the retry.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_answered_by_a_run_retried_since_runs_in_the_retry() {
    let pool = pool().await;
    let (_, workflows, _) = engine(&pool).await;
    let (_, later) = answered_then_succeeded(&pool, "WorkflowExecutionFailed").await;
    let asked = ask(&workflows, &later, "u1");
    updates_waiting(&workflows, &later, 1).await;
    asked.abort();
    let _ = asked.await;
}

/// Asked again under its id around the moment the first call of it is
/// answered, whether that call still waits (`stays`) or has ended, an
/// update is answered and goes out to the worker once.
async fn asked_again_at_the_answer(stays: bool) {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let org = organization(&pool).await;
    let (mut twice, mut waited, rounds) = (0, 0, 200u64);
    for i in 0..rounds {
        let ours = run(&pool, org).await;
        let asked = ask(&workflows, &ours, "u1");
        updates_waiting(&workflows, &ours, 1).await;
        let first = poll(&executions, &ours).await;
        let mut kept = Some(asked);
        if !stays {
            let asked = kept.take().unwrap();
            asked.abort();
            let _ = asked.await;
        }
        let complete = {
            let (executions, ours) = (executions.clone(), ours.clone());
            tokio::spawn(async move {
                complete_answering(&executions, &ours, &first, vec![answer("u1", "ran")]).await
            })
        };
        tokio::time::sleep(Duration::from_micros((i % 100) * 150)).await;
        let mut again = ask(&workflows, &ours, "u1");
        complete.await.unwrap();
        if let Some(asked) = kept {
            assert_eq!(returned(asked).await, b"ran");
        }
        match tokio::time::timeout(Duration::from_millis(700), &mut again).await {
            Ok(done) => {
                done.unwrap().expect("answered");
            }
            Err(_) => {
                let next =
                    tokio::time::timeout(Duration::from_secs(2), poll(&executions, &ours)).await;
                again.abort();
                match next {
                    Ok(next) if carried(&next) == vec!["u1"] => twice += 1,
                    _ => waited += 1,
                }
            }
        }
    }
    assert_eq!(
        (twice, waited),
        (0, 0),
        "of {rounds}: (sent again, left waiting)"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_asked_again_as_its_waiting_call_is_answered_goes_out_once() {
    asked_again_at_the_answer(true).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_asked_again_as_its_ended_call_is_answered_goes_out_once() {
    asked_again_at_the_answer(false).await;
}

/// An update whose worker is lost, asked again under its id, goes out with
/// the run's next activation and is answered once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires PostgreSQL"]
async fn an_update_whose_worker_is_lost_goes_out_again_when_asked_again() {
    let pool = pool().await;
    let (executions, workflows, _) = engine(&pool).await;
    let ours = run(&pool, organization(&pool).await).await;
    let asked = ask(&workflows, &ours, "u1");
    updates_waiting(&workflows, &ours, 1).await;
    let first = poll(&executions, &ours).await;
    assert_eq!(carried(&first), vec!["u1"]);
    asked.abort();
    let _ = asked.await;
    wake(&pool, &ours).await;
    let again = ask(&workflows, &ours, "u1");
    updates_waiting(&workflows, &ours, 1).await;
    let second = poll(&executions, &ours).await;
    assert_eq!(carried(&second), vec!["u1"]);
    complete_answering(&executions, &ours, &second, vec![answer("u1", "ran")]).await;
    assert_eq!(outcome(again).await.expect("answered"), b"ran");
    assert_eq!(journaled_accepted(&pool, &ours).await, 1);
}
