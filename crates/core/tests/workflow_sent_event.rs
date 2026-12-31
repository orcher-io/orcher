//! An event one workflow sends another, with the SendEvent command, reaches
//! the target — once — in the journal the target is replayed from.
//!
//! The handler wrote `EventReceived` under the target's id rendered by its
//! `Display`, which left out the hyphens, while the target's journal is keyed
//! and read by the hyphenated UUID. The append succeeded, the target was woken,
//! and its replay found nothing: it stayed parked on the event forever. The
//! receiving side is checked here as the target's worker sees it — through the
//! poll response's journal — not by counting rows under whatever key the
//! sender happened to use.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test workflow_sent_event -- --ignored --test-threads=1
//! ```

// Helpers return `tonic::Status`, the error the engine's gRPC services answer with.
#![allow(clippy::result_large_err)]

use std::sync::Arc;

use base64::Engine as _;
use orcher_core::engine::dispatch::{Converter, PollingManager};
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::grpc::services::ExecutionService;
use orcher_core::workflows::event_delivery::EventDelivery;
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::execution_service_server::ExecutionService as ExecutionServiceTrait;
use orcher_proto::orcher::v1::{
    command, Command, CommandType, CompleteWorkflowExecutionRequest,
    RecordStepResultCommandAttributes, SendEventCommandAttributes, StepType,
};
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use orcher_storage::sharding::pool_routing::ShardPoolResolver;
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

const NAMESPACE: &str = "sent-events";
const WORKER: &str = "worker-a";
const EVENT: &str = "approve";
const PAYLOAD: &[u8] = br#"{"approved":true}"#;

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

/// One engine's completion path, routed across `shards` when given.
struct Engine {
    service: ExecutionService,
    commands: Arc<CommandProcessor>,
    delivery: EventDelivery,
    executions: Arc<WorkflowExecutionRepository>,
    journal: Arc<JournalRepository>,
}

async fn engine(pool: &PgPool, shards: Option<Arc<dyn ShardPoolResolver>>) -> Engine {
    engine_with_runs_on(pool, pool, shards).await
}

/// [`engine`], with its runs and their journals read from `runs`.
async fn engine_with_runs_on(
    pool: &PgPool,
    runs: &PgPool,
    shards: Option<Arc<dyn ShardPoolResolver>>,
) -> Engine {
    let journal_repo = Arc::new(JournalRepository::new(runs.clone()));
    let exec_repo = Arc::new(WorkflowExecutionRepository::new(runs.clone()));
    let task_execution_repo = Arc::new(TaskExecutionRepository::new(pool.clone()));
    if let Some(router) = shards {
        journal_repo.set_shard_resolver(router.clone());
        exec_repo.set_shard_resolver(router.clone());
        task_execution_repo.set_shard_resolver(router);
    }
    let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
    let child_repo = Arc::new(ChildWorkflowRepository::new(pool.clone()));
    let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
        pool.clone(),
    )))));
    let event_bus = EventBus::new(EventBusConfig::default());
    let execution_log_repo = Arc::new(PostgresExecutionLogRepository::new(pool.clone()));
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
    let command_processor = Arc::new(command_processor);
    let delivery = EventDelivery::new(journal_repo.clone(), exec_repo.clone())
        .with_wake(polling_manager.clone());
    let service = ExecutionService::new(
        command_processor.clone(),
        polling_manager,
        execution_log_repo as Arc<dyn ExecutionLogRepository>,
        journal_repo.clone(),
        exec_repo.clone(),
        task_execution_repo,
        pool.clone(),
    );
    Engine {
        service,
        commands: command_processor,
        delivery,
        executions: exec_repo,
        journal: journal_repo,
    }
}

/// A running workflow with the business id `workflow_id`, on `db`, claimed by
/// the worker — as a workflow parked on an event holds its claim. Returns its
/// internal id, execution id and the activation token its poll carried.
async fn running(
    engine: &Engine,
    db: &PgPool,
    id: Uuid,
    workflow_id: &str,
) -> (Uuid, String, String) {
    let execution_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
            namespace, task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps
        )
        VALUES ($1, $2, $3, 'sent-event', 'sent-event', '1.0.0', $4, 'sent-events', 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(workflow_id)
    .bind(NAMESPACE)
    .execute(db)
    .await
    .expect("insert workflow");
    let seq = engine
        .executions
        .claim_execution_by_id(&execution_id, WORKER, 300, None, None)
        .await
        .expect("claim")
        .expect("the workflow is claimable")
        .activation_seq;
    let token = orcher_core::grpc::activation_token::encode(&execution_id, seq);
    (id, execution_id, token)
}

fn send_event(target_workflow_id: &str) -> Command {
    Command {
        command_type: CommandType::SendEvent as i32,
        attributes: Some(command::Attributes::SendEvent(SendEventCommandAttributes {
            workflow_id: target_workflow_id.to_string(),
            event_name: EVENT.to_string(),
            payload: PAYLOAD.to_vec(),
            ..Default::default()
        })),
    }
}

/// [`send_event`] as the kernel issues it, with the send's step id.
fn send_step(target_workflow_id: &str, step_id: &str) -> Command {
    let mut command = send_event(target_workflow_id);
    if let Some(command::Attributes::SendEvent(attrs)) = command.attributes.as_mut() {
        attrs.step_id = step_id.to_string();
    }
    command
}

/// The sender's activation completes with `commands`, as its worker reports.
async fn complete(
    engine: &Engine,
    id: Uuid,
    execution_id: &str,
    token: &str,
    commands: Vec<Command>,
) -> Result<(), tonic::Status> {
    engine
        .service
        .complete_workflow_execution(Request::new(CompleteWorkflowExecutionRequest {
            workflow_id: id.to_string(),
            execution_id: execution_id.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: WORKER.to_string(),
            task_token: format!("{id}:{execution_id}").into_bytes(),
            stream_entry_id: token.to_string(),
            commands,
            ..Default::default()
        }))
        .await
        .map(|_| ())
}

/// The `EventReceived` entries the target's worker is handed on its next poll,
/// as `(event name, payload)`.
async fn events_the_target_replays(engine: &Engine, execution_id: &str) -> Vec<(String, Vec<u8>)> {
    let target = engine
        .executions
        .find_by_execution_id(execution_id)
        .await
        .expect("find the target")
        .expect("the target exists");
    Converter::new(engine.journal.clone())
        .to_poll_response(&target)
        .await
        .expect("build the target's poll response")
        .journal
        .into_iter()
        .filter(|entry| entry.entry_type == "EventReceived")
        .map(|entry| {
            let payload = entry.payload.expect("EventReceived carries a payload");
            (
                payload["event_name"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
                base64::engine::general_purpose::STANDARD
                    .decode(payload["payload"].as_str().unwrap_or_default())
                    .expect("the payload is base64"),
            )
        })
        .collect()
}

async fn claimed_by(db: &PgPool, id: Uuid) -> Option<String> {
    sqlx::query_scalar("SELECT claimed_by FROM workflow_executions WHERE id = $1")
        .bind(id)
        .fetch_one(db)
        .await
        .expect("read the claim")
}

async fn cleanup(db: &PgPool, runs: &[(Uuid, &str)]) {
    for (id, execution_id) in runs {
        for (q, key) in [
            (
                "DELETE FROM workflow_execution_journal WHERE execution_id = $1",
                execution_id.to_string(),
            ),
            (
                "DELETE FROM workflow_execution_logs WHERE execution_id = $1",
                execution_id.to_string(),
            ),
            (
                "DELETE FROM event_sends WHERE sender_execution_id = $1",
                execution_id.to_string(),
            ),
            (
                "DELETE FROM workflow_executions WHERE id = $1::uuid",
                id.to_string(),
            ),
        ] {
            let _ = sqlx::query(q).bind(key).execute(db).await;
        }
    }
}

/// Workflow A sends an event to running workflow B. B's next replay holds it,
/// exactly once, and B's claim is released so it is handed out again. A
/// retried completion of the same activation does not deliver it twice.
async fn a_sent_event_reaches_its_target(
    engine: &Engine,
    a: Uuid,
    a_db: &PgPool,
    b: Uuid,
    b_db: &PgPool,
) {
    let b_workflow_id = format!("receiver-{}", Uuid::new_v4());
    let (a, a_execution, a_token) =
        running(engine, a_db, a, &format!("sender-{}", Uuid::new_v4())).await;
    let (b, b_execution, b_token) = running(engine, b_db, b, &b_workflow_id).await;
    // B's activation ends with nothing to do: it is parked on the event, still
    // holding its claim.
    complete(engine, b, &b_execution, &b_token, vec![])
        .await
        .expect("the target's completion is accepted");
    assert_eq!(claimed_by(b_db, b).await.as_deref(), Some(WORKER));

    complete(
        engine,
        a,
        &a_execution,
        &a_token,
        vec![send_event(&b_workflow_id)],
    )
    .await
    .expect("the sender's completion is accepted");
    let released = claimed_by(b_db, b).await;

    // B's worker polls again, as the wake-up asks, and replays.
    let reclaimed = engine
        .executions
        .claim_execution_by_id(&b_execution, WORKER, 300, None, None)
        .await
        .expect("claim the target again")
        .is_some();
    let received = if reclaimed {
        events_the_target_replays(engine, &b_execution).await
    } else {
        Vec::new()
    };

    // The retried completion is answered or refused; either way it must not
    // deliver the event again.
    let _ = complete(
        engine,
        a,
        &a_execution,
        &a_token,
        vec![send_event(&b_workflow_id)],
    )
    .await;
    let after_retry = if reclaimed {
        events_the_target_replays(engine, &b_execution).await
    } else {
        Vec::new()
    };

    cleanup(a_db, &[(a, &a_execution)]).await;
    cleanup(b_db, &[(b, &b_execution)]).await;

    assert_eq!(
        released, None,
        "the target's claim is released so it runs again"
    );
    assert!(reclaimed, "the target is handed out again");
    assert_eq!(
        received,
        vec![(EVENT.to_string(), PAYLOAD.to_vec())],
        "the target's replay holds the sent event, once"
    );
    assert_eq!(
        after_retry, received,
        "a retried completion delivers nothing more"
    );
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_event_one_workflow_sends_another_is_received_once() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    a_sent_event_reaches_its_target(&engine, Uuid::new_v4(), &pool, Uuid::new_v4(), &pool).await;
}

/// The test database, and a second database beside it for shards routed away
/// from the first, created and migrated on first use.
/// An event addressed by the receiver's run id in the workflow id field, as
/// callers have long named runs, reaches that run: the command resolves its
/// target as every request naming a run does.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_event_sent_to_a_run_id_reaches_that_run() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let (a, a_execution, a_token) = running(
        &engine,
        &pool,
        Uuid::new_v4(),
        &format!("sender-{}", Uuid::new_v4()),
    )
    .await;
    let (b, b_execution, b_token) = running(
        &engine,
        &pool,
        Uuid::new_v4(),
        &format!("receiver-{}", Uuid::new_v4()),
    )
    .await;
    complete(&engine, b, &b_execution, &b_token, vec![])
        .await
        .expect("the target's completion is accepted");

    complete(
        &engine,
        a,
        &a_execution,
        &a_token,
        vec![send_event(&b_execution)],
    )
    .await
    .expect("the sender's completion is accepted");
    let reclaimed = engine
        .executions
        .claim_execution_by_id(&b_execution, WORKER, 300, None, None)
        .await
        .expect("claim the target again")
        .is_some();
    let received = if reclaimed {
        events_the_target_replays(&engine, &b_execution).await
    } else {
        Vec::new()
    };

    cleanup(&pool, &[(a, &a_execution), (b, &b_execution)]).await;

    assert!(reclaimed, "the target is handed out again");
    assert_eq!(
        received,
        vec![(EVENT.to_string(), PAYLOAD.to_vec())],
        "the run named by its id receives the event"
    );
}

async fn shard_database(pool: &PgPool) -> PgPool {
    use sqlx::postgres::PgConnectOptions;
    use std::str::FromStr;

    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let options = PgConnectOptions::from_str(&url).expect("TEST_DATABASE_URL");
    let name = format!(
        "{}_sentevent_shard",
        options.get_database().unwrap_or("orcher_test")
    );
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
            .bind(&name)
            .fetch_one(pool)
            .await
            .expect("look for the shard database");
    if !exists {
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
            .execute(pool)
            .await
            .expect("create the shard database");
    }
    let shard = PgPool::connect_with(options.database(&name))
        .await
        .expect("connect to the shard database");
    orcher_storage::setup::run_migrations(&shard)
        .await
        .expect("migrate the shard database");
    shard
}

/// The same, with the target's shard on another database than the sender's:
/// the event is journaled where the target lives and read from there.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_event_reaches_a_target_on_another_shard_database() {
    use orcher_cluster::{MultiPoolRouter, ShardRouter};

    let pool = pool().await;
    let shard_db = shard_database(&pool).await;
    let router = Arc::new(MultiPoolRouter::with_vshards(
        vec![pool.clone(), shard_db.clone()],
        16,
    ));
    let on = |db: usize| {
        let router = router.clone();
        move |id: &Uuid| {
            std::ptr::eq(
                ShardRouter::pool_for_workflow(router.as_ref(), &id.to_string()),
                ShardRouter::all_pools(router.as_ref())[db],
            )
        }
    };
    let engine = engine(&pool, Some(router.clone())).await;
    // Each id is picked by where the router puts it: the sender on the first
    // database, the target on the second.
    let a = std::iter::repeat_with(Uuid::new_v4).find(on(0)).unwrap();
    let b = std::iter::repeat_with(Uuid::new_v4).find(on(1)).unwrap();
    a_sent_event_reaches_its_target(&engine, a, &pool, b, &shard_db).await;
}

/// A sender and a target parked on the event, on the test database.
async fn sender_and_target(engine: &Engine, pool: &PgPool) -> (Run, Run) {
    let a = running(
        engine,
        pool,
        Uuid::new_v4(),
        &format!("sender-{}", Uuid::new_v4()),
    )
    .await;
    let b_workflow_id = format!("receiver-{}", Uuid::new_v4());
    let b = running(engine, pool, Uuid::new_v4(), &b_workflow_id).await;
    complete(engine, b.0, &b.1, &b.2, vec![])
        .await
        .expect("the target's completion is accepted");
    (
        Run {
            id: a.0,
            execution: a.1,
            token: a.2,
            workflow_id: String::new(),
        },
        Run {
            id: b.0,
            execution: b.1,
            token: b.2,
            workflow_id: b_workflow_id,
        },
    )
}

struct Run {
    id: Uuid,
    execution: String,
    token: String,
    workflow_id: String,
}

/// The events the target holds, as its worker replays them once handed out.
async fn received(engine: &Engine, target: &Run) -> Vec<(String, Vec<u8>)> {
    let _ = engine
        .executions
        .claim_execution_by_id(&target.execution, WORKER, 300, None, None)
        .await
        .expect("claim the target");
    events_the_target_replays(engine, &target.execution).await
}

async fn owed_sends(pool: &PgPool, sender: &Run) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM event_sends WHERE sender_execution_id = $1")
        .bind(&sender.execution)
        .fetch_one(pool)
        .await
        .expect("count owed sends")
}

/// The engine applied the completion's send and stopped before recording the
/// activation applied, so the worker sends the same completion again. The
/// target holds the event once.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_completion_applied_again_does_not_deliver_its_event_twice() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let (a, b) = sender_and_target(&engine, &pool).await;
    let commands = vec![send_step(&b.workflow_id, "send-0")];

    // What the stopped engine got through: the commands, not the record that
    // the activation was applied.
    engine
        .commands
        .process_commands(&a.id.to_string(), &a.execution, NAMESPACE, commands.clone())
        .await
        .expect("the send is applied");
    complete(&engine, a.id, &a.execution, &a.token, commands)
        .await
        .expect("the repeated completion is accepted");
    let events = received(&engine, &b).await;
    let owed = owed_sends(&pool, &a).await;

    cleanup(&pool, &[(a.id, &a.execution), (b.id, &b.execution)]).await;
    assert_eq!(
        events,
        vec![(EVENT.to_string(), PAYLOAD.to_vec())],
        "the target holds the event once"
    );
    assert_eq!(owed, 0, "nothing is left owed");
}

/// The engine stopped after the send was committed and before it was
/// delivered. The send is owed, and the next sweep delivers it, once, even
/// if two sweeps get to it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_send_committed_before_an_engine_stopped_is_delivered_by_the_sweep() {
    use orcher_storage::repositories::domains::journal::EventSend;
    use orcher_storage::schema::types::journal::JournalEntry;

    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let (a, b) = sender_and_target(&engine, &pool).await;
    let send_id = format!("{}:send-0", a.execution);
    let send = EventSend {
        send_id: send_id.clone(),
        organization_id: None,
        namespace: NAMESPACE.to_string(),
        sender_workflow_id: a.id.to_string(),
        sender_execution_id: a.execution.clone(),
        target_workflow_id: b.workflow_id.clone(),
        target_run_id: String::new(),
        event_name: EVENT.to_string(),
        payload: PAYLOAD.to_vec(),
    };
    let entry = JournalEntry::new(
        a.id.to_string(),
        a.execution.clone(),
        0,
        "ExternalEventSent".to_string(),
        serde_json::json!({ "send_id": send_id, "event_name": EVENT }),
    );
    // What the handler commits before it delivers.
    let recorded = engine
        .journal
        .record_event_send(entry, &send, std::time::Duration::ZERO)
        .await
        .expect("record the send");
    let owed_before = owed_sends(&pool, &a).await;

    // Two engines' sweeps, and a delivery repeated after the first cleared
    // nothing yet: the target saves it once.
    let delivered = engine.delivery.deliver_due_sends().await;
    engine
        .delivery
        .deliver_send(&send)
        .await
        .expect("a repeated delivery is accepted");
    let events = received(&engine, &b).await;
    let owed_after = owed_sends(&pool, &a).await;

    cleanup(&pool, &[(a.id, &a.execution), (b.id, &b.execution)]).await;
    assert!(recorded, "the send is new");
    assert_eq!(owed_before, 1, "the send is owed until delivered");
    assert!(delivered >= 1, "the sweep delivers it");
    assert_eq!(
        events,
        vec![(EVENT.to_string(), PAYLOAD.to_vec())],
        "the target holds the event once"
    );
    assert_eq!(owed_after, 0, "nothing is left owed");
}

/// A workflow that sends the same event twice on purpose (two steps) has
/// both delivered.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn two_sends_of_the_same_event_are_both_delivered() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let (a, b) = sender_and_target(&engine, &pool).await;
    complete(
        &engine,
        a.id,
        &a.execution,
        &a.token,
        vec![
            send_step(&b.workflow_id, "send-0"),
            send_step(&b.workflow_id, "send-1"),
        ],
    )
    .await
    .expect("the sender's completion is accepted");
    let events = received(&engine, &b).await;

    cleanup(&pool, &[(a.id, &a.execution), (b.id, &b.execution)]).await;
    assert_eq!(
        events,
        vec![
            (EVENT.to_string(), PAYLOAD.to_vec()),
            (EVENT.to_string(), PAYLOAD.to_vec())
        ],
        "each send is delivered"
    );
}

/// A send to a workflow that does not exist is dropped, as before, and is
/// not left owed for the sweep to try for ever.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_send_to_a_missing_workflow_is_not_left_owed() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let (a, b) = sender_and_target(&engine, &pool).await;
    complete(
        &engine,
        a.id,
        &a.execution,
        &a.token,
        vec![send_step(&format!("missing-{}", Uuid::new_v4()), "send-0")],
    )
    .await
    .expect("the sender's completion is accepted");
    let owed = owed_sends(&pool, &a).await;

    cleanup(&pool, &[(a.id, &a.execution), (b.id, &b.execution)]).await;
    assert_eq!(owed, 0, "a send with nowhere to go is not owed");
}

/// A send whose delivery has not gone through holds back the sends the same
/// run makes to the same workflow after it: the target gets them in the order
/// they were sent, once the first is delivered.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_later_send_waits_for_an_earlier_one_still_owed() {
    use orcher_storage::repositories::domains::journal::EventSend;
    use orcher_storage::schema::types::journal::JournalEntry;
    const FIRST: &[u8] = br#"{"first":true}"#;

    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let (a, b) = sender_and_target(&engine, &pool).await;
    let send_id = format!("{}:send-0", a.execution);
    let first = EventSend {
        send_id: send_id.clone(),
        organization_id: None,
        namespace: NAMESPACE.to_string(),
        sender_workflow_id: a.id.to_string(),
        sender_execution_id: a.execution.clone(),
        target_workflow_id: b.workflow_id.clone(),
        target_run_id: String::new(),
        event_name: EVENT.to_string(),
        payload: FIRST.to_vec(),
    };
    let entry = JournalEntry::new(
        a.id.to_string(),
        a.execution.clone(),
        0,
        "ExternalEventSent".to_string(),
        serde_json::json!({ "send_id": send_id, "event_name": EVENT }),
    );
    // The first send's delivery failed: owed, and not due for a while.
    engine
        .journal
        .record_event_send(entry, &first, std::time::Duration::from_secs(60))
        .await
        .expect("record the first send");

    // The run sends again; that send must not overtake the first.
    complete(
        &engine,
        a.id,
        &a.execution,
        &a.token,
        vec![send_step(&b.workflow_id, "send-1")],
    )
    .await
    .expect("the sender's completion is accepted");
    let owed_while_waiting = owed_sends(&pool, &a).await;

    // The first comes due and is delivered; the second follows it.
    sqlx::query("UPDATE event_sends SET next_attempt_at = NOW() WHERE send_id = $1")
        .bind(&send_id)
        .execute(&pool)
        .await
        .expect("make the first send due");
    engine.delivery.deliver_due_sends().await;
    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
    engine.delivery.deliver_due_sends().await;
    let events = received(&engine, &b).await;
    let owed_after = owed_sends(&pool, &a).await;

    cleanup(&pool, &[(a.id, &a.execution), (b.id, &b.execution)]).await;
    assert_eq!(owed_while_waiting, 2, "the second send waits, owed");
    assert_eq!(
        events,
        vec![
            (EVENT.to_string(), FIRST.to_vec()),
            (EVENT.to_string(), PAYLOAD.to_vec())
        ],
        "the target gets them in the order they were sent"
    );
    assert_eq!(owed_after, 0, "nothing is left owed");
}

/// A value the worker records, as the kernel wraps a send in one.
fn value(step: &str, result: &str) -> Command {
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

/// The results the run's journal holds, as recorded.
async fn recorded_values(pool: &PgPool, run: &Run) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT COALESCE(payload->>'result', '') FROM workflow_execution_journal \
         WHERE execution_id = $1 AND event_type = 'StepCompleted' ORDER BY id",
    )
    .bind(&run.execution)
    .fetch_all(pool)
    .await
    .expect("read recorded values")
}

async fn saved_completions(pool: &PgPool, run: &Run) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM unfinished_completions WHERE execution_id = $1")
        .bind(&run.execution)
        .fetch_one(pool)
        .await
        .expect("count saved completions")
}

/// Refuse every send `run` makes, as an engine stopping between its value
/// and its send leaves it; returns what drops the refusal.
async fn refuse_sends_of(pool: &PgPool, run: &Run) -> String {
    let function = format!("refuse_send_{}", run.id.simple());
    // Both names are made from the run's id, a UUID.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN IF NEW.sender_execution_id = '{}' THEN \
         RAISE EXCEPTION 'the engine stopped'; END IF; RETURN NEW; END $$; \
         CREATE TRIGGER {function} BEFORE INSERT ON event_sends \
         FOR EACH ROW EXECUTE FUNCTION {function}();",
        run.execution
    )))
    .execute(pool)
    .await
    .expect("refuse the send");
    format!("DROP TRIGGER {function} ON event_sends; DROP FUNCTION {function}();")
}

/// A completion records a value and then sends an event, and the send does
/// not commit, as when the engine stops between the two. The run is not
/// handed out with the value and without the send: the worker would take
/// the code as run and never send it. The sweep applies the rest of the
/// completion, as the worker sent it, so the event arrives once and the
/// value is the one the worker made, not one made again.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_completion_applied_part_way_is_finished_as_the_worker_sent_it() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let (a, b) = sender_and_target(&engine, &pool).await;
    let commands = vec![
        value("value-0", "\"first\""),
        send_step(&b.workflow_id, "send-1"),
    ];

    let allow = refuse_sends_of(&pool, &a).await;
    let refused = complete(&engine, a.id, &a.execution, &a.token, commands).await;
    let values_part_way = recorded_values(&pool, &a).await;
    let handed_out_part_way = engine
        .executions
        .claim_execution_by_id(&a.execution, WORKER, 300, None, None)
        .await
        .expect("try to claim the sender");
    sqlx::raw_sql(sqlx::AssertSqlSafe(allow))
        .execute(&pool)
        .await
        .expect("allow sends again");

    // The sweep finds it once it has settled.
    sqlx::query("UPDATE unfinished_completions SET saved_at = NOW() - interval '1 minute' WHERE execution_id = $1")
        .bind(&a.execution)
        .execute(&pool)
        .await
        .expect("let the saved completion settle");
    let applied = engine.service.finish_unfinished_completions().await;
    let left = saved_completions(&pool, &a).await;
    let handed_out_after = engine
        .executions
        .claim_execution_by_id(&a.execution, WORKER, 300, None, None)
        .await
        .expect("claim the sender");
    let events = received(&engine, &b).await;
    let values = recorded_values(&pool, &a).await;

    cleanup(&pool, &[(a.id, &a.execution), (b.id, &b.execution)]).await;
    assert!(refused.is_err(), "the refused send fails the completion");
    assert_eq!(values_part_way, vec!["first".to_string()]);
    assert!(
        handed_out_part_way.is_none(),
        "a run whose completion was applied part way is not handed out"
    );
    assert_eq!(applied, 1, "the sweep applies the rest");
    assert_eq!(left, 0, "and forgets it");
    assert!(handed_out_after.is_some(), "the run is handed out again");
    assert_eq!(events, vec![(EVENT.to_string(), PAYLOAD.to_vec())]);
    assert_eq!(values, vec!["first".to_string()], "one value, the first");
}

/// A completion applied whole leaves nothing saved, and one of a single
/// command is not saved at all, even when it fails.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_completion_applied_whole_leaves_nothing_saved() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let (a, b) = sender_and_target(&engine, &pool).await;
    complete(
        &engine,
        a.id,
        &a.execution,
        &a.token,
        vec![value("value-0", "1"), send_step(&b.workflow_id, "send-1")],
    )
    .await
    .expect("the completion is applied");
    let left = saved_completions(&pool, &a).await;
    let events = received(&engine, &b).await;

    // A completion of one command is applied whole or not at all by its own
    // transaction, so it is not saved: refused, it leaves nothing behind.
    let (c, d) = sender_and_target(&engine, &pool).await;
    let allow = refuse_sends_of(&pool, &c).await;
    let refused = complete(
        &engine,
        c.id,
        &c.execution,
        &c.token,
        vec![send_step(&d.workflow_id, "send-1")],
    )
    .await;
    let left_single = saved_completions(&pool, &c).await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(allow))
        .execute(&pool)
        .await
        .expect("allow sends again");
    cleanup(&pool, &[(c.id, &c.execution), (d.id, &d.execution)]).await;

    cleanup(&pool, &[(a.id, &a.execution), (b.id, &b.execution)]).await;
    assert_eq!(left, 0);
    assert_eq!(events, vec![(EVENT.to_string(), PAYLOAD.to_vec())]);
    assert!(refused.is_err(), "the refused send fails the completion");
    assert_eq!(left_single, 0, "a completion of one command is not saved");
}

/// A saved completion that keeps failing is never given up: handing its
/// run out would lose what it has not applied. Terminating the run lets it go.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_completion_that_keeps_failing_holds_its_run_until_the_run_ends() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let (a, b) = sender_and_target(&engine, &pool).await;
    let allow = refuse_sends_of(&pool, &a).await;
    let refused = complete(
        &engine,
        a.id,
        &a.execution,
        &a.token,
        vec![value("value-0", "1"), send_step(&b.workflow_id, "send-1")],
    )
    .await;
    // Long past the tries after which it used to be given up.
    let due = "UPDATE unfinished_completions SET saved_at = NOW() - interval '1 hour', \
               next_attempt_at = NOW(), attempts = 25 WHERE execution_id = $1";
    sqlx::query(due)
        .bind(&a.execution)
        .execute(&pool)
        .await
        .expect("make it due");
    let applied = engine.service.finish_unfinished_completions().await;
    let left = saved_completions(&pool, &a).await;
    let handed_out = engine
        .executions
        .claim_execution_by_id(&a.execution, WORKER, 300, None, None)
        .await
        .expect("try to claim the sender");

    let ended = engine
        .executions
        .terminate(&a.execution)
        .await
        .expect("terminate the sender");
    sqlx::query(due)
        .bind(&a.execution)
        .execute(&pool)
        .await
        .expect("make it due again");
    engine.service.finish_unfinished_completions().await;
    let left_after_end = saved_completions(&pool, &a).await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(allow))
        .execute(&pool)
        .await
        .expect("allow sends again");

    cleanup(&pool, &[(a.id, &a.execution), (b.id, &b.execution)]).await;
    assert!(refused.is_err());
    assert_eq!(applied, 0, "it still fails");
    assert_eq!(left, 1, "and stays saved");
    assert!(handed_out.is_none(), "its run is not handed out");
    assert!(ended, "the run can still be ended");
    assert_eq!(left_after_end, 0, "and then the completion is let go");
}

/// A run of `queue` waiting to be claimed, submitted `age_secs` ago.
async fn waiting(db: &PgPool, queue: &str, age_secs: i64) -> (Uuid, String) {
    let (id, execution_id) = (Uuid::new_v4(), Uuid::new_v4().to_string());
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
            namespace, task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, submitted_at
        )
        VALUES ($1, $2, $3, 'sent-event', 'sent-event', '1.0.0', $4, $5, 'pending',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, NOW() - make_interval(secs => $6))
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(format!("waiting-{id}"))
    .bind(NAMESPACE)
    .bind(queue)
    .bind(age_secs as f64)
    .execute(db)
    .await
    .expect("insert a waiting run");
    (id, execution_id)
}

/// Runs held for a saved completion are left out of a claim's candidates,
/// not picked and then refused: older ones in front of a queue, as while a
/// database is down and their completions wait for it, must not keep the
/// claim from the runs behind them.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn runs_held_for_saved_completions_do_not_block_the_runs_behind_them() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let queue = format!("held-{}", Uuid::new_v4().simple());
    let mut runs = Vec::new();
    for age in [300, 200, 100] {
        let held = waiting(&pool, &queue, age).await;
        sqlx::query(
            "INSERT INTO unfinished_completions (execution_id, activation_seq, request) \
             VALUES ($1, 1, '\\x00')",
        )
        .bind(&held.1)
        .execute(&pool)
        .await
        .expect("save a completion for it");
        runs.push(held);
    }
    let first = waiting(&pool, &queue, 10).await;
    let second = waiting(&pool, &queue, 5).await;

    let batch = engine
        .executions
        .claim_batch(&queue, NAMESPACE, WORKER, 300, 1, None, None)
        .await
        .expect("claim a batch");
    let single = engine
        .executions
        .claim_and_get_next(&queue, NAMESPACE, WORKER, 300, None, None)
        .await
        .expect("claim one");

    for (_, execution_id) in &runs {
        let _ = sqlx::query("DELETE FROM unfinished_completions WHERE execution_id = $1")
            .bind(execution_id)
            .execute(&pool)
            .await;
    }
    runs.push(first.clone());
    runs.push(second.clone());
    let all: Vec<(Uuid, &str)> = runs.iter().map(|(id, e)| (*id, e.as_str())).collect();
    cleanup(&pool, &all).await;
    let batch: Vec<String> = batch.into_iter().map(|run| run.execution_id).collect();
    assert_eq!(
        batch,
        vec![first.1],
        "a batch reaches the run behind the held ones"
    );
    assert_eq!(
        single.map(|run| run.execution_id),
        Some(second.1),
        "and so does a single claim"
    );
}

/// A completion that cannot reach its run's database, while a database is
/// down, gives back the permit its activation was handed out with: the
/// worker is told to retry, and its capacity is not held until the claim
/// expires. Only the completing worker's own permit is touched, and a
/// completion that fails for another reason gives nothing back.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_completion_that_cannot_reach_a_down_database_gives_its_permit_back() {
    use orcher_storage::sharding::database_health::{mark_down_for_test, mark_up_for_test};
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use std::str::FromStr;

    let pool = pool().await;
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    // Nothing listens on port 1: every request to it fails on its connection.
    let unreachable = PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_secs(2))
        .connect_lazy_with(
            PgConnectOptions::from_str(&url)
                .expect("TEST_DATABASE_URL")
                .host("127.0.0.1")
                .port(1),
        );
    let engine = engine_with_runs_on(&pool, &unreachable, None).await;
    let capacity = engine.service.capacity_registry();
    let ours = capacity.register(None, "sent-events", NAMESPACE, WORKER, 2);
    let other = capacity.register(None, "sent-events", NAMESPACE, "worker-b", 2);
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    let token = orcher_core::grpc::activation_token::encode(&execution_id, 1);
    for permits in [&ours, &other] {
        permits
            .try_acquire_guard()
            .expect("a permit")
            .keep_activation(&execution_id, 1);
    }

    let refused = complete(&engine, id, &execution_id, &token, vec![]).await;
    assert!(refused.is_err(), "the run's database does not answer");
    assert_eq!(
        (ours.used(), other.used()),
        (1, 1),
        "no database is counted down: nothing given back"
    );

    let place = "elsewhere.invalid:5432/down";
    mark_down_for_test(place);
    let refused = complete(&engine, id, &execution_id, &token, vec![]).await;
    let again = complete(&engine, id, &execution_id, &token, vec![]).await;
    mark_up_for_test(place);
    assert!(
        refused.is_err() && again.is_err(),
        "still refused, to be retried"
    );
    assert_eq!(
        (ours.used(), other.used()),
        (0, 1),
        "the completing worker's permit came back, once, and only its own"
    );
}

/// The claim time and claimant of the run `execution_id`.
async fn claim_of(db: &PgPool, execution_id: &str) -> (bool, Option<String>) {
    sqlx::query_as(
        "SELECT claimed_at IS NOT NULL, claimed_by FROM workflow_executions WHERE execution_id = $1",
    )
    .bind(execution_id)
    .fetch_one(db)
    .await
    .expect("read the claim")
}

/// A run held for a saved completion that is released, by its claim timing
/// out or by any release, keeps its claim time with no claimant, so that it
/// is no claim's candidate and holds no worker's place; once the completion
/// is applied or forgotten it is a candidate again.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_held_run_released_stays_out_of_claims_until_its_completion_goes() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let queue = format!("held-{}", Uuid::new_v4().simple());
    let run = waiting(&pool, &queue, 60).await;
    let claimed = engine
        .executions
        .claim_execution_by_id(&run.1, WORKER, 300, None, None)
        .await
        .expect("claim it");
    assert!(claimed.is_some());
    let save = "INSERT INTO unfinished_completions (execution_id, activation_seq, request) \
                VALUES ($1, 1, '\\x00')";
    sqlx::query(save)
        .bind(&run.1)
        .execute(&pool)
        .await
        .expect("save a completion for it");

    engine
        .executions
        .release_claim(&run.1)
        .await
        .expect("release it");
    let released = claim_of(&pool, &run.1).await;
    let reclaimed = engine
        .executions
        .reclaim_expired()
        .await
        .expect("reclaim expired claims");
    let claimed_while_held = engine
        .executions
        .claim_and_get_next(&queue, NAMESPACE, WORKER, 300, None, None)
        .await
        .expect("try to claim");

    sqlx::query("DELETE FROM unfinished_completions WHERE execution_id = $1")
        .bind(&run.1)
        .execute(&pool)
        .await
        .expect("the completion is applied");
    let freed = claim_of(&pool, &run.1).await;
    let claimed_after = engine
        .executions
        .claim_and_get_next(&queue, NAMESPACE, WORKER, 300, None, None)
        .await
        .expect("claim it again");

    // A completion saved for a run nobody has claimed holds it too.
    let unclaimed = waiting(&pool, &queue, 30).await;
    sqlx::query(save)
        .bind(&unclaimed.1)
        .execute(&pool)
        .await
        .expect("save a completion for an unclaimed run");
    let held_unclaimed = claim_of(&pool, &unclaimed.1).await;
    sqlx::query("DELETE FROM unfinished_completions WHERE execution_id = $1")
        .bind(&unclaimed.1)
        .execute(&pool)
        .await
        .expect("forget it");
    let freed_unclaimed = claim_of(&pool, &unclaimed.1).await;

    cleanup(&pool, &[(run.0, &run.1), (unclaimed.0, &unclaimed.1)]).await;
    assert_eq!(
        released,
        (true, None),
        "released, it keeps its claim time only"
    );
    assert!(!reclaimed.contains(&run.1), "nor is it reclaimed");
    assert!(claimed_while_held.is_none(), "it is no candidate");
    assert_eq!(freed, (false, None), "its completion gone, it is free");
    assert_eq!(
        claimed_after.map(|run| run.execution_id),
        Some(run.1.clone()),
        "and claimed again"
    );
    assert_eq!(held_unclaimed, (true, None));
    assert_eq!(freed_unclaimed, (false, None));
}

/// Bench, not a check: claims, on connections whose plans were made while no
/// run was held, with `BENCH_HELD` runs held in front of the queue.
#[tokio::test]
#[ignore] // Requires PostgreSQL; run by hand with BENCH_HELD set
async fn bench_claims_with_held_runs() {
    let Ok(held) = std::env::var("BENCH_HELD") else {
        return;
    };
    let held: i64 = held.parse().expect("BENCH_HELD");
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET plan_cache_mode = force_generic_plan")
                    .execute(conn)
                    .await
                    .map(|_| ())
            })
        })
        .connect(&url)
        .await
        .expect("connect");
    let executions = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let queue = format!("bench-{}", Uuid::new_v4().simple());
    // Plans made while nothing is held.
    for _ in 0..8 {
        waiting(&pool, &queue, 1).await;
        match executions
            .claim_and_get_next(&queue, NAMESPACE, WORKER, 300, None, None)
            .await
        {
            Ok(claimed) => assert!(claimed.is_some(), "one to claim"),
            Err(e) => panic!("BENCH warm-up claim failed: {e:?}"),
        }
    }
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "INSERT INTO workflow_executions (id, execution_id, workflow_id, workflow_name, workflow_type, \
             workflow_version, namespace, task_queue, status, parameters, context, environment, progress, \
             total_steps, completed_steps, failed_steps, retried_steps, submitted_at) \
         SELECT gen_random_uuid(), '{queue}-held-' || g, '{queue}-held-' || g, 'b', 'b', '1.0.0', '{NAMESPACE}', \
                '{queue}', 'pending', '{{}}', '{{}}', '{{}}', '{{}}', 0, 0, 0, 0, NOW() - interval '1 hour' \
         FROM generate_series(1, {held}) g; \
         INSERT INTO unfinished_completions (execution_id, activation_seq, request) \
         SELECT '{queue}-held-' || g, 1, '\\x00' FROM generate_series(1, {held}) g;"
    )))
    .execute(&pool)
    .await
    .expect("hold runs");
    let mut times = Vec::new();
    for _ in 0..21 {
        waiting(&pool, &queue, 1).await;
        let started = std::time::Instant::now();
        let claimed = match executions
            .claim_and_get_next(&queue, NAMESPACE, WORKER, 300, None, None)
            .await
        {
            Ok(claimed) => claimed,
            Err(e) => panic!("BENCH claim failed: {e:?}"),
        };
        times.push(started.elapsed().as_secs_f64() * 1000.0);
        assert!(claimed.is_some(), "a run behind the held ones is claimed");
    }
    times.sort_by(f64::total_cmp);
    println!(
        "BENCH held {held}: claim p50 {:.2} ms, max {:.2} ms",
        times[times.len() / 2],
        times[times.len() - 1]
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DELETE FROM unfinished_completions WHERE execution_id LIKE '{queue}-%'; \
         DELETE FROM workflow_executions WHERE task_queue = '{queue}';"
    )))
    .execute(&pool)
    .await
    .expect("clean up");
}

/// Rolled back to the release before V134, with V134 in place: that
/// release's own statements, a release of a held run, its claim's choice of
/// candidates and its sweep's forgetting of the saved completion, still
/// leave a held run out of claims and free it after.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_release_before_v134_still_keeps_a_held_run_out_and_frees_it() {
    let pool = pool().await;
    let queue = format!("rolled-back-{}", Uuid::new_v4().simple());
    let run = waiting(&pool, &queue, 60).await;
    // That release's claim's choice of candidates.
    let candidates = |db: PgPool, queue: String| async move {
        sqlx::query_scalar::<_, String>(
            "SELECT execution_id FROM workflow_executions \
             WHERE task_queue = $1 AND namespace = $2 \
               AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting') \
               AND claimed_at IS NULL AND cancelled_at IS NULL \
               AND workflow_executions.execution_id NOT IN \
                   (SELECT u.execution_id FROM unfinished_completions u) \
             ORDER BY priority DESC, submitted_at LIMIT 1 FOR UPDATE SKIP LOCKED",
        )
        .bind(queue)
        .bind(NAMESPACE)
        .fetch_all(&db)
        .await
        .expect("choose candidates")
    };
    sqlx::query(
        "UPDATE workflow_executions SET claimed_by = $2, claimed_at = NOW(), \
         claim_timeout_at = NOW() + interval '5 minutes', activation_seq = activation_seq + 1 \
         WHERE execution_id = $1",
    )
    .bind(&run.1)
    .bind(WORKER)
    .execute(&pool)
    .await
    .expect("claim it");
    sqlx::query(
        "INSERT INTO unfinished_completions (execution_id, activation_seq, request) \
         VALUES ($1, 1, '\\x00')",
    )
    .bind(&run.1)
    .execute(&pool)
    .await
    .expect("save a completion for it");
    // That release's abandon.
    sqlx::query(
        "UPDATE workflow_executions SET claimed_by = NULL, claimed_at = NULL, \
         claim_timeout_at = NULL, claim_renewed_at = NULL, claimed_on_node = NULL, \
         pending_requeue = FALSE, pending_requeue_at = NULL, updated_at = NOW() \
         WHERE execution_id = $1 AND claimed_by IS NOT NULL",
    )
    .bind(&run.1)
    .execute(&pool)
    .await
    .expect("abandon it");
    let held = claim_of(&pool, &run.1).await;
    let while_held = candidates(pool.clone(), queue.clone()).await;
    // That release's sweep, forgetting it.
    sqlx::query(
        "DELETE FROM unfinished_completions WHERE execution_id = $1 AND activation_seq = $2",
    )
    .bind(&run.1)
    .bind(1_i64)
    .execute(&pool)
    .await
    .expect("forget it");
    let freed = claim_of(&pool, &run.1).await;
    let after = candidates(pool.clone(), queue.clone()).await;

    cleanup(&pool, &[(run.0, &run.1)]).await;
    assert_eq!(
        held,
        (true, None),
        "released while held, it keeps its claim time"
    );
    assert!(while_held.is_empty(), "no candidate: {while_held:?}");
    assert_eq!(freed, (false, None));
    assert_eq!(after, vec![run.1.clone()], "a candidate again");
}

/// A completion saved while a release of its run is still under way: the
/// release read no saved completion and cleared the claim time. The save
/// waits for it, then marks the run held, so the run never sits first in the
/// queue with no claim time and a completion saved, refused by every claim
/// while the runs behind it wait.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_completion_saved_during_a_release_still_holds_its_run() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let queue = format!("overlap-{}", Uuid::new_v4().simple());
    let held = waiting(&pool, &queue, 60).await;
    let behind = waiting(&pool, &queue, 1).await;
    sqlx::query(
        "UPDATE workflow_executions SET claimed_by = 'w', claimed_at = NOW(), \
         claim_timeout_at = NOW() - interval '1 second' WHERE execution_id = $1",
    )
    .bind(&held.1)
    .execute(&pool)
    .await
    .unwrap();

    // The release, not yet committed.
    let mut release = pool.begin().await.unwrap();
    sqlx::query(
        "UPDATE workflow_executions SET claimed_by = NULL, claimed_at = NULL, \
         claim_timeout_at = NULL WHERE execution_id = $1",
    )
    .bind(&held.1)
    .execute(&mut *release)
    .await
    .unwrap();
    let (db, id) = (pool.clone(), held.1.clone());
    let save = tokio::spawn(async move {
        sqlx::query(
            "INSERT INTO unfinished_completions (execution_id, activation_seq, request) \
             VALUES ($1, 1, '\\x00')",
        )
        .bind(&id)
        .execute(&db)
        .await
        .unwrap();
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    release.commit().await.unwrap();
    save.await.unwrap();

    let state = claim_of(&pool, &held.1).await;
    let claimed = engine
        .executions
        .claim_and_get_next(&queue, NAMESPACE, WORKER, 300, None, None)
        .await
        .unwrap()
        .map(|r| r.execution_id);
    sqlx::query("DELETE FROM unfinished_completions WHERE execution_id = $1")
        .bind(&held.1)
        .execute(&pool)
        .await
        .unwrap();
    cleanup(&pool, &[(held.0, &held.1), (behind.0, &behind.1)]).await;
    assert_eq!(state.1, None, "no claimant");
    assert!(state.0, "the run is held: it keeps a claim time");
    assert_eq!(
        claimed,
        Some(behind.1.clone()),
        "the run behind it is claimed"
    );
}

/// Forgetting a saved completion takes the run, then the saved row, the
/// order applying a completion takes them in, so the two overlapping wait
/// for each other in turn rather than deadlock.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn forgetting_a_saved_completion_while_it_is_applied_does_not_deadlock() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let queue = format!("forget-{}", Uuid::new_v4().simple());
    let run = waiting(&pool, &queue, 60).await;
    sqlx::query(
        "INSERT INTO unfinished_completions (execution_id, activation_seq, request) \
         VALUES ($1, 1, '\\x00')",
    )
    .bind(&run.1)
    .execute(&pool)
    .await
    .unwrap();

    // Applying it: the run first.
    let mut apply = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM workflow_executions WHERE execution_id = $1 FOR UPDATE")
        .bind(&run.1)
        .execute(&mut *apply)
        .await
        .unwrap();
    let (executions, id) = (engine.executions.clone(), run.1.clone());
    let forget = tokio::spawn(async move { executions.forget_unfinished_completion(&id, 1).await });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    // Then the saved row: a forget holding it would deadlock here.
    let applied = sqlx::query(
        "DELETE FROM unfinished_completions WHERE execution_id = $1 AND activation_seq = 1",
    )
    .bind(&run.1)
    .execute(&mut *apply)
    .await;
    let applied = match applied {
        Ok(done) => {
            apply.commit().await.unwrap();
            Ok(done.rows_affected())
        }
        Err(e) => Err(e),
    };
    let forgot = forget.await.unwrap();
    let left: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM unfinished_completions WHERE execution_id = $1")
            .bind(&run.1)
            .fetch_one(&pool)
            .await
            .unwrap();
    cleanup(&pool, &[(run.0, &run.1)]).await;
    assert_eq!(applied.expect("applying it was not aborted"), 1);
    forgot.expect("forgetting it was not aborted");
    assert_eq!(left, 0);
}

/// With more than one database, an activation's records of carried updates
/// and a run's kept answers are written where the run is, also for a run its
/// id does not route to (made before runs were routed by execution id, or
/// whose execution id isn't a UUID): the completion reads them there, and
/// the sweep of rows whose run is not there would delete them anywhere else.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn records_of_a_run_go_to_its_own_database() {
    use orcher_cluster::MultiPoolRouter;
    let pool = pool().await;
    let shard_db = shard_database(&pool).await;
    let router = Arc::new(MultiPoolRouter::with_vshards(
        vec![pool.clone(), shard_db.clone()],
        16,
    ));
    let engine = engine(&pool, Some(router)).await;
    let execution_id = format!("not-a-uuid-{}", Uuid::new_v4().simple());
    sqlx::query(
        "INSERT INTO workflow_executions (execution_id, workflow_name, status) \
         VALUES ($1, 'wf', 'running')",
    )
    .bind(&execution_id)
    .execute(&shard_db)
    .await
    .expect("a run on the second database");

    let recorded = engine
        .executions
        .carry_updates(&execution_id, 1, &[("u", "add", b"x".as_slice())])
        .await
        .expect("record");
    engine
        .executions
        .save_answers(&execution_id, 1, 1, &[("q".to_string(), b"a".to_vec())])
        .await
        .expect("keep");
    let rows = |db: PgPool| {
        let execution_id = execution_id.clone();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT (SELECT COUNT(*) FROM carried_updates WHERE execution_id = $1) \
                      + (SELECT COUNT(*) FROM question_answers WHERE execution_id = $1)",
            )
            .bind(&execution_id)
            .fetch_one(&db)
            .await
            .unwrap()
        }
    };
    let (on_first, on_its_own) = (rows(pool.clone()).await, rows(shard_db.clone()).await);
    for db in [&pool, &shard_db] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DELETE FROM carried_updates WHERE execution_id = '{execution_id}'; \
             DELETE FROM question_answers WHERE execution_id = '{execution_id}'; \
             DELETE FROM workflow_executions WHERE execution_id = '{execution_id}';"
        )))
        .execute(db)
        .await
        .unwrap();
    }
    assert_eq!(recorded.len(), 1);
    assert_eq!((on_first, on_its_own), (0, 2));
}
