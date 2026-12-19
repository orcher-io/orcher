//! A patch marker is journaled once, in its place among the completion's
//! commands, and the run is labelled with it.
//!
//! `patched("id")` in workflow code answers true for a run whose history
//! holds the marker, so the marker has to be in the journal before any step
//! the new path took, survive a completion delivered twice as one entry, and
//! reach the activation as a `PatchRecorded` entry. The run is also labelled
//! `orcher.patch.<id>`, so the runs on each branch can be found.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test patch_markers -- --ignored --test-threads=1
//! ```

use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::workflows::ChildWorkflowManager;
use orcher_core::workflows::JournalMapper;
use orcher_core::workflows::WorkflowExecutionService;
use orcher_core::workflows::{CommandProcessor, JournalService};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::{
    command, journal_entry, Command, CommandType, EntryType, RecordPatchCommandAttributes,
    StartTimerCommandAttributes,
};
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::PostgresExecutionLogRepository;
use sqlx::PgPool;
use std::sync::Arc;
use uuid::Uuid;

const NAMESPACE: &str = "default";

struct Engine {
    pool: PgPool,
    commands: CommandProcessor,
    journal: Arc<JournalService>,
}

impl Engine {
    async fn new() -> Self {
        let database_url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let pool = PgPool::connect(&database_url)
            .await
            .expect("connect to the test database");
        orcher_storage::setup::run_migrations(&pool)
            .await
            .expect("apply migrations");

        let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
        let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
        let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
        let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
            pool.clone(),
        )))));
        let event_bus = EventBus::new(EventBusConfig::default());
        let workflow_execution_service = Arc::new(WorkflowExecutionService::new(
            exec_repo.clone(),
            journal_service.clone(),
            outbox_queue,
            event_bus.clone(),
            pool.clone(),
        ));
        let child_workflow_manager = Arc::new(ChildWorkflowManager::new(
            Arc::new(ChildWorkflowRepository::new(pool.clone())),
            journal_service.clone(),
            workflow_execution_service,
        ));
        let coordinator = Arc::new(
            WorkflowCoordinator::new(
                Arc::new(pool.clone()),
                orcher_core::engine::CoordinatorConfig::default(),
            )
            .await
            .expect("create coordinator"),
        );
        let polling_manager = Arc::new(PollingManager::new(
            exec_repo.clone(),
            journal_repo.clone(),
            300,
        ));
        let commands = CommandProcessor::new(
            journal_service.clone(),
            child_workflow_manager,
            event_bus,
            Arc::new(PostgresExecutionLogRepository::new(pool.clone())),
            Arc::new(TaskExecutionRepository::new(pool.clone())),
            exec_repo.clone(),
            Arc::new(pool.clone()),
        )
        .with_coordinator(coordinator)
        .with_polling_manager(polling_manager.clone());

        Self {
            pool,
            commands,
            journal: journal_service,
        }
    }

    /// A running run, and its execution id.
    async fn run(&self) -> (Uuid, String) {
        let id = Uuid::new_v4();
        let execution_id = format!("patch-markers-{id}");
        sqlx::query(
            r#"INSERT INTO workflow_executions
                 (id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
                  namespace, task_queue, status, trigger_type, submitted_at, created_at,
                  updated_at)
               VALUES ($1, $2, $1, 'patch-markers', 'patch-markers', '1.0.0', $3,
                       'patch-markers-q', 'running', 'api', NOW(), NOW(), NOW())"#,
        )
        .bind(id)
        .bind(&execution_id)
        .bind(NAMESPACE)
        .execute(&self.pool)
        .await
        .expect("seed a run");
        (id, execution_id)
    }

    async fn send(&self, id: Uuid, execution_id: &str, commands: Vec<Command>) {
        self.commands
            .process_commands(&id.to_string(), execution_id, NAMESPACE, commands)
            .await
            .expect("process the commands");
    }

    async fn labels(&self, id: Uuid) -> serde_json::Value {
        sqlx::query_scalar("SELECT labels FROM workflow_executions WHERE id = $1")
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .expect("read the run's labels")
    }

    async fn cleanup(&self, id: Uuid, execution_id: &str) {
        for statement in [
            "DELETE FROM timer_queue WHERE workflow_id = $1",
            "DELETE FROM workflow_executions WHERE id = $1",
        ] {
            sqlx::query(statement)
                .bind(id)
                .execute(&self.pool)
                .await
                .expect("clean up");
        }
        sqlx::query("DELETE FROM workflow_execution_journal WHERE execution_id = $1")
            .bind(execution_id)
            .execute(&self.pool)
            .await
            .expect("clean up the journal");
    }
}

fn record_patch(patch_id: &str) -> Command {
    Command {
        command_type: CommandType::RecordPatch as i32,
        attributes: Some(command::Attributes::RecordPatch(
            RecordPatchCommandAttributes {
                patch_id: patch_id.to_string(),
            },
        )),
    }
}

fn start_timer(timer_id: &str) -> Command {
    Command {
        command_type: CommandType::StartTimer as i32,
        attributes: Some(command::Attributes::StartTimer(
            StartTimerCommandAttributes {
                timer_id: timer_id.to_string(),
                start_to_fire_timeout: Some(orcher_proto::prost_types::Duration {
                    seconds: 3600,
                    nanos: 0,
                }),
            },
        )),
    }
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_marker_is_journaled_once_before_the_steps_after_it_and_labels_the_run() {
    let engine = Engine::new().await;
    let (id, execution_id) = engine.run().await;

    let completion = vec![record_patch("charge-first"), start_timer("timer-1")];
    engine.send(id, &execution_id, completion.clone()).await;
    // The same completion delivered again records no second marker.
    engine
        .send(id, &execution_id, vec![record_patch("charge-first")])
        .await;

    let journal = engine
        .journal
        .get_journal(&id.to_string(), &execution_id)
        .await
        .expect("read the journal");
    let proto = JournalMapper::new()
        .to_proto_vec(&journal)
        .expect("map the journal");
    let markers: Vec<(usize, String)> = proto
        .iter()
        .enumerate()
        .filter_map(|(at, entry)| match &entry.attributes {
            Some(journal_entry::Attributes::PatchRecorded(patch)) => {
                assert_eq!(entry.entry_type, EntryType::PatchRecorded as i32);
                Some((at, patch.patch_id.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(markers.len(), 1, "one marker: {proto:?}");
    assert_eq!(markers[0].1, "charge-first");
    let timer_at = proto
        .iter()
        .position(|entry| entry.entry_type == EntryType::TimerStarted as i32)
        .expect("the timer is journaled");
    assert!(
        markers[0].0 < timer_at,
        "the marker comes before the step after it"
    );

    assert_eq!(
        engine.labels(id).await["orcher.patch.charge-first"],
        serde_json::json!("true")
    );

    engine.cleanup(id, &execution_id).await;
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_marker_without_an_id_is_refused() {
    let engine = Engine::new().await;
    let (id, execution_id) = engine.run().await;
    let refused = engine
        .commands
        .process_commands(
            &id.to_string(),
            &execution_id,
            NAMESPACE,
            vec![record_patch("")],
        )
        .await;
    assert!(refused.is_err());
    engine.cleanup(id, &execution_id).await;
}
