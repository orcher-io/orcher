//! Task Queue Handlers
//!
//! What a task queue looks like from the engine: who polls it and what waits
//! on it. A run that sits open with nothing happening is most often on a
//! queue nobody polls (a typo in the queue name, a worker deployed to another
//! queue, every worker stopped), and this is the one place that can say so:
//! every engine records the worker processes it sees polling each queue, and
//! the backlog is read from the queue's claimable runs and ready tasks.

use crate::error::{Result, ServerError};
use crate::state::AppState;
use axum::{
    extract::{Path, Query, State},
    Json,
};
use orcher_storage::repositories::domains::matching::{PgMatchingStore, QueueBacklog};
use orcher_storage::repositories::domains::worker::WorkerInstanceRepository;
use serde::{Deserialize, Serialize};

/// How far back a poll counts: a process recorded polling within this long
/// is listed. Every engine records what it sees every few seconds, and a
/// process with a poll open is recorded every time, so a live poller is
/// never older than a few seconds here.
pub const POLLERS_SEEN_WITHIN_SECS: i64 = 60;

/// Which queue to describe. The namespace defaults, as for releases.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskQueueQuery {
    #[serde(default = "default_namespace")]
    pub namespace: String,
}

fn default_namespace() -> String {
    "default".to_string()
}

/// A worker process seen polling the queue.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskQueuePoller {
    /// `workflow` for a workflow poll, `task` for a task poll.
    pub kind: String,
    /// The process, as its polls name it.
    pub worker_instance_id: String,
    /// The identity it last polled under.
    pub identity: String,
    /// When an engine last recorded it polling (RFC 3339).
    pub last_seen: String,
}

/// The runs waiting for a workflow poller.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WaitingActivations {
    /// How many runs a poller could claim now.
    pub waiting: i64,
    /// Whether there are more than `waiting`: a count stops at 10,000 per
    /// database.
    pub capped: bool,
    /// The oldest one's submission (RFC 3339); `null` with none waiting.
    pub oldest_submitted_at: Option<String>,
}

/// The tasks waiting for a task poller.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WaitingTasks {
    /// How many tasks are ready.
    pub waiting: i64,
    /// Whether there are more than `waiting`, as for activations.
    pub capped: bool,
    /// When the oldest was made ready (RFC 3339); `null` with none waiting.
    pub oldest_created_at: Option<String>,
}

/// What waits on the queue.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskQueueBacklog {
    pub workflow_activations: WaitingActivations,
    pub tasks: WaitingTasks,
}

/// `GET /task-queues/:task_queue`
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskQueueResponse {
    pub task_queue: String,
    pub namespace: String,
    /// The processes seen polling it in the last
    /// [`POLLERS_SEEN_WITHIN_SECS`], most recently seen first. A poll that
    /// names no process (an SDK too old to send `worker_instance_id`) is not
    /// listed.
    pub pollers: Vec<TaskQueuePoller>,
    pub backlog: TaskQueueBacklog,
}

/// `GET /task-queues/:task_queue`
///
/// Scoped to the caller's organization, as every queue endpoint is.
pub async fn get_task_queue(
    State(state): State<AppState>,
    Path(task_queue): Path<String>,
    Query(query): Query<TaskQueueQuery>,
) -> Result<Json<TaskQueueResponse>> {
    let organization = orcher_core::grpc::tenant::current_organization();
    let namespace = query.namespace;

    // Pollers and ready tasks are coordination state, on the default pool;
    // runs are read on every shard.
    let pollers = WorkerInstanceRepository::new(state.pool().clone());
    let matching = PgMatchingStore::new(state.pool().clone());
    let (pollers, activations, tasks) = tokio::try_join!(
        pollers.pollers_of(
            organization,
            &namespace,
            &task_queue,
            POLLERS_SEEN_WITHIN_SECS
        ),
        state
            .execution_repository()
            .claimable_backlog(&task_queue, &namespace, organization),
        matching.ready_backlog(&namespace, &task_queue, organization),
    )
    .map_err(|e| ServerError::Internal(e.to_string()))?;

    Ok(Json(TaskQueueResponse {
        task_queue,
        namespace,
        pollers: pollers
            .into_iter()
            .map(|poller| TaskQueuePoller {
                kind: poller.kind,
                worker_instance_id: poller.worker_instance_id,
                identity: poller.identity,
                last_seen: poller.last_seen.to_rfc3339(),
            })
            .collect(),
        backlog: backlog_of(activations, tasks),
    }))
}

fn backlog_of(activations: QueueBacklog, tasks: QueueBacklog) -> TaskQueueBacklog {
    TaskQueueBacklog {
        workflow_activations: WaitingActivations {
            waiting: activations.waiting,
            capped: activations.capped,
            oldest_submitted_at: activations.oldest.map(|t| t.to_rfc3339()),
        },
        tasks: WaitingTasks {
            waiting: tasks.waiting,
            capped: tasks.capped,
            oldest_created_at: tasks.oldest.map(|t| t.to_rfc3339()),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_queue_reads_as_nothing_waiting_with_no_oldest() {
        let backlog = backlog_of(QueueBacklog::default(), QueueBacklog::default());
        let json = serde_json::to_value(&backlog).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "workflowActivations": {"waiting": 0, "capped": false, "oldestSubmittedAt": null},
                "tasks": {"waiting": 0, "capped": false, "oldestCreatedAt": null},
            })
        );
    }
}
