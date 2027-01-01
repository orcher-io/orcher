//! Tasks handed back with the completion that schedules them (eager task
//! return).
//!
//! A completing worker that says it has free task slots is handed the tasks
//! its step scheduled on the run's own queue with the answer, so it starts
//! them without a poll. Which tasks go back is decided in the transaction that
//! writes each task and its dispatch, and a task chosen is started for the
//! worker in that transaction, its dispatch settled with it. No poll ever sees
//! the dispatch, and no poller is woken for it: deciding after the commit left
//! it visible, and announced, until the completion got round to it
//! (orcher-io/orcher#214).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use orcher_common::types::time::Timestamptz;
use orcher_common::OrcherResult;
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
use orcher_storage::schema::types::TaskExecution;
use tracing::debug;

use crate::fairness::FairnessGate;

/// A task started for the completing worker, to be handed back with its
/// answer.
#[derive(Debug, Clone)]
pub struct EagerStart {
    /// The task as started.
    pub task: TaskExecution,
    /// The token the worker completes it with.
    pub token: String,
    /// The default heartbeat timeout the task was started under, for a task
    /// that sets none, given to a worker that heartbeats on its own.
    pub auto_heartbeat_timeout_secs: Option<i32>,
}

/// What a completion offers for tasks handed back with its answer: the
/// worker's free task slots and the room left in the answer.
pub struct EagerReturn {
    identity: String,
    /// The worker process the completion came from, if it named one: the
    /// tasks are recorded as handed to it, as a poll's are.
    worker_instance_id: Option<String>,
    /// For a completion that names no process: who held the run's claim
    /// when it was admitted. Its tasks go to the process that claim records.
    claim_holder: Option<String>,
    ttl: Duration,
    auto_heartbeat_timeout_secs: Option<i32>,
    gate: Arc<FairnessGate>,
    state: Mutex<EagerState>,
}

struct EagerState {
    slots: usize,
    room: usize,
    /// The run's own queue and namespace, read once.
    run_queue: Option<(String, String)>,
    started: Vec<EagerStart>,
}

impl EagerReturn {
    /// Room set aside in the answer for each task's fields besides its
    /// input: its identifiers, token, timeouts, headers and retry policy.
    pub const HEADROOM: usize = 64 * 1024;

    /// For a worker `identity` with `slots` free task slots and an answer of
    /// at most `answer_limit` bytes. A task with no timeout of its own is
    /// started under `ttl`, after which the reclaimer puts it back should the
    /// answer never reach the worker.
    pub fn new(
        identity: impl Into<String>,
        slots: usize,
        answer_limit: usize,
        ttl: Duration,
        auto_heartbeat_timeout_secs: Option<i32>,
        gate: Arc<FairnessGate>,
    ) -> Self {
        Self {
            identity: identity.into(),
            worker_instance_id: None,
            claim_holder: None,
            ttl,
            auto_heartbeat_timeout_secs,
            gate,
            state: Mutex::new(EagerState {
                slots,
                room: answer_limit.saturating_sub(Self::HEADROOM),
                run_queue: None,
                started: Vec::new(),
            }),
        }
    }

    /// For a completion from worker process `worker_instance_id` (empty for
    /// one that names none): the tasks it is handed are recorded as that
    /// process's, so they are timed out early should it stop being seen, and
    /// a session it resumes can hand back those it never received.
    pub fn for_instance(mut self, worker_instance_id: &str) -> Self {
        self.worker_instance_id =
            crate::worker::liveness::tracked_instance(worker_instance_id).map(str::to_string);
        self
    }

    /// For a completion admitted against the claim `holder` holds, from a
    /// worker that may name no process (an SDK on sdk-core before 0.29): the
    /// tasks it is handed go to the process that claim records, read in the
    /// completion's transaction, as long as the run is still claimed by
    /// `holder`. Ignored when the completion names its process.
    pub fn held_by(mut self, holder: Option<&str>) -> Self {
        self.claim_holder = holder.map(str::to_string);
        self
    }

    /// For a run on `task_queue` in `namespace`, as the completion's fence
    /// read them: only tasks on the run's own queue go back, and with the
    /// queue known no statement reads it from the run's row.
    pub fn on_run_queue(self, task_queue: impl Into<String>, namespace: impl Into<String>) -> Self {
        self.lock().run_queue = Some((task_queue.into(), namespace.into()));
        self
    }

    /// The tasks started for the worker, in the order they were.
    pub fn take_started(&self) -> Vec<EagerStart> {
        std::mem::take(&mut self.lock().started)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, EagerState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Starts `task`, just written with its dispatch in `conn`'s transaction,
    /// for the completing worker, if it goes back with the answer: it is on
    /// the run's own queue, there is a free slot and room for it, and its
    /// fairness key is open. `true` when it was started, and its dispatch
    /// settled: the caller announces it to no poller.
    pub async fn try_start(
        &self,
        conn: &mut sqlx::PgConnection,
        task: &TaskExecution,
    ) -> OrcherResult<bool> {
        let size = task.input.as_ref().map_or(0, Vec::len) + Self::HEADROOM;
        // Reserved before the statement, so two tasks never take one slot.
        let run_queue = {
            let mut state = self.lock();
            if state.slots == 0 || size > state.room {
                return Ok(false);
            }
            state.slots -= 1;
            state.room -= size;
            state.run_queue.clone()
        };
        let give_back = |this: &Self| {
            let mut state = this.lock();
            state.slots += 1;
            state.room += size;
        };

        let (queue, namespace) = match run_queue {
            Some(found) => found,
            None => {
                let found: Option<(String, String)> = sqlx::query_as(
                    "SELECT task_queue, namespace FROM workflow_executions WHERE id = $1",
                )
                .bind(task.workflow_id.as_uuid())
                .fetch_optional(&mut *conn)
                .await
                .map_err(|e| {
                    give_back(self);
                    orcher_common::error::OrcherError::internal(format!(
                        "Failed to read the run's queue: {e}"
                    ))
                })?;
                let Some(found) = found else {
                    give_back(self);
                    return Ok(false);
                };
                self.lock().run_queue = Some(found.clone());
                found
            }
        };
        if task.task_queue != queue || task.namespace != namespace {
            give_back(self);
            return Ok(false);
        }
        // A rate limit spent or paused: the task waits on its queue for a
        // claim once the key opens again.
        if let Some(limit) =
            orcher_storage::repositories::rate_limits::RateLimitUse::of_metadata(&task.metadata)
        {
            if !self.gate.rate_limits().try_admit(
                task.organization_id,
                &task.namespace,
                &limit.key,
                limit.cost,
            ) {
                debug!(task_id = %task.task_id, "Eager task left to a poll: its rate limit is spent");
                give_back(self);
                return Ok(false);
            }
        }
        // A key whose cap or rate is spent: the task waits on its queue, as
        // any other of the key's work does.
        if !self.gate.try_admit(
            task.organization_id,
            &task.namespace,
            &crate::fairness::effective_key(task.fairness_key.as_deref(), task.organization_id),
            crate::fairness::effective_weight(task.fairness_weight),
        ) {
            debug!(task_id = %task.task_id, "Eager task left to a poll: its fairness key is at its cap");
            give_back(self);
            return Ok(false);
        }

        let now = Timestamptz::now();
        let token = crate::grpc::task_token::encode(&crate::grpc::task_token::NewTaskToken {
            workflow_id: &task.workflow_id.to_string(),
            execution_id: &task.execution_id.to_string(),
            task_id: &task.task_id,
            attempt: task.attempt_number,
            started_at_ms: now.timestamp_millis(),
            organization_id: task.organization_id,
        });
        let started = TaskExecutionRepository::mark_started_eager_on(
            conn,
            task.id,
            &self.identity,
            &token,
            now,
            now + self.ttl,
            self.auto_heartbeat_timeout_secs,
            self.worker_instance_id.as_deref(),
            self.worker_instance_id
                .is_none()
                .then_some(self.claim_holder.as_deref())
                .flatten(),
        )
        .await
        .inspect_err(|_| give_back(self))?;
        let Some(started) = started else {
            // Stopped by its workflow's cancellation: left to it.
            give_back(self);
            return Ok(false);
        };
        debug!(
            task_execution_id = %started.id,
            task_id = %started.task_id,
            identity = %self.identity,
            "EAGER_DISPATCH: task started for the completing worker with its schedule"
        );
        // Timed out at its deadline, not at the next sweep. Kept even if the
        // transaction does not commit: read then, the attempt is not running.
        crate::retries::task_deadlines::started(&started, self.auto_heartbeat_timeout_secs);
        self.lock().started.push(EagerStart {
            task: started,
            token,
            auto_heartbeat_timeout_secs: self.auto_heartbeat_timeout_secs,
        });
        Ok(true)
    }

    /// Forgets the tasks started since `mark`: their transaction did not
    /// commit, so they were never started.
    pub(crate) fn roll_back_to(&self, mark: usize) {
        let mut state = self.lock();
        let undone: Vec<_> = state.started.drain(mark..).collect();
        for start in undone {
            state.slots += 1;
            state.room += start.task.input.as_ref().map_or(0, Vec::len) + Self::HEADROOM;
        }
    }

    /// How many tasks have been started so far; see
    /// [`roll_back_to`](Self::roll_back_to).
    pub(crate) fn mark(&self) -> usize {
        self.lock().started.len()
    }
}
