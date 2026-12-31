//! Background dispatcher that delivers ready task retries to workers.
//!
//! When a task fails and is scheduled for retry, the retry scheduler INSERTTs a new
//! `task_executions` row (status `scheduled`, `attempt_number > 1`,
//! `scheduled_at = now + backoff`). Nothing else delivers that row to a worker — the
//! immediate outbox dispatch that used to live in `fail_task_execution` produced a
//! payload the task poller could never match, and `find_ready_retries` had no caller.
//!
//! This loop is the sole task-retry delivery path. Each tick it finds retries whose
//! backoff has elapsed (`scheduled_at <= now`) and dispatches each through the SAME
//! `WorkflowCoordinator::dispatch_task` path the initial attempt uses, so there is a
//! single, drift-free delivery mechanism. Dispatch is idempotent: the outbox dedups on
//! an attempt-scoped idempotency key, so re-sweeping a row that a worker has not yet
//! claimed — and running multiple orchestrator replicas — are both safe.
//!
//! Every tenth tick it also delivers first attempts that were scheduled and never
//! dispatched: rows an engine left behind when it stopped between writing a task and
//! writing its dispatch, before the two went into one transaction. Nothing else would
//! deliver them — the workflow's next replay repairs its own row, but a workflow parked
//! on that task is never replayed for it.

use std::sync::Arc;
use std::time::Duration;

use orcher_common::error::OrcherResult;
use orcher_storage::schema::types::coordination::OutboxTaskType;
use tracing::{debug, error, info, warn};

use super::retry_scheduler::TaskRetryScheduler;
use crate::engine::WorkflowCoordinator;

/// Default interval between retry-dispatch sweeps.
pub const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(1);

/// How many retry sweeps go by between two sweeps for undispatched first
/// attempts. Those rows are rare and none of them is urgent to the second;
/// at the default interval this looks every ten seconds.
const UNDISPATCHED_SWEEP_EVERY: u64 = 10;

/// How old an undispatched first attempt must be before the sweep dispatches
/// it. A row younger than this may belong to an engine that is still writing
/// its dispatch; see `find_undispatched_first_attempts`.
pub const UNDISPATCHED_GRACE: Duration = Duration::from_secs(60);

/// How long after a retry is due the sweep for it starts: the row's time is
/// compared with the database's clock, which may run a little behind this
/// engine's.
const DUE_MARGIN: Duration = Duration::from_millis(20);

/// At most how many due times are kept. Past that, a retry is found by the
/// regular sweep instead, at most one sweep interval late.
const DUE_TIMES_KEPT: usize = 10_000;

/// The times retries scheduled on this engine are due, not yet swept for,
/// and the wake for the dispatcher when one is scheduled. Retries scheduled
/// on another engine are found by the regular sweep.
struct RetryDue {
    times: std::sync::Mutex<std::collections::BTreeSet<tokio::time::Instant>>,
    wake: tokio::sync::Notify,
}

static RETRY_DUE: RetryDue = RetryDue {
    times: std::sync::Mutex::new(std::collections::BTreeSet::new()),
    wake: tokio::sync::Notify::const_new(),
};

fn due_times() -> std::sync::MutexGuard<'static, std::collections::BTreeSet<tokio::time::Instant>> {
    RETRY_DUE
        .times
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Tell the dispatcher that a retry is due at `at`, so that it sweeps then
/// rather than at its next regular sweep, up to a sweep interval later.
pub fn retry_due_at(at: orcher_common::types::time::Timestamptz) {
    let wait = at
        .signed_duration_since(orcher_common::types::time::Timestamptz::now())
        .try_into()
        .unwrap_or(Duration::ZERO);
    let due = tokio::time::Instant::now() + wait + DUE_MARGIN;
    let mut times = due_times();
    if times.len() >= DUE_TIMES_KEPT {
        return;
    }
    let earliest = times.first().is_none_or(|known| due < *known);
    times.insert(due);
    drop(times);
    if earliest {
        RETRY_DUE.wake.notify_one();
    }
}

/// Forget the due times that have come: the sweep about to run covers them.
fn forget_due_times() {
    let now = tokio::time::Instant::now();
    let mut times = due_times();
    *times = times.split_off(&(now + Duration::from_nanos(1)));
}

fn earliest_due() -> Option<tokio::time::Instant> {
    due_times().first().copied()
}

/// Polls for task retries whose backoff has elapsed and dispatches them to workers.
pub struct TaskRetryDispatcher {
    scheduler: TaskRetryScheduler,
    coordinator: Arc<WorkflowCoordinator>,
    interval: Duration,
}

impl TaskRetryDispatcher {
    /// Create a dispatcher with the default sweep interval.
    pub fn new(scheduler: TaskRetryScheduler, coordinator: Arc<WorkflowCoordinator>) -> Self {
        Self {
            scheduler,
            coordinator,
            interval: DEFAULT_SWEEP_INTERVAL,
        }
    }

    /// Override the sweep interval.
    pub fn with_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Spawn the background sweep loop, returning its join handle.
    pub fn start(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(self.interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await; // consume the immediate first tick
            let mut ticks: u64 = 0;
            loop {
                // The regular sweep, or a retry scheduled here coming due
                // before it, or an earlier one being scheduled meanwhile.
                let regular = tokio::select! {
                    _ = ticker.tick() => true,
                    _ = async {
                        match earliest_due() {
                            Some(due) => tokio::time::sleep_until(due).await,
                            None => std::future::pending().await,
                        }
                    } => false,
                    _ = RETRY_DUE.wake.notified() => continue,
                };
                forget_due_times();
                if let Err(e) = self.dispatch_ready().await {
                    warn!(error = %e, "Task retry sweep failed");
                }
                if !regular {
                    continue;
                }
                if ticks.is_multiple_of(UNDISPATCHED_SWEEP_EVERY) {
                    if let Err(e) = self.dispatch_undispatched().await {
                        warn!(error = %e, "Undispatched task sweep failed");
                    }
                }
                ticks = ticks.wrapping_add(1);
            }
        })
    }

    /// Dispatch every task retry whose backoff has elapsed.
    async fn dispatch_ready(&self) -> OrcherResult<()> {
        let ready = self.scheduler.find_ready_retries().await?;
        if ready.is_empty() {
            return Ok(());
        }
        debug!(count = ready.len(), "Dispatching ready task retries");

        for t in ready {
            // The same payload the initial attempt is dispatched with, so the task
            // poller can both match (task_queue/namespace) and rebuild (task_type/input/
            // timeouts/retry_policy) the task. `attempt_number` makes the outbox idempotency
            // key distinct from the original dispatch and from other attempts.
            let payload = WorkflowCoordinator::task_dispatch_payload(&t);

            match self
                .coordinator
                .dispatch_task(
                    t.workflow_id.as_uuid(),
                    OutboxTaskType::DispatchTask,
                    payload,
                )
                .await
            {
                Ok(_) => {
                    // Record the hand-over so the next sweep can move past this
                    // row and see the rest of the backlog. Without it the same
                    // hundred rows are re-read every tick and anything newer
                    // never gets dispatched at all.
                    if let Err(e) = self.scheduler.mark_dispatched(&t.id).await {
                        warn!(
                            task_id = %t.task_id,
                            error = %e,
                            "Dispatched the retry but could not record it; the next \
                             sweep will consider this row again"
                        );
                    }
                    info!(
                        task_id = %t.task_id,
                        attempt = t.attempt_number,
                        "Dispatched task retry to worker"
                    )
                }
                Err(e) => error!(
                    task_id = %t.task_id,
                    attempt = t.attempt_number,
                    error = %e,
                    "Failed to dispatch task retry"
                ),
            }
        }
        Ok(())
    }

    /// Dispatch every first attempt that was scheduled and never dispatched.
    ///
    /// Each is claimed on its row before its dispatch is written, so a row
    /// that another node's sweep, or a replay of its workflow, is dispatching
    /// at the same moment is dispatched by one of them.
    async fn dispatch_undispatched(&self) -> OrcherResult<()> {
        let found = self
            .scheduler
            .find_undispatched_first_attempts(
                UNDISPATCHED_GRACE,
                self.coordinator.undispatched_repair_cutoff(),
            )
            .await?;
        for t in found {
            match self.coordinator.dispatch_if_never_dispatched(&t).await {
                Ok(true) => warn!(
                    workflow_id = %t.workflow_id,
                    execution_id = %t.execution_id,
                    task_id = %t.task_id,
                    scheduled_at = %t.scheduled_at,
                    "Dispatched a task that was scheduled and never dispatched"
                ),
                Ok(false) => debug!(
                    task_id = %t.task_id,
                    "Undispatched task already had its dispatch, or another engine made it first"
                ),
                Err(e) => error!(
                    task_id = %t.task_id,
                    error = %e,
                    "Failed to dispatch an undispatched task"
                ),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orcher_common::types::time::Timestamptz;

    /// A retry scheduled here is swept for when it comes due, not at the
    /// next regular sweep: each due time is kept until it has come, the
    /// earliest first, and an earlier one wakes the dispatcher.
    #[tokio::test]
    async fn a_retry_is_swept_for_when_it_comes_due() {
        let in_ms = |ms: i64| {
            Timestamptz::now()
                .checked_add(jiff::SignedDuration::from_millis(ms))
                .unwrap()
        };
        let started = tokio::time::Instant::now();
        retry_due_at(in_ms(400));
        let woken = tokio::time::timeout(Duration::from_millis(50), RETRY_DUE.wake.notified());
        retry_due_at(in_ms(150));
        assert!(woken.await.is_ok(), "an earlier retry wakes the dispatcher");
        retry_due_at(in_ms(300));

        let first = earliest_due().expect("a due time");
        let after = first - started;
        assert!(
            after >= Duration::from_millis(150) && after < Duration::from_millis(250),
            "the earliest is first: {after:?}"
        );
        forget_due_times();
        assert_eq!(due_times().len(), 3, "none has come yet");

        tokio::time::sleep_until(first).await;
        forget_due_times();
        let next = earliest_due().expect("the later ones are kept") - started;
        assert!(next >= Duration::from_millis(300), "{next:?}");
        assert_eq!(due_times().len(), 2);

        tokio::time::sleep(Duration::from_millis(500)).await;
        forget_due_times();
        assert!(earliest_due().is_none(), "all have come");
    }
}
