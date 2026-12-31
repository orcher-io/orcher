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

/// The least time between the end of one hand-out of due retries and the
/// start of the next, so that many retries coming due close together share
/// one, and failing tasks with short backoffs never keep the databases busy.
const DUE_GAP: Duration = Duration::from_millis(50);

/// At most how many retries' due times are kept. Past that, a retry is
/// found by its shard owner's regular sweep instead, at most one sweep
/// interval late.
const DUE_TIMES_KEPT: usize = 10_000;

/// Each due time's retries, as a retry's id and its workflow's.
type DueTimes = std::collections::BTreeMap<tokio::time::Instant, Vec<(uuid::Uuid, uuid::Uuid)>>;

/// The retries scheduled on this engine, by the time each is due, not yet
/// handed out; and the wake for the dispatcher when one is scheduled. A
/// retry this engine did not schedule is found by its shard owner's
/// regular sweep, which is also the backstop for these.
struct RetryDue {
    times: std::sync::Mutex<(DueTimes, usize)>,
    wake: tokio::sync::Notify,
}

static RETRY_DUE: RetryDue = RetryDue {
    times: std::sync::Mutex::new((std::collections::BTreeMap::new(), 0)),
    wake: tokio::sync::Notify::const_new(),
};

fn due_times() -> std::sync::MutexGuard<'static, (DueTimes, usize)> {
    RETRY_DUE
        .times
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Tell the dispatcher that the retry `id`, of the workflow `workflow_id`, is due at `at`, so that it hands
/// it out then rather than at its shard owner's next sweep, up to a sweep
/// interval later.
pub fn retry_due_at(
    at: orcher_common::types::time::Timestamptz,
    id: uuid::Uuid,
    workflow_id: uuid::Uuid,
) {
    let wait = at
        .signed_duration_since(orcher_common::types::time::Timestamptz::now())
        .try_into()
        .unwrap_or(Duration::ZERO);
    let due = tokio::time::Instant::now() + wait + DUE_MARGIN;
    let mut times = due_times();
    if times.1 >= DUE_TIMES_KEPT {
        // Full: keep the nearer ones, so that far-off retries never keep
        // out one due soon. The one let go is found by its owner's sweep.
        let Some(mut last) = times.0.last_entry() else {
            return;
        };
        if due >= *last.key() {
            return;
        }
        last.get_mut().pop();
        if last.get().is_empty() {
            last.remove();
        }
        times.1 -= 1;
    }
    let earliest = times
        .0
        .first_key_value()
        .is_none_or(|(known, _)| due < *known);
    times.0.entry(due).or_default().push((id, workflow_id));
    times.1 += 1;
    drop(times);
    if earliest {
        RETRY_DUE.wake.notify_one();
    }
}

/// At most how many due retries one hand-out takes, as the sweep: the rest
/// wait for the next, after the gap, with the regular sweep between.
const DUE_PER_HAND_OUT: usize = 100;

/// Take the retries whose due time has come, the earliest first, at most
/// [`DUE_PER_HAND_OUT`] of them.
fn take_due() -> Vec<(uuid::Uuid, uuid::Uuid)> {
    let now = tokio::time::Instant::now();
    let mut times = due_times();
    let mut due = Vec::new();
    while due.len() < DUE_PER_HAND_OUT {
        let Some(mut first) = times.0.first_entry() else {
            break;
        };
        if *first.key() > now {
            break;
        }
        let ids = first.get_mut();
        let take = (DUE_PER_HAND_OUT - due.len()).min(ids.len());
        due.extend(ids.drain(..take));
        if ids.is_empty() {
            first.remove();
        }
    }
    times.1 -= due.len();
    due
}

fn earliest_due() -> Option<tokio::time::Instant> {
    due_times().0.first_key_value().map(|(due, _)| *due)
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
            let mut next_hand_out = tokio::time::Instant::now();
            loop {
                // The regular sweep, or a retry scheduled here coming due
                // before it, or an earlier one being scheduled meanwhile.
                let regular = tokio::select! {
                    _ = ticker.tick() => true,
                    _ = async {
                        match earliest_due() {
                            Some(due) => tokio::time::sleep_until(due.max(next_hand_out)).await,
                            None => std::future::pending().await,
                        }
                    } => false,
                    _ = RETRY_DUE.wake.notified() => continue,
                };
                let due = take_due();
                if !due.is_empty() {
                    if let Err(e) = self.dispatch_due(&due).await {
                        warn!(error = %e, "Handing out due task retries failed");
                    }
                    next_hand_out = tokio::time::Instant::now() + DUE_GAP;
                }
                if !regular {
                    continue;
                }
                if let Err(e) = self.dispatch_ready().await {
                    warn!(error = %e, "Task retry sweep failed");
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
        self.dispatch(ready).await
    }

    /// Dispatch those of the retries `due`, scheduled here, that are due.
    async fn dispatch_due(&self, due: &[(uuid::Uuid, uuid::Uuid)]) -> OrcherResult<()> {
        let due = self.scheduler.find_due_retries(due).await;
        self.dispatch(due).await
    }

    async fn dispatch(
        &self,
        ready: Vec<orcher_storage::schema::types::execution::TaskExecution>,
    ) -> OrcherResult<()> {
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
                    if let Err(e) = self.scheduler.mark_dispatched(&t).await {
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

    /// Held by each test for its whole body: the due times are one set for
    /// the whole process.
    static USES_THE_DUE_TIMES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// A retry scheduled here is handed out when it comes due, not at the
    /// next regular sweep: each is kept by its due time until that has come,
    /// the earliest first, and an earlier one wakes the dispatcher.
    #[tokio::test]
    async fn a_retry_is_taken_when_it_comes_due() {
        let _turn = USES_THE_DUE_TIMES.lock().await;
        let in_ms = |ms: i64| {
            Timestamptz::now()
                .checked_add(jiff::SignedDuration::from_millis(ms))
                .unwrap()
        };
        let [a, b, c] = [(); 3].map(|_| (uuid::Uuid::new_v4(), uuid::Uuid::new_v4()));
        let started = tokio::time::Instant::now();
        retry_due_at(in_ms(400), a.0, a.1);
        let woken = tokio::time::timeout(Duration::from_millis(50), RETRY_DUE.wake.notified());
        retry_due_at(in_ms(150), b.0, b.1);
        assert!(woken.await.is_ok(), "an earlier retry wakes the dispatcher");
        retry_due_at(in_ms(300), c.0, c.1);

        let first = earliest_due().expect("a due time");
        let after = first - started;
        assert!(
            after >= Duration::from_millis(150) && after < Duration::from_millis(250),
            "the earliest is first: {after:?}"
        );
        assert!(take_due().is_empty(), "none has come yet");

        tokio::time::sleep_until(first).await;
        assert_eq!(take_due(), vec![b]);
        let next = earliest_due().expect("the later ones are kept") - started;
        assert!(next >= Duration::from_millis(300), "{next:?}");

        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(take_due(), vec![c, a]);
        assert!(earliest_due().is_none(), "all have come");
        assert_eq!(due_times().1, 0);
    }

    /// With the set full of far-off retries, one due soon still takes a
    /// place, in place of the latest, and wakes the dispatcher.
    #[tokio::test]
    async fn a_full_set_of_far_off_retries_still_takes_a_near_one() {
        let _turn = USES_THE_DUE_TIMES.lock().await;
        let at = |secs: i64| {
            Timestamptz::now()
                .checked_add(jiff::SignedDuration::from_secs(secs))
                .unwrap()
        };
        let _ = take_due();
        due_times().0.clear();
        due_times().1 = 0;
        for i in 0..DUE_TIMES_KEPT {
            retry_due_at(
                at(3_600 + i as i64),
                uuid::Uuid::new_v4(),
                uuid::Uuid::new_v4(),
            );
        }
        let latest = *due_times().0.last_key_value().unwrap().0;
        let later = uuid::Uuid::new_v4();
        retry_due_at(at(90_000), later, later);
        assert_eq!(due_times().1, DUE_TIMES_KEPT, "a later one is not kept");

        let near = uuid::Uuid::new_v4();
        let woken = tokio::time::timeout(Duration::from_millis(50), RETRY_DUE.wake.notified());
        retry_due_at(at(1), near, near);
        assert!(woken.await.is_ok(), "a near one wakes the dispatcher");
        let times = due_times();
        assert_eq!(times.1, DUE_TIMES_KEPT);
        assert_eq!(times.0.first_key_value().unwrap().1, &vec![(near, near)]);
        assert!(!times.0.contains_key(&latest), "the latest is let go");
        drop(times);
        due_times().0.clear();
        due_times().1 = 0;
    }

    /// Many retries due at once are taken a hundred at a time, the earliest
    /// first, the rest left for the next hand-out.
    #[tokio::test]
    async fn retries_due_at_once_are_taken_a_hundred_at_a_time() {
        let _turn = USES_THE_DUE_TIMES.lock().await;
        let _ = take_due();
        let now = Timestamptz::now();
        for _ in 0..250 {
            let id = uuid::Uuid::new_v4();
            retry_due_at(now, id, id);
        }
        tokio::time::sleep(DUE_MARGIN * 2).await;
        let sizes: Vec<usize> = (0..4).map(|_| take_due().len()).collect();
        assert_eq!(sizes, [100, 100, 50, 0]);
        assert_eq!(due_times().1, 0);
    }
}
