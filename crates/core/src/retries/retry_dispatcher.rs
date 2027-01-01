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

use futures::StreamExt;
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

/// Who a due retry takes its turn as, when more retries are due than one
/// hand-out takes: its organization, its queue (namespace and name) and its
/// task, whose attempts follow one another. The queue and the task are kept
/// as hashes, for this engine's memory only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryTurn {
    organization: Option<uuid::Uuid>,
    queue: u64,
    task: u64,
}

impl RetryTurn {
    /// The turn of an attempt of the task `task_id` of the run `workflow_id`,
    /// on the queue `task_queue` of `namespace`, for `organization`.
    pub fn of(
        organization: Option<uuid::Uuid>,
        namespace: &str,
        task_queue: &str,
        workflow_id: uuid::Uuid,
        task_id: &str,
    ) -> Self {
        fn hash(value: impl std::hash::Hash) -> u64 {
            use std::hash::Hasher;
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            value.hash(&mut hasher);
            hasher.finish()
        }
        Self {
            organization,
            queue: hash((organization, namespace, task_queue)),
            task: hash((workflow_id, task_id)),
        }
    }
}

/// A retry scheduled here: its id, its workflow's, and its turn.
#[derive(Clone, Copy, Debug)]
struct DueRetry {
    id: uuid::Uuid,
    workflow_id: uuid::Uuid,
    turn: RetryTurn,
}

/// Each due time's retries.
type DueTimes = std::collections::BTreeMap<tokio::time::Instant, Vec<DueRetry>>;

/// The retries kept by their due times, how many there are, how many each
/// organization has at each due time, and when each task last had an
/// attempt handed out here, for as long as that counts as recent.
struct Kept {
    due: DueTimes,
    count: usize,
    organizations: std::collections::BTreeMap<Option<uuid::Uuid>, OrganizationKept>,
    handed: std::collections::BTreeMap<u64, tokio::time::Instant>,
}

/// How many retries one organization has kept, in all and by due time.
#[derive(Default)]
struct OrganizationKept {
    count: usize,
    at: std::collections::BTreeMap<tokio::time::Instant, usize>,
}

impl Kept {
    /// Keep `retry`, due at `at`.
    fn push(&mut self, at: tokio::time::Instant, retry: DueRetry) {
        let organization = self
            .organizations
            .entry(retry.turn.organization)
            .or_default();
        organization.count += 1;
        *organization.at.entry(at).or_default() += 1;
        self.due.entry(at).or_default().push(retry);
        self.count += 1;
    }

    /// Count `retry`, due at `at`, no longer kept.
    fn forget(&mut self, at: tokio::time::Instant, retry: &DueRetry) {
        let organization = retry.turn.organization;
        let Some(kept) = self.organizations.get_mut(&organization) else {
            return;
        };
        kept.count -= 1;
        if let Some(count) = kept.at.get_mut(&at) {
            *count -= 1;
            if *count == 0 {
                kept.at.remove(&at);
            }
        }
        if kept.count == 0 {
            self.organizations.remove(&organization);
        }
        self.count -= 1;
    }

    /// With every place taken, make one for a retry of `organization` due
    /// at `due`: let go of the latest retry of the organization that keeps
    /// the most, unless that is the newcomer's own and it is due no earlier,
    /// when the newcomer is the one let go (false). So one organization
    /// cannot keep another's retries out. The one let go is found by its
    /// shard owner's regular sweep.
    fn make_room(&mut self, due: tokio::time::Instant, organization: Option<uuid::Uuid>) -> bool {
        let Some((most, latest)) = self
            .organizations
            .iter()
            .max_by_key(|(_, kept)| kept.count)
            .and_then(|(most, kept)| Some((*most, *kept.at.last_key_value()?.0)))
        else {
            return false;
        };
        if most == organization && due >= latest {
            return false;
        }
        let Some(retries) = self.due.get_mut(&latest) else {
            return false;
        };
        let Some(i) = retries
            .iter()
            .rposition(|retry| retry.turn.organization == most)
        else {
            return false;
        };
        let retry = retries.remove(i);
        if retries.is_empty() {
            self.due.remove(&latest);
        }
        self.forget(latest, &retry);
        true
    }
}

/// The retries scheduled on this engine, by the time each is due, not yet
/// handed out; and the wake for the dispatcher when one is scheduled. A
/// retry this engine did not schedule is found by its shard owner's
/// regular sweep, which is also the backstop for these.
struct RetryDue {
    times: std::sync::Mutex<Kept>,
    wake: tokio::sync::Notify,
}

static RETRY_DUE: RetryDue = RetryDue {
    times: std::sync::Mutex::new(Kept {
        due: std::collections::BTreeMap::new(),
        count: 0,
        organizations: std::collections::BTreeMap::new(),
        handed: std::collections::BTreeMap::new(),
    }),
    wake: tokio::sync::Notify::const_new(),
};

fn due_times() -> std::sync::MutexGuard<'static, Kept> {
    RETRY_DUE
        .times
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Tell the dispatcher that the retry `id`, of the workflow `workflow_id`,
/// is due at `at`, so that it hands it out then rather than at its shard
/// owner's next sweep, up to a sweep interval later. `turn` says whose turn
/// it takes when more are due than one hand-out takes.
pub fn retry_due_at(
    at: orcher_common::types::time::Timestamptz,
    id: uuid::Uuid,
    workflow_id: uuid::Uuid,
    turn: RetryTurn,
) {
    let wait = at
        .signed_duration_since(orcher_common::types::time::Timestamptz::now())
        .try_into()
        .unwrap_or(Duration::ZERO);
    let due = tokio::time::Instant::now() + wait + DUE_MARGIN;
    let mut times = due_times();
    if times.count >= DUE_TIMES_KEPT && !times.make_room(due, turn.organization) {
        return;
    }
    let earliest = times
        .due
        .first_key_value()
        .is_none_or(|(known, _)| due < *known);
    times.push(
        due,
        DueRetry {
            id,
            workflow_id,
            turn,
        },
    );
    drop(times);
    if earliest {
        RETRY_DUE.wake.notify_one();
    }
}

/// At most how many due retries one hand-out takes, as the sweep: the rest
/// wait for the next, after the gap, with the regular sweep between.
const DUE_PER_HAND_OUT: usize = 100;

/// At most how many retries of one hand-out or sweep are written at once.
const DISPATCHES_AT_ONCE: usize = 8;

/// How long after one of its attempts was handed out a task's next attempt
/// goes behind every other due retry of its queue. A task that fails at once
/// and asks to retry at once so takes no turn from those that waited for
/// their backoff. Past this, it is back in line by its due time, so it is
/// never held back for longer.
const HANDED_RECENTLY: Duration = Duration::from_secs(1);

/// Take the retries whose due time has come, at most [`DUE_PER_HAND_OUT`]
/// of them. When no more have come, all of them go. Otherwise they go in
/// [turns](in_turns), and the rest wait for the next hand-out, keeping their
/// places.
fn take_due() -> Vec<(uuid::Uuid, uuid::Uuid)> {
    let now = tokio::time::Instant::now();
    let mut times = due_times();
    let not_yet = times.due.split_off(&(now + Duration::from_nanos(1)));
    let come = std::mem::replace(&mut times.due, not_yet);
    let waiting: Vec<(tokio::time::Instant, DueRetry)> = come
        .into_iter()
        .flat_map(|(at, retries)| retries.into_iter().map(move |retry| (at, retry)))
        .collect();
    for (at, retry) in &waiting {
        times.forget(*at, retry);
    }
    let taken = if waiting.len() <= DUE_PER_HAND_OUT {
        vec![true; waiting.len()]
    } else {
        in_turns(&waiting, &times.handed, now)
    };
    let mut due = Vec::new();
    for ((at, retry), taken) in waiting.into_iter().zip(taken) {
        if taken {
            due.push(retry);
        } else {
            times.push(at, retry);
        }
    }
    if times.handed.len() >= DUE_TIMES_KEPT {
        times
            .handed
            .retain(|_, at| now.duration_since(*at) < HANDED_RECENTLY);
        if times.handed.len() >= DUE_TIMES_KEPT {
            times.handed.clear();
        }
    }
    for retry in &due {
        times.handed.insert(retry.turn.task, now);
    }
    due.into_iter()
        .map(|retry| (retry.id, retry.workflow_id))
        .collect()
}

/// Which of the retries `waiting`, all come and in due order, one hand-out
/// takes: organizations take turns, one retry each; each organization's
/// queues take turns within its own; and in each queue, the retries of
/// tasks that had no attempt handed out [recently](HANDED_RECENTLY) go
/// first, the earliest first, then the others. So one organization, or one
/// queue, or tasks retrying with no backoff, delay only their own retries.
fn in_turns(
    waiting: &[(tokio::time::Instant, DueRetry)],
    handed: &std::collections::BTreeMap<u64, tokio::time::Instant>,
    now: tokio::time::Instant,
) -> Vec<bool> {
    use std::collections::{HashMap, VecDeque};
    let recent = |retry: &DueRetry| {
        handed
            .get(&retry.turn.task)
            .is_some_and(|at| now.duration_since(*at) < HANDED_RECENTLY)
    };
    // Organizations and their queues in the order their first retry is met,
    // those not recently handed first.
    let mut organizations: Vec<Vec<VecDeque<usize>>> = Vec::new();
    let mut organization_at: HashMap<Option<uuid::Uuid>, usize> = HashMap::new();
    // By organization and queue: the queue's hash alone could match another
    // organization's, whose names its callers choose.
    let mut queue_at: HashMap<(Option<uuid::Uuid>, u64), (usize, usize)> = HashMap::new();
    for recently in [false, true] {
        for (i, (_, retry)) in waiting.iter().enumerate() {
            if recent(retry) != recently {
                continue;
            }
            let (o, q) = *queue_at
                .entry((retry.turn.organization, retry.turn.queue))
                .or_insert_with(|| {
                    let o = *organization_at
                        .entry(retry.turn.organization)
                        .or_insert_with(|| {
                            organizations.push(Vec::new());
                            organizations.len() - 1
                        });
                    organizations[o].push(VecDeque::new());
                    (o, organizations[o].len() - 1)
                });
            organizations[o][q].push_back(i);
        }
    }
    let mut taken = vec![false; waiting.len()];
    let mut left = DUE_PER_HAND_OUT;
    let mut next_queue = vec![0usize; organizations.len()];
    while left > 0 {
        let mut any = false;
        for (o, queues) in organizations.iter_mut().enumerate() {
            if left == 0 {
                break;
            }
            let count = queues.len();
            for step in 0..count {
                let q = (next_queue[o] + step) % count;
                if let Some(i) = queues[q].pop_front() {
                    taken[i] = true;
                    left -= 1;
                    any = true;
                    next_queue[o] = (q + 1) % count;
                    break;
                }
            }
        }
        if !any {
            break;
        }
    }
    taken
}

fn earliest_due() -> Option<tokio::time::Instant> {
    due_times().due.first_key_value().map(|(due, _)| *due)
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

        // Several at once, so that a hand-out takes about as long as its
        // slowest few writes rather than all of them one after another:
        // the retries behind it wait that much less.
        futures::stream::iter(ready)
            .for_each_concurrent(DISPATCHES_AT_ONCE, |t| self.dispatch_one(t))
            .await;
        Ok(())
    }

    async fn dispatch_one(&self, t: orcher_storage::schema::types::execution::TaskExecution) {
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

    /// The turn of a task of its own, on one queue with no organization.
    fn a_turn() -> RetryTurn {
        on(None, "work", uuid::Uuid::new_v4())
    }

    /// The turn of the task of the run `workflow_id` on `queue` for
    /// `organization`.
    fn on(organization: Option<uuid::Uuid>, queue: &str, workflow_id: uuid::Uuid) -> RetryTurn {
        RetryTurn::of(organization, "default", queue, workflow_id, "step-1")
    }

    /// Forget every kept retry and every hand-out.
    fn clear() {
        let mut times = due_times();
        times.due.clear();
        times.count = 0;
        times.organizations.clear();
        times.handed.clear();
    }

    /// Schedule `count` retries due now, each of the task `turn` gives, and
    /// return their ids.
    fn due_now(count: usize, turn: impl Fn(usize) -> RetryTurn) -> Vec<uuid::Uuid> {
        let now = Timestamptz::now();
        (0..count)
            .map(|i| {
                let id = uuid::Uuid::new_v4();
                retry_due_at(now, id, id, turn(i));
                id
            })
            .collect()
    }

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
        retry_due_at(in_ms(400), a.0, a.1, a_turn());
        let woken = tokio::time::timeout(Duration::from_millis(50), RETRY_DUE.wake.notified());
        retry_due_at(in_ms(150), b.0, b.1, a_turn());
        assert!(woken.await.is_ok(), "an earlier retry wakes the dispatcher");
        retry_due_at(in_ms(300), c.0, c.1, a_turn());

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
        assert_eq!(due_times().count, 0);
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
        clear();
        for i in 0..DUE_TIMES_KEPT {
            retry_due_at(
                at(3_600 + i as i64),
                uuid::Uuid::new_v4(),
                uuid::Uuid::new_v4(),
                a_turn(),
            );
        }
        let latest = *due_times().due.last_key_value().unwrap().0;
        let later = uuid::Uuid::new_v4();
        retry_due_at(at(90_000), later, later, a_turn());
        assert_eq!(due_times().count, DUE_TIMES_KEPT, "a later one is not kept");

        let near = uuid::Uuid::new_v4();
        let woken = tokio::time::timeout(Duration::from_millis(50), RETRY_DUE.wake.notified());
        retry_due_at(at(1), near, near, a_turn());
        assert!(woken.await.is_ok(), "a near one wakes the dispatcher");
        let times = due_times();
        assert_eq!(times.count, DUE_TIMES_KEPT);
        let first = times.due.first_key_value().unwrap().1;
        assert_eq!(
            first
                .iter()
                .map(|r| (r.id, r.workflow_id))
                .collect::<Vec<_>>(),
            vec![(near, near)]
        );
        assert!(!times.due.contains_key(&latest), "the latest is let go");
        drop(times);
        clear();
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
            retry_due_at(now, id, id, a_turn());
        }
        tokio::time::sleep(DUE_MARGIN * 2).await;
        let sizes: Vec<usize> = (0..4).map(|_| take_due().len()).collect();
        assert_eq!(sizes, [100, 100, 50, 0]);
        assert_eq!(due_times().count, 0);
    }

    /// With more due than one hand-out takes, a retry of a task that just
    /// had an attempt handed out goes behind the retries of its queue that
    /// waited for their backoff: 200 tasks retrying with no backoff delay
    /// only each other, by one hand-out at most.
    #[tokio::test]
    async fn tasks_retrying_at_once_go_behind_those_that_waited() {
        let _turn = USES_THE_DUE_TIMES.lock().await;
        clear();
        let hot: Vec<uuid::Uuid> = (0..200).map(|_| uuid::Uuid::new_v4()).collect();
        due_now(200, |i| on(None, "work", hot[i]));
        tokio::time::sleep(DUE_MARGIN * 2).await;
        assert_eq!(take_due().len(), 100);
        assert_eq!(take_due().len(), 100);

        // Each failed at once and is due again; then five that waited.
        due_now(200, |i| on(None, "work", hot[i]));
        tokio::time::sleep(Duration::from_millis(5)).await;
        let waited = due_now(5, |_| a_turn());
        tokio::time::sleep(DUE_MARGIN * 2).await;
        let first = take_due();
        assert_eq!(first.len(), 100);
        for id in &waited {
            assert!(first.iter().any(|(taken, _)| taken == id), "{id} waits");
        }
        assert_eq!(take_due().len(), 100);
        assert_eq!(take_due().len(), 5);
        assert_eq!(due_times().count, 0);
        clear();
    }

    /// A retry held back for a task's recent hand-out is back in line by
    /// its due time once that hand-out is no longer recent, so a busy queue
    /// holds it back no longer than that.
    #[tokio::test]
    async fn a_held_back_retry_is_back_in_line_after_a_while() {
        let _turn = USES_THE_DUE_TIMES.lock().await;
        clear();
        let hot = uuid::Uuid::new_v4();
        let held = due_now(1, |_| on(None, "work", hot))[0];
        tokio::time::sleep(DUE_MARGIN * 2).await;
        assert_eq!(take_due().len(), 1);
        due_times().handed.insert(
            on(None, "work", hot).task,
            tokio::time::Instant::now() - HANDED_RECENTLY,
        );
        let again = due_now(1, |_| on(None, "work", hot))[0];
        tokio::time::sleep(Duration::from_millis(5)).await;
        due_now(150, |_| a_turn());
        tokio::time::sleep(DUE_MARGIN * 2).await;
        let first = take_due();
        assert_ne!(held, again);
        assert!(first.iter().any(|(id, _)| *id == again), "by its due time");
        clear();
    }

    /// Organizations take turns: 300 retries of one come due before ten
    /// of another, and the ten go in the first hand-out all the same.
    #[tokio::test]
    async fn organizations_take_turns() {
        let _turn = USES_THE_DUE_TIMES.lock().await;
        clear();
        let (busy, other) = (Some(uuid::Uuid::new_v4()), Some(uuid::Uuid::new_v4()));
        // The busy one also spreads its retries over 300 queues: each
        // organization still has one turn.
        due_now(300, |i| on(busy, &format!("q{i}"), uuid::Uuid::new_v4()));
        tokio::time::sleep(Duration::from_millis(5)).await;
        let others = due_now(10, |_| on(other, "work", uuid::Uuid::new_v4()));
        tokio::time::sleep(DUE_MARGIN * 2).await;
        let first = take_due();
        assert_eq!(first.len(), 100);
        for id in &others {
            assert!(first.iter().any(|(taken, _)| taken == id), "{id} waits");
        }
        assert_eq!(take_due().len(), 100);
        assert_eq!(take_due().len(), 100);
        assert_eq!(take_due().len(), 10);
        clear();
    }

    /// An organization's queues take turns within its own: a queue of 300
    /// retries due first does not keep another's five back.
    #[tokio::test]
    async fn queues_of_one_organization_take_turns() {
        let _turn = USES_THE_DUE_TIMES.lock().await;
        clear();
        let organization = Some(uuid::Uuid::new_v4());
        due_now(300, |_| on(organization, "busy", uuid::Uuid::new_v4()));
        tokio::time::sleep(Duration::from_millis(5)).await;
        let others = due_now(5, |_| on(organization, "quiet", uuid::Uuid::new_v4()));
        tokio::time::sleep(DUE_MARGIN * 2).await;
        let first = take_due();
        for id in &others {
            assert!(first.iter().any(|(taken, _)| taken == id), "{id} waits");
        }
        clear();
    }
    /// With the set full of one organization's retries, another's retry,
    /// even one due later, takes a place in place of the first one's latest.
    #[tokio::test]
    async fn one_organization_does_not_keep_anothers_retries_out() {
        let _turn = USES_THE_DUE_TIMES.lock().await;
        clear();
        let at = |secs: i64| {
            Timestamptz::now()
                .checked_add(jiff::SignedDuration::from_secs(secs))
                .unwrap()
        };
        let (busy, other) = (Some(uuid::Uuid::new_v4()), Some(uuid::Uuid::new_v4()));
        for i in 0..DUE_TIMES_KEPT {
            let id = uuid::Uuid::new_v4();
            retry_due_at(at(60 + i as i64), id, id, on(busy, "work", id));
        }
        let own_later = uuid::Uuid::new_v4();
        retry_due_at(
            at(90_000),
            own_later,
            own_later,
            on(busy, "work", own_later),
        );
        let theirs = uuid::Uuid::new_v4();
        retry_due_at(at(90_000), theirs, theirs, on(other, "work", theirs));
        let times = due_times();
        assert_eq!(times.count, DUE_TIMES_KEPT);
        let kept: Vec<uuid::Uuid> = times.due.values().flatten().map(|r| r.id).collect();
        assert!(kept.contains(&theirs), "the other's retry is kept");
        assert!(
            !kept.contains(&own_later),
            "the busy one's later one is not"
        );
        assert_eq!(times.organizations[&busy].count, DUE_TIMES_KEPT - 1);
        assert_eq!(times.organizations[&other].count, 1);
        drop(times);
        clear();
    }
}
