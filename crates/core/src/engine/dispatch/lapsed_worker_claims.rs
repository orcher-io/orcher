//! Releasing the claims of a worker process that died.
//!
//! A worker process that dies while it holds an activation — killed while
//! reporting a task's result, say, just after the engine handed it the
//! workflow's next step — never answers it. The workflow used to stay claimed
//! by the dead process until the claim timed out, five minutes in production,
//! and only then could another worker carry it on. The task attempts it was
//! running waited out their heartbeat timeouts the same way.
//!
//! Every engine counts the polls that are open on it, by the process each
//! names ([`WorkerLiveness`]), and every [`refresh`](LivenessSettings::refresh)
//! [`record`](LapsedWorkerClaims::record)s the processes it has seen, in the
//! primary database where every engine sees them. A process nobody has seen
//! for [`missed_refreshes`](LivenessSettings::missed_refreshes) refreshes has
//! lapsed, and [`sweep`](LapsedWorkerClaims::sweep), run by every engine,
//! releases what it held:
//!
//! - each workflow claim recorded against it whose activation is still out is
//!   released and voided, on whichever shard it lives, and offered to this
//!   engine's pollers; see
//!   `WorkflowExecutionRepository::release_claims_of_lapsed_workers` for what
//!   is released and why a completion from the process, if it was alive after
//!   all, is then acknowledged without being applied;
//! - each task attempt it was running is timed out as a heartbeat timeout
//!   would time it out, but only once the attempt's own heartbeats have
//!   stopped too; see `TimeoutWatcher::time_out_tasks_of_lapsed_workers`;
//! - with [`with_matching`](LapsedWorkerClaims::with_matching), each task it
//!   claimed and never started is returned to its queue. A poll claims a
//!   task's matching row, in the process's name and with a lease of minutes,
//!   before it marks the task started; a worker that died while its
//!   poll was being answered left the row claimed and the task waiting out
//!   the lease. Only a task still scheduled is returned, so no second copy is
//!   handed out: whichever poll marks it started first has it. The row of a
//!   task it claimed and had marked started, but was killed before removing,
//!   is removed instead: that attempt is timed out above, and its retry is
//!   offered under a row of its own.
//!
//! A process is known within the organization and namespace its polls were
//! made for, and only claims in those are released on its account, so a
//! process of another tenant that sends the same instance id neither keeps it
//! alive nor has its claims released.
//!
//! # A dropped connection
//!
//! Waiting a whole lapse is the cost of telling a dead process from a busy
//! one by its polls alone. A killed process also drops its connections, and
//! the engine sees them close (see [`WorkerLiveness`]). With
//! [`release_on_disconnect`](LapsedWorkerClaims::release_on_disconnect), a
//! process whose every connection to this engine has closed, that has not
//! polled again within the grace and that no other engine has recorded since,
//! has what it held released as above, at once:
//!
//! - its workflow claims, made no later than now;
//! - its running task attempts that have not heartbeated since the
//!   connection closed, whatever their heartbeat timeouts; see
//!   `TimeoutWatcher::time_out_tasks_of_disconnected_workers`.
//!
//! A live process whose connection breaks opens another and polls on it,
//! within moments, and the engine that sees it on a connection new to it
//! records it at once rather than at its next refresh, so the engine it
//! dropped off finds it alive in the database. One that cannot reach any
//! engine for longer than the grace is treated as dead, as it would be after
//! a lapse: its activations are handed out again, a completion from it after
//! that is acknowledged without being applied, and a task attempt it is still
//! running is retried while it runs. So the grace should be longer than a
//! worker takes to reconnect.
//!
//! # Alongside the other recoveries
//!
//! Each of them clears a claim with a statement that only acts on a claim
//! still held as it found it, so whichever comes first — this, the claim
//! timeout's reclaimer, the release of a dead engine's claims — takes it and
//! the others find nothing; nothing is handed out twice, because handing out
//! is a claim, and a claim is taken by one poll. A parked workflow, its
//! activation completed, is never released here, so the sweep for lost
//! wake-ups, which only looks at parked workflows, never meets this one. An
//! attempt handed out eagerly, with a workflow completion, records no process
//! (the completion names none) and is left to its eager claim's TTL and its
//! timeouts. A task attempt is timed out through the same update the timeout
//! watcher uses, which acts only on an attempt still running, so the two
//! cannot both time it out.
//!
//! # When an engine may judge
//!
//! An engine that has just started has not seen anyone yet, and after an
//! outage of every engine, every process's last sighting is old. So an engine
//! sweeps only once it has itself recorded what it sees, without a failure,
//! for a whole lapse: by then every live process has polled some engine, and
//! been recorded.
//!
//! Every engine must record, or the others take the workers polling it for
//! dead. An engine configured not to release still records
//! ([`releasing`](LapsedWorkerClaims::releasing)), and every engine of a
//! deployment should run with the same refresh and lapse.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use orcher_common::OrcherResult;
use orcher_storage::repositories::domains::matching::PgMatchingStore;
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
use orcher_storage::repositories::domains::worker::{
    AskingEngine, LapsedInstance, WorkerInstanceRepository,
};
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use tracing::{debug, info, warn};

use super::{PollingManager, TaskPollingManager};
use crate::retries::timeout_watcher::TimeoutWatcher;
use crate::worker::WorkerLiveness;

/// How often each engine records the processes it sees, by default.
pub const DEFAULT_REFRESH: Duration = Duration::from_secs(5);

/// How many refreshes a process may go unseen before it has lapsed, by
/// default: fifteen seconds, at the default refresh.
pub const DEFAULT_MISSED_REFRESHES: u32 = 3;

/// How long a process whose connections have all closed has to poll again
/// before what it held is released, by default.
pub const DEFAULT_DISCONNECT_GRACE: Duration = Duration::from_secs(2);

/// How worker processes are judged gone.
#[derive(Debug, Clone, Copy)]
pub struct LivenessSettings {
    /// How often each engine records the processes it has seen polling.
    pub refresh: Duration,
    /// How many refreshes a process may go unseen before what it holds is
    /// released. At least two, so that one late write is never a death.
    pub missed_refreshes: u32,
    /// The claim timeout. A process last seen longer ago than this (plus the
    /// lapse) held nothing that has not timed out already.
    pub claim_timeout_secs: i64,
}

impl LivenessSettings {
    /// The defaults, under `claim_timeout_secs`.
    pub fn new(claim_timeout_secs: i64) -> Self {
        Self {
            refresh: DEFAULT_REFRESH,
            missed_refreshes: DEFAULT_MISSED_REFRESHES,
            claim_timeout_secs,
        }
    }

    fn refresh_secs(&self) -> i64 {
        self.refresh.as_secs().max(1) as i64
    }

    /// How long a process goes unseen before it has lapsed.
    pub fn lapse_secs(&self) -> i64 {
        self.refresh_secs() * i64::from(self.missed_refreshes.max(2))
    }
}

/// What one sweep released.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LapsedSwept {
    /// Processes found lapsed.
    pub workers: usize,
    /// Workflow claims released, each queued as a continuation here.
    pub workflows: usize,
    /// Task attempts timed out.
    pub tasks: usize,
}

#[derive(Debug)]
struct Recording {
    /// When the last successful record began; what it reported was seen
    /// since the one before.
    since: Instant,
    /// Since when every record has succeeded, if the last one did.
    watching_since: Option<Instant>,
    /// Whether the connections recorded for this engine before it started
    /// have been removed.
    connections_cleared: bool,
    /// When the connections recorded for stopped engines were last removed.
    stopped_cleared_at: Option<Instant>,
}

/// How long an engine goes without a heartbeat before the connections it
/// recorded are removed. They stop counting once its heartbeat is stale;
/// this only keeps the table from growing.
const CLEAR_CONNECTIONS_OF_ENGINES_STOPPED_FOR: Duration = Duration::from_secs(600);

/// How often the connections of stopped engines are looked for.
const CLEAR_STOPPED_EVERY: Duration = Duration::from_secs(60);

/// Where tasks are claimed, where their state is, and who to tell when one
/// is offered again.
struct MatchingSide {
    matching: Arc<PgMatchingStore>,
    tasks: Arc<TaskExecutionRepository>,
    polling: Arc<TaskPollingManager>,
}

/// Records which worker processes this engine sees and releases what the
/// ones nobody sees any more held.
pub struct LapsedWorkerClaims {
    liveness: Arc<WorkerLiveness>,
    instances: WorkerInstanceRepository,
    executions: Arc<WorkflowExecutionRepository>,
    polling_manager: Arc<PollingManager>,
    tasks: Option<TimeoutWatcher>,
    matching: Option<MatchingSide>,
    settings: LivenessSettings,
    releasing: bool,
    disconnect_grace: Option<Duration>,
    /// This engine, when it records which processes are connected to it.
    engine: Option<AskingEngine>,
    /// Held while connection changes are written, so that two writes of one
    /// process's changes never land out of order.
    connection_writes: tokio::sync::Mutex<()>,
    recording: Mutex<Recording>,
}

impl LapsedWorkerClaims {
    /// Record what `liveness` sees in `instances` — the primary database —
    /// and release on `executions`, across every shard it reaches, what the
    /// processes nobody sees held, offering it to `polling_manager`'s pollers.
    pub fn new(
        liveness: Arc<WorkerLiveness>,
        instances: WorkerInstanceRepository,
        executions: Arc<WorkflowExecutionRepository>,
        polling_manager: Arc<PollingManager>,
        settings: LivenessSettings,
    ) -> Self {
        Self {
            liveness,
            instances,
            executions,
            polling_manager,
            tasks: None,
            matching: None,
            settings,
            releasing: true,
            disconnect_grace: None,
            engine: None,
            connection_writes: tokio::sync::Mutex::new(()),
            recording: Mutex::new(Recording {
                since: Instant::now(),
                watching_since: None,
                connections_cleared: false,
                stopped_cleared_at: None,
            }),
        }
    }

    /// Also time out the task attempts the lapsed processes were running,
    /// through `watcher`.
    pub fn with_tasks(mut self, watcher: TimeoutWatcher) -> Self {
        self.tasks = Some(watcher);
        self
    }

    /// Also return to their queue the tasks the dead processes claimed from
    /// `matching` and never started.
    pub fn with_matching(
        mut self,
        matching: Arc<PgMatchingStore>,
        tasks: Arc<TaskExecutionRepository>,
        polling: Arc<TaskPollingManager>,
    ) -> Self {
        self.matching = Some(MatchingSide {
            matching,
            tasks,
            polling,
        });
        self
    }

    /// Return to their queue the tasks `gone` claimed and never started, and
    /// remove the rows still claimed for the ones they did start.
    async fn release_unstarted_tasks(&self, gone: &[LapsedInstance]) -> usize {
        let Some(side) = &self.matching else {
            return 0;
        };
        match Self::release_unstarted(side, gone).await {
            Ok(returned) => returned,
            Err(e) => {
                warn!(error = %e, "Could not return the unstarted tasks of dead worker processes");
                0
            }
        }
    }

    async fn release_unstarted(
        side: &MatchingSide,
        gone: &[LapsedInstance],
    ) -> OrcherResult<usize> {
        let workers: Vec<_> = gone
            .iter()
            .map(|g| {
                (
                    g.organization_id,
                    g.namespace.clone(),
                    g.worker_instance_id.clone(),
                )
            })
            .collect();
        let candidates = side.matching.claims_of_workers(&workers).await?;
        if candidates.is_empty() {
            return Ok(0);
        }
        let executions: Vec<_> = candidates.iter().map(|(_, execution)| *execution).collect();
        let scheduled = side.tasks.still_scheduled(&executions).await?;
        let unstarted: Vec<_> = candidates
            .iter()
            .filter(|(_, execution)| scheduled.contains(execution))
            .map(|(task_id, _)| *task_id)
            .collect();
        let instances: Vec<String> = gone.iter().map(|g| g.worker_instance_id.clone()).collect();

        // Taken, but its row still claimed in the dead process's name: the
        // process died between marking the task started and removing the
        // row. The attempt is timed out on its account, and a retry is
        // offered under a new row, so this one has nothing left to deliver.
        // Left, it waited out its lease and went back to `ready`, for every
        // poll that claimed it to refuse.
        let taken = side.tasks.taken(&executions).await?;
        let settled: Vec<_> = candidates
            .iter()
            .filter(|(_, execution)| taken.contains(execution))
            .map(|(task_id, _)| *task_id)
            .collect();
        match side
            .matching
            .remove_claims_of_workers(&settled, &instances)
            .await
        {
            Ok(0) => {}
            Ok(removed) => debug!(
                removed,
                "Removed the matching rows of tasks a dead worker process had already started"
            ),
            Err(e) => warn!(
                error = %e,
                "Could not remove the matching rows of tasks a dead worker process started; \
                 their leases expire"
            ),
        }

        let returned = side
            .matching
            .release_claims_of_workers(&unstarted, &instances)
            .await?;
        for task in &returned {
            side.polling
                .notify_work_available(task.organization_id, &task.task_queue, &task.namespace)
                .await;
        }
        if !returned.is_empty() {
            info!(
                returned = returned.len(),
                "Returned to their queues the tasks a dead worker process claimed and never started"
            );
        }
        Ok(returned.len())
    }

    /// Whether this engine releases what lapsed processes held, or only
    /// records the processes it sees for the engines that do. On by default.
    pub fn releasing(mut self, releasing: bool) -> Self {
        self.releasing = releasing;
        self
    }

    /// Also release what a process held once its every connection to this
    /// engine has been closed for `grace` with nobody seeing it since, rather
    /// than only once it has lapsed. The server must report its connections
    /// closing to the [`WorkerLiveness`] this was given.
    pub fn release_on_disconnect(mut self, grace: Duration) -> Self {
        self.liveness.watch_connections();
        self.disconnect_grace = Some(grace);
        self
    }

    /// Record, as the engine `node_id`, which processes have a connection
    /// open to this engine, and count a process another engine records as
    /// connected, while that engine's heartbeat is no older than
    /// `live_within`, as alive when this one's connections to it close.
    /// Without it, a process is judged by sightings alone, which another
    /// engine writes only every refresh.
    pub fn with_engine(mut self, node_id: impl Into<String>, live_within: Duration) -> Self {
        self.liveness.tell_connections();
        self.engine = Some(AskingEngine {
            node_id: node_id.into(),
            live_within_secs: live_within.as_secs_f64(),
        });
        self
    }

    /// Write which processes' first connection to this engine opened, and
    /// whose last closed, since the last write. The first write removes what
    /// was recorded for this engine before it started. With `all`, also
    /// every process connected here now, so that what was removed since
    /// (by an engine that took this one for stopped, after an outage, or
    /// lost in a failover) is written again.
    pub async fn record_connections(&self, all: bool) -> OrcherResult<()> {
        let Some(engine) = &self.engine else {
            return Ok(());
        };
        let _writing = self.connection_writes.lock().await;
        if !self.lock().connections_cleared {
            self.instances.clear_connections_of(&engine.node_id).await?;
            self.lock().connections_cleared = true;
        }
        let (opened, closed) = self.liveness.take_connection_changes();
        // Read after the changes are taken: a connection that closes after
        // this is a change for the next write, which comes after this one,
        // so an older list never puts back a process that has gone.
        let written = if all {
            let mut connected = self.liveness.connected();
            connected.extend(opened.iter().cloned());
            connected
        } else {
            opened.clone()
        };
        if written.is_empty() && closed.is_empty() {
            return Ok(());
        }
        if let Err(e) = self
            .instances
            .record_connections(&engine.node_id, &written, &closed)
            .await
        {
            self.liveness.restore_connection_changes(opened, closed);
            return Err(e);
        }
        Ok(())
    }

    /// Remove, at most every minute, the connections recorded for engines
    /// stopped a while.
    async fn clear_connections_of_stopped_engines(&self) {
        if self.engine.is_none() {
            return;
        }
        {
            let mut recording = self.lock();
            if recording
                .stopped_cleared_at
                .is_some_and(|at| at.elapsed() < CLEAR_STOPPED_EVERY)
            {
                return;
            }
            recording.stopped_cleared_at = Some(Instant::now());
        }
        match self
            .instances
            .clear_connections_of_stopped_engines(
                CLEAR_CONNECTIONS_OF_ENGINES_STOPPED_FOR.as_secs_f64(),
            )
            .await
        {
            Ok(0) => {}
            Ok(removed) => debug!(removed, "Removed the worker connections of stopped engines"),
            Err(e) => {
                debug!(error = %e, "Could not remove the worker connections of stopped engines")
            }
        }
    }

    /// The settings this runs under.
    pub fn settings(&self) -> LivenessSettings {
        self.settings
    }

    /// Write the processes seen polling this engine since the last record,
    /// and which are connected to it: every one of them, on a refresh
    /// (`refresh`), or those whose connections changed since. Returns how
    /// many were seen.
    pub async fn record(&self, refresh: bool) -> OrcherResult<usize> {
        // Kept apart from the sightings: a failed write of these is tried
        // again on the next record, and holds nothing back.
        if let Err(e) = self.record_connections(refresh).await {
            warn!(error = %e, "Could not record which worker processes are connected here");
        }
        let began = Instant::now();
        let since = self.lock().since;
        let seen = self.liveness.take_seen(since);
        let pollers = self.liveness.take_pollers(since);
        let recorded = match self.instances.record_seen(&seen).await {
            // The queues are for display only: a failed write of them is
            // logged and left for the next record, and holds nothing back.
            Ok(()) => {
                if let Err(e) = self.instances.record_pollers(&pollers).await {
                    debug!(error = %e, "Could not record the task queue pollers seen");
                }
                Ok(())
            }
            Err(e) => Err(e),
        };
        match recorded {
            Ok(()) => {
                let mut recording = self.lock();
                recording.since = began;
                recording.watching_since.get_or_insert(began);
                Ok(seen.len())
            }
            Err(e) => {
                // What was taken is still in `liveness` (a process is
                // forgotten only once it has gone unseen since `since`), and
                // `since` stays, so the next record writes it. Until then
                // other engines may not know this one's processes are alive,
                // and neither does this one: it starts watching afresh.
                self.lock().watching_since = None;
                Err(e)
            }
        }
    }

    /// Release what lapsed processes held, if this engine has watched long
    /// enough to judge. Safe to run on every engine at once and on every
    /// tick: each claim is released once, by one engine.
    pub async fn sweep(&self) -> OrcherResult<LapsedSwept> {
        if !self.releasing {
            return Ok(LapsedSwept::default());
        }
        let lapse_secs = self.settings.lapse_secs();
        let watched_long_enough = self
            .lock()
            .watching_since
            .is_some_and(|since| since.elapsed() >= Duration::from_secs(lapse_secs as u64));
        if !watched_long_enough {
            return Ok(LapsedSwept::default());
        }
        let lookback_secs = self.settings.claim_timeout_secs + lapse_secs;
        if let Err(e) = self.instances.forget_older_than(lookback_secs).await {
            debug!(error = %e, "Could not forget old worker processes; trying again next sweep");
        }
        let lapsed = self.instances.lapsed(lapse_secs, lookback_secs).await?;
        if lapsed.is_empty() {
            return Ok(LapsedSwept::default());
        }

        // Every claim the process made was made by a poll that was recorded,
        // by the next record at the latest; a refresh is the margin for that.
        let released = self
            .executions
            .release_claims_of_lapsed_workers(&lapsed, self.settings.refresh_secs())
            .await?;
        for claim in &released {
            // No preferred worker: the one that ran it last is gone. Pollers
            // here are woken for it; pollers elsewhere find it by their scan.
            self.polling_manager.push_continuation(
                &claim.task_queue,
                &claim.namespace,
                &claim.execution_id,
                None,
            );
            self.polling_manager
                .notify_work_available(&claim.task_queue, &claim.namespace)
                .await;
        }
        if !released.is_empty() {
            info!(
                released = released.len(),
                "Handed out again the workflows a dead worker process left claimed"
            );
        }

        let tasks = match &self.tasks {
            Some(watcher) => watcher
                .time_out_tasks_of_lapsed_workers(&lapsed, lapse_secs)
                .await
                .unwrap_or_else(|e| {
                    warn!(error = %e, "Could not time out the tasks of dead worker processes");
                    0
                }),
            None => 0,
        } + self.release_unstarted_tasks(&lapsed).await;

        Ok(LapsedSwept {
            workers: lapsed.len(),
            workflows: released.len(),
            tasks,
        })
    }

    /// Release what the processes disconnected from this engine for at least
    /// the grace held, unless another engine has seen them since. Returns
    /// what was released, and how long until the next process still within
    /// its grace is due, if any is.
    pub async fn release_disconnected(&self) -> OrcherResult<(LapsedSwept, Option<Duration>)> {
        let Some(grace) = self.disconnect_grace else {
            return Ok((LapsedSwept::default(), None));
        };
        let (due, waiting): (Vec<_>, Vec<_>) = self
            .liveness
            .disconnected(Duration::ZERO)
            .into_iter()
            .partition(|gone| gone.since >= grace);
        let next = waiting.iter().map(|gone| grace - gone.since).min();
        if due.is_empty() || !self.releasing {
            return Ok((LapsedSwept::default(), next));
        }

        let candidates: Vec<(uuid::Uuid, String, String, f64)> = due
            .iter()
            .map(|gone| {
                (
                    gone.organization_id,
                    gone.namespace.clone(),
                    gone.worker_instance_id.clone(),
                    gone.since.as_secs_f64(),
                )
            })
            .collect();
        let gone = self
            .instances
            .not_seen_since(&candidates, self.engine.as_ref())
            .await?;
        // Either released below or alive on another engine: not looked at
        // again from here unless it polls here again.
        for process in &due {
            self.liveness.forget(process);
        }
        if gone.is_empty() {
            return Ok((LapsedSwept::default(), next));
        }

        // Nothing it claimed can be later than now: margin zero.
        let released = self
            .executions
            .release_claims_of_lapsed_workers(&gone, 0)
            .await?;
        for claim in &released {
            self.polling_manager.push_continuation(
                &claim.task_queue,
                &claim.namespace,
                &claim.execution_id,
                None,
            );
            self.polling_manager
                .notify_work_available(&claim.task_queue, &claim.namespace)
                .await;
        }

        let tasks = match &self.tasks {
            Some(watcher) => {
                let silent: Vec<_> = gone
                    .iter()
                    .map(|process| {
                        let since = due
                            .iter()
                            .find(|d| {
                                d.organization_id == process.organization_id
                                    && d.namespace == process.namespace
                                    && d.worker_instance_id == process.worker_instance_id
                            })
                            .map_or(grace, |d| d.since);
                        (process.clone(), since.as_secs_f64())
                    })
                    .collect();
                watcher
                    .time_out_tasks_of_disconnected_workers(&silent)
                    .await
                    .unwrap_or_else(|e| {
                        warn!(error = %e, "Could not time out the tasks of disconnected worker processes");
                        0
                    })
            }
            None => 0,
        } + self.release_unstarted_tasks(&gone).await;
        info!(
            workers = gone.len(),
            workflows = released.len(),
            tasks,
            "Released what worker processes that dropped their connections held"
        );
        Ok((
            LapsedSwept {
                workers: gone.len(),
                workflows: released.len(),
                tasks,
            },
            next,
        ))
    }

    /// Record, then sweep: one tick of [`run`](Self::run).
    pub async fn tick(&self) -> LapsedSwept {
        self.clear_connections_of_stopped_engines().await;
        if let Err(e) = self.record(true).await {
            warn!(error = %e, "Could not record the worker processes seen polling");
            return LapsedSwept::default();
        }
        let swept = match self.sweep().await {
            Ok(swept) => swept,
            Err(e) => {
                warn!(error = %e, "Could not release the claims of dead worker processes");
                LapsedSwept::default()
            }
        };
        // A backstop for a disconnect `run` did not get round to checking.
        if let Err(e) = self.release_disconnected().await {
            warn!(error = %e, "Could not release the claims of disconnected worker processes");
        }
        swept
    }

    /// Tick every refresh until `stop` resolves. With
    /// [`release_on_disconnect`](Self::release_on_disconnect), also record at
    /// once a process seen on a connection new to it, and release what a
    /// disconnected one held once its grace is up.
    pub async fn run(self: Arc<Self>, stop: impl std::future::Future<Output = ()>) {
        let mut every = tokio::time::interval(self.settings.refresh);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let watching = self.disconnect_grace.is_some();
        let mut check_at: Option<tokio::time::Instant> = None;
        tokio::pin!(stop);
        loop {
            let check = async {
                match check_at {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = every.tick() => {
                    // Bounded, so a database slow enough to stall it delays
                    // the next tick rather than piling ticks up behind it.
                    if tokio::time::timeout(self.settings.refresh * 2, self.tick()).await.is_err() {
                        warn!("Worker liveness tick took longer than two refreshes; abandoned");
                    }
                }
                _ = self.liveness.disconnects(), if watching => {
                    let grace = self.disconnect_grace.unwrap_or_default();
                    let at = tokio::time::Instant::now() + grace;
                    check_at = Some(check_at.map_or(at, |c| c.min(at)));
                    // Told at once, so that another engine whose connection
                    // from the process closed too finds none left here.
                    if let Err(e) = self.record_connections(false).await {
                        debug!(error = %e, "Could not record a worker process disconnected here");
                    }
                }
                _ = self.liveness.reconnected(), if watching => {
                    if let Err(e) = self.record(false).await {
                        debug!(error = %e, "Could not record a reconnected worker process");
                    }
                }
                _ = check => {
                    check_at = None;
                    match tokio::time::timeout(self.settings.refresh * 2, self.release_disconnected()).await {
                        Ok(Ok((_, next))) => {
                            check_at = next.map(|wait| tokio::time::Instant::now() + wait);
                        }
                        Ok(Err(e)) => {
                            warn!(error = %e, "Could not release the claims of disconnected worker processes");
                        }
                        Err(_) => warn!("Releasing disconnected worker processes took longer than two refreshes; abandoned"),
                    }
                }
                _ = &mut stop => break,
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Recording> {
        self.recording
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}
