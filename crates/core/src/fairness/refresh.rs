//! Keeping the gate's caps and counts current.
//!
//! Every [`CAPS_EVERY`] the gate reads which namespaces cap their keys. While
//! any does, every [`COUNTS_EVERY`] it reads what each key has out with
//! workers, and how many engines share the room. With no caps set, it reads
//! only the caps.

use super::FairnessGate;
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use orcher_storage::repositories::handout_gate::namespace_caps;
use orcher_storage::repositories::rate_limits::{namespace_rate_limits, paused_keys};
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
use tracing::debug;

/// How often the namespaces' caps are read.
pub const CAPS_EVERY: Duration = Duration::from_secs(5);

/// How often what each capped key has out is read: the longest a key's room
/// is shared out on a stale count.
pub const COUNTS_EVERY: Duration = Duration::from_millis(250);

/// How many engines share each key's room now; at least one.
pub type LiveEngines = Arc<dyn Fn() -> usize + Send + Sync>;

/// What the gate reads from.
pub struct GateSources {
    /// The coordination database, which holds the namespaces.
    pub pool: PgPool,
    /// Runs, on every shard.
    pub executions: Arc<WorkflowExecutionRepository>,
    /// Task attempts, on every shard.
    pub tasks: Arc<TaskExecutionRepository>,
    /// The live engines.
    pub live_engines: LiveEngines,
}

/// Read the caps once now.
pub async fn refresh_caps(gate: &FairnessGate, sources: &GateSources) {
    match namespace_caps(&sources.pool).await {
        Ok(caps) => gate.set_caps(caps),
        // The caps read before stay; the next read tries again.
        Err(e) => debug!(error = %e, "Could not read the namespaces' fairness caps"),
    }
    match namespace_rate_limits(&sources.pool).await {
        Ok(limits) => gate.rate_limits().set_limits(limits),
        Err(e) => debug!(error = %e, "Could not read the namespaces' rate limits"),
    }
}

/// Read what each limited key has running, and which keys are paused, once
/// now, if any key is limited or paused.
pub async fn refresh_rate_limits(gate: &FairnessGate, sources: &GateSources) {
    let limits = gate.rate_limits();
    if !limits.is_limiting() {
        // Pauses of keys no setting limits are read at the pace of the caps
        // (`refresh_pauses`) until one is found.
        return;
    }
    gate.set_engines((sources.live_engines)());
    // Before the read, so the handouts made during it are kept on top of
    // what it finds.
    limits.counting();
    let (running, paused) = tokio::join!(
        sources.tasks.in_flight_by_rate_limit(),
        paused_keys(&sources.pool)
    );
    match running {
        Ok(running) => limits.set_in_flight(running),
        Err(e) => debug!(error = %e, "Could not read the tasks in flight by rate limit"),
    }
    match paused {
        Ok(paused) => limits.set_paused(paused),
        Err(e) => debug!(error = %e, "Could not read the paused rate limits"),
    }
}

/// Read the paused keys once now, whether or not any key is limited: a
/// refusal on another engine pauses a key no setting limits.
async fn refresh_pauses(gate: &FairnessGate, sources: &GateSources) {
    match paused_keys(&sources.pool).await {
        Ok(paused) if !paused.is_empty() || gate.rate_limits().is_limiting() => {
            gate.rate_limits().set_paused(paused)
        }
        Ok(_) => {}
        Err(e) => debug!(error = %e, "Could not read the paused rate limits"),
    }
}

/// Read what each capped key has out once now, if any namespace caps.
pub async fn refresh_counts(gate: &FairnessGate, sources: &GateSources) {
    if !gate.is_capping() {
        return;
    }
    gate.set_engines((sources.live_engines)());
    // Before the read, so the handouts made during it are kept on top of
    // what it finds.
    gate.counting();
    let (runs, tasks) = tokio::join!(
        sources.executions.in_flight_by_key(),
        sources.tasks.in_flight_by_key()
    );
    match (runs, tasks) {
        (Ok(mut runs), Ok(tasks)) => {
            runs.extend(tasks);
            gate.refresh(runs);
        }
        // The counts before stay, and this engine goes on spending its share
        // of them: it cannot hand out more than that share until a read
        // goes through.
        (Err(e), _) | (_, Err(e)) => {
            debug!(error = %e, "Could not read the work in flight by fairness key")
        }
    }
}

/// Keep `gate` current until the returned task is dropped or aborted.
pub fn spawn(gate: Arc<FairnessGate>, sources: GateSources) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut caps = tokio::time::interval(CAPS_EVERY);
        let mut counts = tokio::time::interval(COUNTS_EVERY);
        caps.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        counts.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = caps.tick() => {
                    refresh_caps(&gate, &sources).await;
                    refresh_pauses(&gate, &sources).await;
                }
                _ = counts.tick() => {
                    refresh_counts(&gate, &sources).await;
                    refresh_rate_limits(&gate, &sources).await;
                }
            }
        }
    })
}
