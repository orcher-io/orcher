//! Keeping admission current, and letting held runs go.
//!
//! Every [`QUOTAS_EVERY`] the namespaces' limits are read. While any
//! namespace caps its open runs, every [`COUNTS_EVERY`] each such namespace's
//! held runs are released as far as its open runs leave room (under a lock,
//! so engines releasing at once share the room rather than each spending
//! it), their queues are woken, and its open and held runs are counted for
//! the next starts.

use super::AdmissionControl;
use crate::engine::dispatch::PollingManager;
use crate::fairness::refresh::LiveEngines;
use orcher_storage::repositories::admission::namespace_quotas;
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};

/// How often the namespaces' limits are read.
pub const QUOTAS_EVERY: Duration = Duration::from_secs(5);

/// How often held runs are released and open runs counted: the longest a
/// held run waits once its namespace has room.
pub const COUNTS_EVERY: Duration = Duration::from_millis(500);

/// What admission reads from and wakes.
pub struct AdmissionSources {
    /// The coordination database, which holds the namespaces.
    pub pool: PgPool,
    /// Runs, on every shard.
    pub executions: Arc<WorkflowExecutionRepository>,
    /// The workflow polls, woken for released runs.
    pub polling: Arc<PollingManager>,
    /// The live engines.
    pub live_engines: LiveEngines,
}

/// Read the limits once now.
pub async fn refresh_quotas(control: &AdmissionControl, sources: &AdmissionSources) {
    match namespace_quotas(&sources.pool).await {
        Ok(quotas) => control.set_quotas(quotas),
        // The limits read before stay; the next read tries again.
        Err(e) => debug!(error = %e, "Could not read the namespaces' quotas"),
    }
    control.set_engines((sources.live_engines)());
}

/// Release held runs and count open ones once now, for every capped
/// namespace.
pub async fn release_and_count(control: &AdmissionControl, sources: &AdmissionSources) {
    for (organization_id, namespace, cap) in control.capped() {
        let cap = i64::from(cap);
        match sources
            .executions
            .release_held(organization_id, &namespace, cap)
            .await
        {
            Ok(released) => {
                let mut queues: Vec<&str> =
                    released.iter().map(|r| r.task_queue.as_str()).collect();
                queues.sort_unstable();
                queues.dedup();
                for queue in queues {
                    sources
                        .polling
                        .notify_work_available(queue, &namespace)
                        .await;
                }
                if !released.is_empty() {
                    debug!(count = released.len(), namespace = %namespace, "Released held starts");
                }
            }
            Err(e) => warn!(error = %e, namespace = %namespace, "Could not release held starts"),
        }
        match sources
            .executions
            .open_and_held(organization_id, &namespace, cap + 1)
            .await
        {
            Ok((open, held)) => control.counted(organization_id, &namespace, open, held),
            // The count before stays, and this engine goes on spending its
            // share of it: no more than that until a count goes through.
            Err(e) => debug!(error = %e, namespace = %namespace, "Could not count open runs"),
        }
    }
}

/// Keep `control` current until the returned task is dropped or aborted.
pub fn spawn(
    control: Arc<AdmissionControl>,
    sources: AdmissionSources,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut quotas = tokio::time::interval(QUOTAS_EVERY);
        let mut counts = tokio::time::interval(COUNTS_EVERY);
        quotas.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        counts.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = quotas.tick() => refresh_quotas(&control, &sources).await,
                _ = counts.tick() => release_and_count(&control, &sources).await,
            }
        }
    })
}
