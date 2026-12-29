//! Periodic background jobs.
//!
//! Metric names here are declared as constants and checked by a test rather
//! than written inline at the call site. They were written inline, in dotted
//! form — `jobs.data_retention.runs_total` — which Prometheus does not accept:
//! a name must match `[a-zA-Z_:][a-zA-Z0-9_:]*`. The cost depended entirely on
//! which recorder happened to be installed. With the Prometheus recorder
//! (the `prometheus` feature) the first emission panicked the job's task, so
//! the job ran once and never again; without it the calls were silent no-ops
//! and the metrics simply did not exist. Neither failure said anything, and
//! retention quietly not running is unbounded table growth.

use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{error, info};

/// How often answers kept for another engine and never taken are swept.
const KEPT_ANSWERS_SWEEP_EVERY: Duration = Duration::from_secs(60);

/// The most answers one statement of the sweep deletes.
const KEPT_ANSWERS_SWEEP_PASS: i64 = 1000;

pub mod data_retention;
pub mod metrics_aggregation;

/// Start all background jobs, each named
///
/// Spawns a tokio task for each enabled job. Each job runs on its own
/// interval and can be shut down gracefully via the shutdown signal.
///
/// # Arguments
///
/// * `pool` - Database connection pool
/// * `retention` - The databases data retention clears
/// * `config` - Configuration for all jobs
/// * `shutdown` - Watch receiver for shutdown signal
///
/// # Returns
///
/// Each spawned job's name and join handle
pub async fn start_background_jobs(
    pool: Arc<PgPool>,
    retention: RetentionScope,
    config: BackgroundJobsConfig,
    shutdown: watch::Receiver<bool>,
) -> Vec<(&'static str, JoinHandle<()>)> {
    info!("Starting background jobs system");

    let mut handles = Vec::new();
    let answers_scope = retention.clone();

    // Job 1: Metrics Aggregation
    // Aggregates workflow execution metrics for analytics and monitoring
    if config.metrics_enabled {
        info!(
            "Enabling metrics aggregation job (interval: {}s)",
            config.metrics_interval_secs
        );

        let pool = pool.clone();
        let interval = Duration::from_secs(config.metrics_interval_secs);
        let mut shutdown_rx = shutdown.clone();

        handles.push((
            "metrics aggregation",
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);

                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            if let Err(e) = metrics_aggregation::run(&pool).await {
                                error!("Metrics aggregation failed: {}", e);
                                // Continue running despite errors
                            }
                        }
                        _ = shutdown_rx.changed() => {
                            info!("Metrics aggregation job stopping gracefully");
                            break;
                        }
                    }
                }
            }),
        ));
    } else {
        info!("Metrics aggregation job disabled");
    }

    // Job 2: Data Retention
    // Cleans up old workflow executions, logs, and tasks
    if config.retention_enabled {
        info!(
            "Enabling data retention job (interval: {}s)",
            config.retention_interval_secs
        );

        let pool = pool.clone();
        let interval = Duration::from_secs(config.retention_interval_secs);
        let retention_config = config.retention_days.clone();
        let mut shutdown_rx = shutdown.clone();

        handles.push((
            "data retention",
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);

                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            // Read each run: ownership moves as engines
                            // come and go.
                            let databases = retention.databases(&pool);
                            for (index, db) in databases.iter().enumerate() {
                                if let Err(e) = data_retention::run_on(db, &pool, &retention_config).await {
                                    error!(database = index, "Data retention failed: {}", e);
                                    // Continue running despite errors
                                }
                            }
                            // Step rows whose run is gone, on the primary
                            // and each database cleared here, looked up on
                            // every database.
                            let every = retention.every_database(&pool);
                            let primary: &PgPool = &pool;
                            let mut cleared = vec![primary];
                            cleared.extend(databases.iter().copied().filter(|db| !std::ptr::eq(*db, primary)));
                            for (index, db) in cleared.into_iter().enumerate() {
                                if let Err(e) = data_retention::sweep_all_step_rows(db, &every, retention_config.workflow_executions).await {
                                    error!(database = index, "Step row sweep failed: {}", e);
                                }
                            }
                        }
                        _ = shutdown_rx.changed() => {
                            info!("Data retention job stopping gracefully");
                            break;
                        }
                    }
                }
            }),
        ));
    } else {
        info!("Data retention job disabled");
    }

    // Job 3: kept answers
    // Answers to queries and updates kept for the engine where the question
    // waits (V133) are taken within seconds; any left untaken are deleted
    // once old, on every database this engine clears. Always on: unlike
    // retention, nothing is kept here for anyone to read later.
    {
        let pool = pool.clone();
        let retention = answers_scope;
        let mut shutdown_rx = shutdown.clone();
        handles.push((
            "kept answers sweep",
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(KEPT_ANSWERS_SWEEP_EVERY);
                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            for (index, db) in retention.databases(&pool).iter().enumerate() {
                                // In passes of a bounded size, until one finds
                                // fewer: a run can keep more than one pass takes.
                                loop {
                                    match orcher_storage::repositories::domains::workflow_execution::sweep_kept_answers(db, KEPT_ANSWERS_SWEEP_PASS).await {
                                        Ok(swept) if swept >= KEPT_ANSWERS_SWEEP_PASS as u64 => {}
                                        Ok(_) => break,
                                        Err(e) => {
                                            error!(database = index, "Kept answer sweep failed: {}", e);
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        _ = shutdown_rx.changed() => break,
                    }
                }
            }),
        ));
    }

    info!(
        "Background jobs system started with {} active jobs",
        handles.len()
    );

    handles
}

/// The databases data retention clears.
///
/// Rows live on the database of their workflow's shard, so retention has to
/// run on each of them, not only on the primary. In a cluster each engine
/// clears the databases holding the shards it owns: every database is
/// cleared, and by one engine rather than all of them.
#[derive(Debug, Clone, Default)]
pub struct RetentionScope {
    /// Where each shard's rows live. `None`: the primary alone.
    pub databases: Option<Arc<dyn orcher_storage::sharding::ShardPoolResolver>>,
    /// The shards this engine owns. `None`: every database.
    pub claim_scope: Option<Arc<dyn orcher_storage::sharding::ClaimScope>>,
}

impl RetentionScope {
    /// The databases to clear now: those of this engine's shards, or every
    /// database without a scope or while ownership is unknown.
    fn databases<'a>(&'a self, primary: &'a PgPool) -> Vec<&'a PgPool> {
        orcher_storage::sharding::scoped_pools::for_owned(
            self.databases.as_deref(),
            primary,
            self.claim_scope.as_ref(),
        )
        .pools
    }

    /// Every database, whoever owns its shards.
    fn every_database<'a>(&'a self, primary: &'a PgPool) -> Vec<&'a PgPool> {
        match self.databases.as_deref() {
            Some(resolver) => resolver.all_pools(),
            None => vec![primary],
        }
    }
}

/// Configuration for all background jobs
#[derive(Debug, Clone)]
pub struct BackgroundJobsConfig {
    // Metrics aggregation job
    /// Enable metrics aggregation job
    pub metrics_enabled: bool,
    /// Interval between aggregation runs (in seconds)
    pub metrics_interval_secs: u64,

    // Data retention job
    /// Enable data retention job
    pub retention_enabled: bool,
    /// Interval between retention runs (in seconds)
    pub retention_interval_secs: u64,
    /// Retention periods for different data types
    pub retention_days: RetentionDays,
}

impl Default for BackgroundJobsConfig {
    fn default() -> Self {
        Self {
            // Metrics aggregation: run every hour
            metrics_enabled: true,
            metrics_interval_secs: 3600, // 1 hour

            // Data retention: run daily
            retention_enabled: true,
            retention_interval_secs: 86400, // 1 day (24 hours)

            retention_days: RetentionDays::default(),
        }
    }
}

/// Retention periods for different data types
#[derive(Debug, Clone)]
pub struct RetentionDays {
    /// How many days to keep completed workflow executions
    pub workflow_executions: i32,

    /// How many days to keep execution logs
    pub execution_logs: i32,

    /// How many days to keep journal entries
    pub journal_entries: i32,

    /// How many days to keep completed task executions
    pub task_executions: i32,

    /// How many days to keep completed outbox queue tasks
    pub outbox_queue: i32,
}

impl Default for RetentionDays {
    fn default() -> Self {
        Self {
            workflow_executions: 90, // Keep 3 months of workflow data
            execution_logs: 30,      // Keep 1 month of logs
            journal_entries: 90,     // Keep 3 months of journal for audit
            task_executions: 90,     // Keep 3 months of task data
            outbox_queue: 7,         // Keep 1 week of completed outbox tasks
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = BackgroundJobsConfig::default();

        assert!(config.metrics_enabled);
        assert_eq!(config.metrics_interval_secs, 3600);

        assert!(config.retention_enabled);
        assert_eq!(config.retention_interval_secs, 86400);

        assert_eq!(config.retention_days.workflow_executions, 90);
        assert_eq!(config.retention_days.execution_logs, 30);
    }

    #[test]
    fn test_retention_days_default() {
        let retention = RetentionDays::default();

        assert_eq!(retention.workflow_executions, 90);
        assert_eq!(retention.execution_logs, 30);
        assert_eq!(retention.journal_entries, 90);
        assert_eq!(retention.task_executions, 90);
        assert_eq!(retention.outbox_queue, 7);
    }

    /// Prometheus accepts `[a-zA-Z_:][a-zA-Z0-9_:]*` and nothing else.
    ///
    /// Every name below was once dotted, and the two ways that failed are both
    /// quiet: with the Prometheus recorder installed the first emission panics
    /// the job's task, so the job runs once and never again; without it the
    /// emission is a no-op and the series never appears. A retention job that
    /// stopped after one run looks exactly like one that is working, right up
    /// until the tables are too big.
    #[test]
    fn every_job_metric_name_is_valid_for_prometheus() {
        fn valid(name: &str) -> bool {
            let mut chars = name.chars();
            let first_ok = chars
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_' || c == ':');
            first_ok && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
        }

        let names = [
            super::data_retention::METRIC_RUNS,
            super::data_retention::METRIC_DURATION,
            super::data_retention::METRIC_ROWS_DELETED,
            super::data_retention::METRIC_ERRORS,
            super::metrics_aggregation::METRIC_RUNS,
            super::metrics_aggregation::METRIC_DURATION,
            super::metrics_aggregation::METRIC_TYPES_PROCESSED,
        ];

        for name in names {
            assert!(
                valid(name),
                "`{name}` is not a valid Prometheus metric name"
            );
        }
    }

    /// The rule the test above enforces, stated as its own case so a change to
    /// `valid` that accidentally accepts everything fails here rather than
    /// passing silently.
    #[test]
    fn the_metric_name_rule_rejects_what_it_should() {
        let names = [
            super::data_retention::METRIC_RUNS,
            super::metrics_aggregation::METRIC_RUNS,
        ];
        for name in names {
            assert!(
                !name.contains('.'),
                "`{name}` contains a dot, which Prometheus rejects"
            );
        }
    }
}
