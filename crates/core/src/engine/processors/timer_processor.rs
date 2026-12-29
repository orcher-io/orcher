//! Timer queue processor for scheduled events.

use crate::engine::loops::Loops;
use crate::engine::queues::{TimerQueue, TimerTask};
use futures::StreamExt;
use orcher_common::error::OrcherResult;
use orcher_common::types::time::Timestamptz;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Notify};
use tokio::time::sleep;
use tracing::{debug, error, info, warn};

/// Timer processor configuration
#[derive(Debug, Clone)]
pub struct TimerProcessorConfig {
    /// Number of timers to claim per batch
    pub batch_size: usize,

    /// How many timers of a batch fire at once. Fired one after another, a
    /// burst of timers falling due together queued behind each other's round
    /// trips: about 160 a second, so the thousandth fired six seconds late.
    pub concurrency: usize,

    /// Maximum sleep duration between checks.
    ///
    /// This is a backstop, not the primary wake-up: a timer scheduled by *this*
    /// process signals `wake_handle()` and is picked up immediately. The bound
    /// matters when another node schedules the timer, since a `Notify` does not
    /// cross process boundaries.
    pub max_sleep_duration: Duration,

    /// Minimum sleep duration (prevents tight loops)
    pub min_sleep_duration: Duration,

    /// Threshold for stuck timer detection (seconds)
    pub stuck_threshold_secs: i64,

    /// Cleanup interval
    pub cleanup_interval: Duration,
}

impl Default for TimerProcessorConfig {
    fn default() -> Self {
        Self {
            batch_size: 100,
            concurrency: 16,
            max_sleep_duration: Duration::from_secs(1),
            min_sleep_duration: Duration::from_millis(10),
            stuck_threshold_secs: 300, // 5 minutes
            cleanup_interval: Duration::from_secs(60),
        }
    }
}

/// How long to sleep given the time remaining until the next timer fires.
///
/// Kept in milliseconds. Truncating to whole seconds meant a timer due in 900ms
/// resolved to a zero-length wait, which then clamped up to `min_sleep_duration`
/// — so the loop woke and re-queried the queue roughly every 10ms until the
/// timer came due. Harmless for correctness, since it errs early, but it is a
/// database round trip per iteration, and sub-second timers are supported.
fn sleep_for_next_fire(millis_until_fire: i128, min: Duration, max: Duration) -> Duration {
    let until_fire = Duration::from_millis(millis_until_fire.max(0) as u64);
    until_fire.max(min).min(max)
}

/// Metrics for the timer processor
#[derive(Debug, Clone, Default)]
pub struct TimerMetrics {
    /// Total timers fired successfully
    pub timers_fired: u64,

    /// Fires that failed and were put back to retry
    pub timers_failed: u64,

    /// Total stuck timers recovered
    pub stuck_recovered: u64,

    /// Current pending timers
    pub pending_timers: usize,
}

/// Timer processor for background timer execution
pub struct TimerProcessor {
    /// Timer queue
    timer_queue: TimerQueue,

    /// Configuration
    config: TimerProcessorConfig,

    /// Processor metrics
    metrics: Arc<Mutex<TimerMetrics>>,

    /// Shutdown signal
    shutdown: Arc<Mutex<bool>>,

    /// Signalled when a timer is scheduled, to cut the idle sleep short.
    wake: Arc<Notify>,

    /// The processing and cleanup loops, once started.
    loops: Loops,

    /// The processing loop, once started, for [`Self::stop`] to wait on.
    processing: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl TimerProcessor {
    /// Create a new timer processor
    pub fn new(timer_queue: TimerQueue, config: TimerProcessorConfig) -> Self {
        Self {
            timer_queue,
            config,
            metrics: Arc::new(Mutex::new(TimerMetrics::default())),
            shutdown: Arc::new(Mutex::new(false)),
            wake: Arc::new(Notify::new()),
            loops: Loops::new(),
            processing: std::sync::Mutex::new(None),
        }
    }

    /// Handle used to tell the processor a timer has just been scheduled.
    ///
    /// Whoever writes a timer signals this; the processor then re-reads the
    /// queue instead of sleeping out its current interval.
    pub fn wake_handle(&self) -> Arc<Notify> {
        self.wake.clone()
    }

    /// Create with default configuration
    pub fn with_defaults(timer_queue: TimerQueue) -> Self {
        Self::new(timer_queue, TimerProcessorConfig::default())
    }

    /// Start the processor (spawns background tasks)
    pub async fn start<F>(self: Arc<Self>, executor: F) -> OrcherResult<()>
    where
        F: Fn(
                TimerTask,
            )
                -> std::pin::Pin<Box<dyn std::future::Future<Output = OrcherResult<()>> + Send>>
            + Send
            + Sync
            + 'static,
    {
        let executor = Arc::new(executor);

        info!("Starting timer processor");

        // Spawn processing loop
        let processor = self.clone();
        let exec = executor.clone();
        let processing = self.loops.spawn("timer processing", async move {
            processor.run_processing_loop(exec).await;
        });
        *self.processing.lock().unwrap_or_else(|e| e.into_inner()) = Some(processing);

        // Spawn cleanup loop
        let processor = self.clone();
        self.loops.spawn("timer cleanup", async move {
            processor.run_cleanup_loop().await;
        });

        Ok(())
    }

    /// Signal shutdown
    pub async fn shutdown(&self) {
        info!("Shutting down timer processor");
        self.loops.stop();
        *self.shutdown.lock().await = true;
    }

    /// Stop, and wait up to `within` for the processing loop to end: timers
    /// already firing finish, and timers claimed but not yet fired are put
    /// back, due as they were, for another engine to fire at once.
    pub async fn stop(&self, within: Duration) {
        self.shutdown().await;
        self.wake.notify_waiters();
        let processing = self
            .processing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(processing) = processing {
            if tokio::time::timeout(within, processing).await.is_err() {
                warn!(
                    within_ms = within.as_millis() as u64,
                    "Timer processing did not end in time; its claimed timers wait for the stuck-timer sweep"
                );
            }
        }
    }

    /// The processor's loops, to ask whether they still run.
    pub fn loops(&self) -> &Loops {
        &self.loops
    }

    /// Get current metrics
    pub async fn get_metrics(&self) -> TimerMetrics {
        self.metrics.lock().await.clone()
    }

    /// Main processing loop
    async fn run_processing_loop<F>(self: Arc<Self>, executor: Arc<F>)
    where
        F: Fn(
                TimerTask,
            )
                -> std::pin::Pin<Box<dyn std::future::Future<Output = OrcherResult<()>> + Send>>
            + Send
            + Sync
            + 'static,
    {
        loop {
            if *self.shutdown.lock().await {
                info!("Processing loop received shutdown signal");
                break;
            }

            // Claim expired timers
            // TODO: Pass organization_id from context when multi-tenant mode is enabled
            let timers = match self
                .timer_queue
                .claim_expired_tasks(None, self.config.batch_size)
                .await
            {
                Ok(timers) => timers,
                Err(e) => {
                    if !orcher_storage::sharding::database_health::failed_because_down(
                        &e.to_string(),
                    ) {
                        error!("Failed to claim expired timers: {}", e);
                    }
                    sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };

            if !timers.is_empty() {
                debug!(count = timers.len(), "Processing expired timers");

                // Fire the batch's timers concurrently, a few at a time. Each
                // is its own workflow's (or another timer of the same one,
                // which its journal lock orders), so nothing here depends on
                // the order they fire in.
                let this = &self;
                // Timers claimed here but not fired because the processor
                // is stopping: put back below, not left for the sweep.
                let unfired = std::sync::Mutex::new(Vec::new());
                let unfired_ref = &unfired;
                futures::stream::iter(timers)
                    .for_each_concurrent(self.config.concurrency.max(1), |timer| {
                        let executor = executor.clone();
                        async move {
                            if *this.shutdown.lock().await {
                                unfired_ref
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .push((timer.task_id, timer.attempt_count));
                                return;
                            }
                            if let Err(e) = this.execute_timer(&timer, executor).await {
                                error!(
                                    timer_id = %timer.task_id,
                                    workflow_id = %timer.workflow_id,
                                    error = %e,
                                    "Timer execution failed"
                                );
                            }
                        }
                    })
                    .await;
                let unfired = unfired.into_inner().unwrap_or_else(|e| e.into_inner());
                if !unfired.is_empty() {
                    match self.timer_queue.put_back(&unfired).await {
                        Ok(put_back) => info!(put_back, "Put back timers claimed and not fired"),
                        Err(e) => warn!(
                            error = %e,
                            "Failed to put back unfired timers; the stuck-timer sweep will"
                        ),
                    }
                }

                // After processing, immediately check for more expired timers
                continue;
            }

            // No expired timers, calculate sleep duration
            let sleep_duration = match self.calculate_sleep_duration().await {
                Ok(duration) => duration,
                Err(e) => {
                    // Counted where it failed, when a database does not answer.
                    if !orcher_storage::sharding::database_health::failed_because_down(
                        &e.to_string(),
                    ) {
                        error!("Failed to calculate sleep duration: {}", e);
                    }
                    self.config.max_sleep_duration
                }
            };

            debug!(
                sleep_secs = sleep_duration.as_secs(),
                "Sleeping until next timer"
            );

            // Sleep until the next timer is due, a timer is scheduled, or we
            // are told to stop.
            //
            // Waiting out the full interval is what made `sleep(1s)` take 30
            // seconds: `calculate_sleep_duration` returns the maximum when the
            // queue is empty, and a timer created a moment later was not
            // noticed until that sleep expired. Nothing signalled the loop, so
            // the delay was the sleep bound rather than the timer's duration.
            tokio::select! {
                _ = self.wake.notified() => {
                    debug!("Woken by a newly scheduled timer");
                }
                _ = sleep(sleep_duration) => {}
                _ = async {
                    loop {
                        if *self.shutdown.lock().await {
                            break;
                        }
                        sleep(Duration::from_millis(100)).await;
                    }
                } => {}
            }
        }
    }

    /// Calculate optimal sleep duration based on next timer
    async fn calculate_sleep_duration(&self) -> OrcherResult<Duration> {
        // TODO: Pass organization_id from context when multi-tenant mode is enabled
        let next_fire = self.timer_queue.get_next_fire_time(None).await?;

        let sleep_duration = match next_fire {
            Some(fire_time) => {
                let now = Timestamptz::now();
                let millis_until_fire = if fire_time > now {
                    (fire_time - now).as_millis()
                } else {
                    // Timer already expired, check immediately
                    0
                };

                sleep_for_next_fire(
                    millis_until_fire,
                    self.config.min_sleep_duration,
                    self.config.max_sleep_duration,
                )
            }
            None => {
                // No pending timers, use max sleep
                self.config.max_sleep_duration
            }
        };

        Ok(sleep_duration)
    }

    /// Execute a single timer
    async fn execute_timer<F>(&self, timer: &TimerTask, executor: Arc<F>) -> OrcherResult<()>
    where
        F: Fn(
                TimerTask,
            )
                -> std::pin::Pin<Box<dyn std::future::Future<Output = OrcherResult<()>> + Send>>
            + Send
            + Sync
            + 'static,
    {
        debug!(
            timer_id = %timer.task_id,
            timer_type = %timer.task_type,
            attempt = timer.attempt_count,
            fire_at = %timer.fire_at,
            "Executing timer"
        );

        // Execute the timer using the provided executor
        let result = executor(timer.clone()).await;

        match result {
            Ok(()) => {
                // Mark as completed
                if let Err(e) = self.timer_queue.mark_completed(timer.task_id).await {
                    error!(
                        timer_id = %timer.task_id,
                        error = %e,
                        "Failed to mark timer as completed"
                    );
                    return Err(e);
                }

                // Update metrics
                let mut metrics = self.metrics.lock().await;
                metrics.timers_fired += 1;

                debug!(timer_id = %timer.task_id, "Timer executed successfully");
                Ok(())
            }
            Err(e) => {
                // Back in the queue, due again after a backoff. A timer is not
                // given up on: its workflow is parked on it.
                if let Err(mark_err) = self
                    .timer_queue
                    .mark_failed(timer.task_id, timer.attempt_count, e.to_string())
                    .await
                {
                    error!(
                        timer_id = %timer.task_id,
                        error = %mark_err,
                        "Failed to put the timer back; the stuck-timer sweep will"
                    );
                    return Err(mark_err);
                }
                self.metrics.lock().await.timers_failed += 1;
                Err(e)
            }
        }
    }

    /// Cleanup loop for stuck timers
    async fn run_cleanup_loop(self: Arc<Self>) {
        let mut last_cleanup = std::time::Instant::now();

        loop {
            sleep(Duration::from_secs(10)).await; // Check every 10 seconds

            if *self.shutdown.lock().await {
                info!("Cleanup loop received shutdown signal");
                break;
            }

            if last_cleanup.elapsed() < self.config.cleanup_interval {
                continue;
            }

            last_cleanup = std::time::Instant::now();

            match self
                .timer_queue
                .cleanup_stuck_tasks(self.config.stuck_threshold_secs)
                .await
            {
                Ok(recovered_count) => {
                    if recovered_count > 0 {
                        let mut metrics = self.metrics.lock().await;
                        metrics.stuck_recovered += recovered_count as u64;

                        warn!(recovered = recovered_count, "Recovered stuck timers");
                    }
                }
                Err(e) => {
                    // Counted where it failed, when a database does not answer.
                    if !orcher_storage::sharding::database_health::failed_because_down(
                        &e.to_string(),
                    ) {
                        error!("Failed to cleanup stuck timers: {}", e);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn sub_second_wait_is_kept_not_truncated() {
        // The bug: 900ms truncated to 0s, clamped up to the 10ms floor, and the
        // loop re-queried the database ~90 times before the timer came due.
        let d = sleep_for_next_fire(900, Duration::from_millis(10), Duration::from_secs(1));
        assert_eq!(d, Duration::from_millis(900));
    }

    #[test]
    fn fractional_second_keeps_its_remainder() {
        let d = sleep_for_next_fire(1_500, Duration::from_millis(10), Duration::from_secs(30));
        assert_eq!(d, Duration::from_millis(1_500));
    }

    #[test]
    fn never_sleeps_below_the_floor() {
        let d = sleep_for_next_fire(1, Duration::from_millis(10), Duration::from_secs(1));
        assert_eq!(d, Duration::from_millis(10));
    }

    #[test]
    fn never_sleeps_past_the_backstop() {
        let d = sleep_for_next_fire(60_000, Duration::from_millis(10), Duration::from_secs(1));
        assert_eq!(d, Duration::from_secs(1));
    }

    #[test]
    fn an_overdue_timer_waits_only_the_floor() {
        let d = sleep_for_next_fire(-5_000, Duration::from_millis(10), Duration::from_secs(1));
        assert_eq!(d, Duration::from_millis(10));
    }

    use super::*;

    /// The processor's loops are watched from the moment it starts, and once
    /// it is asked to stop their ending is not a failure.
    #[tokio::test]
    async fn its_loops_are_watched_once_started() {
        let pool = Arc::new(
            sqlx::postgres::PgPoolOptions::new()
                .acquire_timeout(Duration::from_millis(200))
                .connect_lazy("postgresql://orcher@127.0.0.1:1/orcher")
                .unwrap(),
        );
        let timers = Arc::new(
            orcher_storage::repositories::domains::coordination::TimerRepository::new(pool),
        );
        let processor = Arc::new(TimerProcessor::with_defaults(TimerQueue::new(timers)));
        assert!(!processor.loops().started());
        processor
            .clone()
            .start(|_| Box::pin(async { Ok(()) }))
            .await
            .expect("start");
        assert!(processor.loops().started());
        assert!(processor.loops().exited().is_empty());
        processor.shutdown().await;
        assert!(processor.loops().stopping());
    }
    use sqlx::PgPool;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn create_test_pool() -> PgPool {
        let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        PgPool::connect(&url)
            .await
            .expect("connect to the test database")
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_processor_creation() {
        let pool = Arc::new(create_test_pool().await);
        let timer_repo = Arc::new(
            orcher_storage::repositories::domains::coordination::TimerRepository::new(pool.clone()),
        );
        let timer_queue = TimerQueue::new(timer_repo);
        let processor = TimerProcessor::with_defaults(timer_queue);

        let metrics = processor.get_metrics().await;
        assert_eq!(metrics.timers_fired, 0);
        assert_eq!(metrics.timers_failed, 0);
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_sleep_duration_calculation() {
        let pool = Arc::new(create_test_pool().await);
        let timer_repo = Arc::new(
            orcher_storage::repositories::domains::coordination::TimerRepository::new(pool.clone()),
        );
        let timer_queue = TimerQueue::new(timer_repo);
        let processor = TimerProcessor::with_defaults(timer_queue);

        // No timers should return max sleep
        let duration = processor.calculate_sleep_duration().await.unwrap();
        assert_eq!(duration, processor.config.max_sleep_duration);
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_timer_execution() {
        let pool = Arc::new(create_test_pool().await);
        let timer_repo = Arc::new(
            orcher_storage::repositories::domains::coordination::TimerRepository::new(pool.clone()),
        );
        let timer_queue = TimerQueue::new(timer_repo);
        let processor = Arc::new(TimerProcessor::with_defaults(timer_queue));

        let execution_count = Arc::new(AtomicUsize::new(0));
        let exec_count = execution_count.clone();

        // Simple executor that counts executions
        let executor = move |_timer: TimerTask| {
            let count = exec_count.clone();
            Box::pin(async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
                as std::pin::Pin<Box<dyn std::future::Future<Output = OrcherResult<()>> + Send>>
        };

        let processor_clone = Arc::clone(&processor);
        processor.start(executor).await.unwrap();

        // Give it time to process
        sleep(Duration::from_millis(100)).await;

        processor_clone.shutdown().await;
    }
}
