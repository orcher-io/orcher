//! Polling performance metrics (latency, claim timing, capacity).

use metrics::{counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram};
use std::future::Future;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

pub mod names {
    pub const POLL_DURATION_SECONDS: &str = "orcher_poll_duration_seconds";
    pub const POLL_TOTAL: &str = "orcher_poll_total";
    pub const POLL_SUCCESS_TOTAL: &str = "orcher_poll_success_total";
    pub const POLL_TIMEOUT_TOTAL: &str = "orcher_poll_timeout_total";
    pub const POLL_ERROR_TOTAL: &str = "orcher_poll_error_total";
    pub const CLAIM_DURATION_SECONDS: &str = "orcher_claim_duration_seconds";
    pub const POLL_QUEUE_DEPTH: &str = "orcher_poll_queue_depth";
    pub const BATCH_CLAIM_SIZE: &str = "orcher_batch_claim_size";
    pub const BATCH_CLAIM_SUCCESS_RATIO: &str = "orcher_batch_claim_success_ratio";
    /// How long a workflow activation waited for a worker: from when its run
    /// became ready for it (submitted, came due, or released for its next
    /// activation) to when it was handed out.
    pub const SCHEDULE_TO_START_SECONDS: &str = "orcher_schedule_to_start_seconds";
    /// How long a task attempt waited for a worker: from when it became due
    /// (scheduled, or its retry's backoff ended) to when it was handed out.
    pub const TASK_SCHEDULE_TO_START_SECONDS: &str = "orcher_task_schedule_to_start_seconds";
    pub const WORKER_TASK_PERMITS_AVAILABLE: &str = "orcher_worker_task_permits_available";
    pub const WORKER_TASK_PERMITS_USED: &str = "orcher_worker_task_permits_used";
    pub const WORKER_TASK_PERMITS_TOTAL: &str = "orcher_worker_task_permits_total";
}

/// How work reached the worker: a poll it sent, or its worker session's
/// stream, which claims with the poll's own code. The `transport` label on
/// poll and schedule-to-start metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Poll,
    Stream,
}

impl Transport {
    pub fn as_str(self) -> &'static str {
        match self {
            Transport::Poll => "poll",
            Transport::Stream => "stream",
        }
    }

    /// The transport of the work being claimed now: [`Transport::Stream`]
    /// inside [`over_stream`], otherwise [`Transport::Poll`].
    pub fn current() -> Self {
        TRANSPORT.try_with(|t| *t).unwrap_or(Transport::Poll)
    }
}

tokio::task_local! {
    static TRANSPORT: Transport;
}

/// Run `f`, a claim a worker session makes for its stream, so the metrics it
/// records are labelled `transport="stream"`.
pub async fn over_stream<F: Future>(f: F) -> F::Output {
    TRANSPORT.scope(Transport::Stream, f).await
}

/// Run `f` with the transport `transport`: for work a request goes on with
/// on a task of its own, which would otherwise be labelled a poll's.
pub async fn over<F: Future>(transport: Transport, f: F) -> F::Output {
    TRANSPORT.scope(transport, f).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollOutcome {
    Success,
    Timeout,
    Error,
}

impl PollOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            PollOutcome::Success => "success",
            PollOutcome::Timeout => "timeout",
            PollOutcome::Error => "error",
        }
    }
}

/// Register metric descriptions. Call once at startup.
pub fn describe_polling_metrics() {
    describe_histogram!(
        names::POLL_DURATION_SECONDS,
        "End-to-end poll request duration in seconds"
    );
    describe_counter!(names::POLL_TOTAL, "Total number of poll requests");
    describe_counter!(
        names::POLL_SUCCESS_TOTAL,
        "Number of polls that returned work successfully"
    );
    describe_counter!(
        names::POLL_TIMEOUT_TOTAL,
        "Number of polls that timed out waiting for work"
    );
    describe_counter!(
        names::POLL_ERROR_TOTAL,
        "Number of polls that failed with an error"
    );
    describe_histogram!(
        names::CLAIM_DURATION_SECONDS,
        "PostgreSQL claim operation latency in seconds"
    );
    describe_gauge!(
        names::POLL_QUEUE_DEPTH,
        "Current number of pending/active polls per queue"
    );
    describe_histogram!(
        names::BATCH_CLAIM_SIZE,
        "Number of execution IDs in batch claim operations"
    );
    describe_gauge!(
        names::BATCH_CLAIM_SUCCESS_RATIO,
        "Ratio of successful claims in batch operations"
    );
    describe_histogram!(
        names::SCHEDULE_TO_START_SECONDS,
        "How long a workflow activation waited for a worker, from when its run became ready for it"
    );
    describe_histogram!(
        names::TASK_SCHEDULE_TO_START_SECONDS,
        "How long a task attempt waited for a worker, from when it became due"
    );
    describe_gauge!(
        names::WORKER_TASK_PERMITS_AVAILABLE,
        "Available worker task permits (remaining capacity)"
    );
    describe_gauge!(
        names::WORKER_TASK_PERMITS_USED,
        "Used worker task permits (current load)"
    );
    describe_gauge!(
        names::WORKER_TASK_PERMITS_TOTAL,
        "Total worker task permits capacity"
    );
}

pub fn record_poll_latency(
    task_queue: &str,
    namespace: &str,
    duration: Duration,
    outcome: PollOutcome,
) {
    let transport = Transport::current().as_str();
    histogram!(
        names::POLL_DURATION_SECONDS,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string(),
        "outcome" => outcome.as_str().to_string(),
        "transport" => transport
    )
    .record(duration.as_secs_f64());

    counter!(
        names::POLL_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string(),
        "transport" => transport
    )
    .increment(1);

    match outcome {
        PollOutcome::Success => {
            counter!(
                names::POLL_SUCCESS_TOTAL,
                "task_queue" => task_queue.to_string(),
                "namespace" => namespace.to_string()
            )
            .increment(1);
        }
        PollOutcome::Timeout => {
            counter!(
                names::POLL_TIMEOUT_TOTAL,
                "task_queue" => task_queue.to_string(),
                "namespace" => namespace.to_string()
            )
            .increment(1);
        }
        PollOutcome::Error => {
            counter!(
                names::POLL_ERROR_TOTAL,
                "task_queue" => task_queue.to_string(),
                "namespace" => namespace.to_string()
            )
            .increment(1);
        }
    }

    // Log slow polls
    if duration.as_secs() > 5 {
        warn!(
            task_queue = %task_queue,
            namespace = %namespace,
            duration_secs = duration.as_secs_f64(),
            outcome = outcome.as_str(),
            "Slow poll detected"
        );
    }
}

pub fn record_claim_latency(task_queue: &str, duration: Duration, success: bool) {
    histogram!(
        names::CLAIM_DURATION_SECONDS,
        "task_queue" => task_queue.to_string(),
        "success" => success.to_string()
    )
    .record(duration.as_secs_f64());
}

/// One more poll waiting on the queue.
pub fn increment_poll_queue_depth(task_queue: &str, namespace: &str) {
    gauge!(
        names::POLL_QUEUE_DEPTH,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1.0);
}

/// One poll fewer waiting on the queue.
pub fn decrement_poll_queue_depth(task_queue: &str, namespace: &str) {
    gauge!(
        names::POLL_QUEUE_DEPTH,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .decrement(1.0);
}

pub fn record_batch_claim(task_queue: &str, requested: usize, claimed: usize) {
    histogram!(
        names::BATCH_CLAIM_SIZE,
        "task_queue" => task_queue.to_string()
    )
    .record(requested as f64);

    let success_ratio = if requested > 0 {
        claimed as f64 / requested as f64
    } else {
        1.0
    };

    gauge!(
        names::BATCH_CLAIM_SUCCESS_RATIO,
        "task_queue" => task_queue.to_string()
    )
    .set(success_ratio);

    // Fewer ready runs than a batch asks for is the normal case whenever the
    // queue is not backed up, so this is no warning: it was logged thousands
    // of times a minute by engines with nothing wrong. The gauge above is
    // there to watch.
    if success_ratio < 0.5 && requested > 0 {
        debug!(
            task_queue = %task_queue,
            requested = requested,
            claimed = claimed,
            success_ratio = %format!("{:.2}", success_ratio),
            "Low batch claim success ratio"
        );
    }
}

/// How long a workflow activation waited for a worker, from when its run
/// became ready for it to when it was handed out
/// ([`names::SCHEDULE_TO_START_SECONDS`]).
pub fn record_schedule_to_start_latency(
    task_queue: &str,
    namespace: &str,
    latency: std::time::Duration,
) {
    histogram!(
        names::SCHEDULE_TO_START_SECONDS,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string(),
        "transport" => Transport::current().as_str()
    )
    .record(latency.as_secs_f64());
}

/// How long a task attempt waited for a worker, from when it became due to
/// when it was handed out ([`names::TASK_SCHEDULE_TO_START_SECONDS`]).
pub fn record_task_schedule_to_start_latency(
    task_queue: &str,
    namespace: &str,
    latency: std::time::Duration,
) {
    histogram!(
        names::TASK_SCHEDULE_TO_START_SECONDS,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string(),
        "transport" => Transport::current().as_str()
    )
    .record(latency.as_secs_f64());
}

pub fn update_worker_capacity(
    task_queue: &str,
    namespace: &str,
    worker_id: &str,
    available: usize,
    used: usize,
    total: usize,
) {
    gauge!(
        names::WORKER_TASK_PERMITS_AVAILABLE,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string(),
        "worker_id" => worker_id.to_string()
    )
    .set(available as f64);
    gauge!(
        names::WORKER_TASK_PERMITS_USED,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string(),
        "worker_id" => worker_id.to_string()
    )
    .set(used as f64);
    gauge!(
        names::WORKER_TASK_PERMITS_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string(),
        "worker_id" => worker_id.to_string()
    )
    .set(total as f64);
}

/// Wraps a poll future with automatic timing and outcome recording.
pub async fn track_poll_operation<F, T, E>(
    task_queue: &str,
    namespace: &str,
    f: F,
) -> Result<Option<T>, E>
where
    F: Future<Output = Result<Option<T>, E>>,
{
    let start = Instant::now();

    // Track that a poll is in progress
    increment_poll_queue_depth(task_queue, namespace);

    let result = f.await;
    let duration = start.elapsed();

    // Track poll completion
    decrement_poll_queue_depth(task_queue, namespace);

    // Determine outcome and record metrics
    let outcome = match &result {
        Ok(Some(_)) => PollOutcome::Success,
        Ok(None) => PollOutcome::Timeout,
        Err(_) => PollOutcome::Error,
    };

    record_poll_latency(task_queue, namespace, duration, outcome);

    result
}

/// RAII guard that records poll duration and outcome on drop.
pub struct PollDurationGuard {
    task_queue: String,
    namespace: String,
    start: Instant,
    outcome: Option<PollOutcome>,
}

impl PollDurationGuard {
    pub fn new(task_queue: &str, namespace: &str) -> Self {
        increment_poll_queue_depth(task_queue, namespace);

        Self {
            task_queue: task_queue.to_string(),
            namespace: namespace.to_string(),
            start: Instant::now(),
            outcome: None,
        }
    }

    pub fn set_outcome(&mut self, outcome: PollOutcome) {
        self.outcome = Some(outcome);
    }

    pub fn success(&mut self) {
        self.outcome = Some(PollOutcome::Success);
    }

    pub fn timeout(&mut self) {
        self.outcome = Some(PollOutcome::Timeout);
    }

    pub fn error(&mut self) {
        self.outcome = Some(PollOutcome::Error);
    }

    pub fn elapsed(&self) -> Duration {
        self.start.elapsed()
    }
}

impl Drop for PollDurationGuard {
    fn drop(&mut self) {
        let duration = self.start.elapsed();
        let outcome = self.outcome.unwrap_or(PollOutcome::Error);

        decrement_poll_queue_depth(&self.task_queue, &self.namespace);
        record_poll_latency(&self.task_queue, &self.namespace, duration, outcome);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::testing::Recorded;

    #[test]
    fn a_finished_poll_leaves_the_queue_depth_where_it_was() {
        let recorded = Recorded::capture(|| {
            let outer = PollDurationGuard::new("q", "ns");
            {
                let mut inner = PollDurationGuard::new("q", "ns");
                inner.success();
            }
            drop(outer);
        });
        // Two polls came and went: the depth is back to none, not -1.
        assert_eq!(recorded.gauge(names::POLL_QUEUE_DEPTH), Some(0.0));
        assert_eq!(recorded.counter(names::POLL_TOTAL), 2);
        assert_eq!(recorded.counter(names::POLL_SUCCESS_TOTAL), 1);
    }

    #[test]
    fn claims_record_their_latency_and_batch_size() {
        let recorded = Recorded::capture(|| {
            record_claim_latency("q", Duration::from_millis(3), true);
            record_batch_claim("q", 10, 4);
        });
        assert_eq!(recorded.histogram_count(names::CLAIM_DURATION_SECONDS), 1);
        assert_eq!(recorded.histogram_count(names::BATCH_CLAIM_SIZE), 1);
        assert_eq!(recorded.gauge(names::BATCH_CLAIM_SUCCESS_RATIO), Some(0.4));
    }

    #[test]
    fn test_poll_outcome_as_str() {
        assert_eq!(PollOutcome::Success.as_str(), "success");
        assert_eq!(PollOutcome::Timeout.as_str(), "timeout");
        assert_eq!(PollOutcome::Error.as_str(), "error");
    }

    #[test]
    fn work_claimed_over_a_stream_is_labelled_stream() {
        let polled = Recorded::capture(|| {
            record_task_schedule_to_start_latency("q", "default", Duration::from_millis(5))
        });
        assert_eq!(
            polled
                .label(names::TASK_SCHEDULE_TO_START_SECONDS, "transport")
                .as_deref(),
            Some("poll")
        );
        let streamed = Recorded::capture_async(over_stream(async {
            record_schedule_to_start_latency("q", "default", Duration::from_millis(5));
            record_poll_latency(
                "q",
                "default",
                Duration::from_millis(5),
                PollOutcome::Success,
            );
        }));
        for name in [names::SCHEDULE_TO_START_SECONDS, names::POLL_TOTAL] {
            assert_eq!(
                streamed.label(name, "transport").as_deref(),
                Some("stream"),
                "{name}"
            );
        }
    }

    #[test]
    fn test_describe_polling_metrics() {
        // Should not panic
        describe_polling_metrics();
    }

    #[test]
    fn test_record_poll_latency() {
        // Should not panic
        record_poll_latency(
            "test-queue",
            "test-ns",
            Duration::from_millis(100),
            PollOutcome::Success,
        );
    }

    #[test]
    fn test_record_claim_latency() {
        record_claim_latency("test-queue", Duration::from_millis(15), true);
        record_claim_latency("test-queue", Duration::from_millis(150), false);
    }

    #[test]
    fn test_record_batch_claim() {
        record_batch_claim("test-queue", 5, 5);
        record_batch_claim("test-queue", 5, 2);
        record_batch_claim("test-queue", 0, 0);
    }

    #[test]
    fn test_poll_duration_guard() {
        let mut guard = PollDurationGuard::new("test-queue", "test-ns");
        guard.success();
        assert!(guard.elapsed() >= Duration::ZERO);
        // Guard will record metrics on drop
    }

    #[tokio::test]
    async fn test_track_poll_operation_success() {
        let result: Result<Option<String>, &str> =
            track_poll_operation("test-queue", "test-ns", async {
                Ok(Some("work".to_string()))
            })
            .await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_some());
    }

    #[tokio::test]
    async fn test_track_poll_operation_timeout() {
        let result: Result<Option<String>, &str> =
            track_poll_operation("test-queue", "test-ns", async { Ok(None) }).await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_track_poll_operation_error() {
        let result: Result<Option<String>, &str> =
            track_poll_operation("test-queue", "test-ns", async { Err("test error") }).await;

        assert!(result.is_err());
    }
}
