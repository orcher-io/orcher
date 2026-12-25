//! Sync-match dispatch metrics: tasks handed straight to a waiting poller,
//! the waiters themselves, and continuations held for the worker that keeps
//! their run's journal (affinity).

use metrics::{counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram};
use std::time::Duration;
use tracing::debug;

pub mod names {
    pub const SYNC_MATCH_TOTAL: &str = "orcher_sync_match_total";
    pub const SYNC_MATCH_SUCCESS_TOTAL: &str = "orcher_sync_match_success_total";
    pub const SYNC_MATCH_MISS_TOTAL: &str = "orcher_sync_match_miss_total";
    pub const AFFINITY_ROUTE_TOTAL: &str = "orcher_affinity_route_total";
    pub const AFFINITY_ROUTE_SUCCESS_TOTAL: &str = "orcher_affinity_route_success_total";
    pub const AFFINITY_ROUTE_MISS_TOTAL: &str = "orcher_affinity_route_miss_total";
    pub const DISPATCH_LATENCY_SECONDS: &str = "orcher_dispatch_latency_seconds";
    pub const WAITER_WAIT_DURATION_SECONDS: &str = "orcher_waiter_wait_duration_seconds";
    pub const WAITER_REGISTERED_TOTAL: &str = "orcher_waiter_registered_total";
    pub const WAITER_SERVED_TOTAL: &str = "orcher_waiter_served_total";
    pub const WAITER_EXPIRED_TOTAL: &str = "orcher_waiter_expired_total";
    pub const WAITER_REJECTED_TOTAL: &str = "orcher_waiter_rejected_total";
    pub const WAITER_DISPATCH_FAILURE_TOTAL: &str = "orcher_waiter_dispatch_failure_total";
    pub const WAITER_QUEUE_DEPTH: &str = "orcher_waiter_queue_depth";
    /// Which path actually delivered a task to a polling worker.
    /// `path` label ∈ {sync_match, claimed, legacy_claimed}.
    pub const POLL_SERVED_TOTAL: &str = "orcher_poll_served_total";
}

/// Register metric descriptions. Call once at startup.
pub fn describe_sync_match_metrics() {
    describe_counter!(
        names::SYNC_MATCH_TOTAL,
        "Tasks offered to a waiting poller (sync-match attempts)"
    );
    describe_counter!(
        names::SYNC_MATCH_SUCCESS_TOTAL,
        "Tasks handed straight to a waiting poller"
    );
    describe_counter!(
        names::SYNC_MATCH_MISS_TOTAL,
        "Tasks with no poller waiting, left for a poller to claim"
    );
    describe_counter!(
        names::AFFINITY_ROUTE_TOTAL,
        "Continuations held for the worker that keeps their run's journal, when taken"
    );
    describe_counter!(
        names::AFFINITY_ROUTE_SUCCESS_TOTAL,
        "Held continuations taken by the worker they were held for"
    );
    describe_counter!(
        names::AFFINITY_ROUTE_MISS_TOTAL,
        "Held continuations taken by another worker after the hold passed"
    );
    describe_histogram!(
        names::DISPATCH_LATENCY_SECONDS,
        "Time to hand work to a worker, labelled by outcome (matched|affinity_matched)"
    );
    describe_histogram!(
        names::WAITER_WAIT_DURATION_SECONDS,
        "Time a waiter waited, labelled by outcome (served|expired)"
    );
    describe_counter!(
        names::WAITER_REGISTERED_TOTAL,
        "Polls registered as waiters"
    );
    describe_counter!(names::WAITER_SERVED_TOTAL, "Waiters that were handed work");
    describe_counter!(
        names::WAITER_EXPIRED_TOTAL,
        "Waiters whose wait ended without work"
    );
    describe_counter!(
        names::WAITER_REJECTED_TOTAL,
        "Polls refused as waiters because their queue was full"
    );
    describe_counter!(
        names::WAITER_DISPATCH_FAILURE_TOTAL,
        "Hand-offs that failed because the waiter had gone"
    );
    describe_gauge!(names::WAITER_QUEUE_DEPTH, "Waiters registered per queue");
    describe_counter!(
        names::POLL_SERVED_TOTAL,
        "Tasks delivered to polling workers, labelled by delivery path (sync_match|claimed|legacy_claimed)"
    );
}

// ============================================================================
// Sync-match dispatch
// ============================================================================

pub fn record_sync_match_attempt(task_queue: &str, namespace: &str) {
    counter!(
        names::SYNC_MATCH_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);
}

pub fn record_sync_match_success(task_queue: &str, namespace: &str, latency: Duration) {
    counter!(
        names::SYNC_MATCH_SUCCESS_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);

    histogram!(
        names::DISPATCH_LATENCY_SECONDS,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string(),
        "outcome" => "matched"
    )
    .record(latency.as_secs_f64());

    debug!(
        task_queue = %task_queue,
        namespace = %namespace,
        latency_us = latency.as_micros(),
        "Sync-match success"
    );
}

pub fn record_sync_match_miss(task_queue: &str, namespace: &str) {
    counter!(
        names::SYNC_MATCH_MISS_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);
}

/// Record which path delivered a task to a polling worker.
///
/// `path` is one of `sync_match` (delivered directly to a parked waiter),
/// `claimed` (served by the PostgreSQL poll/claim path), or `legacy_claimed`
/// (served by the legacy coordinator poll). The ratio makes it observable
/// whether the sync-match fast path is actually engaging.
pub fn record_poll_served(path: &str, task_queue: &str, namespace: &str) {
    counter!(
        names::POLL_SERVED_TOTAL,
        "path" => path.to_string(),
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);
}

// ============================================================================
// Affinity: continuations held for the worker keeping the run's journal
// ============================================================================

pub fn record_affinity_attempt(task_queue: &str, namespace: &str) {
    counter!(
        names::AFFINITY_ROUTE_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);
}

/// The holder took the continuation, `latency` after it was queued.
pub fn record_affinity_success(task_queue: &str, namespace: &str, latency: Duration) {
    counter!(
        names::AFFINITY_ROUTE_SUCCESS_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);

    histogram!(
        names::DISPATCH_LATENCY_SECONDS,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string(),
        "outcome" => "affinity_matched"
    )
    .record(latency.as_secs_f64());
}

pub fn record_affinity_miss(task_queue: &str, namespace: &str) {
    counter!(
        names::AFFINITY_ROUTE_MISS_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);
}

// ============================================================================
// Waiters
// ============================================================================

pub fn track_waiter_registered(task_queue: &str, namespace: &str) {
    counter!(
        names::WAITER_REGISTERED_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);
}

pub fn track_waiter_served(task_queue: &str, namespace: &str, wait_duration: Duration) {
    counter!(
        names::WAITER_SERVED_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);

    histogram!(
        names::WAITER_WAIT_DURATION_SECONDS,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string(),
        "outcome" => "served"
    )
    .record(wait_duration.as_secs_f64());
}

pub fn track_waiter_expired(task_queue: &str, namespace: &str, wait_duration: Duration) {
    counter!(
        names::WAITER_EXPIRED_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);

    histogram!(
        names::WAITER_WAIT_DURATION_SECONDS,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string(),
        "outcome" => "expired"
    )
    .record(wait_duration.as_secs_f64());
}

pub fn track_waiter_rejected(task_queue: &str, namespace: &str) {
    counter!(
        names::WAITER_REJECTED_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);
}

pub fn track_waiter_dispatch_failure(task_queue: &str, namespace: &str) {
    counter!(
        names::WAITER_DISPATCH_FAILURE_TOTAL,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .increment(1);
}

pub fn update_waiter_queue_depth(task_queue: &str, namespace: &str, depth: usize) {
    gauge!(
        names::WAITER_QUEUE_DEPTH,
        "task_queue" => task_queue.to_string(),
        "namespace" => namespace.to_string()
    )
    .set(depth as f64);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::testing::Recorded;

    #[test]
    fn a_match_and_a_miss_are_counted_per_queue() {
        let recorded = Recorded::capture(|| {
            record_sync_match_attempt("q", "ns");
            record_sync_match_success("q", "ns", Duration::from_micros(40));
            record_sync_match_attempt("q", "ns");
            record_sync_match_miss("q", "ns");
        });
        assert_eq!(recorded.counter(names::SYNC_MATCH_TOTAL), 2);
        assert_eq!(recorded.counter(names::SYNC_MATCH_SUCCESS_TOTAL), 1);
        assert_eq!(recorded.counter(names::SYNC_MATCH_MISS_TOTAL), 1);
        assert_eq!(recorded.histogram_count(names::DISPATCH_LATENCY_SECONDS), 1);
        assert_eq!(
            recorded.label(names::SYNC_MATCH_TOTAL, "task_queue"),
            Some("q".into())
        );
    }

    #[test]
    fn affinity_counts_the_holder_and_the_others_apart() {
        let recorded = Recorded::capture(|| {
            record_affinity_attempt("q", "ns");
            record_affinity_success("q", "ns", Duration::from_millis(2));
            record_affinity_attempt("q", "ns");
            record_affinity_miss("q", "ns");
        });
        assert_eq!(recorded.counter(names::AFFINITY_ROUTE_TOTAL), 2);
        assert_eq!(recorded.counter(names::AFFINITY_ROUTE_SUCCESS_TOTAL), 1);
        assert_eq!(recorded.counter(names::AFFINITY_ROUTE_MISS_TOTAL), 1);
    }

    #[test]
    fn waiter_metrics_record_counts_waits_and_depth() {
        let recorded = Recorded::capture(|| {
            track_waiter_registered("q", "ns");
            track_waiter_served("q", "ns", Duration::from_millis(5));
            track_waiter_expired("q", "ns", Duration::from_secs(1));
            track_waiter_rejected("q", "ns");
            track_waiter_dispatch_failure("q", "ns");
            update_waiter_queue_depth("q", "ns", 3);
        });
        assert_eq!(recorded.counter(names::WAITER_REGISTERED_TOTAL), 1);
        assert_eq!(recorded.counter(names::WAITER_SERVED_TOTAL), 1);
        assert_eq!(recorded.counter(names::WAITER_EXPIRED_TOTAL), 1);
        assert_eq!(recorded.counter(names::WAITER_REJECTED_TOTAL), 1);
        assert_eq!(recorded.counter(names::WAITER_DISPATCH_FAILURE_TOTAL), 1);
        assert_eq!(
            recorded.histogram_count(names::WAITER_WAIT_DURATION_SECONDS),
            2
        );
        assert_eq!(recorded.gauge(names::WAITER_QUEUE_DEPTH), Some(3.0));
    }

    #[test]
    fn describing_the_metrics_does_not_panic() {
        describe_sync_match_metrics();
    }
}
