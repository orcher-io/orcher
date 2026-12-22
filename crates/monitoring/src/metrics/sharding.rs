//! Cluster metrics: membership heartbeats, the shards a node holds, and
//! requests relayed to the node owning a shard.

use metrics::{counter, describe_counter, describe_gauge, gauge};

pub mod names {
    pub const OWNED_SHARDS: &str = "orcher_sharding_owned_shards";
    pub const HEARTBEAT_SUCCESS_TOTAL: &str = "orcher_sharding_heartbeat_success_total";
    pub const HEARTBEAT_FAILED_TOTAL: &str = "orcher_sharding_heartbeat_failed_total";
    pub const REGISTRATIONS_TOTAL: &str = "orcher_sharding_registrations_total";
    pub const FORWARDED_REQUESTS_TOTAL: &str = "orcher_forwarded_requests_total";
}

/// Register metric descriptions. Call once at startup.
pub fn describe_sharding_metrics() {
    describe_counter!(
        names::HEARTBEAT_SUCCESS_TOTAL,
        "Cluster membership heartbeats written"
    );
    describe_counter!(
        names::HEARTBEAT_FAILED_TOTAL,
        "Cluster membership heartbeats that failed; peers declare a node dead after three missed"
    );
    describe_counter!(
        names::REGISTRATIONS_TOTAL,
        "Times this node joined the cluster at startup"
    );
    describe_counter!(
        names::FORWARDED_REQUESTS_TOTAL,
        "Requests relayed to the node owning their workflow's shard, labelled by rpc and outcome"
    );
    describe_gauge!(
        names::OWNED_SHARDS,
        "Shards this node holds, after its last shard maintenance"
    );
}

/// A request relayed to the node owning its workflow's shard.
///
/// `outcome` is one of: `forwarded` (the owner answered successfully),
/// `owner_error` (the owner answered with an error status, relayed as is),
/// `unreachable` (the owner could not be reached, so the request was handled
/// here or answered as retryable), `failed` (the relay broke after sending).
pub fn record_forwarded_request(rpc: &'static str, outcome: &'static str) {
    counter!(
        names::FORWARDED_REQUESTS_TOTAL,
        "rpc" => rpc,
        "outcome" => outcome
    )
    .increment(1);
}

pub fn record_heartbeat_success(instance_id: &str) {
    counter!(
        names::HEARTBEAT_SUCCESS_TOTAL,
        "instance_id" => instance_id.to_string()
    )
    .increment(1);
}

pub fn record_heartbeat_failed(instance_id: &str) {
    counter!(
        names::HEARTBEAT_FAILED_TOTAL,
        "instance_id" => instance_id.to_string()
    )
    .increment(1);
}

pub fn record_registration(instance_id: &str) {
    counter!(
        names::REGISTRATIONS_TOTAL,
        "instance_id" => instance_id.to_string()
    )
    .increment(1);
}

pub fn update_owned_shards(instance_id: &str, count: usize) {
    gauge!(
        names::OWNED_SHARDS,
        "instance_id" => instance_id.to_string()
    )
    .set(count as f64);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::testing::Recorded;

    #[test]
    fn heartbeats_registration_and_shards_are_recorded_per_node() {
        let recorded = Recorded::capture(|| {
            record_registration("node-a");
            record_heartbeat_success("node-a");
            record_heartbeat_success("node-a");
            record_heartbeat_failed("node-a");
            update_owned_shards("node-a", 12);
        });
        assert_eq!(recorded.counter(names::REGISTRATIONS_TOTAL), 1);
        assert_eq!(recorded.counter(names::HEARTBEAT_SUCCESS_TOTAL), 2);
        assert_eq!(recorded.counter(names::HEARTBEAT_FAILED_TOTAL), 1);
        assert_eq!(recorded.gauge(names::OWNED_SHARDS), Some(12.0));
        assert_eq!(
            recorded.label(names::OWNED_SHARDS, "instance_id"),
            Some("node-a".into())
        );
    }

    #[test]
    fn a_forwarded_request_is_labelled_by_rpc_and_outcome() {
        let recorded = Recorded::capture(|| {
            record_forwarded_request("PollWorkflowExecution", "forwarded");
        });
        assert_eq!(recorded.counter(names::FORWARDED_REQUESTS_TOTAL), 1);
        assert_eq!(
            recorded.label(names::FORWARDED_REQUESTS_TOTAL, "outcome"),
            Some("forwarded".into())
        );
    }

    #[test]
    fn describing_the_metrics_does_not_panic() {
        describe_sharding_metrics();
    }
}
