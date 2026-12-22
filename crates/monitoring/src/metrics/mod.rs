//! Metric definitions, labels, and helpers for ORCHER monitoring.

pub mod async_writer;
pub mod labels;
pub mod lifecycle;
pub mod names;
pub mod polling;
pub mod sharding;
pub mod storage;
pub mod sync_match;

// Re-export commonly used items for convenience
pub use async_writer::names as async_writer_names;
pub use async_writer::{
    describe_async_writer_metrics, record_async_writer_dropped, record_async_writer_enqueue,
    record_async_writer_error, record_async_writer_flush, update_async_writer_buffer_depth,
    AsyncWriterStats,
};
pub use labels::{
    monitoring as monitoring_labels, operations, scheduler as scheduler_labels,
    security as security_labels, storage as storage_labels, system as system_labels,
    tasks as task_labels, workers, workflows as workflow_labels,
};
pub use names::{
    db_pool as db_pool_names, events as event_names, monitoring as monitoring_names,
    orchestrator as orchestrator_names, queue as queue_names, scheduler as scheduler_names,
    security as security_names, storage as storage_names, system as system_names,
    tasks as task_names, workers as worker_names, workflows as workflow_names,
};
pub use polling::names as polling_names;
pub use polling::{
    describe_polling_metrics, record_batch_claim, record_claim_latency, record_poll_latency,
    record_postgres_fallback, record_push_to_claim_latency, record_redis_pop_latency,
    record_redis_push_latency, record_redis_retry, track_poll_operation, update_poll_queue_depth,
    ClaimGuard, PollDurationGuard, PollOutcome, RedisPopGuard,
};
pub use sharding::names as sharding_names;
pub use sharding::{
    describe_sharding_metrics, record_claim_failed, record_claim_success, record_heartbeat_failed,
    record_heartbeat_success, record_non_owned_request, record_owned_request, record_redirect,
    record_registration, record_shard_gained, record_shard_lookup, record_shard_lost,
    update_owned_shards, update_ownership_rate, update_total_shards, ShardingStats,
};
pub use storage::{
    describe_db_pool_metrics, record_connection_acquisition, record_connection_timeout,
    track_query_duration, track_storage_operation, update_cache_hit_ratio,
    update_connection_metrics, update_connection_pool_size, update_db_health_status,
    update_db_pool_metrics, update_last_health_check, DbPoolMetrics, DbPoolMonitor,
};
pub use sync_match::names as sync_match_names;
pub use sync_match::{
    describe_sync_match_metrics, record_affinity_attempt, record_affinity_miss,
    record_affinity_success, record_dispatch_latency, record_fast_path_success, record_poll_served,
    record_state_cache_eviction, record_state_cache_hit, record_state_cache_miss,
    record_sync_match_attempt, record_sync_match_miss, record_sync_match_success,
    track_waiter_dispatch_failure, track_waiter_expired, track_waiter_registered,
    track_waiter_rejected, track_waiter_served, update_affinity_lease_count,
    update_state_cache_size, update_waiter_queue_depth, SyncMatchGuard, SyncMatchOutcome,
    SyncMatchStats, WaiterGuard,
};
