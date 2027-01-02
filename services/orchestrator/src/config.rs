//! Configuration management for orchestrator service

use anyhow::{Context, Result};
use orcher_common::types::dispatch::RoutingConfig;
use orcher_core::grpc::auth_layer::AuthMode;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OrchestratorConfig {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub storage: StorageConfig,
    /// The log's level and format. `--log-level`/`LOG_LEVEL` and
    /// `--log-format`/`LOG_FORMAT` take precedence.
    #[serde(default)]
    pub logging: LoggingConfig,
    // Every section has a default, so a file that leaves sections out means
    // "the defaults", the same as an empty one, and need not name a section
    // merely to say nothing about it.
    #[serde(default)]
    pub polling: PollingConfig,
    #[serde(default)]
    pub timeout_watcher: TimeoutWatcherConfig,
    #[serde(default)]
    pub workflow_retry: WorkflowRetryConfig,
    #[serde(default)]
    pub child_reconciler: ChildReconcilerConfig,
    #[serde(default)]
    pub worker_liveness: WorkerLivenessConfig,
    #[serde(default)]
    pub worker_sessions: WorkerSessionsConfig,
    #[serde(default)]
    pub background_jobs: BackgroundJobsConfig,
    #[serde(default)]
    pub security: SecurityConfig,
    #[serde(default)]
    pub cluster: ClusterSettings,
    #[serde(default)]
    pub limits: LimitsConfig,
    #[serde(default)]
    pub ui: UiConfig,
    /// External payload storage; off unless `backend` is set. The
    /// `ORCHER_PAYLOAD_STORAGE_*` variables override it.
    #[serde(default)]
    pub payload_storage: orcher_core::payloads::PayloadStorageSettings,
    #[serde(default)]
    pub actor_streams: ActorStreamsConfig,
    /// Sections of the file that earlier versions accepted and nothing ever
    /// read: loaded with a warning, so such a file still starts.
    #[serde(skip)]
    pub retired_sections: Vec<String>,
}

/// Sections earlier files carried that the engine never read. `[orchestrator]`
/// sized nothing and `[health]` switched nothing: the health endpoints are
/// always served.
const RETIRED_SECTIONS: &[&str] = &["orchestrator", "health"];

/// The least `security.oidc.stale_keys_secs`: above the longest time between
/// two fetches of the provider's keys (three quarters of 15 minutes), with
/// room for one that fails.
const MIN_STALE_KEYS_SECS: u64 = 900;

/// How long actor stream chunks are kept. An actor instance never ends, so
/// its streams are trimmed instead: a chunk older than `keep_for_secs`
/// goes, and a stream keeps at most its last `keep_chunks` chunks.
/// `ORCHER_ACTOR_STREAMS_KEEP_FOR_SECS` and `ORCHER_ACTOR_STREAMS_KEEP_CHUNKS`
/// override them. A read from below the trimmed point starts at the first
/// chunk still held, and says so.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActorStreamsConfig {
    /// Default 7 days.
    #[serde(default = "default_actor_stream_keep_for_secs")]
    pub keep_for_secs: u64,
    /// Default 10000.
    #[serde(default = "default_actor_stream_keep_chunks")]
    pub keep_chunks: u64,
}

fn default_actor_stream_keep_for_secs() -> u64 {
    orcher_core::actor::ActorStreamSettings::default()
        .keep_for
        .as_secs()
}

fn default_actor_stream_keep_chunks() -> u64 {
    orcher_core::actor::ActorStreamSettings::default().keep_chunks
}

impl Default for ActorStreamsConfig {
    fn default() -> Self {
        Self {
            keep_for_secs: default_actor_stream_keep_for_secs(),
            keep_chunks: default_actor_stream_keep_chunks(),
        }
    }
}

impl ActorStreamsConfig {
    /// The settings as the engine takes them.
    pub fn settings(&self) -> orcher_core::actor::ActorStreamSettings {
        orcher_core::actor::ActorStreamSettings {
            keep_for: std::time::Duration::from_secs(self.keep_for_secs),
            keep_chunks: self.keep_chunks,
            ..Default::default()
        }
    }
}

/// The dashboard: static files the engine serves on its HTTP port, after the
/// REST API, health and metrics. `ORCHER_UI_ENABLED` and `ORCHER_UI_DIR`
/// override the file; `--no-ui` turns it off.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UiConfig {
    /// Default true. With no dashboard in `dir`, the engine serves the API
    /// alone and says so once at start-up.
    #[serde(default = "default_ui_enabled")]
    pub enabled: bool,
    /// Default `/usr/share/orcher/ui`, where the engine image installs it.
    #[serde(default = "default_ui_dir")]
    pub dir: String,
}

fn default_ui_enabled() -> bool {
    true
}

fn default_ui_dir() -> String {
    "/usr/share/orcher/ui".to_string()
}

impl Default for UiConfig {
    fn default() -> Self {
        Self {
            enabled: default_ui_enabled(),
            dir: default_ui_dir(),
        }
    }
}

/// How large a gRPC message and a single payload may be.
///
/// `grpc_max_message_bytes` bounds every message the engine sends or accepts;
/// `ORCHER_GRPC_MAX_MESSAGE_BYTES` overrides it. `payload_max_bytes` bounds one
/// payload — a workflow's input or result, a task's input or result, an
/// event's payload — where it enters the engine, and must be smaller, since an
/// activation carries every payload its workflow has received;
/// `ORCHER_PAYLOAD_MAX_BYTES` overrides it. A payload over the limit is refused
/// with an error that names it, or fails the task or workflow that produced it.
/// `journal_max_bytes` bounds an activation sent in parts, all of them
/// together, as a message bounds one sent whole; `ORCHER_JOURNAL_MAX_BYTES`
/// overrides it. A run whose activation is larger fails with
/// `PayloadTooLarge`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LimitsConfig {
    /// Default 32 MiB.
    #[serde(default = "default_grpc_max_message_bytes")]
    pub grpc_max_message_bytes: usize,
    /// Default 8 MiB.
    #[serde(default = "default_payload_max_bytes")]
    pub payload_max_bytes: usize,
    /// Unset, `grpc_max_message_bytes` as it is in the end, after the
    /// environment's overrides: an engine whose message limit was raised
    /// keeps sending what it sent before.
    #[serde(default)]
    pub journal_max_bytes: Option<usize>,
}

fn default_grpc_max_message_bytes() -> usize {
    orcher_core::grpc::payload_limits::DEFAULT_MAX_MESSAGE_BYTES
}

fn default_payload_max_bytes() -> usize {
    orcher_core::grpc::payload_limits::DEFAULT_PAYLOAD_MAX_BYTES
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            grpc_max_message_bytes: default_grpc_max_message_bytes(),
            payload_max_bytes: default_payload_max_bytes(),
            journal_max_bytes: None,
        }
    }
}

impl LimitsConfig {
    /// The limits as the engine's services take them.
    pub fn payload_limits(&self) -> orcher_core::grpc::payload_limits::PayloadLimits {
        orcher_core::grpc::payload_limits::PayloadLimits {
            max_message_bytes: self.grpc_max_message_bytes,
            payload_max_bytes: self.payload_max_bytes,
            journal_max_bytes: self
                .journal_max_bytes
                .unwrap_or(self.grpc_max_message_bytes),
        }
    }
}

/// Clustering settings read from the config file. Clustering itself is
/// switched on by `ORCHER_CLUSTER_ENABLED`; this holds what a file can say
/// about it.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClusterSettings {
    /// The `host:port` other nodes reach this one at, for relaying a request to
    /// the node that owns its workflow. `ORCHER_ADVERTISE_ADDR` overrides it.
    /// Unset, the gRPC bind address is used if it names a concrete host; a
    /// wildcard bind address (`0.0.0.0`) cannot be dialed by a peer, and
    /// forwarding is then off on this node.
    #[serde(default)]
    pub advertise_address: Option<String>,
}

/// Security configuration for the orchestrator
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityConfig {
    /// Authentication mode: "none", "api-key", "mtls", "api-key-and-mtls"
    #[serde(default)]
    pub auth_mode: AuthMode,

    /// Whether the deployment serves one tenant (`"single"`) or many
    /// (`"multi"`): what decides whether a credential that belongs to no
    /// organisation may act. `"multi"` needs a credential to identify every
    /// caller, so it requires `auth_mode` `"api-key"` or `"api-key-and-mtls"`.
    ///
    /// Unset, the deployment serves one tenant; it refuses to start then if
    /// an active API key is bound to an organization, or if OIDC tokens name
    /// one, since those say it serves several.
    #[serde(default)]
    pub tenancy: Option<orcher_core::auth::Tenancy>,

    /// The OpenID Connect provider whose tokens identify callers: required by
    /// `auth_mode = "oidc"`, and accepted beside API keys when set with
    /// `auth_mode = "api-key"` (a token goes to the provider's keys, an API key
    /// to the api_keys table).
    #[serde(default)]
    pub oidc: Option<orcher_core::auth::OidcConfig>,

    /// TTL for cached API key validations (seconds)
    #[serde(default = "default_api_key_cache_ttl_secs")]
    pub api_key_cache_ttl_secs: u64,

    /// Maximum number of cached API key entries
    #[serde(default = "default_api_key_cache_max_entries")]
    pub api_key_cache_max_entries: u64,

    /// TLS configuration (required when auth_mode includes "mtls")
    pub tls: Option<TlsServerConfig>,
}

/// TLS configuration for the gRPC server
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsServerConfig {
    /// Path to server certificate PEM file
    pub cert_path: String,

    /// Path to server private key PEM file
    pub key_path: String,

    /// Path to CA certificate PEM file (for client certificate verification)
    pub ca_cert_path: Option<String>,

    /// Require client certificates (mTLS)
    #[serde(default)]
    pub require_client_cert: bool,
}

fn default_api_key_cache_ttl_secs() -> u64 {
    300 // 5 minutes
}

fn default_api_key_cache_max_entries() -> u64 {
    10_000
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            auth_mode: AuthMode::None,
            tenancy: None,
            oidc: None,
            api_key_cache_ttl_secs: default_api_key_cache_ttl_secs(),
            api_key_cache_max_entries: default_api_key_cache_max_entries(),
            tls: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_grpc_addr")]
    pub grpc_addr: String,
    #[serde(default = "default_http_addr")]
    pub http_addr: String,
    /// Where Prometheus metrics (`/metrics`) are served. Their labels name
    /// every organization's namespaces and workflow types, and they ask for
    /// no credential, so they listen apart from the API, on this machine
    /// only unless set otherwise. The same address as `http_addr` serves
    /// them beside the API, as before.
    #[serde(default = "default_metrics_addr")]
    pub metrics_addr: String,
    #[serde(default = "default_max_concurrent_streams")]
    pub max_concurrent_streams: u32,
    /// How long, once told to stop, the gRPC server lets calls already in
    /// flight finish before it closes them. Below Kubernetes' default grace
    /// period of 30 seconds, so the engine exits before it is killed.
    /// `ORCHER_SHUTDOWN_DRAIN_SECS` overrides it.
    #[serde(default = "default_drain_timeout_secs")]
    pub drain_timeout_secs: u64,
}

// This machine only: a deployment that serves others says so,
// and authenticates them (see `exposes_unauthenticated_api`).
fn default_grpc_addr() -> String {
    "127.0.0.1:50051".to_string()
}

// This machine only: a deployment that serves others says so,
// and authenticates them (see `exposes_unauthenticated_api`).
fn default_http_addr() -> String {
    "127.0.0.1:8080".to_string()
}

// This machine only: metrics name every tenant's namespaces and workflow
// types, and a scraper elsewhere is configured to reach them on purpose.
fn default_metrics_addr() -> String {
    "127.0.0.1:9464".to_string()
}

fn default_max_concurrent_streams() -> u32 {
    1000
}

fn default_drain_timeout_secs() -> u64 {
    25
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            grpc_addr: default_grpc_addr(),
            http_addr: default_http_addr(),
            metrics_addr: default_metrics_addr(),
            max_concurrent_streams: default_max_concurrent_streams(),
            drain_timeout_secs: default_drain_timeout_secs(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    #[serde(default = "default_database_url")]
    pub database_url: String,
}

fn default_database_url() -> String {
    "postgresql://localhost/orcher".to_string()
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            database_url: default_database_url(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LoggingConfig {
    /// `error`, `warn`, `info`, `debug` or `trace`, or a filter such as
    /// `info,orcher_core=debug`. `info` when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<String>,
    /// `compact`, `json`, `pretty` or `bunyan`. `compact` when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PollingConfig {
    /// Claim timeout in seconds (how long a Service can hold a claim)
    /// If a Service crashes while processing, the claim will be reclaimed
    /// after this timeout.
    #[serde(default = "default_claim_timeout_secs")]
    pub claim_timeout_secs: u64,

    /// How long a poll waits for its claim query, in milliseconds: not the
    /// claim's lease, but how long PostgreSQL has to answer. A poll whose
    /// claim takes longer fails as UNAVAILABLE and the worker polls again.
    /// Default: 2000. `ORCHER_CLAIM_QUERY_TIMEOUT_MS` overrides it.
    #[serde(default = "default_claim_query_timeout_ms")]
    pub claim_query_timeout_ms: u64,

    /// Poll timeout in seconds (how long to wait for work)
    /// This is the long-poll timeout. Services will wait up to this duration
    /// for work to become available before returning empty.
    #[serde(default = "default_poll_timeout_secs")]
    pub poll_timeout_secs: u64,

    /// Reclaim interval in seconds (how often to reclaim expired claims)
    /// The reclaimer runs in the background to find executions with expired
    /// claims and make them available for other Services.
    #[serde(default = "default_reclaim_interval_secs")]
    pub reclaim_interval_secs: u64,

    /// Enable notification-based wake-ups for efficient polling
    /// When enabled, Services are notified immediately when work becomes
    /// available, instead of when their poll times out (poll_timeout_secs).
    #[serde(default = "default_enable_notifications")]
    pub enable_notifications: bool,

    /// Enable sync-match dispatch: work is handed straight to a worker already
    /// waiting on its queue, in-process, instead of waiting for its next poll.
    /// Durability is unchanged: the work is an outbox row committed with the
    /// workflow state first. Needs nothing beyond PostgreSQL.
    #[serde(default = "default_use_sync_match")]
    pub use_sync_match: bool,

    /// The most task polls of one organization's queue that wait to be woken
    /// by new work. Polls past it wait on the queue's shared notifier
    /// instead. Must be above 0. Default: 10,000
    #[serde(default = "default_max_waiters_per_queue")]
    pub max_waiters_per_queue: usize,

    /// How long a run released to resume is held for the worker process that
    /// had its last activation, in milliseconds. That process keeps the run's
    /// journal, and an activation going back to it carries only the entries
    /// it does not hold. 0 holds nothing. Default: 100, or
    /// `ORCHER_JOURNAL_HOLDER_HOLD_MS`.
    #[serde(default = "default_journal_holder_hold_ms")]
    pub journal_holder_hold_ms: u64,

    /// How long one workflow activation may run, renewing its claim, before
    /// its renewals are refused, in seconds. A worker running an activation
    /// renews its claim about every third of the claim's term, so a long
    /// activation keeps its run; past this, counted from when the activation
    /// was claimed, the claim is not renewed and runs out with its term, so a
    /// workflow handler that never returns is handed on. Default: 86400 (a
    /// day), or `ORCHER_MAX_ACTIVATION_SECS`.
    #[serde(default = "default_max_activation_secs")]
    pub max_activation_secs: u64,

    /// The claim term, in seconds, of an activation handed to a worker that
    /// says it renews its claims (`renews_claims` on its polls), when the run
    /// sets no task timeout. Such a worker renews about every third of the
    /// term, so an activation it is running keeps its run; one it never
    /// answers (its reply lost, a hand-back that did not land, a process that
    /// stopped) is handed out again within this term rather than after
    /// `claim_timeout_secs`. Never longer than `claim_timeout_secs`.
    /// Default: 30, or `ORCHER_RENEWING_CLAIM_TIMEOUT_SECS`.
    #[serde(default = "default_renewing_claim_timeout_secs")]
    pub renewing_claim_timeout_secs: u64,

    /// Ignored. Worker affinity, which this turned on, was replaced by holding
    /// a resumed run for the worker process that keeps its journal
    /// (`journal_holder_hold_ms`). Still read, so that a file setting it
    /// loads, with a warning; it will be removed in a later release.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub affinity_enabled: Option<bool>,

    /// Ignored, like `affinity_enabled`: the worker affinity lease it set is
    /// gone. It will be removed in a later release.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub affinity_lease_secs: Option<u64>,

    /// Ignored, like `affinity_enabled`: the worker affinity lease it capped
    /// is gone. It will be removed in a later release.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub affinity_max_lease_secs: Option<u64>,

    /// No longer used: a waiting poll leaves its queue when its wait ends, so
    /// there is nothing left to sweep. Kept so that configurations setting it
    /// still load. Default: 30 seconds
    #[serde(default = "default_routing_cleanup_interval_secs")]
    pub routing_cleanup_interval_secs: u64,

    /// Batch claim size for workflow execution polling
    /// When enabled (> 1), claims multiple workflow executions in a single
    /// database query, so workers polling together contend less for rows.
    ///
    /// Benefits:
    /// - Reduces database round-trips: 1 query claims N workflows vs N queries
    /// - Reduces lock contention: fewer concurrent SELECT FOR UPDATE operations
    ///
    /// Recommended values:
    /// - 1: Disabled (legacy single-claim behavior)
    /// - 5-10: Good for moderate load
    /// - 10-20: Good for high load with many workers
    ///
    /// Default: 10
    #[serde(default = "default_batch_claim_size")]
    pub batch_claim_size: i32,

    /// How often a waiting workflow poll reads every database it claims
    /// from, in milliseconds. Between those reads it reads only the
    /// databases where runs were made ready for its queue, by this engine or,
    /// announced with `NOTIFY`, by another (orcher-io/orcher#251). This bounds
    /// how late a poll finds a run whose announcement was lost. 0 turns the
    /// marks off: every poll reads every database, as before.
    ///
    /// Default: 1000
    #[serde(default = "default_full_look_every_ms")]
    pub full_look_every_ms: u64,
}

fn default_full_look_every_ms() -> u64 {
    orcher_storage::sharding::work_signals::DEFAULT_FULL_LOOK_EVERY.as_millis() as u64
}

fn default_claim_timeout_secs() -> u64 {
    // Use shorter timeout for development/debug builds to speed up failure recovery
    // In production (release builds), use longer timeout to avoid false reclaims
    if cfg!(debug_assertions) {
        60 // 1 minute for dev/test - faster failure recovery
    } else {
        300 // 5 minutes for production - more tolerance for slow operations
    }
}

fn default_claim_query_timeout_ms() -> u64 {
    2000
}

fn default_poll_timeout_secs() -> u64 {
    60 // 1 minute
}

fn default_reclaim_interval_secs() -> u64 {
    // Use more aggressive reclaim interval for development/debug builds
    // to speed up recovery from stuck claims
    if cfg!(debug_assertions) {
        5 // 5 seconds for dev/test - faster recovery
    } else {
        10 // 10 seconds for production
    }
}

fn default_enable_notifications() -> bool {
    true
}

fn default_use_sync_match() -> bool {
    // Check environment variable for sync-match opt-in
    crate::env_settings::flag("ORCHER_USE_SYNC_MATCH").unwrap_or(false)
}

fn default_max_waiters_per_queue() -> usize {
    10_000
}

fn default_renewing_claim_timeout_secs() -> u64 {
    crate::env_settings::number::<u64>("ORCHER_RENEWING_CLAIM_TIMEOUT_SECS")
        .filter(|secs| *secs > 0)
        .unwrap_or(30)
}

fn default_max_activation_secs() -> u64 {
    crate::env_settings::number::<u64>("ORCHER_MAX_ACTIVATION_SECS")
        .filter(|secs| *secs > 0)
        .unwrap_or(24 * 60 * 60)
}

fn default_journal_holder_hold_ms() -> u64 {
    crate::env_settings::number::<u64>("ORCHER_JOURNAL_HOLDER_HOLD_MS").unwrap_or(
        orcher_storage::repositories::domains::workflow_execution::DEFAULT_JOURNAL_HOLD.as_millis()
            as u64,
    )
}

fn default_routing_cleanup_interval_secs() -> u64 {
    30
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeoutWatcherConfig {
    /// Enable the timeout watcher background service
    #[serde(default = "default_enabled")]
    pub enabled: bool,

    /// How often to check for timeouts (in seconds)
    #[serde(default = "default_timeout_poll_interval_secs")]
    pub poll_interval_secs: u64,

    /// Maximum number of tasks to process per poll
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,

    /// Enable schedule-to-start timeout detection
    #[serde(default = "default_enabled")]
    pub enable_schedule_to_start: bool,

    /// Enable start-to-close timeout detection
    #[serde(default = "default_enabled")]
    pub enable_start_to_close: bool,

    /// Enable heartbeat timeout detection
    #[serde(default = "default_enabled")]
    pub enable_heartbeat: bool,

    /// Enable workflow execution timeout detection (total duration vs `timeout_secs`)
    #[serde(default = "default_enabled")]
    pub enable_workflow_timeout: bool,

    /// Grace period before marking timeout (seconds)
    #[serde(default = "default_grace_period_secs")]
    pub grace_period_secs: i64,

    /// The heartbeat timeout, in seconds, an attempt runs under when its task
    /// sets none and the worker taking it heartbeats every task on its own
    /// (it says so on its poll). Such an attempt is timed out — and retried
    /// under its retry policy — once this long passes without a heartbeat, so
    /// a task whose worker died or whose poll response was lost is recovered
    /// even with no timeouts configured. Zero gives no default. A worker that
    /// does not heartbeat on its own is never given one. Overridden by
    /// `ORCHER_DEFAULT_HEARTBEAT_TIMEOUT_SECS`.
    #[serde(default = "default_heartbeat_timeout_secs")]
    pub default_heartbeat_timeout_secs: u64,
}

fn default_enabled() -> bool {
    true
}

fn default_timeout_poll_interval_secs() -> u64 {
    orcher_core::retries::timeout_watcher::DEFAULT_POLL_INTERVAL_SECS
}

fn default_batch_size() -> usize {
    100
}

fn default_grace_period_secs() -> i64 {
    5
}

fn default_heartbeat_timeout_secs() -> u64 {
    orcher_core::grpc::services::execution::DEFAULT_HEARTBEAT_TIMEOUT_SECS as u64
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackgroundJobsConfig {
    /// Enable metrics aggregation job
    #[serde(default = "default_metrics_enabled")]
    pub metrics_enabled: bool,

    /// Interval between metrics aggregation runs (in seconds)
    #[serde(default = "default_metrics_interval_secs")]
    pub metrics_interval_secs: u64,

    /// Enable data retention job
    #[serde(default = "default_retention_enabled")]
    pub retention_enabled: bool,

    /// Interval between retention runs (in seconds)
    #[serde(default = "default_retention_interval_secs")]
    pub retention_interval_secs: u64,

    /// Retention periods for different data types
    #[serde(default)]
    pub retention_days: RetentionDaysConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetentionDaysConfig {
    /// How many days to keep completed workflow executions
    #[serde(default = "default_workflow_executions_days")]
    pub workflow_executions: i32,

    /// How many days to keep execution logs
    #[serde(default = "default_execution_logs_days")]
    pub execution_logs: i32,

    /// How many days to keep journal entries
    #[serde(default = "default_journal_entries_days")]
    pub journal_entries: i32,

    /// How many days to keep completed task executions
    #[serde(default = "default_task_executions_days")]
    pub task_executions: i32,

    /// How many days to keep completed outbox queue tasks
    #[serde(default = "default_outbox_queue_days")]
    pub outbox_queue: i32,
}

fn default_metrics_enabled() -> bool {
    true
}

fn default_metrics_interval_secs() -> u64 {
    3600 // 1 hour
}

fn default_retention_enabled() -> bool {
    true
}

fn default_retention_interval_secs() -> u64 {
    86400 // 1 day
}

fn default_workflow_executions_days() -> i32 {
    90 // 3 months
}

fn default_execution_logs_days() -> i32 {
    30 // 1 month
}

fn default_journal_entries_days() -> i32 {
    90 // 3 months
}

fn default_task_executions_days() -> i32 {
    90 // 3 months
}

fn default_outbox_queue_days() -> i32 {
    7 // 1 week
}

impl Default for RetentionDaysConfig {
    fn default() -> Self {
        Self {
            workflow_executions: default_workflow_executions_days(),
            execution_logs: default_execution_logs_days(),
            journal_entries: default_journal_entries_days(),
            task_executions: default_task_executions_days(),
            outbox_queue: default_outbox_queue_days(),
        }
    }
}

impl Default for BackgroundJobsConfig {
    fn default() -> Self {
        Self {
            metrics_enabled: default_metrics_enabled(),
            metrics_interval_secs: default_metrics_interval_secs(),
            retention_enabled: default_retention_enabled(),
            retention_interval_secs: default_retention_interval_secs(),
            retention_days: RetentionDaysConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowRetryConfig {
    /// Enable automatic workflow retry scheduling
    #[serde(default = "default_enabled")]
    pub enabled: bool,

    /// How often to poll for failed workflows (in seconds)
    #[serde(default = "default_workflow_retry_poll_interval_secs")]
    pub poll_interval_secs: u64,

    /// Maximum number of workflows to process per poll
    #[serde(default = "default_workflow_retry_batch_size")]
    pub batch_size: usize,

    /// Also act on every workflow failure as it is written, via PostgreSQL
    /// LISTEN/NOTIFY. A scheduled retry wakes the scheduler whether or not
    /// this is set, so a retry starts when its backoff ends; the poll is the
    /// backstop for a missed notification.
    #[serde(default = "default_realtime_notifications")]
    pub enable_realtime_notifications: bool,

    /// Default maximum retry attempts for workflows
    #[serde(default = "default_workflow_max_attempts")]
    pub default_max_attempts: u32,

    /// Default initial backoff duration in seconds
    #[serde(default = "default_workflow_initial_backoff_secs")]
    pub default_initial_backoff_secs: u64,

    /// Default backoff multiplier for exponential backoff
    #[serde(default = "default_workflow_backoff_multiplier")]
    pub default_backoff_multiplier: f64,

    /// Default maximum backoff duration in seconds
    #[serde(default = "default_workflow_max_backoff_secs")]
    pub default_max_backoff_secs: u64,
}

fn default_workflow_retry_poll_interval_secs() -> u64 {
    30
}

fn default_workflow_retry_batch_size() -> usize {
    50
}

fn default_realtime_notifications() -> bool {
    false // Disabled by default for backward compatibility
}

fn default_workflow_max_attempts() -> u32 {
    3
}

fn default_workflow_initial_backoff_secs() -> u64 {
    1
}

fn default_workflow_backoff_multiplier() -> f64 {
    2.0
}

fn default_workflow_max_backoff_secs() -> u64 {
    300 // 5 minutes
}

/// The sweep that reports every child's ending to its parent and applies
/// parent close policies.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChildReconcilerConfig {
    /// Run the sweep. Off, only children that complete or fail through a
    /// worker reach their parent, and only if that delivery succeeds.
    #[serde(default = "default_enabled")]
    pub enabled: bool,

    /// Seconds between passes: the longest a parent waits to hear of a child
    /// that was cancelled, timed out or terminated.
    #[serde(default = "default_child_reconciler_poll_interval_secs")]
    pub poll_interval_secs: u64,

    /// Open children examined per pass; each pass continues where the last
    /// one stopped.
    #[serde(default = "default_child_reconciler_batch_size")]
    pub batch_size: i64,
}

fn default_child_reconciler_poll_interval_secs() -> u64 {
    5
}

fn default_child_reconciler_batch_size() -> i64 {
    500
}

/// Releasing what a worker process held once it stops polling.
///
/// Every engine records, each `refresh_interval_secs`, the worker processes it
/// has seen polling (by the `worker_instance_id` their polls carry). A process
/// nobody has seen for `missed_refreshes` of those intervals is taken for
/// dead: the activations it was handed and never answered are offered to
/// other workers at once, instead of after the claim timeout, and the task
/// attempts it was running are timed out and retried once their own
/// heartbeats have stopped too. A process that was only slow has its late
/// completion acknowledged without being applied, and the next activation
/// replays the same work.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerLivenessConfig {
    /// Release a lapsed process's claims. Off, they wait for the claim
    /// timeout and the heartbeat timeouts, as they did before. An engine with
    /// this off still records the processes it sees, so that engines with it
    /// on do not take the workers polling it for dead. Every engine of a
    /// deployment should use the same interval and count.
    #[serde(default = "default_enabled")]
    pub enabled: bool,

    /// Seconds between the records each engine makes of the processes it
    /// sees, and between its sweeps for lapsed ones.
    #[serde(default = "default_worker_liveness_refresh_interval_secs")]
    pub refresh_interval_secs: u64,

    /// How many refresh intervals a process may go unseen before what it
    /// holds is released: 3 × 5s = 15s by default. At least 2, so that one
    /// late record is never taken for a death.
    #[serde(default = "default_worker_liveness_missed_refreshes")]
    pub missed_refreshes: u32,

    /// Milliseconds a process whose every connection to this engine has
    /// closed has to poll again, here or on another engine, before what it
    /// held is released, rather than after a whole lapse. A killed worker's
    /// connections close at once, so this is how soon its work is picked up
    /// again; a live worker whose connection breaks reconnects well within
    /// it. 0 turns this off. 2000 by default.
    #[serde(default = "default_worker_disconnect_grace_ms")]
    pub disconnect_grace_ms: u64,
}

/// Worker sessions: the stream transport (`WorkerSession.Open`), over which
/// a worker holds one connection and the engine pushes work against the
/// credits it grants. Polling is served either way and stays supported.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSessionsConfig {
    /// Serve `WorkerSession`. On by default. Off, `Open` is answered
    /// UNIMPLEMENTED, and a worker that asks for the stream polls instead.
    /// `ORCHER_WORKER_SESSIONS_ENABLED` sets it.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

impl Default for WorkerSessionsConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
        }
    }
}

fn default_worker_disconnect_grace_ms() -> u64 {
    orcher_core::engine::dispatch::lapsed_worker_claims::DEFAULT_DISCONNECT_GRACE.as_millis() as u64
}

fn default_worker_liveness_refresh_interval_secs() -> u64 {
    orcher_core::engine::dispatch::lapsed_worker_claims::DEFAULT_REFRESH.as_secs()
}

fn default_worker_liveness_missed_refreshes() -> u32 {
    orcher_core::engine::dispatch::lapsed_worker_claims::DEFAULT_MISSED_REFRESHES
}

impl Default for WorkerLivenessConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            refresh_interval_secs: default_worker_liveness_refresh_interval_secs(),
            missed_refreshes: default_worker_liveness_missed_refreshes(),
            disconnect_grace_ms: default_worker_disconnect_grace_ms(),
        }
    }
}

impl WorkerLivenessConfig {
    /// How long a process goes unseen before what it holds is released.
    pub fn lapse_secs(&self) -> u64 {
        self.refresh_interval_secs * u64::from(self.missed_refreshes)
    }
}

impl Default for ChildReconcilerConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            poll_interval_secs: default_child_reconciler_poll_interval_secs(),
            batch_size: default_child_reconciler_batch_size(),
        }
    }
}

impl Default for WorkflowRetryConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            poll_interval_secs: default_workflow_retry_poll_interval_secs(),
            batch_size: default_workflow_retry_batch_size(),
            enable_realtime_notifications: default_realtime_notifications(),
            default_max_attempts: default_workflow_max_attempts(),
            default_initial_backoff_secs: default_workflow_initial_backoff_secs(),
            default_backoff_multiplier: default_workflow_backoff_multiplier(),
            default_max_backoff_secs: default_workflow_max_backoff_secs(),
        }
    }
}

impl Default for TimeoutWatcherConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            poll_interval_secs: default_timeout_poll_interval_secs(),
            batch_size: default_batch_size(),
            enable_schedule_to_start: default_enabled(),
            enable_start_to_close: default_enabled(),
            enable_heartbeat: default_enabled(),
            enable_workflow_timeout: default_enabled(),
            grace_period_secs: default_grace_period_secs(),
            default_heartbeat_timeout_secs: default_heartbeat_timeout_secs(),
        }
    }
}

/// Default batch claim size for reduced database contention
fn default_batch_claim_size() -> i32 {
    10
}

impl Default for PollingConfig {
    fn default() -> Self {
        Self {
            claim_timeout_secs: default_claim_timeout_secs(),
            claim_query_timeout_ms: default_claim_query_timeout_ms(),
            poll_timeout_secs: default_poll_timeout_secs(),
            reclaim_interval_secs: default_reclaim_interval_secs(),
            enable_notifications: default_enable_notifications(),
            use_sync_match: default_use_sync_match(),
            max_waiters_per_queue: default_max_waiters_per_queue(),
            journal_holder_hold_ms: default_journal_holder_hold_ms(),
            max_activation_secs: default_max_activation_secs(),
            renewing_claim_timeout_secs: default_renewing_claim_timeout_secs(),
            affinity_enabled: None,
            affinity_lease_secs: None,
            affinity_max_lease_secs: None,
            routing_cleanup_interval_secs: default_routing_cleanup_interval_secs(),
            batch_claim_size: default_batch_claim_size(),
            full_look_every_ms: default_full_look_every_ms(),
        }
    }
}

impl PollingConfig {
    /// Convert to RoutingConfig for sync-match dispatch
    ///
    /// Creates a RoutingConfig from the polling configuration values.
    /// This is used when initializing PollingManager with sync-match support.
    pub fn to_routing_config(&self) -> RoutingConfig {
        RoutingConfig {
            enabled: self.use_sync_match,
            claim_timeout_secs: self.claim_timeout_secs as i64,
            max_waiters_per_queue: self.max_waiters_per_queue,
            cleanup_interval_secs: self.routing_cleanup_interval_secs,
            sharding: Default::default(),
        }
    }

    /// The worker affinity settings this configuration sets, which do
    /// nothing: the engine names them in a warning at startup.
    pub fn ignored_affinity_settings(&self) -> Vec<&'static str> {
        [
            ("affinity_enabled", self.affinity_enabled.is_some()),
            ("affinity_lease_secs", self.affinity_lease_secs.is_some()),
            (
                "affinity_max_lease_secs",
                self.affinity_max_lease_secs.is_some(),
            ),
        ]
        .into_iter()
        .filter_map(|(name, set)| set.then_some(name))
        .collect()
    }
}

/// Where and why `contents` could not be read, without their text: a
/// line of the file, or a value in it, can hold a secret such as a password
/// in a database URL, and the reason goes to the log. Gives the line and
/// column, the setting when the line names one, and what was expected.
fn where_unreadable(contents: &str, error: &toml::de::Error) -> String {
    let mut reason = error.message().trim().replace('\n', "; ");
    let Some(span) = error.span() else {
        return format!("Failed to parse config file: {}", without_quoted(&reason));
    };
    // The value the error points at, which the reason may quote in
    // backticks; in double quotes it goes with the rest below.
    let value = contents
        .get(span.clone())
        .unwrap_or_default()
        .trim()
        .trim_matches(|c| c == '"' || c == '\'');
    if !value.is_empty() {
        reason = reason.replace(&format!("`{value}`"), "`…`");
    }
    let reason = without_quoted(&reason);
    let start = span.start.min(contents.len());
    let before = &contents[..start];
    let line = before.matches('\n').count() + 1;
    let line_start = before.rfind('\n').map_or(0, |at| at + 1);
    let column = before[line_start..].chars().count() + 1;
    let line_text = contents[line_start..].lines().next().unwrap_or_default();
    // The section the line is in, and the key it sets, when they are plain
    // names: a malformed line is not repeated.
    let section = before[..line_start]
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| l.starts_with('['))
        .and_then(|l| plain(l.trim_matches(|c| c == '[' || c == ']')));
    let header = line_text.trim_start().starts_with('[');
    let key = if header {
        None
    } else {
        line_text.split_once('=').and_then(|(key, _)| plain(key))
    };
    let setting = match (section, key) {
        (Some(section), Some(key)) => Some(format!("{section}.{key}")),
        (None, Some(key)) => Some(key),
        (Some(section), None) if header => Some(section),
        _ => None,
    };
    match setting {
        Some(setting) => format!(
            "Failed to parse config file at line {line}, column {column} (`{setting}`): {reason}"
        ),
        None => format!("Failed to parse config file at line {line}, column {column}: {reason}"),
    }
}

/// `name` when it is shaped like the engine's own setting and section
/// names: dotted parts of a lowercase letter, then lowercase letters, digits
/// and `_`, each at most 40 long, with at most two digits, and words joined
/// by `_` past 12 letters. Any other text in a key, such as a URL or a key
/// pasted in the wrong place, is not repeated.
fn plain(name: &str) -> Option<String> {
    let name = name.trim();
    let part = |part: &str| {
        part.len() <= 40
            && part.starts_with(|c: char| c.is_ascii_lowercase())
            && part
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            && part.chars().filter(char::is_ascii_digit).count() <= 2
            && (part.len() <= 12 || part.contains('_'))
    };
    name.split('.').all(part).then(|| name.to_string())
}

/// `reason` with any text in it that can only have come from the file
/// left out: double-quoted text, and text in backticks unless it is a plain
/// name or a token the parser expected (`"`, `=`, `.`).
fn without_quoted(reason: &str) -> String {
    let mut out = String::with_capacity(reason.len());
    let mut chars = reason.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '`' => {
                let mut inside = String::new();
                let mut closed = false;
                for c in chars.by_ref() {
                    if c == '`' {
                        closed = true;
                        break;
                    }
                    inside.push(c);
                }
                let token =
                    inside.chars().count() <= 3 && !inside.chars().any(|c| c.is_alphanumeric());
                out.push('`');
                if token || plain(&inside).is_some() {
                    out.push_str(&inside);
                } else {
                    out.push('…');
                }
                if closed {
                    out.push('`');
                }
            }
            '"' => {
                let mut escaped = false;
                for c in chars.by_ref() {
                    match c {
                        '\\' if !escaped => escaped = true,
                        '"' if !escaped => break,
                        _ => escaped = false,
                    }
                }
                out.push_str("\"…\"");
            }
            c => out.push(c),
        }
    }
    out
}

impl OrchestratorConfig {
    pub fn load_from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let contents =
            std::fs::read_to_string(path.as_ref()).context("Failed to read config file")?;
        Self::from_toml(&contents)
            .with_context(|| format!("Failed to load config file {}", path.as_ref().display()))
    }

    /// The configuration `contents` give. A setting the engine does not
    /// know is refused, rather than ignored: a misspelt or misplaced one
    /// would otherwise leave its default in force without a word.
    pub fn from_toml(contents: &str) -> Result<Self> {
        let mut unknown = Vec::new();
        let mut config: Self =
            serde_ignored::deserialize(toml::Deserializer::new(contents), |path| {
                unknown.push(path.to_string())
            })
            .map_err(|e| anyhow::anyhow!("{}", where_unreadable(contents, &e)))?;
        unknown.retain(|path| {
            let section = path.split('.').next().unwrap_or_default();
            if !RETIRED_SECTIONS.contains(&section) {
                return true;
            }
            if !config.retired_sections.iter().any(|s| s == section) {
                config.retired_sections.push(section.to_string());
            }
            false
        });
        if !unknown.is_empty() {
            anyhow::bail!(
                "unknown setting{} {}: the engine has no such setting (see \
                 config.example.toml for the settings it reads)",
                if unknown.len() == 1 { "" } else { "s" },
                unknown
                    .iter()
                    .map(|path| format!(
                        "`{}`",
                        path.split('.')
                            .map(|part| plain(part).unwrap_or_else(|| "…".into()))
                            .collect::<Vec<_>>()
                            .join(".")
                    ))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        Ok(config)
    }

    /// Whether the API would serve callers it does not authenticate on an
    /// address other machines can reach: authentication off, and the gRPC
    /// address, or the HTTP address the REST API is served on, not this
    /// machine's loopback. The engine refuses to start so unless told to
    /// (`--insecure`), because the API can start, cancel and read every
    /// workflow.
    ///
    /// Inside a container the engine listens on every interface and the port
    /// is published, or not, outside it, where the engine cannot see; a
    /// container run without authentication therefore has to say it means to.
    pub fn exposes_unauthenticated_api(&self) -> bool {
        self.security.auth_mode == AuthMode::None
            && !(is_loopback(&self.server.grpc_addr) && is_loopback(&self.server.http_addr))
    }

    /// Whether the engine serves the REST API on its HTTP address. It does
    /// whenever it can identify a REST caller as it would a gRPC one: with no
    /// authentication, an API key or a token. A client certificate is checked
    /// only on gRPC connections, so a deployment that requires one serves no
    /// REST API rather than one that asks for less.
    pub fn serves_rest_api(&self) -> bool {
        matches!(
            self.security.auth_mode,
            AuthMode::None | AuthMode::ApiKey | AuthMode::Oidc
        )
    }

    pub fn validate(&self) -> Result<()> {
        anyhow::ensure!(
            !self.storage.database_url.is_empty(),
            "database_url cannot be empty"
        );
        anyhow::ensure!(
            !self.server.grpc_addr.is_empty(),
            "grpc_addr cannot be empty"
        );
        anyhow::ensure!(
            !self.server.http_addr.is_empty(),
            "http_addr cannot be empty"
        );

        // Validate polling configuration
        anyhow::ensure!(
            self.polling.claim_timeout_secs > 0,
            "claim_timeout_secs must be greater than 0"
        );
        anyhow::ensure!(
            self.polling.poll_timeout_secs > 0,
            "poll_timeout_secs must be greater than 0"
        );
        anyhow::ensure!(
            self.polling.reclaim_interval_secs > 0,
            "reclaim_interval_secs must be greater than 0"
        );
        anyhow::ensure!(
            self.polling.claim_timeout_secs > self.polling.reclaim_interval_secs,
            "claim_timeout_secs ({}) must be greater than reclaim_interval_secs ({})",
            self.polling.claim_timeout_secs,
            self.polling.reclaim_interval_secs
        );

        if self.worker_liveness.enabled {
            anyhow::ensure!(
                self.worker_liveness.refresh_interval_secs > 0,
                "worker_liveness.refresh_interval_secs must be greater than 0"
            );
            anyhow::ensure!(
                self.worker_liveness.missed_refreshes >= 2,
                "worker_liveness.missed_refreshes must be at least 2"
            );
            anyhow::ensure!(
                self.worker_liveness.lapse_secs() < self.polling.claim_timeout_secs,
                "worker_liveness: a process unseen for {}s ({} × {}s) must lapse before its \
                 claims time out (claim_timeout_secs {})",
                self.worker_liveness.lapse_secs(),
                self.worker_liveness.missed_refreshes,
                self.worker_liveness.refresh_interval_secs,
                self.polling.claim_timeout_secs
            );
        }

        // Validate timeout watcher configuration
        if self.timeout_watcher.enabled {
            anyhow::ensure!(
                self.timeout_watcher.poll_interval_secs > 0,
                "timeout_watcher.poll_interval_secs must be greater than 0"
            );
            anyhow::ensure!(
                self.timeout_watcher.batch_size > 0,
                "timeout_watcher.batch_size must be greater than 0"
            );
            anyhow::ensure!(
                self.timeout_watcher.grace_period_secs >= 0,
                "timeout_watcher.grace_period_secs must be non-negative"
            );
        }

        // Validate workflow retry configuration
        if self.workflow_retry.enabled {
            anyhow::ensure!(
                self.workflow_retry.poll_interval_secs > 0,
                "workflow_retry.poll_interval_secs must be greater than 0"
            );
            anyhow::ensure!(
                self.workflow_retry.batch_size > 0,
                "workflow_retry.batch_size must be greater than 0"
            );
            anyhow::ensure!(
                self.workflow_retry.default_max_attempts > 0,
                "workflow_retry.default_max_attempts must be greater than 0"
            );
            anyhow::ensure!(
                self.workflow_retry.default_backoff_multiplier >= 1.0,
                "workflow_retry.default_backoff_multiplier must be >= 1.0"
            );
            anyhow::ensure!(
                self.workflow_retry.default_max_backoff_secs
                    >= self.workflow_retry.default_initial_backoff_secs,
                "workflow_retry.default_max_backoff_secs must be >= default_initial_backoff_secs"
            );
        }

        if self.child_reconciler.enabled {
            anyhow::ensure!(
                self.child_reconciler.poll_interval_secs > 0,
                "child_reconciler.poll_interval_secs must be greater than 0"
            );
            anyhow::ensure!(
                self.child_reconciler.batch_size > 0,
                "child_reconciler.batch_size must be greater than 0"
            );
        }

        // Validate background jobs configuration
        if self.background_jobs.metrics_enabled {
            anyhow::ensure!(
                self.background_jobs.metrics_interval_secs > 0,
                "background_jobs.metrics_interval_secs must be greater than 0"
            );
        }

        if self.background_jobs.retention_enabled {
            anyhow::ensure!(
                self.background_jobs.retention_interval_secs > 0,
                "background_jobs.retention_interval_secs must be greater than 0"
            );
            anyhow::ensure!(
                self.background_jobs.retention_days.workflow_executions > 0,
                "background_jobs.retention_days.workflow_executions must be greater than 0"
            );
            anyhow::ensure!(
                self.background_jobs.retention_days.execution_logs > 0,
                "background_jobs.retention_days.execution_logs must be greater than 0"
            );
            anyhow::ensure!(
                self.background_jobs.retention_days.journal_entries > 0,
                "background_jobs.retention_days.journal_entries must be greater than 0"
            );
            anyhow::ensure!(
                self.background_jobs.retention_days.task_executions > 0,
                "background_jobs.retention_days.task_executions must be greater than 0"
            );
            anyhow::ensure!(
                self.background_jobs.retention_days.outbox_queue > 0,
                "background_jobs.retention_days.outbox_queue must be greater than 0"
            );
        }

        anyhow::ensure!(
            self.polling.max_waiters_per_queue > 0,
            "max_waiters_per_queue must be greater than 0"
        );

        // Validate sync-match configuration
        if self.polling.use_sync_match {
            anyhow::ensure!(
                self.polling.routing_cleanup_interval_secs > 0,
                "routing_cleanup_interval_secs must be greater than 0"
            );
        }

        // A payload must fit in a message with room for the activation around
        // it, and a message must at least hold what every SDK sends by default.
        anyhow::ensure!(
            self.limits.grpc_max_message_bytes
                >= orcher_core::grpc::payload_limits::LEGACY_RECEIVE_LIMIT_BYTES,
            "limits.grpc_max_message_bytes ({}) must be at least 4 MiB (4194304), the gRPC default",
            self.limits.grpc_max_message_bytes
        );
        anyhow::ensure!(
            self.limits.payload_max_bytes > 0
                && self.limits.payload_max_bytes < self.limits.grpc_max_message_bytes,
            "limits.payload_max_bytes ({}) must be greater than 0 and less than \
             limits.grpc_max_message_bytes ({})",
            self.limits.payload_max_bytes,
            self.limits.grpc_max_message_bytes
        );
        if let Some(journal_max_bytes) = self.limits.journal_max_bytes {
            anyhow::ensure!(
                journal_max_bytes >= self.limits.grpc_max_message_bytes,
                "limits.journal_max_bytes ({}) must be at least limits.grpc_max_message_bytes ({})",
                journal_max_bytes,
                self.limits.grpc_max_message_bytes
            );
        }

        // Validate security configuration
        anyhow::ensure!(
            self.security.tenancy != Some(orcher_core::auth::Tenancy::Multi)
                || matches!(
                    self.security.auth_mode,
                    AuthMode::ApiKey | AuthMode::ApiKeyAndMtls | AuthMode::Oidc
                ),
            "security.tenancy 'multi' needs every caller identified by a credential that \
             names its organization: set security.auth_mode to 'api-key', \
             'api-key-and-mtls' or 'oidc'"
        );
        anyhow::ensure!(
            self.security.auth_mode != AuthMode::Oidc || self.security.oidc.is_some(),
            "security.auth_mode 'oidc' needs the provider: set [security.oidc] issuer and audience"
        );
        if let Some(oidc) = &self.security.oidc {
            anyhow::ensure!(
                oidc.issuer.starts_with("https://") || oidc.issuer.starts_with("http://"),
                "security.oidc.issuer must be the provider's issuer URL"
            );
            anyhow::ensure!(
                !oidc.audience.is_empty(),
                "security.oidc.audience must name this engine at the provider"
            );
            anyhow::ensure!(
                oidc.stale_keys_secs >= MIN_STALE_KEYS_SECS,
                "security.oidc.stale_keys_secs is {}; at least {MIN_STALE_KEYS_SECS}: the \
                 provider's keys are fetched again up to 15 minutes after the last fetch, and \
                 below that they would be too old to use between two fetches that work",
                oidc.stale_keys_secs
            );
        }
        if matches!(
            self.security.auth_mode,
            AuthMode::Mtls | AuthMode::ApiKeyAndMtls
        ) {
            anyhow::ensure!(
                self.security.tls.is_some(),
                "TLS configuration is required when auth_mode is 'mtls' or 'api-key-and-mtls'"
            );
            // The client certificate is the credential: a server that does
            // not ask for one lets every caller in unauthenticated.
            anyhow::ensure!(
                self.security
                    .tls
                    .as_ref()
                    .is_some_and(|tls| tls.require_client_cert),
                "tls.require_client_cert must be true when auth_mode is 'mtls' or \
                 'api-key-and-mtls': without it no client certificate is checked"
            );
        }

        if let Some(ref tls) = self.security.tls {
            anyhow::ensure!(!tls.cert_path.is_empty(), "tls.cert_path cannot be empty");
            anyhow::ensure!(!tls.key_path.is_empty(), "tls.key_path cannot be empty");
            if tls.require_client_cert {
                anyhow::ensure!(
                    tls.ca_cert_path.is_some(),
                    "tls.ca_cert_path is required when require_client_cert is true"
                );
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Secrets of several shapes, put in the file wrongly in several ways or
    /// in place of any value of the example file, never come back in the
    /// error.
    #[test]
    fn secrets_put_anywhere_in_the_file_do_not_come_back() {
        let example = include_str!("../config.example.toml");
        let secrets = [
            ("base64", "c2VjcmV0LXNpZ25pbmcta2V5LTMyLWJ5dGVzLWxvbmc="),
            ("hex", "9f86d081884c7d659a2feaa0c55ad015"),
            ("hex from a letter", "f86d081884c7d659a2feaa0c55ad015a"),
            ("digits", "4815162342"),
            ("url", "postgresql://orcher:hunter2pass@db:5432/orcher"),
            (
                "url with =",
                "postgresql://orcher:hunter2pass@db/orcher?sslmode=require",
            ),
            ("quotes", "hunter2`pass\"word'x"),
        ];
        let mut leaks = std::collections::BTreeSet::new();
        let mut check = |how: &str, shape: &str, secret: &str, contents: String| {
            if let Err(e) = OrchestratorConfig::from_toml(&contents) {
                let out = format!("{e:#} {e:?}");
                let core = if secret.contains("hunter2") {
                    "hunter2"
                } else {
                    secret.trim_end_matches('=')
                };
                if out.contains(core) {
                    leaks.insert(format!("{how} / {shape}: {e:#}"));
                }
            }
        };
        for (shape, s) in secrets {
            check("alone on a line", shape, s, format!("[storage]\n{s}\n"));
            check(
                "line break in a quoted value",
                shape,
                s,
                format!("[storage]\ndatabase_url = \"\n{s}\"\n"),
            );
            check("as a section", shape, s, format!("[{s}]\nx = 1\n"));
            check("as a key", shape, s, format!("[storage]\n{s} = 1\n"));
            check(
                "as a key twice",
                shape,
                s,
                format!("[storage]\n\"{s}\" = 1\n\"{s}\" = 2\n"),
            );
            check(
                "after a value",
                shape,
                s,
                format!("[storage]\ndatabase_url = \"x\" {s}\n"),
            );
            check("whole section", shape, s, format!("storage = '{s}'\n"));
            check(
                "escaped",
                shape,
                s,
                format!("storage = \"\\u0068{}\"\n", s.replace('"', "\\\"")),
            );
            // In place of every value of the example file.
            let mut section = String::new();
            for line in example.lines() {
                let line = line.trim().trim_start_matches("# ").trim();
                if line.starts_with('[') && line.ends_with(']') {
                    section = line.to_string();
                    continue;
                }
                let Some((key, _)) = line.split_once(" = ") else {
                    continue;
                };
                if super::plain(key).is_none() {
                    continue;
                }
                for q in [
                    s.to_string(),
                    format!("\"{s}\""),
                    format!("'{s}'"),
                    format!("\"\"\"{s}\"\"\""),
                    format!("[\"{s}\"]"),
                    format!("{{ a = \"{s}\" }}"),
                ] {
                    let c = format!("{section}\n{key} = {q}\n");
                    if toml::from_str::<toml::Value>(&c).is_err()
                        && q.starts_with('"')
                        && !s.contains('"')
                    {
                        continue;
                    }
                    check(
                        &format!("value of {section} {key} written {}", &q[..1]),
                        shape,
                        s,
                        c,
                    );
                }
            }
        }
        assert!(leaks.is_empty(), "{leaks:#?}");
    }

    /// A file that cannot be read is reported by line, column and setting,
    /// with what was expected, but never with the text of the line or its
    /// value.
    #[test]
    fn an_unreadable_file_is_reported_without_its_text() {
        let secret = "s3cr3t-pa55";
        let url = format!("postgresql://orcher:{secret}@db:5432/orcher");
        let cases = [
            (
                format!("[storage]\ndatabase_url = \"{url}\n"),
                "line 2, column",
                Some("`storage.database_url`"),
            ),
            (
                format!("[storage]\ndatabase_url = {url}\n"),
                "line 2, column 16",
                Some("`storage.database_url`"),
            ),
            (
                format!("[server]\ngrpc_addr = \"127.0.0.1:50051\"\n\n[limits]\npayload_max_bytes = \"{url}\"\n"),
                "line 5, column 21",
                Some("`limits.payload_max_bytes`"),
            ),
            (format!("{url}\n"), "line 1, column", None),
            (
                format!("[storage]\n\"{url}\" = 1\n"),
                "`storage.…`",
                None,
            ),
        ];
        for (contents, at, setting) in cases {
            let reported = format!(
                "{:#}",
                OrchestratorConfig::from_toml(&contents).unwrap_err()
            );
            assert!(!reported.contains(secret), "{reported}");
            assert!(!reported.contains("orcher:"), "{reported}");
            assert!(reported.contains(at), "{reported}");
            if let Some(setting) = setting {
                assert!(reported.contains(setting), "{reported}");
            }
        }
        // What was expected is kept.
        let reported = format!(
            "{:#}",
            OrchestratorConfig::from_toml("[limits]\npayload_max_bytes = \"many\"\n").unwrap_err()
        );
        assert!(reported.contains("expected"), "{reported}");
        assert!(!reported.contains("many"), "{reported}");
    }

    #[test]
    fn test_default_config() {
        let config = OrchestratorConfig::default();
        assert_eq!(config.server.grpc_addr, "127.0.0.1:50051");
        assert_eq!(config.server.http_addr, "127.0.0.1:8080");
        assert!(config.retired_sections.is_empty());
    }

    /// The worker stream is served unless turned off, whether the config
    /// says nothing, has a section without the setting, or turns it off.
    #[test]
    fn the_worker_stream_is_served_unless_turned_off() {
        assert!(OrchestratorConfig::default().worker_sessions.enabled);
        let read = |text: &str| -> WorkerSessionsConfig { toml::from_str(text).unwrap() };
        assert!(read("").enabled);
        assert!(read("enabled = true").enabled);
        assert!(!read("enabled = false").enabled);
    }

    #[test]
    fn a_payload_limit_must_fit_inside_the_message_limit() {
        let mut config = OrchestratorConfig::default();
        assert_eq!(config.limits.grpc_max_message_bytes, 32 * 1024 * 1024);
        assert_eq!(config.limits.payload_max_bytes, 8 * 1024 * 1024);
        assert!(config.validate().is_ok());

        config.limits.payload_max_bytes = config.limits.grpc_max_message_bytes;
        assert!(config.validate().is_err());

        config.limits = LimitsConfig::default();
        config.limits.grpc_max_message_bytes = 1024 * 1024;
        config.limits.payload_max_bytes = 512 * 1024;
        assert!(config.validate().is_err(), "below the gRPC default");
    }

    /// The journal limit follows the message limit unless it is set: an
    /// engine whose message limit was raised, in its file or its
    /// environment, starts as before. One set below the message limit is
    /// refused.
    #[test]
    fn the_journal_limit_is_the_message_limit_unless_set() {
        let mut config = OrchestratorConfig::default();
        assert_eq!(config.limits.journal_max_bytes, None);
        assert_eq!(
            config.limits.payload_limits().journal_max_bytes,
            32 * 1024 * 1024
        );

        // Raised, as a file or ORCHER_GRPC_MAX_MESSAGE_BYTES sets it after the
        // defaults: the journal limit is resolved from the final value.
        config.limits.grpc_max_message_bytes = 64 * 1024 * 1024;
        assert!(config.validate().is_ok());
        let limits = config.limits.payload_limits();
        assert_eq!(limits.journal_max_bytes, limits.max_message_bytes);

        config.limits.journal_max_bytes = Some(32 * 1024 * 1024);
        assert!(config.validate().is_err(), "below the message limit");
        config.limits.journal_max_bytes = Some(128 * 1024 * 1024);
        assert!(config.validate().is_ok());
        assert_eq!(
            config.limits.payload_limits().journal_max_bytes,
            128 * 1024 * 1024
        );
    }

    #[test]
    fn the_limits_are_read_from_a_config_file() {
        let config: OrchestratorConfig = toml::from_str(
            r#"
            [server]
            grpc_addr = "0.0.0.0:50051"
            http_addr = "0.0.0.0:8001"
            max_concurrent_streams = 1000
            [orchestrator]
            max_workers = 1
            max_concurrent_tasks = 1
            heartbeat_timeout_secs = 90
            [storage]
            database_url = "postgresql://localhost/orcher"
            [logging]
            level = "info"
            format = "json"
            [health]
            readiness_enabled = true
            liveness_enabled = true
            [limits]
            grpc_max_message_bytes = 67108864
            payload_max_bytes = 16777216
            "#,
        )
        .expect("parse");
        assert_eq!(config.limits.grpc_max_message_bytes, 64 * 1024 * 1024);
        assert_eq!(config.limits.payload_max_bytes, 16 * 1024 * 1024);
        assert_eq!(
            config.limits.payload_limits().journal_max_bytes,
            64 * 1024 * 1024,
            "a file raising the message limit raises the journal limit"
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_success() {
        let config = OrchestratorConfig::default();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_empty_database_url() {
        let mut config = OrchestratorConfig::default();
        config.storage.database_url = String::new();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_workflow_retry_config_defaults() {
        let config = WorkflowRetryConfig::default();
        assert!(config.enabled);
        assert_eq!(config.poll_interval_secs, 30);
        assert_eq!(config.batch_size, 50);
        assert_eq!(config.default_max_attempts, 3);
        assert_eq!(config.default_initial_backoff_secs, 1);
        assert_eq!(config.default_backoff_multiplier, 2.0);
        assert_eq!(config.default_max_backoff_secs, 300);
    }

    #[test]
    fn test_validate_workflow_retry_config() {
        let config = OrchestratorConfig::default();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_workflow_retry_zero_poll_interval() {
        let mut config = OrchestratorConfig::default();
        config.workflow_retry.poll_interval_secs = 0;
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("workflow_retry.poll_interval_secs must be greater than 0"));
    }

    #[test]
    fn test_validate_workflow_retry_zero_batch_size() {
        let mut config = OrchestratorConfig::default();
        config.workflow_retry.batch_size = 0;
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("workflow_retry.batch_size must be greater than 0"));
    }

    #[test]
    fn test_validate_workflow_retry_zero_max_attempts() {
        let mut config = OrchestratorConfig::default();
        config.workflow_retry.default_max_attempts = 0;
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("workflow_retry.default_max_attempts must be greater than 0"));
    }

    #[test]
    fn test_validate_workflow_retry_invalid_backoff_multiplier() {
        let mut config = OrchestratorConfig::default();
        config.workflow_retry.default_backoff_multiplier = 0.5;
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("workflow_retry.default_backoff_multiplier must be >= 1.0"));
    }

    #[test]
    fn test_validate_workflow_retry_max_backoff_less_than_initial() {
        let mut config = OrchestratorConfig::default();
        config.workflow_retry.default_initial_backoff_secs = 100;
        config.workflow_retry.default_max_backoff_secs = 50;
        let result = config.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains(
            "workflow_retry.default_max_backoff_secs must be >= default_initial_backoff_secs"
        ));
    }

    #[test]
    fn test_polling_config_defaults() {
        let config = PollingConfig::default();
        // claim_timeout_secs is environment-aware: 60s for debug, 300s for release
        let expected_claim_timeout = if cfg!(debug_assertions) { 60 } else { 300 };
        assert_eq!(config.claim_timeout_secs, expected_claim_timeout);
        assert_eq!(config.poll_timeout_secs, 60);
        // reclaim_interval_secs is environment-aware: 5s for debug, 10s for release
        let expected_reclaim_interval = if cfg!(debug_assertions) { 5 } else { 10 };
        assert_eq!(config.reclaim_interval_secs, expected_reclaim_interval);
        assert!(config.enable_notifications);
    }

    /// The shipped example is a working configuration.
    #[test]
    fn the_example_config_loads_and_validates() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/config.example.toml");
        let config = OrchestratorConfig::load_from_file(path).expect("example config loads");
        config.validate().expect("example config validates");
    }

    #[test]
    fn test_validate_polling_config() {
        let config = OrchestratorConfig::default();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_claim_timeout_too_short() {
        let mut config = OrchestratorConfig::default();
        config.polling.claim_timeout_secs = 5;
        config.polling.reclaim_interval_secs = 10;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_zero_claim_timeout() {
        let mut config = OrchestratorConfig::default();
        config.polling.claim_timeout_secs = 0;
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("claim_timeout_secs must be greater than 0"));
    }

    #[test]
    fn test_timeout_watcher_config_defaults() {
        let config = TimeoutWatcherConfig::default();
        assert!(config.enabled);
        assert_eq!(config.poll_interval_secs, 5);
        assert_eq!(config.batch_size, 100);
        assert!(config.enable_schedule_to_start);
        assert!(config.enable_start_to_close);
        assert!(config.enable_heartbeat);
        assert!(config.enable_workflow_timeout);
        assert_eq!(config.grace_period_secs, 5);
        assert_eq!(config.default_heartbeat_timeout_secs, 30);
    }

    #[test]
    fn test_validate_timeout_watcher_config() {
        let config = OrchestratorConfig::default();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_timeout_watcher_zero_poll_interval() {
        let mut config = OrchestratorConfig::default();
        config.timeout_watcher.poll_interval_secs = 0;
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("timeout_watcher.poll_interval_secs must be greater than 0"));
    }

    #[test]
    fn test_validate_timeout_watcher_zero_batch_size() {
        let mut config = OrchestratorConfig::default();
        config.timeout_watcher.batch_size = 0;
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("timeout_watcher.batch_size must be greater than 0"));
    }

    // ========================================================================
    // Sync-Match Configuration Tests
    // ========================================================================

    #[test]
    fn test_sync_match_config_defaults() {
        let config = PollingConfig::default();
        // Sync-match defaults (disabled by default unless env var set)
        assert!(!config.use_sync_match || std::env::var("ORCHER_USE_SYNC_MATCH").is_ok());
        assert_eq!(config.max_waiters_per_queue, 10_000);
        assert_eq!(config.routing_cleanup_interval_secs, 30);
    }

    #[test]
    fn test_sync_match_to_routing_config() {
        let polling = PollingConfig {
            use_sync_match: true,
            max_waiters_per_queue: 5000,
            routing_cleanup_interval_secs: 45,
            ..Default::default()
        };

        let routing = polling.to_routing_config();

        assert!(routing.enabled);
        assert_eq!(routing.max_waiters_per_queue, 5000);
        assert_eq!(routing.cleanup_interval_secs, 45);
    }

    /// Sync-match hands work over in-process, with the outbox in PostgreSQL
    /// as its durability; it needs no Redis, and enabling it must not ask
    /// for any.
    #[test]
    fn sync_match_needs_no_redis() {
        let mut config = OrchestratorConfig::default();
        config.polling.use_sync_match = true;
        assert!(config.validate().is_ok(), "{:?}", config.validate());
    }

    #[test]
    fn test_validate_sync_match_max_waiters() {
        let mut config = OrchestratorConfig::default();
        config.polling.use_sync_match = true;
        config.polling.max_waiters_per_queue = 0;

        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("max_waiters_per_queue must be greater than 0"));
    }

    #[test]
    fn test_validate_sync_match_valid_config() {
        let mut config = OrchestratorConfig::default();
        config.polling.use_sync_match = true;

        let result = config.validate();
        assert!(result.is_ok());
    }
}

/// Whether `addr` (`host:port`) is this machine's loopback, so that only
/// processes on it can connect.
fn is_loopback(addr: &str) -> bool {
    if let Ok(socket) = addr.parse::<std::net::SocketAddr>() {
        return socket.ip().is_loopback();
    }
    let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host);
    host.eq_ignore_ascii_case("localhost")
}

#[cfg(test)]
mod section_defaults {
    use super::OrchestratorConfig;

    /// The file shipped in infra/k8s/deploy/configmap.yaml names only the
    /// sections an operator has an opinion about. It must parse.
    #[test]
    fn a_file_without_the_tuning_sections_parses() {
        let toml = r#"
            [server]
            grpc_addr = "0.0.0.0:50051"
            http_addr = "0.0.0.0:8080"
            max_concurrent_streams = 1000

            [storage]
            database_url = "postgresql://example"

            [logging]
            level = "info"
            format = "json"
        "#;
        let config = OrchestratorConfig::from_toml(toml).expect("shipped shape parses");
        assert_eq!(config.logging.level.as_deref(), Some("info"));
        assert_eq!(config.logging.format.as_deref(), Some("json"));
        assert_eq!(
            config.polling.claim_timeout_secs,
            super::PollingConfig::default().claim_timeout_secs
        );
        assert_eq!(config.security.auth_mode, super::AuthMode::None);
        // Files written before tenancy was declared leave it to be inferred.
        assert_eq!(config.security.tenancy, None);
        // Files written before the child reconciler existed get it, on.
        assert!(config.child_reconciler.enabled);
        assert_eq!(config.child_reconciler.poll_interval_secs, 5);
        assert_eq!(config.child_reconciler.batch_size, 500);
        // And the release of a dead worker process's claims, on.
        assert!(config.worker_liveness.enabled);
        assert_eq!(config.worker_liveness.lapse_secs(), 15);
        assert_eq!(config.worker_liveness.disconnect_grace_ms, 2000);
    }

    #[test]
    fn a_file_with_only_security_section_parses_and_defaults_the_rest() {
        let toml = r#"
            [security]
            auth_mode = "none"
        "#;
        let config: OrchestratorConfig =
            toml::from_str(toml).expect("config with only security section parses");
        assert_eq!(config.security.auth_mode, super::AuthMode::None);
        assert_eq!(config.server.grpc_addr, "127.0.0.1:50051");
        assert_eq!(config.server.http_addr, "127.0.0.1:8080");
        assert_eq!(config.storage.database_url, "postgresql://localhost/orcher");
        // An unset [logging] leaves the level to the command line, the
        // environment, or the engine's own default.
        assert_eq!(config.logging.level, None);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn an_empty_config_file_parses_and_matches_default() {
        let toml = "";
        let config: OrchestratorConfig = toml::from_str(toml).expect("empty config parses");
        let default_config = OrchestratorConfig::default();
        assert_eq!(
            toml::to_string(&config).expect("serialize parsed"),
            toml::to_string(&default_config).expect("serialize default")
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn a_partly_filled_section_defaults_its_omitted_fields_and_other_sections() {
        let toml = r#"
            [server]
            grpc_addr = "0.0.0.0:50051"
        "#;
        let config: OrchestratorConfig =
            toml::from_str(toml).expect("partly filled server section parses");
        let default_config = OrchestratorConfig::default();
        assert_eq!(config.server.grpc_addr, "0.0.0.0:50051");
        assert_eq!(config.server.http_addr, default_config.server.http_addr);
        assert_eq!(
            config.server.max_concurrent_streams,
            default_config.server.max_concurrent_streams
        );
        assert_eq!(
            config.storage.database_url,
            default_config.storage.database_url
        );
        assert!(config.validate().is_ok());
    }

    /// Files written while worker affinity existed set its three keys. The
    /// journal holder replaced it and they do nothing, but such a file still
    /// loads, even with values the old validation refused, and the engine
    /// names them in a warning.
    #[test]
    fn a_file_setting_the_worker_affinity_keys_parses_and_names_them() {
        let toml = r#"
            [polling]
            use_sync_match = true
            max_waiters_per_queue = 10000
            affinity_enabled = true
            affinity_lease_secs = 0
            affinity_max_lease_secs = 600
            routing_cleanup_interval_secs = 30
        "#;
        let config: OrchestratorConfig =
            toml::from_str(toml).expect("file with the affinity keys parses");
        assert_eq!(
            config.polling.ignored_affinity_settings(),
            [
                "affinity_enabled",
                "affinity_lease_secs",
                "affinity_max_lease_secs"
            ]
        );
        assert!(config.validate().is_ok(), "{:?}", config.validate());
    }

    /// The `[orchestrator]` and `[health]` sections were never read. A file
    /// written with them still loads, and the engine names them in a
    /// warning.
    #[test]
    fn the_retired_sections_load_and_are_named() {
        let toml = r#"
            [orchestrator]
            max_workers = 100
            heartbeat_timeout_secs = 90

            [health]
            readiness_enabled = true

            [server]
            grpc_addr = "0.0.0.0:50051"
        "#;
        let config = OrchestratorConfig::from_toml(toml).expect("retired sections load");
        assert_eq!(config.retired_sections, ["orchestrator", "health"]);
        assert_eq!(config.server.grpc_addr, "0.0.0.0:50051");
    }

    /// A key the engine does not read used to be dropped without a word, so
    /// a mistyped setting left its default in force. It now stops the start,
    /// naming the key.
    #[test]
    fn an_unknown_setting_is_refused_by_name() {
        let toml = r#"
            [server]
            grpc_adr = "0.0.0.0:50051"

            [storage]
            database_url = "postgresql://example"

            [polling]
            batch_size = 10

            [tuning]
            fast = true
        "#;
        let err = OrchestratorConfig::from_toml(toml)
            .expect_err("unknown settings are refused")
            .to_string();
        assert!(err.contains("`server.grpc_adr`"), "{err}");
        assert!(err.contains("`tuning`"), "{err}");
        assert!(!err.contains("database_url"), "{err}");
    }

    /// Every config file the repository ships loads with no unknown keys and
    /// no retired sections.
    #[test]
    fn the_shipped_config_files_load() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut files = vec![dir.join("config.example.toml")];
        for entry in std::fs::read_dir(dir.join("config")).expect("config folder") {
            let path = entry.expect("config entry").path();
            if path.extension().is_some_and(|e| e == "toml") {
                files.push(path);
            }
        }
        // The Kubernetes bundle's config map carries a file too, indented
        // under `config.toml: |`.
        files.push(dir.join("../../infra/k8s/deploy/configmap.yaml"));
        assert!(files.len() > 2);
        for path in files {
            let mut contents = std::fs::read_to_string(&path).expect("read");
            if path.extension().is_some_and(|e| e == "yaml") {
                contents = contents
                    .split_once("config.toml: |\n")
                    .expect("config map holds config.toml")
                    .1
                    .lines()
                    .take_while(|line| line.is_empty() || line.starts_with("    "))
                    .map(|line| line.strip_prefix("    ").unwrap_or(line))
                    .collect::<Vec<_>>()
                    .join("\n");
            }
            let config = OrchestratorConfig::from_toml(&contents)
                .unwrap_or_else(|e| panic!("{}: {e:#}", path.display()));
            assert!(
                config.retired_sections.is_empty(),
                "{}: {:?}",
                path.display(),
                config.retired_sections
            );
            // [logging] is read now, so a format logging refuses would
            // stop the start.
            if let Some(format) = &config.logging.format {
                format
                    .parse::<orcher_monitoring::logging::LogFormat>()
                    .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            }
        }
    }

    #[test]
    fn a_file_without_the_worker_affinity_keys_names_none() {
        let toml = r#"
            [polling]
            use_sync_match = true
            max_waiters_per_queue = 10000
        "#;
        let config: OrchestratorConfig =
            toml::from_str(toml).expect("file without the affinity keys parses");
        assert!(config.polling.ignored_affinity_settings().is_empty());
        assert!(OrchestratorConfig::default()
            .polling
            .ignored_affinity_settings()
            .is_empty());
    }

    #[test]
    fn a_worker_must_lapse_after_two_refreshes_and_before_its_claims_time_out() {
        let mut config = OrchestratorConfig::default();
        assert!(config.validate().is_ok());
        config.worker_liveness.missed_refreshes = 1;
        assert!(config.validate().is_err());
        config.worker_liveness.missed_refreshes = 3;
        config.worker_liveness.refresh_interval_secs = 0;
        assert!(config.validate().is_err());
        config.worker_liveness.refresh_interval_secs = config.polling.claim_timeout_secs;
        assert!(config.validate().is_err());
        // Off, it is not held to any of it.
        config.worker_liveness.enabled = false;
        assert!(config.validate().is_ok());
    }

    /// Many tenants are told apart by their credentials, so `multi` needs
    /// every caller to present one that names its organisation.
    #[test]
    fn many_tenants_need_api_keys() {
        use orcher_core::auth::Tenancy;
        let mut config = OrchestratorConfig::default();
        config.security.tenancy = Some(Tenancy::Multi);
        for mode in [super::AuthMode::None, super::AuthMode::Mtls] {
            config.security.auth_mode = mode;
            let error = config.validate().unwrap_err().to_string();
            assert!(error.contains("security.tenancy 'multi'"), "{error}");
        }
        config.security.auth_mode = super::AuthMode::ApiKey;
        assert!(config.validate().is_ok());

        config.security.tenancy = Some(Tenancy::Single);
        config.security.auth_mode = super::AuthMode::None;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn tenancy_is_read_from_the_security_section() {
        let security: super::SecurityConfig =
            toml::from_str("auth_mode = \"api-key\"\ntenancy = \"multi\"").unwrap();
        assert_eq!(security.tenancy, Some(orcher_core::auth::Tenancy::Multi));
        assert!(toml::from_str::<super::SecurityConfig>("tenancy = \"several\"").is_err());
    }

    #[test]
    fn an_api_without_authentication_is_exposed_unless_it_listens_on_loopback() {
        let mut config = OrchestratorConfig::default();
        for addr in ["127.0.0.1:50051", "[::1]:50051", "localhost:50051"] {
            config.server.grpc_addr = addr.into();
            assert!(!config.exposes_unauthenticated_api(), "{addr}");
        }
        for addr in [
            "0.0.0.0:50051",
            "[::]:50051",
            "10.0.0.5:50051",
            "orcher:50051",
        ] {
            config.server.grpc_addr = addr.into();
            assert!(config.exposes_unauthenticated_api(), "{addr}");
        }
        // The REST API is the same API, on the HTTP address.
        config.server.grpc_addr = "127.0.0.1:50051".into();
        config.server.http_addr = "0.0.0.0:8080".into();
        assert!(config.exposes_unauthenticated_api());
        // Authenticated callers may come from anywhere.
        config.server.grpc_addr = "0.0.0.0:50051".into();
        for mode in [
            super::AuthMode::ApiKey,
            super::AuthMode::Mtls,
            super::AuthMode::ApiKeyAndMtls,
        ] {
            config.security.auth_mode = mode;
            assert!(!config.exposes_unauthenticated_api());
        }
    }

    /// A client certificate is the credential in the mTLS modes, so a server
    /// that would not ask for one does not start.
    #[test]
    fn mtls_needs_the_client_certificate_checked() {
        let mut config = OrchestratorConfig::default();
        let tls = super::TlsServerConfig {
            cert_path: "server.crt".into(),
            key_path: "server.key".into(),
            ca_cert_path: Some("ca.crt".into()),
            require_client_cert: false,
        };
        for mode in [super::AuthMode::Mtls, super::AuthMode::ApiKeyAndMtls] {
            config.security.auth_mode = mode;
            config.security.tls = Some(tls.clone());
            let error = config.validate().unwrap_err().to_string();
            assert!(
                error.contains("require_client_cert must be true"),
                "{error}"
            );

            config.security.tls = Some(super::TlsServerConfig {
                require_client_cert: true,
                ca_cert_path: None,
                ..tls.clone()
            });
            let error = config.validate().unwrap_err().to_string();
            assert!(error.contains("ca_cert_path is required"), "{error}");

            config.security.tls = Some(super::TlsServerConfig {
                require_client_cert: true,
                ..tls.clone()
            });
            assert!(config.validate().is_ok());
        }
        // TLS without mTLS authentication may leave client certificates out.
        config.security.auth_mode = super::AuthMode::ApiKey;
        config.security.tls = Some(tls);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn the_engine_listens_on_this_machine_unless_told_otherwise() {
        assert!(!OrchestratorConfig::default().exposes_unauthenticated_api());
    }

    #[test]
    fn oidc_needs_its_provider_and_identifies_tenants() {
        use orcher_core::auth::{OidcConfig, Tenancy};
        let provider = OidcConfig {
            issuer: "https://idp.example.com/realms/acme".into(),
            audience: "orcher".into(),
            organization_claim: Some("org_id".into()),
            scopes_claim: None,
            leeway_secs: 60,
            stale_keys_secs: 3600,
        };
        let mut config = OrchestratorConfig::default();
        config.security.auth_mode = super::AuthMode::Oidc;
        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains("[security.oidc]"), "{error}");

        config.security.oidc = Some(provider.clone());
        config.security.tenancy = Some(Tenancy::Multi);
        assert!(config.validate().is_ok());
        // An authenticated API, wherever it listens.
        config.server.grpc_addr = "0.0.0.0:50051".into();
        assert!(!config.exposes_unauthenticated_api());

        config.security.oidc = Some(OidcConfig {
            issuer: "idp.example.com".into(),
            ..provider.clone()
        });
        assert!(config.validate().is_err());

        // Keys that would go stale between two fetches that work.
        config.security.oidc = Some(OidcConfig {
            stale_keys_secs: 899,
            ..provider
        });
        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains("stale_keys_secs"), "{error}");
    }

    #[test]
    fn the_oidc_provider_is_read_from_the_security_section() {
        let security: super::SecurityConfig = toml::from_str(
            "auth_mode = \"oidc\"\n[oidc]\nissuer = \"https://idp.example.com/realms/acme\"\naudience = \"orcher\"\norganization_claim = \"org_id\"",
        )
        .unwrap();
        assert_eq!(security.auth_mode, super::AuthMode::Oidc);
        let oidc = security.oidc.unwrap();
        assert_eq!(oidc.audience, "orcher");
        assert_eq!(oidc.organization_claim.as_deref(), Some("org_id"));
        assert_eq!(oidc.leeway_secs, 60);
    }
}
