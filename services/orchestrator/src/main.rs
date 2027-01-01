//! ORCHER Orchestrator Service
//!
//! Central coordination service that manages workflow execution,
//! task scheduling, and worker coordination using the orcher-core library.

use anyhow::Result;
use clap::Parser;
use orcher_monitoring::logging::initialize_logging;
use std::path::PathBuf;
use tracing::{debug, info, warn};

mod admin;
mod config;
mod database_down;
mod env_settings;
mod health;
mod server;
mod shutdown;
mod ui;

/// ORCHER Orchestrator Service
#[derive(Parser, Debug)]
#[command(name = "orcher-orchestrator")]
#[command(about = "ORCHER central orchestration service", long_about = None)]
#[command(version)]
struct Cli {
    /// Configuration file path
    #[arg(short, long, value_name = "FILE", env = "ORCHER_ORCHESTRATOR_CONFIG")]
    config: Option<PathBuf>,

    /// gRPC server bind address
    #[arg(long, env = "GRPC_BIND_ADDR")]
    grpc_addr: Option<String>,

    /// HTTP server bind address (REST API, dashboard and health checks)
    #[arg(long, env = "HTTP_BIND_ADDR")]
    http_addr: Option<String>,

    /// Address Prometheus metrics are served on (default 127.0.0.1:9464)
    #[arg(long, env = "METRICS_BIND_ADDR")]
    metrics_addr: Option<String>,

    /// Database URL
    #[arg(long, env = "DATABASE_URL")]
    database_url: Option<String>,

    /// Log level, over `logging.level` in the config file (default info)
    #[arg(long, env = "LOG_LEVEL")]
    log_level: Option<String>,

    /// Serve the gRPC API without authentication on an address other machines
    /// can reach. Refused without this, because anyone who can connect can
    /// start, cancel and read every workflow. For a container whose port is
    /// published only to the host's loopback, or a private network; otherwise
    /// set `security.auth_mode`.
    #[arg(long, env = "ORCHER_INSECURE")]
    insecure: bool,

    /// Do not serve the dashboard on the HTTP port (same as `ui.enabled =
    /// false`): the REST API, health and metrics only.
    #[arg(long)]
    no_ui: bool,

    /// Log format (compact, json, pretty or bunyan), over `logging.format`
    /// in the config file (default compact)
    #[arg(long, env = "LOG_FORMAT")]
    log_format: Option<String>,

    /// Serve the engine when omitted.
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(clap::Subcommand, Debug)]
enum Command {
    /// Manage the engine's API keys in its database: issue a deployment's
    /// first key, or recover one that has lost them all.
    #[command(subcommand)]
    ApiKey(admin::ApiKeyCommand),
}

/// A worker that has not heartbeated for this long is reported degraded: it
/// is late, not gone. The SDKs heartbeat every 10 s.
const WORKER_DEGRADED_AFTER_SECS: i64 = 60;

/// And this long without one is reported offline. Matches what the console
/// tells the reader about staleness.
const WORKER_OFFLINE_AFTER_SECS: i64 = 300;

/// A worker whose connections here closed is taken for gone only once it
/// has not heartbeated for this long either: the SDKs heartbeat every 10 s,
/// over whichever engine they reach, and the first heartbeat after a closed
/// connection can be lost, so a live worker whose connection a load
/// balancer recycled is heard from within two intervals and some room.
const ACTOR_WORKER_QUIET: std::time::Duration = std::time::Duration::from_secs(25);

/// How long before the drain deadline a stopping engine closes the worker
/// sessions still open, so the gRPC server has ended every call by then.
const SESSION_CLOSE_MARGIN: std::time::Duration = std::time::Duration::from_secs(2);

#[tokio::main]
async fn main() -> Result<()> {
    // Load .env file from workspace root (best-effort, don't fail if missing)
    let mut env_loaded = false;
    for env_path in &[".env", "../.env", "../../.env"] {
        if std::path::Path::new(env_path).exists() {
            if let Err(_e) = dotenvy::from_path(env_path) {
                // Continue trying other paths
            } else {
                env_loaded = true;
                break;
            }
        }
    }

    let mut cli = Cli::parse();

    // An administrative command says what it did itself; the log carries only
    // what went wrong.
    // The file is read before the log starts, so that its [logging]
    // section takes effect; what is wrong with it is reported once the log
    // has started.
    let file = cli
        .config
        .as_ref()
        .map(config::OrchestratorConfig::load_from_file)
        .transpose();
    let logging = file
        .as_ref()
        .ok()
        .and_then(|file| file.as_ref())
        .map(|file| file.logging.clone())
        .unwrap_or_default();
    let log_format = cli
        .log_format
        .clone()
        .or(logging.format)
        .unwrap_or_else(|| "compact".to_string());
    let log_level = cli
        .log_level
        .clone()
        .or(logging.level)
        .unwrap_or_else(|| "info".to_string());

    if let Some(Command::ApiKey(command)) = cli.command.take() {
        initialize_logging("orchestrator", "warn", &log_format)?;
        env_settings::check()?;
        let config = load_configuration(&cli, file?)?;
        return admin::run(&config, command).await;
    }

    // Initialize logging using centralized orcher-monitoring
    initialize_logging("orchestrator", &log_level, &log_format)?;
    let file = file?;
    env_settings::check()?;

    if !env_loaded {
        debug!("No .env file found (checked .env, ../.env, ../../.env)");
    }

    if std::env::var("DATABASE_URL").is_err() {
        warn!("DATABASE_URL is not set — database connection will fail");
    }

    info!(
        service = "orchestrator",
        version = env!("CARGO_PKG_VERSION"),
        "Starting ORCHER Orchestrator Service"
    );

    // Load configuration
    let config = load_configuration(&cli, file)?;

    // The worker affinity settings, which the journal holder replaced. A file
    // that still sets them loads; say they do nothing rather than stay silent.
    // Only here, not in `load_configuration`: an `api-key` command prints its
    // key on stdout, where the log goes too.
    let ignored = config.polling.ignored_affinity_settings();
    if !ignored.is_empty() {
        warn!(
            settings = ?ignored,
            "These [polling] settings are ignored and can be removed; a later release will \
             refuse them. Worker affinity was replaced by holding a resumed run for the worker \
             process that keeps its journal"
        );
    }

    if !config.retired_sections.is_empty() {
        warn!(
            sections = ?config.retired_sections,
            "These config file sections do nothing and can be removed; a later release will \
             refuse them"
        );
    }

    refuse_unauthenticated_exposure(&config, cli.insecure)?;
    info!(
        grpc_addr = %config.server.grpc_addr,
        http_addr = %config.server.http_addr,
        "Configuration loaded successfully"
    );

    // Run the service
    run_service(config).await
}

/// The heartbeat timeout an attempt of a worker that heartbeats on its own runs
/// under when its task sets none: `ORCHER_DEFAULT_HEARTBEAT_TIMEOUT_SECS` if
/// set, `timeout_watcher.default_heartbeat_timeout_secs` otherwise. Zero, or a
/// timeout watcher that is off, gives none: nothing would enforce it.
fn default_heartbeat_timeout(config: &config::OrchestratorConfig) -> Option<std::time::Duration> {
    let secs = env_settings::number::<u64>("ORCHER_DEFAULT_HEARTBEAT_TIMEOUT_SECS")
        .unwrap_or(config.timeout_watcher.default_heartbeat_timeout_secs);
    let enforced = config.timeout_watcher.enabled && config.timeout_watcher.enable_heartbeat;
    (enforced && secs > 0).then(|| std::time::Duration::from_secs(secs))
}

/// Refuse to serve the API without authentication on an address other
/// machines can reach, unless told to (`--insecure`).
fn refuse_unauthenticated_exposure(
    config: &config::OrchestratorConfig,
    insecure: bool,
) -> Result<()> {
    if config.exposes_unauthenticated_api() {
        anyhow::ensure!(
            insecure,
            "The API would listen on {} (gRPC) and {} (HTTP) without authentication, open to \
             anyone who can reach those addresses. Set security.auth_mode (for example \
             \"api-key\"), listen on 127.0.0.1, or pass --insecure (ORCHER_INSECURE=true) to run \
             it open on purpose: in a container published only to the host's loopback, or on a \
             private network.",
            config.server.grpc_addr,
            config.server.http_addr
        );
        warn!(
            grpc_addr = %config.server.grpc_addr,
            http_addr = %config.server.http_addr,
            "The API is serving without authentication on an address other machines can reach \
             (--insecure). Anyone who can connect can start, cancel and read every workflow."
        );
    }

    Ok(())
}

fn load_configuration(
    cli: &Cli,
    file: Option<config::OrchestratorConfig>,
) -> Result<config::OrchestratorConfig> {
    let mut config = file.unwrap_or_default();

    // Override with environment variables (highest priority after CLI)
    if let Ok(database_url) = std::env::var("DATABASE_URL") {
        info!(
            source = "DATABASE_URL env var",
            "Using database URL from environment"
        );
        config.storage.database_url = database_url;
    }

    // The timeout watcher's pace, for an engine that must time a silent task
    // out within seconds — the contract suite's, say — without a config file.
    let env_number = env_settings::number::<i64>;
    if let Some(secs) = env_number("ORCHER_TIMEOUT_WATCHER_POLL_INTERVAL_SECS").filter(|s| *s > 0) {
        config.timeout_watcher.poll_interval_secs = secs as u64;
    }
    if let Some(secs) = env_number("ORCHER_TIMEOUT_WATCHER_GRACE_SECS").filter(|s| *s >= 0) {
        config.timeout_watcher.grace_period_secs = secs;
    }
    // The workflow retry scheduler's backstop poll. A scheduled retry wakes
    // the scheduler itself; the poll catches what that announcement missed.
    if let Some(secs) = env_number("ORCHER_WORKFLOW_RETRY_POLL_INTERVAL_SECS").filter(|s| *s > 0) {
        config.workflow_retry.poll_interval_secs = secs as u64;
    }
    // How soon a worker process that stops polling has its claims released.
    if let Some(on) = env_settings::flag("ORCHER_WORKER_LIVENESS_ENABLED") {
        config.worker_liveness.enabled = on;
    }
    if let Some(secs) = env_number("ORCHER_WORKER_LIVENESS_REFRESH_SECS").filter(|s| *s > 0) {
        config.worker_liveness.refresh_interval_secs = secs as u64;
    }
    if let Some(missed) = env_number("ORCHER_WORKER_LIVENESS_MISSED_REFRESHES").filter(|n| *n > 0) {
        config.worker_liveness.missed_refreshes = missed as u32;
    }
    // Serve the worker stream transport beside polling.
    if let Some(on) = env_settings::flag("ORCHER_WORKER_SESSIONS_ENABLED") {
        config.worker_sessions.enabled = on;
    }
    // How soon a worker process that drops its connections has its claims
    // released; 0 turns it off.
    if let Some(ms) = env_number("ORCHER_WORKER_DISCONNECT_GRACE_MS").filter(|n| *n >= 0) {
        config.worker_liveness.disconnect_grace_ms = ms as u64;
    }

    // How long a poll waits for its claim query before failing as UNAVAILABLE.
    if let Some(ms) = env_number("ORCHER_CLAIM_QUERY_TIMEOUT_MS").filter(|n| *n > 0) {
        config.polling.claim_query_timeout_ms = ms as u64;
    }

    // How often a waiting workflow poll reads every database; 0 turns the
    // marks of where runs are ready off.
    if let Some(ms) = env_number("ORCHER_FULL_LOOK_EVERY_MS").filter(|n| *n >= 0) {
        config.polling.full_look_every_ms = ms as u64;
    }

    // How large a message and a payload may be.
    if let Some(bytes) = env_number("ORCHER_GRPC_MAX_MESSAGE_BYTES").filter(|n| *n > 0) {
        config.limits.grpc_max_message_bytes = bytes as usize;
    }
    if let Some(bytes) = env_number("ORCHER_PAYLOAD_MAX_BYTES").filter(|n| *n > 0) {
        config.limits.payload_max_bytes = bytes as usize;
    }
    if let Some(bytes) = env_number("ORCHER_JOURNAL_MAX_BYTES").filter(|n| *n > 0) {
        config.limits.journal_max_bytes = Some(bytes as usize);
    }
    if let Some(secs) = env_number("ORCHER_ACTOR_STREAMS_KEEP_FOR_SECS").filter(|n| *n > 0) {
        config.actor_streams.keep_for_secs = secs as u64;
    }
    if let Some(chunks) = env_number("ORCHER_ACTOR_STREAMS_KEEP_CHUNKS").filter(|n| *n > 0) {
        config.actor_streams.keep_chunks = chunks as u64;
    }

    // External payload storage.
    if let Ok(backend) = std::env::var("ORCHER_PAYLOAD_STORAGE_BACKEND") {
        config.payload_storage.backend = backend.trim().to_string();
    }
    if let Some(bytes) = env_number("ORCHER_PAYLOAD_STORAGE_OFFLOAD_ABOVE_BYTES").filter(|n| *n > 0)
    {
        config.payload_storage.offload_above_bytes = bytes as u64;
    }
    if let Some(bytes) = env_number("ORCHER_PAYLOAD_STORAGE_MAX_PAYLOAD_BYTES").filter(|n| *n > 0) {
        config.payload_storage.max_payload_bytes = bytes as u64;
    }
    if let Some(secs) =
        env_number("ORCHER_PAYLOAD_STORAGE_UNREFERENCED_GRACE_SECS").filter(|n| *n > 0)
    {
        config.payload_storage.unreferenced_grace_secs = secs as u64;
    }

    // The dashboard
    if let Some(on) = env_settings::flag("ORCHER_UI_ENABLED") {
        config.ui.enabled = on;
    }
    if let Ok(dir) = std::env::var("ORCHER_UI_DIR") {
        if !dir.trim().is_empty() {
            config.ui.dir = dir.trim().to_string();
        }
    }

    // Override with CLI arguments (highest priority)
    if cli.no_ui {
        config.ui.enabled = false;
    }
    if let Some(grpc_addr) = &cli.grpc_addr {
        config.server.grpc_addr = grpc_addr.clone();
    }
    if let Some(http_addr) = &cli.http_addr {
        config.server.http_addr = http_addr.clone();
    }
    if let Some(metrics_addr) = &cli.metrics_addr {
        config.server.metrics_addr = metrics_addr.clone();
    }
    if let Some(secs) = env_settings::number::<u64>("ORCHER_SHUTDOWN_DRAIN_SECS") {
        config.server.drain_timeout_secs = secs;
    }
    if let Some(database_url) = &cli.database_url {
        config.storage.database_url = database_url.clone();
    }

    // Settings that used to choose a Redis dispatch path. Task delivery is
    // PostgreSQL-only, so nothing reads them; say so rather than ignore them.
    for retired in ["REDIS_URL", "ORCHER_USE_STREAMS", "COORDINATION_MODE"] {
        if std::env::var_os(retired).is_some() {
            warn!(
                setting = retired,
                "This setting has no effect: the orchestrator uses only PostgreSQL"
            );
        }
    }

    // Validate configuration
    config.validate()?;

    Ok(config)
}

async fn run_service(config: config::OrchestratorConfig) -> Result<()> {
    use orcher_core::actor::{ActorRouter, ActorStateStorage, ServiceRegistry};
    use orcher_core::engine::dispatch::PollingManager;
    use orcher_core::engine::queues::OutboxQueue;
    use orcher_core::engine::state::high_perf_cache::{HighPerfCache, HighPerfCacheConfig};
    use orcher_core::grpc::services::execution::ExecutionService;
    use orcher_core::grpc::services::query::QueryService;
    use orcher_core::grpc::services::workflow::WorkflowService;
    use orcher_core::grpc::services::ActorServiceImpl;
    use orcher_core::grpc::services::WorkerServiceImpl;
    use orcher_core::projections::WorkerStateProjection;
    use orcher_core::workflows::{
        ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
    };
    use orcher_events::prelude::{EventBus, EventBusConfig};
    use orcher_storage::repositories::domains::child_workflow::ChildWorkflowRepository;
    use orcher_storage::repositories::domains::coordination::CoordinationRepository;
    use orcher_storage::repositories::domains::coordination::OutboxRepository;
    use orcher_storage::repositories::domains::journal::JournalRepository;
    use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
    use orcher_storage::repositories::domains::worker::WorkerRepository;
    use orcher_storage::repositories::domains::workflow_execution::{
        WorkflowExecutionLogsRepository, WorkflowExecutionRepository,
    };
    use orcher_storage::repositories::PostgresExecutionLogRepository;
    use std::sync::Arc;
    use std::time::Duration;

    // Setup shutdown coordinator
    let shutdown = Arc::new(shutdown::ShutdownCoordinator::new());
    // The background loops the engine runs until it stops. Health reads them:
    // one that ends while the engine runs makes it neither ready nor live,
    // since nothing but a restart starts it again.
    let engine_loops = Arc::new(orcher_core::engine::loops::Loops::new());

    // Initialize PostgreSQL connection pool
    // Redacted: this line used to log the connection string verbatim,
    // password included, on every start.
    info!(
        database_url = %orcher_storage::setup::redact_connection_url(&config.storage.database_url),
        "Connecting to PostgreSQL"
    );
    // Pool size is configurable so multiple orchestrator instances can share one
    // PostgreSQL (each instance holds `max_connections`; N instances must fit under
    // the server's `max_connections`, default 100). Defaults preserve prior behavior
    // (80/20). For higher concurrency, enable PgBouncer (see docker/docker-compose.yml).
    let pg_max_connections = env_settings::number::<u32>("ORCHER_PG_MAX_CONNECTIONS").unwrap_or(80);
    // Half the pool is room for activations holding a connection while their
    // completion runs, and half for the work they wait on. Below this there is
    // too little of either to complete a workflow under load, and the engine
    // would accept work it could not finish.
    const MIN_PG_CONNECTIONS: u32 = 4;
    anyhow::ensure!(
        pg_max_connections >= MIN_PG_CONNECTIONS,
        "ORCHER_PG_MAX_CONNECTIONS is {pg_max_connections}; it must be at least \
         {MIN_PG_CONNECTIONS}"
    );
    let pg_min_connections = env_settings::number::<u32>("ORCHER_PG_MIN_CONNECTIONS").unwrap_or(20);
    //
    // Statement cache capacity optimization:
    // Each connection caches prepared statements to avoid repeated query planning.
    // Default is 100, but we increase to 256 for high-throughput claim queries.
    // A repeated query then skips planning.
    let connect_options = config
        .storage
        .database_url
        .parse::<sqlx::postgres::PgConnectOptions>()
        .map_err(|e| anyhow::anyhow!("Failed to parse database URL: {}", e))?
        .statement_cache_capacity(256); // Increase from default 100 for high-throughput

    // A connection opened before this process saw a statement refused as
    // prepared against an older schema is closed rather than handed out:
    // see orcher_storage::stale_plan.
    let pool = orcher_storage::backends::postgres::engine_pool_options(
        sqlx::postgres::PgPoolOptions::new(),
    )
    .max_connections(pg_max_connections)
    .min_connections(pg_min_connections)
    .acquire_timeout(Duration::from_secs(30))
    .idle_timeout(Duration::from_secs(600))
    .connect_with(connect_options)
    .await
    .map_err(|e| anyhow::anyhow!("Failed to connect to PostgreSQL: {}", e))?;
    info!(
        max_connections = pool.size(),
        "PostgreSQL connection pool created"
    );

    // Verify database connection
    sqlx::query("SELECT 1")
        .fetch_one(&pool)
        .await
        .map_err(|e| anyhow::anyhow!("Database health check failed: {}", e))?;
    info!("Database connection verified");
    // Said while it lasts when the server's connection limit is what
    // requests wait on: its refusals are otherwise never logged.
    orcher_storage::backends::postgres::connection_limit::watch(
        "database".to_string(),
        (*pool.connect_options()).clone(),
    );

    // Refuse to run against a schema this build does not match. Migrations are
    // applied by `orcher-migrate` (or the k8s migration Job), never by this
    // process — and until now nothing checked they had been. A stale schema
    // produced runtime failures that look exactly like product defects.
    orcher_storage::setup::ensure_schema_current(&pool)
        .await
        .map_err(|e| anyhow::anyhow!("{}", e))?;

    // ── Partitioned persistence: additional shard databases (opt-in) ──────────
    // ORCHER_SHARD_DATABASE_URLS (comma-separated) lists extra Postgres instances
    // holding shard ranges beyond the primary. Absent ⇒ single-pool, unchanged.
    // The primary is shard-pool 0 (also the coordination DB); each listed URL
    // becomes an additional pool. A MultiPoolRouter (built below) splits the shard
    // space into contiguous ranges across [primary, shard_1, …] so aggregate write
    // capacity grows with the database count. URLs are never logged (credentials).
    let shard_database_urls: Vec<String> = std::env::var("ORCHER_SHARD_DATABASE_URLS")
        .ok()
        .map(|s| {
            s.split(',')
                .map(|u| u.trim().to_string())
                .filter(|u| !u.is_empty())
                .collect()
        })
        .unwrap_or_default();

    let mut shard_pools: Vec<Arc<sqlx::PgPool>> = Vec::with_capacity(shard_database_urls.len());
    // For each shard database, the checks it missed because it did not answer
    // when the engine started, passed before it is first used.
    let mut shard_admissions: Vec<Option<orcher_storage::sharding::database_health::Admission>> =
        Vec::with_capacity(shard_database_urls.len());
    // For each of those, the identity the recorded list of databases gives
    // it, set once the lists are read: the database that answers later must
    // be that one.
    // `Some(None)` when the lists are not used, so there is no identity to
    // check; until it is set, such a database is not used.
    let mut shard_expected: Vec<Option<Arc<std::sync::OnceLock<Option<uuid::Uuid>>>>> =
        Vec::with_capacity(shard_database_urls.len());
    for url in &shard_database_urls {
        let opts = url
            .parse::<sqlx::postgres::PgConnectOptions>()
            .map_err(|e| anyhow::anyhow!("Failed to parse shard database URL: {}", e))?
            .statement_cache_capacity(256);
        let label = format!("shard database {}", shard_pools.len() + 1);
        // Its idle connections are not handed out while it does not answer.
        let shard_pool = orcher_storage::sharding::database_health::pool_options(
            orcher_storage::backends::postgres::engine_pool_options(
                sqlx::postgres::PgPoolOptions::new(),
            ),
            &opts,
        )
        .max_connections(pg_max_connections)
        .min_connections(pg_min_connections)
        .acquire_timeout(Duration::from_secs(30))
        .idle_timeout(Duration::from_secs(600))
        .connect_lazy_with(opts);
        // Where it really is: a database counted down below has its pool
        // pointed nowhere meanwhile.
        let real_options = (*shard_pool.connect_options()).clone();
        // One that does not answer is not a reason to refuse to start: a
        // running engine goes on without it, and so does one started now.
        // One that answers and refuses (a wrong password, a database that
        // does not exist) is a mistake in the configuration, and is.
        match shard_answers(&shard_pool).await {
            Ok(()) => {
                shard_admissions.push(None);
                shard_expected.push(None);
            }
            Err(ShardStart::Refused(e)) => {
                return Err(anyhow::anyhow!("Shard database health check failed: {}", e));
            }
            Err(ShardStart::DoesNotAnswer(e)) => {
                warn!(
                    database = %label,
                    error = %e,
                    "database does not answer at start: the engine starts without it, its runs \
                     wait, and it is checked and used once it answers"
                );
                orcher_storage::sharding::database_health::start_down(&shard_pool);
                let checked = label.clone();
                let expected = Arc::new(std::sync::OnceLock::new());
                shard_expected.push(Some(expected.clone()));
                shard_admissions.push(Some(Box::new(move |pool: sqlx::PgPool| {
                    let label = checked.clone();
                    let expected = expected.get().copied();
                    Box::pin(async move {
                        use orcher_storage::sharding::database_layouts::DatabaseLayouts;
                        let Some(expected) = expected else {
                            return Err(format!(
                                "{label} answers before the lists of databases were read, so \
                                 which database it is cannot be checked yet"
                            ));
                        };
                        if let Some(expected) = expected {
                            let found = DatabaseLayouts::identity(&pool)
                                .await
                                .map_err(|e| e.to_string())?;
                            if found != expected {
                                return Err(format!(
                                    "{label} is not the database engines ran with at its place \
                                     in ORCHER_SHARD_DATABASE_URLS: its identity is {found}, \
                                     where {expected} was recorded"
                                ));
                            }
                        }
                        orcher_storage::setup::ensure_schemas_current(&[(&label, &pool)])
                            .await
                            .map_err(|e| e.to_string())?;
                        orcher_storage::notifications::ensure_notifications_heard(&label, &pool)
                            .await
                    })
                })));
            }
        }
        orcher_storage::backends::postgres::connection_limit::watch(label, real_options);
        shard_pools.push(Arc::new(shard_pool));
    }
    if !shard_pools.is_empty() {
        info!(
            shard_db_count = shard_pools.len(),
            "partitioned persistence: shard databases connected"
        );
        // Each shard database holds workflows of its own, so each is held to
        // the same schema check as the primary, named by position in the
        // list rather than by URL. One that did not answer is checked when it
        // does, before it is used.
        let labels: Vec<String> = (1..=shard_pools.len())
            .map(|i| format!("shard database {i}"))
            .collect();
        let shards: Vec<(&str, &sqlx::PgPool)> = labels
            .iter()
            .map(String::as_str)
            .zip(shard_pools.iter().map(|p| &**p))
            .zip(&shard_admissions)
            .filter(|(_, admission)| admission.is_none())
            .map(|(shard, _)| shard)
            .collect();
        orcher_storage::setup::ensure_schemas_current(&shards)
            .await
            .map_err(|e| anyhow::anyhow!("{}", e))?;
    }

    // Engines hear each other's changes through LISTEN/NOTIFY on every
    // database. A pooler in transaction mode starts and serves as usual but
    // delivers no notifications, so refuse it here rather than run unheard.
    orcher_storage::notifications::ensure_notifications_heard("database", &pool)
        .await
        .map_err(|e| anyhow::anyhow!("{}", e))?;
    for (i, shard) in shard_pools.iter().enumerate() {
        if shard_admissions[i].is_some() {
            continue;
        }
        orcher_storage::notifications::ensure_notifications_heard(
            &format!("shard database {}", i + 1),
            shard,
        )
        .await
        .map_err(|e| anyhow::anyhow!("{}", e))?;
    }
    info!("Databases deliver notifications");

    // ── Cluster membership + shard-ownership fencing (opt-in) ─────────────────
    // With ORCHER_CLUSTER_ENABLED=true this node registers itself in
    // cluster_members and heartbeats on a timer, refreshing its view of the live
    // set, which feeds the contiguous shard-range ownership every node computes,
    // and maintains the fencing generations of the shards it holds. The ShardOwnership handle is injected
    // into the coordinator below so per-shard writes are guarded. With the flag off
    // (default), nothing here runs and single-node behavior is byte-identical.
    let mut shard_ownership: Option<Arc<orcher_cluster::ShardOwnership>> = None;
    // Kept to hand it the shard router once that exists, so it publishes each
    // acquired generation where the shard's rows are written.
    let mut cluster_membership: Option<
        Arc<orcher_storage::repositories::domains::cluster::ClusterMembershipRepository>,
    > = None;
    // Restricts claim queries to this node's shards. Set only when clustering is
    // on; `None` leaves every claim unfiltered, which is the single-node default.
    let mut claim_scope: Option<Arc<dyn orcher_storage::sharding::ClaimScope>> = None;
    // How many databases ownership aligns to: this engine's own list's until
    // the lists of databases are read, then the list new runs are made under,
    // which every engine agrees on while they are restarted with a new list.
    let databases_in_use = Arc::new(std::sync::atomic::AtomicUsize::new(shard_pools.len() + 1));
    // Who this engine is in the cluster, how stale a member has to be to be
    // out of it, and the heartbeat interval. Set only when clustering is on.
    let mut cluster_node: Option<(String, i64, i64)> = None;
    // How many engines share each fairness key's room: the live members with
    // clustering on, this one alone without it.
    let mut live_engines: orcher_core::fairness::refresh::LiveEngines = Arc::new(|| 1);
    // Releases the claims of engines that died, from the membership loop.
    // Filled in once the polling manager it offers the work to exists; until
    // then the loop has nothing to run.
    let dead_node_claims: Arc<
        std::sync::OnceLock<Arc<orcher_core::engine::dispatch::DeadNodeClaims>>,
    > = Arc::new(std::sync::OnceLock::new());
    // Stops the membership loop once the servers have drained; see the loop.
    let mut membership_stop: Option<(
        tokio::sync::watch::Sender<bool>,
        tokio::task::JoinHandle<()>,
    )> = None;
    // Relays a workflow completion to the node owning the workflow. Set only
    // when clustering and forwarding are both on.
    let mut owner_forwarder: Option<Arc<orcher_core::grpc::forward::OwnerForwarder>> = None;
    // This node's view of who is in the cluster. Set only with clustering on.
    let mut cluster_view: Option<Arc<dyn orcher_cluster::Membership>> = None;
    // Who owns each shard, as this node sees it. Set only with clustering on.
    let mut shard_map: Option<Arc<dyn orcher_cluster::ShardMap>> = None;
    if env_settings::flag("ORCHER_CLUSTER_ENABLED").unwrap_or(false) {
        use orcher_cluster::{ClusterStore, DbCluster, NodeId, ShardOwnership};
        use orcher_storage::repositories::domains::cluster::ClusterMembershipRepository;

        // The address peers dial to relay a request to this node. Without one,
        // the bind address is registered as before — peers recognise it as not
        // dialable and never relay here.
        let advertised = advertise_address(
            std::env::var("ORCHER_ADVERTISE_ADDR").ok(),
            config.cluster.advertise_address.as_deref(),
            &config.server.grpc_addr,
        );
        // Stable identity: ORCHER_NODE_ID, else an address of this node alone.
        let node_id = node_id(
            std::env::var("ORCHER_NODE_ID").ok(),
            advertised.as_deref(),
            &config.server.grpc_addr,
        )
        .map_err(anyhow::Error::msg)?;
        let address = advertised
            .clone()
            .unwrap_or_else(|| config.server.grpc_addr.clone());
        // Relaying to the owner, and the range-strict shard acquisition that
        // depends on it, are on by default with clustering. Off, ownership is
        // first-touch and every request is handled where it lands, as before.
        let forwarding_requested = env_settings::flag("ORCHER_CLUSTER_FORWARDING").unwrap_or(true);
        let forwarding = forwarding_requested && advertised.is_some();
        if forwarding_requested && advertised.is_none() {
            warn!(
                grpc_addr = %config.server.grpc_addr,
                "cluster: owner forwarding is OFF on this node: it has no address peers can \
                 dial. Set ORCHER_ADVERTISE_ADDR (e.g. the pod IP and gRPC port) to turn it on"
            );
        }
        let heartbeat_secs: u64 =
            env_settings::number("ORCHER_CLUSTER_HEARTBEAT_SECS").unwrap_or(5);
        // A node is live if seen within ~3 heartbeat intervals (tolerates a missed tick).
        let stale_after_secs = (heartbeat_secs * 3) as i64;

        let membership = Arc::new(ClusterMembershipRepository::new(pool.clone()));
        cluster_membership = Some(membership.clone());
        cluster_node = Some((node_id.clone(), stale_after_secs, heartbeat_secs as i64));
        let members = membership.clone();
        let store: Arc<dyn ClusterStore> = membership;
        // The heartbeat and the live-set read on a connection of their own:
        // whether peers think this node is alive must not depend on how busy
        // its pool is. On the shared pool a heartbeat waits behind every
        // request queued for a connection (orcher-io/orcher#220).
        let liveness_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .map_err(|e| {
                anyhow::anyhow!("cluster: open the heartbeat's database connection: {e}")
            })?;
        let liveness: Arc<dyn ClusterStore> =
            Arc::new(ClusterMembershipRepository::new(liveness_pool));
        // Align ownership to the shard databases, so a node's range stays inside
        // one of them rather than straddling two. The primary is pool 0, so the
        // count is the extra databases plus one. It follows the list in use,
        // not this engine's own, so that every engine splits the shards alike.
        let cluster = Arc::new(
            DbCluster::with_defaults(NodeId::new(node_id.clone()), liveness, stale_after_secs)
                .with_pool_count(databases_in_use.clone()),
        );
        // The relay to workflow owners. Built before ownership, which must
        // decide range-strictness by the same view of which peers are reachable.
        let forwarder = if forwarding {
            use orcher_core::grpc::forward::{ForwardConfig, OwnerForwarder};
            let mut forward_config = ForwardConfig {
                // A relayed completion is as large as the worker's.
                max_message_bytes: config.limits.grpc_max_message_bytes,
                // Peers serve the same limit on concurrent streams as this node.
                streams_per_connection: ForwardConfig::streams_per_connection_for(
                    config.server.max_concurrent_streams,
                ),
                ..ForwardConfig::default()
            };
            if let Some(ms) = env_settings::number::<u64>("ORCHER_FORWARD_TIMEOUT_MS") {
                forward_config.default_timeout = Duration::from_millis(ms);
            }
            // Dial peers the way this node serves: TLS if it serves TLS, and
            // then only trusting the configured CA. Without one there is
            // nothing to verify a peer against, so relaying stays off here
            // and ownership stays first-touch, rather than every relay
            // failing one request at a time.
            let peer_tls = match &config.security.tls {
                None => Ok(None),
                Some(tls) => server::build_peer_tls_config(tls).await.map(Some),
            };
            match peer_tls {
                Ok(tls) => {
                    forward_config.tls = tls;
                    info!(
                        advertise_address = %address,
                        timeout_ms = forward_config.default_timeout.as_millis() as u64,
                        tls = forward_config.tls.is_some(),
                        "cluster: workflow completions are relayed to the workflow's owner"
                    );
                    Some(OwnerForwarder::new(cluster.clone(), forward_config))
                }
                Err(e) => {
                    tracing::error!(
                        error = %format!("{e:#}"),
                        "cluster: owner forwarding is OFF on this node: peers cannot be dialed \
                         over TLS. Set security.tls.ca_cert_path to the CA that signs the \
                         engines' certificates to turn it on"
                    );
                    None
                }
            }
        } else {
            None
        };
        let mut ownership = ShardOwnership::new(
            NodeId::new(node_id.clone()),
            store.clone(),
            cluster.clone(), // DbCluster is the ShardMap
            stale_after_secs,
        );
        if let Some(forwarder) = &forwarder {
            ownership = ownership.with_range_strict(forwarder.peers());
        }
        let ownership = Arc::new(ownership);
        // An earlier process under this name may have left shards recorded
        // as this node's; this one holds none of them yet.
        match ownership.release_earlier_life().await {
            Ok(0) => {}
            Ok(released) => info!(
                released,
                "cluster: released the shards an earlier process under this name held"
            ),
            Err(e) => {
                warn!(error = %e, "cluster: could not release the shards an earlier process under this name held; maintenance retries")
            }
        }

        // Register before serving so we're in the live set from the start.
        match cluster.register(&address).await {
            Ok(()) => {
                orcher_monitoring::metrics::sharding::record_registration(&node_id);
                info!(
                    node_id = %node_id,
                    address = %address,
                    heartbeat_secs,
                    forwarding,
                    "cluster membership + fencing enabled"
                );
            }
            Err(e) => warn!(error = %e, "cluster: initial member registration failed (continuing)"),
        }

        // The loop outlives the shutdown signal: it stops only once the gRPC
        // server has drained (`membership_stop`, sent at the end of shutdown).
        // A node that stopped heartbeating as soon as it began draining would
        // be declared dead by the others while still answering the requests
        // in flight, and have the activations it was handing out released
        // under it. From the signal on it no longer releases anyone else's.
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        let mut draining_rx = shutdown.subscribe();
        let hb = cluster.clone();
        let own = ownership.clone();
        let addr = address.clone();
        let dead_claims = dead_node_claims.clone();
        let sweeping = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let maintaining = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let this_node = node_id.clone();
        // A sweep that has not finished well within a heartbeat interval is
        // abandoned, so a slow database cannot pile sweeps up behind it.
        let sweep_bound = Duration::from_millis((heartbeat_secs * 1000 / 2).max(500));
        let membership_loop = engine_loops.spawn("cluster membership", async move {
            use orcher_monitoring::metrics::sharding as sharding_metrics;
            let interval = Duration::from_secs(heartbeat_secs);
            let mut tick = tokio::time::interval(interval);
            // A late tick is not made up with a burst of them: the next one
            // comes a full interval later.
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut draining = false;
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        if draining {
                            // Draining: only the heartbeat's timestamp, which
                            // keeps the others from treating this node as dead
                            // and releasing what it is still answering. Not
                            // register(), which would mark it active again, and
                            // no shard maintenance, which would renew shards it
                            // has handed over.
                            match hb.heartbeat().await {
                                Ok(()) => sharding_metrics::record_heartbeat_success(&this_node),
                                Err(e) => {
                                    sharding_metrics::record_heartbeat_failed(&this_node);
                                    warn!(error = %e, "cluster: heartbeat failed");
                                }
                            }
                            if let Err(e) = hb.refresh().await {
                                warn!(error = %e, "cluster: membership refresh failed");
                            }
                            continue;
                        }
                        let beat_at = std::time::Instant::now();
                        // register() is an idempotent upsert — doubles as heartbeat and
                        // re-creates our row if a reaper removed it.
                        let registered = hb.register(&addr).await;
                        match &registered {
                            Ok(()) => sharding_metrics::record_heartbeat_success(&this_node),
                            Err(e) => {
                                sharding_metrics::record_heartbeat_failed(&this_node);
                                warn!(error = %e, "cluster: heartbeat failed");
                            }
                        }
                        let refreshed = hb.refresh().await;
                        if let Err(e) = &refreshed {
                            warn!(error = %e, "cluster: membership refresh failed");
                        }
                        let beat = beat_at.elapsed();
                        if beat > interval {
                            warn!(
                                took_ms = beat.as_millis() as u64,
                                interval_ms = interval.as_millis() as u64,
                                "cluster: the heartbeat took longer than its interval; \
                                 peers declare this node dead after three"
                            );
                        }
                        // Renew held shards / release the ones we no longer
                        // own. In a task of its own, and never two at once,
                        // like the sweep below: the heartbeat must not wait
                        // for it. It did, and under load the renewals took
                        // longer than peers wait between heartbeats, so they
                        // declared this live node dead and took its shards
                        // (orcher-io/orcher#220).
                        if !maintaining.swap(true, std::sync::atomic::Ordering::AcqRel) {
                            let own = own.clone();
                            let node = this_node.clone();
                            let running = LoopTaskRunning(maintaining.clone());
                            tokio::spawn(async move {
                                let _running = running;
                                let started = std::time::Instant::now();
                                if let Err(e) = own.maintain().await {
                                    warn!(error = %e, "cluster: shard maintenance failed");
                                }
                                sharding_metrics::update_owned_shards(&node, own.held_count());
                                let took = started.elapsed();
                                if took > interval {
                                    warn!(
                                        took_ms = took.as_millis() as u64,
                                        held = own.held_count(),
                                        "cluster: shard maintenance took longer than the \
                                         heartbeat interval"
                                    );
                                }
                            });
                        }
                        // Release what members that stopped heartbeating left
                        // claimed — only on a tick whose own heartbeat and
                        // refresh went through, and that shows this node live.
                        // A failed refresh leaves the previous snapshot in
                        // place, so without that a node cut off from the
                        // database would go on judging the others from what
                        // it saw before it was.
                        //
                        // In a task of its own, and never two at once: the
                        // heartbeat must not wait for a sweep, or a slow one
                        // would make this node look dead to the others.
                        use orcher_cluster::Membership;
                        if registered.is_ok()
                            && refreshed.is_ok()
                            && hb.live_nodes().contains(hb.this_node())
                        {
                            if let Some(release) = dead_claims.get() {
                                if !sweeping.swap(true, std::sync::atomic::Ordering::AcqRel) {
                                    let release = release.clone();
                                    // Clears the flag however the sweep ends —
                                    // a panic included — or no sweep would
                                    // ever run again.
                                    let running = LoopTaskRunning(sweeping.clone());
                                    tokio::spawn(async move {
                                        let _running = running;
                                        // Cut short, what was released is
                                        // still released; the executions are
                                        // found by the pollers' scan instead
                                        // of by continuation.
                                        match tokio::time::timeout(sweep_bound, release.sweep())
                                            .await
                                        {
                                            Ok(Ok(_)) => {}
                                            Ok(Err(e)) => warn!(
                                                error = %e,
                                                "cluster: releasing a dead member's claims failed"
                                            ),
                                            Err(_) => warn!(
                                                bound_ms = sweep_bound.as_millis() as u64,
                                                "cluster: releasing a dead member's claims took \
                                                 too long; the next tick tries again"
                                            ),
                                        }
                                    });
                                }
                            }
                        }
                    }
                    _ = draining_rx.recv(), if !draining => {
                        // Hand the shards over now rather than once this node
                        // has gone stale: marked draining it is out of every
                        // node's live set, its own included, so the others
                        // take its shards and it stops acquiring them; then
                        // it lets go of the ones it holds.
                        draining = true;
                        if let Err(e) = members.set_member_status(&this_node, "draining").await {
                            warn!(error = %e, "cluster: could not mark this node as draining");
                        }
                        if let Err(e) = hb.refresh().await {
                            warn!(error = %e, "cluster: membership refresh failed");
                        }
                        if let Err(e) = own.release_all().await {
                            warn!(error = %e, "cluster: could not release this node's shards");
                        }
                        info!("cluster: draining; shards released, heartbeating until the servers have stopped");
                    }
                    _ = stop_rx.changed() => {
                        info!("cluster: membership loop shutting down");
                        break;
                    }
                }
            }
        });
        membership_stop = Some((stop_tx, membership_loop));

        {
            let view = cluster.clone();
            live_engines = Arc::new(move || {
                use orcher_cluster::Membership;
                view.live_nodes().len().max(1)
            });
        }

        // Same cluster view that drives fencing, so a node claims from exactly the
        // shards it acquires rather than two derivations that can disagree.
        claim_scope = Some(Arc::new(orcher_cluster::ClusterClaimScope::new(
            cluster.clone(),
        )));

        owner_forwarder =
            forwarder.map(|forwarder| Arc::new(forwarder.with_ownership(ownership.clone())));
        cluster_view = Some(cluster.clone());
        shard_map = Some(cluster.clone());
        shard_ownership = Some(ownership);
    }

    // A single engine (no clustering) names its claims too, by an id of its
    // own for this run, and heartbeats it. An engine killed while it was
    // handing activations out left them claimed by workers that never got
    // them, and nothing released those claims but the claim timeout, five
    // minutes in production: the workers were alive, so the release of a dead
    // worker's claims did not apply, and the release of a dead engine's only
    // ran with clustering. With this, the run that follows releases them, or
    // any other engine on the database does, as soon as this run's heartbeat
    // has gone stale. Its row is marked `solo`, which is never in a cluster's
    // live set. ORCHER_SOLO_CLAIM_RELEASE=false turns it off.
    let solo_node: Option<(String, i64, i64)> = if cluster_node.is_none()
        && env_settings::flag("ORCHER_SOLO_CLAIM_RELEASE").unwrap_or(true)
    {
        let heartbeat_secs: i64 = env_settings::number("ORCHER_SOLO_HEARTBEAT_SECS")
            .filter(|n: &i64| *n > 0)
            .unwrap_or(1);
        Some((
            format!("solo-{}", uuid::Uuid::new_v4()),
            heartbeat_secs * 3,
            heartbeat_secs,
        ))
    } else {
        None
    };
    // The engine every claim made here is recorded against, if any.
    let claim_node: Option<String> = cluster_node
        .as_ref()
        .or(solo_node.as_ref())
        .map(|(node_id, _, _)| node_id.clone());

    // Initialize execution repositories for Service polling
    let workflow_execution_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    workflow_execution_repo.set_activation_in_flight_bound(activation_in_flight_bound(
        config.polling.claim_timeout_secs,
    ));
    // A run released to resume is held a moment for the worker process that
    // keeps its journal; the polling manager orders its queue the same way.
    let journal_holder_hold =
        std::time::Duration::from_millis(config.polling.journal_holder_hold_ms);
    workflow_execution_repo.set_journal_holder_hold(journal_holder_hold);
    // Every claim names the engine that made it, so that if this engine dies
    // the others can release what it left claimed.
    if let Some(node_id) = &claim_node {
        workflow_execution_repo.set_claim_node(node_id);
    }
    let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
    let child_workflow_repo = Arc::new(ChildWorkflowRepository::new(pool.clone()));
    let outbox_repo = Arc::new(OutboxRepository::new(Arc::new(pool.clone())));
    let execution_log_repo = Arc::new(PostgresExecutionLogRepository::new(pool.clone()));
    let task_execution_repo = Arc::new(TaskExecutionRepository::new(pool.clone()));
    let coordination_repo = Arc::new(CoordinationRepository::new(Arc::new(pool.clone())));
    // Restrict the claim queries to this node's shards. Off unless clustering is
    // on; the repositories then claim exactly as they did before.
    if let Some(scope) = &claim_scope {
        workflow_execution_repo.set_claim_scope(scope.clone());
        outbox_repo.set_claim_scope(scope.clone());
        info!("shard-filtered claims enabled: this node claims only rows on the shards it owns");
    }
    let workflow_logs_repo = Arc::new(WorkflowExecutionLogsRepository::new(pool.clone()));
    // Route best-effort workflow-execution logs through a process-wide async writer
    // that coalesces them into multi-row inserts, keeping ~7 per-workflow log INSERTTs
    // off the synchronous transition path. Opt out with ORCHER_ASYNC_LOGS=0 to fall
    // back to synchronous logging.
    let async_logs_enabled = env_settings::flag("ORCHER_ASYNC_LOGS").unwrap_or(true);
    if async_logs_enabled {
        orcher_storage::repositories::domains::workflow_execution::init_async_log_writer(
            pool.clone(),
            orcher_storage::repositories::domains::workflow_execution::LogWriterConfig::default(),
        );
    }
    // Completed tasks' execution log rows, for runs that replay from their
    // journal, go in multi-row writes rather than a commit each on the way
    // to waking the workflow. Opt out with ORCHER_BATCHED_STEP_LOG=0.
    let batched_step_log = env_settings::flag("ORCHER_BATCHED_STEP_LOG").unwrap_or(true);
    if batched_step_log {
        orcher_storage::repositories::init_step_log_writer(pool.clone());
    }
    info!(
        component = "repositories",
        "Execution repositories initialized for Service polling (including ExecutionLogRepository, TaskExecutionRepository, and CoordinationRepository)"
    );

    // Initialize event bus
    let event_bus_config = EventBusConfig::default();
    let event_bus = EventBus::new(event_bus_config.clone());
    info!(
        config = ?event_bus_config,
        "Event bus initialized"
    );

    // Initialize projections
    #[allow(unused_variables)]
    let worker_projection = Arc::new(tokio::sync::RwLock::new(WorkerStateProjection::new()));
    info!("Projections initialized");

    // Where each shard's rows live. Built once, here, so the background jobs
    // started next can tell databases apart; the repositories and the
    // coordinator are given the same instance below. With shard databases
    // (ORCHER_SHARD_DATABASE_URLS) it spreads the shards over
    // [primary, shard_1, …]; without, every shard is on the primary.
    let placement: Option<std::sync::Arc<orcher_cluster::NamespacePlacement>> =
        (!shard_pools.is_empty()).then(|| {
            let mut pools: Vec<sqlx::PgPool> = Vec::with_capacity(shard_pools.len() + 1);
            pools.push(pool.clone());
            for sp in &shard_pools {
                pools.push((**sp).clone());
            }
            // Claims and sweeps pass over a database these checks find
            // down, so one database's outage stops only its own runs.
            orcher_storage::sharding::database_health::watch_admitting(
                std::iter::once("database".to_string())
                    .chain((1..pools.len()).map(|i| format!("shard database {i}")))
                    .zip(pools.iter().cloned())
                    .zip(std::iter::once(None).chain(shard_admissions))
                    .map(|((label, pool), admission)| (label, pool, admission))
                    .collect(),
            );
            std::sync::Arc::new(orcher_cluster::NamespacePlacement::new(pools))
        });
    let single_router = std::sync::Arc::new(orcher_cluster::SinglePoolRouter::new(pool.clone()));
    let databases: std::sync::Arc<dyn orcher_storage::sharding::pool_routing::ShardPoolResolver> =
        match &placement {
            Some(placement) => placement.clone(),
            None => single_router.clone(),
        };

    // Every list of databases engines have run with is kept on the primary,
    // so a start under a workflow id reads only the databases the id has
    // routed to, and one shard database's outage holds up only the starts of
    // ids it holds. Kept with one database too: when databases are added,
    // the runs written before are then known to be on the primary.
    {
        use orcher_storage::sharding::database_layouts::DatabaseLayouts;
        let recorded = DatabaseLayouts::record(&pool, databases.as_ref())
            .await
            .map_err(|e| anyhow::anyhow!("{}", e))?;
        // A shard database that did not answer at start is checked against
        // the identity its list gives it once it answers. Without lists in
        // use there is none: starts read every database, which one it is
        // matters to nothing, and it is checked for its schema alone.
        for (at, expected) in shard_expected.iter().enumerate() {
            if let Some(expected) = expected {
                let _ = expected.set(
                    recorded
                        .as_ref()
                        .and_then(|recorded| recorded.layouts.identity_at(at + 1)),
                );
            }
        }
        if let Some(recorded) = recorded {
            let layouts = std::sync::Arc::new(recorded.layouts);
            if recorded.new {
                // New runs keep the list in use until every running engine
                // has this one.
                info!("new list of databases recorded: new runs use it once every engine has it");
            }
            if let Some(placement) = &placement {
                placement.set_layouts(layouts.clone());
            }
            // When no engine with an older list runs, new runs use this
            // engine's list from the start.
            if let Err(e) = layouts.say_list(&pool).await {
                warn!(error = %e, "could not say which list of databases this engine runs");
            }
            if let Err(e) = layouts.refresh(&pool).await {
                warn!(error = %e, "could not read the lists of databases");
            }
            // Shard ownership aligns to the list in use from now on, before
            // any claim is made.
            layouts.follow_databases_in_use(databases_in_use.clone());
            // Kept with one database too: it says which list it runs with,
            // so a list grown while it runs is not used before it stops.
            layouts.clone().keep(pool.clone(), databases.clone());
            // A stopping engine stops saying which list it runs with, so a
            // new list need not wait for it to be taken as gone.
            let mut stopping = shutdown.subscribe();
            let primary = pool.clone();
            tokio::spawn(async move {
                let _ = stopping.recv().await;
                layouts.leave(&primary).await;
            });
        }
    }

    // Initialize background jobs system from configuration
    use orcher_core::jobs::{
        start_background_jobs, BackgroundJobsConfig, RetentionDays, RetentionScope,
    };

    let job_config = BackgroundJobsConfig {
        metrics_enabled: config.background_jobs.metrics_enabled,
        metrics_interval_secs: config.background_jobs.metrics_interval_secs,
        retention_enabled: config.background_jobs.retention_enabled,
        retention_interval_secs: config.background_jobs.retention_interval_secs,
        retention_days: RetentionDays {
            workflow_executions: config.background_jobs.retention_days.workflow_executions,
            execution_logs: config.background_jobs.retention_days.execution_logs,
            journal_entries: config.background_jobs.retention_days.journal_entries,
            task_executions: config.background_jobs.retention_days.task_executions,
            outbox_queue: config.background_jobs.retention_days.outbox_queue,
        },
    };

    // Create watch channel for background jobs shutdown coordination
    let (jobs_shutdown_tx, jobs_shutdown_rx) = tokio::sync::watch::channel(false);

    // Spawn task to bridge broadcast shutdown to watch channel
    let mut shutdown_listener = shutdown.subscribe();
    tokio::spawn(async move {
        let _ = shutdown_listener.recv().await;
        let _ = jobs_shutdown_tx.send(true);
    });

    let sends_shutdown_rx = jobs_shutdown_rx.clone();
    let job_handles = start_background_jobs(
        Arc::new(pool.clone()),
        // Retention on every database, primary and shards. In a cluster
        // each engine clears the databases of the shards it owns, so
        // between them they clear each one, once.
        RetentionScope {
            databases: Some(databases.clone()),
            claim_scope: claim_scope.clone(),
        },
        job_config.clone(),
        jobs_shutdown_rx,
    )
    .await;
    for (name, handle) in &job_handles {
        engine_loops.watch(name, handle.abort_handle());
    }

    info!(
        jobs_count = job_handles.len(),
        metrics_enabled = job_config.metrics_enabled,
        metrics_interval_secs = job_config.metrics_interval_secs,
        retention_enabled = job_config.retention_enabled,
        retention_interval_secs = job_config.retention_interval_secs,
        "Background jobs system started"
    );

    // Initialize WorkerRegistry for tracking connected SDK workers
    let worker_registry = Arc::new(orcher_core::worker::WorkerRegistry::new());
    info!("WorkerRegistry initialized for worker registration tracking");

    // Build orchestrator using config-driven builder pattern
    info!("Building orchestrator with config-driven coordination");

    // Configure workflow settings using WorkflowConfig

    // Build orchestrator with automatic coordinator creation

    // =========================================================================
    // Task delivery is PostgreSQL-only. A Redis Streams path used to sit here,
    // writing every dispatch with XADD before handing off. Nothing ever read it
    // back — the recovery consumer was never implemented — so it bought no
    // durability, and it could not have: a Redis write cannot commit atomically
    // with the Postgres transaction that produced the task, so the outbox has to
    // stay the source of truth regardless.

    // Initialize HighPerfCache for sync-match (shared across components)
    let state_cache = Arc::new(HighPerfCache::new(HighPerfCacheConfig::default()));
    info!(
        component = "state_cache",
        max_workflow_states = state_cache.config().max_workflow_states,
        workflow_ttl_secs = state_cache.config().workflow_state_ttl_secs,
        "HighPerfCache initialized for workflow state caching"
    );

    // Initialize PollingManager for Service execution polling
    // Sync-match when enabled, PostgreSQL polling otherwise.
    //
    // Prefetch buffer optimization: Enabled when batch_claim_size > 1
    let prefetch_enabled = config.polling.batch_claim_size > 1;
    let prefetch_config = if prefetch_enabled {
        Some(orcher_dispatch::polling::prefetch::PrefetchConfig {
            batch_size: config.polling.batch_claim_size,
            claim_cooldown: std::time::Duration::from_millis(100),
        })
    } else {
        None
    };

    let claim_query_timeout =
        std::time::Duration::from_millis(config.polling.claim_query_timeout_ms);
    let polling_manager = if config.polling.use_sync_match {
        {
            // Sync-match: hand work straight to a waiting worker, in-process.
            let routing_config = config.polling.to_routing_config();
            if prefetch_enabled {
                info!(
                    max_waiters_per_queue = routing_config.max_waiters_per_queue,
                    prefetch_batch_size = config.polling.batch_claim_size,
                    "Workflow sync-match enabled"
                );
            } else {
                info!(
                    max_waiters_per_queue = routing_config.max_waiters_per_queue,
                    "Workflow sync-match enabled"
                );
            }

            let manager = PollingManager::with_sync_match(
                workflow_execution_repo.clone(),
                journal_repo.clone(),
                state_cache.clone(),
                routing_config,
            )
            .with_task_repo(task_execution_repo.clone())
            .with_journal_holder_hold(journal_holder_hold)
            .with_claim_query_timeout(claim_query_timeout);

            // Enable prefetch if configured
            if let Some(prefetch_cfg) = prefetch_config.clone() {
                Arc::new(manager.with_prefetch(prefetch_cfg))
            } else {
                Arc::new(manager)
            }
        }
    } else {
        info!(
            component = "polling",
            mode = "postgresql",
            prefetch_enabled = prefetch_enabled,
            batch_size = config.polling.batch_claim_size,
            "Initializing PollingManager for Service execution polling"
        );
        let manager = PollingManager::new(
            workflow_execution_repo.clone(),
            journal_repo.clone(),
            config.polling.claim_timeout_secs as i64,
        )
        .with_task_repo(task_execution_repo.clone())
        .with_journal_holder_hold(journal_holder_hold)
        .with_claim_query_timeout(claim_query_timeout);

        // Enable prefetch if configured
        if let Some(prefetch_cfg) = prefetch_config {
            Arc::new(manager.with_prefetch(prefetch_cfg))
        } else {
            Arc::new(manager)
        }
    };

    // Events one workflow sent another whose delivery failed, or was cut
    // short by an engine stopping, are delivered again from here. Every
    // engine sweeps every database: a send is taken by one sweep at a time,
    // and its target saves it once whoever delivers it.
    let sends_handle = orcher_core::workflows::event_delivery::EventDelivery::new(
        journal_repo.clone(),
        workflow_execution_repo.clone(),
    )
    .with_wake(polling_manager.clone())
    .spawn_sweep(std::time::Duration::from_secs(5), sends_shutdown_rx);
    engine_loops.watch("event sends", sends_handle.abort_handle());

    // Start reclaimer background task if notifications enabled
    let _reclaimer_handle = if config.polling.enable_notifications {
        info!(
            reclaim_interval_secs = config.polling.reclaim_interval_secs,
            "Starting reclaimer background task"
        );
        let handle = polling_manager.start().await;
        engine_loops.watch("reclaimer", handle.abort_handle());
        info!("Reclaimer background task started successfully");
        Some(handle)
    } else {
        warn!(
            "Notifications disabled - reclaimer not started (polling-only mode). \
             This may result in higher latency and unclaimed work accumulation."
        );
        None
    };

    info!(
        claim_timeout_secs = config.polling.claim_timeout_secs,
        poll_timeout_secs = config.polling.poll_timeout_secs,
        reclaim_interval_secs = config.polling.reclaim_interval_secs,
        notifications_enabled = config.polling.enable_notifications,
        "PollingManager initialized successfully"
    );

    // Initialize TimeoutWatcher for automatic timeout detection and retry scheduling
    use orcher_core::retries::timeout_watcher::{TimeoutWatcher, TimeoutWatcherConfig};

    let timeout_watcher_handle = if config.timeout_watcher.enabled {
        info!(
            component = "timeout_watcher",
            poll_interval_secs = config.timeout_watcher.poll_interval_secs,
            batch_size = config.timeout_watcher.batch_size,
            "Initializing TimeoutWatcher for task timeout detection"
        );

        let watcher_config = TimeoutWatcherConfig {
            poll_interval_secs: config.timeout_watcher.poll_interval_secs,
            batch_size: config.timeout_watcher.batch_size,
            enable_schedule_to_start: config.timeout_watcher.enable_schedule_to_start,
            enable_start_to_close: config.timeout_watcher.enable_start_to_close,
            enable_heartbeat: config.timeout_watcher.enable_heartbeat,
            enable_workflow_timeout: config.timeout_watcher.enable_workflow_timeout,
            grace_period_secs: config.timeout_watcher.grace_period_secs,
        };

        let timeout_watcher = TimeoutWatcher::new(pool.clone(), watcher_config);
        timeout_watcher.set_activation_in_flight_bound(activation_in_flight_bound(
            config.polling.claim_timeout_secs,
        ));
        // In a cluster, each engine sweeps only its own shards' databases.
        if let Some(scope) = &claim_scope {
            timeout_watcher.set_claim_scope(scope.clone());
        }
        let handle = timeout_watcher.start();
        engine_loops.watch("timeout watcher", handle.abort_handle());

        info!(
            poll_interval_secs = config.timeout_watcher.poll_interval_secs,
            schedule_to_start = config.timeout_watcher.enable_schedule_to_start,
            start_to_close = config.timeout_watcher.enable_start_to_close,
            heartbeat = config.timeout_watcher.enable_heartbeat,
            "TimeoutWatcher started successfully"
        );

        Some((timeout_watcher, handle))
    } else {
        warn!(
            "TimeoutWatcher disabled - tasks will not be automatically detected for timeouts. \
             This is not recommended for production deployments."
        );
        None
    };

    // Initialize WorkflowRetryScheduler for automatic workflow retry handling
    use orcher_core::workflows::{WorkflowRetryScheduler, WorkflowRetrySchedulerConfig};

    let workflow_retry_scheduler_handle = if config.workflow_retry.enabled {
        info!(
            component = "workflow_retry_scheduler",
            poll_interval_secs = config.workflow_retry.poll_interval_secs,
            batch_size = config.workflow_retry.batch_size,
            "Initializing WorkflowRetryScheduler for automatic workflow retry"
        );

        let scheduler_config = WorkflowRetrySchedulerConfig {
            poll_interval_secs: config.workflow_retry.poll_interval_secs,
            batch_size: config.workflow_retry.batch_size,
            enable_metrics: true,
            enable_realtime_notifications: config.workflow_retry.enable_realtime_notifications,
            ..WorkflowRetrySchedulerConfig::default()
        };

        // Create retry scheduler with database pool for real-time notifications.
        // Reuse the resolver-wired `workflow_execution_repo` (it receives
        // `set_shard_resolver` below), so the scheduler's eligibility scan and retry
        // updates route across shards instead of hitting the primary only.
        let workflow_retry_scheduler = Arc::new(
            WorkflowRetryScheduler::new_with_pool(
                workflow_execution_repo.clone(),
                scheduler_config,
                Arc::new(pool.clone()),
            )
            // A retried child's successor stays its parent's child.
            .with_child_repository(child_workflow_repo.clone()),
        );

        let handle = workflow_retry_scheduler.clone().start();
        engine_loops.watch("workflow retry scheduler", handle.abort_handle());

        info!(
            poll_interval_secs = config.workflow_retry.poll_interval_secs,
            realtime_notifications = config.workflow_retry.enable_realtime_notifications,
            max_attempts = config.workflow_retry.default_max_attempts,
            initial_backoff = config.workflow_retry.default_initial_backoff_secs,
            backoff_multiplier = config.workflow_retry.default_backoff_multiplier,
            max_backoff = config.workflow_retry.default_max_backoff_secs,
            "WorkflowRetryScheduler started successfully"
        );

        Some((workflow_retry_scheduler, handle))
    } else {
        warn!(
            "WorkflowRetryScheduler disabled - failed workflows will NOT automatically retry. \
             This is not recommended for production deployments."
        );
        None
    };

    // Initialize ExecutionService dependencies
    info!(
        component = "execution_service",
        "Creating ExecutionService for Service polling API"
    );

    // Create JournalService for journal management
    let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
    info!("JournalService initialized");

    // Create OutboxQueue for atomic task dispatch
    let outbox_queue = Arc::new(OutboxQueue::new(outbox_repo.clone()));
    info!("OutboxQueue initialized");

    // Create OrchestrationSystem (wraps WorkflowCoordinator + processors)
    use orcher_core::engine::OutboxProcessorConfig;
    use orcher_core::engine::TimerProcessorConfig;
    use orcher_core::engine::{OrchestrationConfig, OrchestrationSystem};

    // Dev-friendly configuration: shorter stuck thresholds for faster recovery
    // Production should use longer thresholds (300s) to avoid unnecessary reclaims
    // Matching layer (opt-in). When on, the outbox processors also claim `dispatch_task`
    // rows and transfer them into their (namespace, task_queue) matching partition (the
    // poller then claims from the partition). Must agree with the store injection below.
    // On by default. `ORCHER_MATCHING_ENABLED=false` opts out.
    //
    // Without it, a worker polling one task queue claims `dispatch_task` rows for
    // *every* queue, filters them in Rust, and releases each non-match with its own
    // UPDATE — because `task_queue` and `namespace` live in the payload JSON rather
    // than in columns the claim can filter on. Any queue whose worker is down or
    // scaled to zero therefore leaves rows that every other poller repeatedly claims
    // and releases, forever: there is no backoff, and `attempt_count` is decremented
    // back each time so nothing ages out. Measured with 40 such rows on an otherwise
    // idle system: 3581 release UPDATEEs in 25 seconds, against 0 with matching on.
    //
    // The matching layer transfers each `dispatch_task` into its
    // (namespace, task_queue) partition and claims from there — filtered in SQL, so
    // there is nothing to release. Throughput is unchanged (6 benchmark runs per
    // mode: 8.98 vs 8.99 wf/s), and the store is Postgres-backed, so this adds no
    // external dependency.
    let matching_opt_out = env_settings::flag("ORCHER_MATCHING_ENABLED") == Some(false);

    // Partitioned persistence REQUIRES the matching layer: with extra shard databases a
    // task's `dispatch_task` outbox row is co-located on its shard, and only the matching
    // layer's per-shard transfer + central (namespace, task_queue) partition delivers it
    // to workers. Without it, the primary-only TaskPollingManager never sees shard-resident
    // tasks and they are silently stranded — so opting out is refused there rather than
    // honoured into a broken configuration.
    let matching_enabled = !matching_opt_out || !shard_pools.is_empty();
    if matching_opt_out && matching_enabled {
        warn!(
            shard_databases = shard_pools.len(),
            "ORCHER_MATCHING_ENABLED=false ignored: partitioned persistence requires the \
             matching layer, and disabling it would strand every shard-resident task"
        );
    } else if matching_opt_out {
        warn!(
            "matching layer disabled: workers will claim dispatch_task rows for other \
             queues and release them individually; a queue with no worker will spin"
        );
    }

    let outbox_processor_config = OutboxProcessorConfig {
        batch_size: 100,
        polling_interval: std::time::Duration::from_millis(50), // Low-latency dispatch (wake signal handles immediate dispatch)
        cleanup_interval: std::time::Duration::from_secs(10),   // More frequent cleanup
        stuck_threshold_secs: 30, // 30 seconds instead of 300 (5 min) for faster recovery
        max_concurrent_workflows: 1000,
        partition_id: None,  // No partitioning by default
        total_partitions: 1, // Single partition
        claim_dispatch_task: matching_enabled,
    };

    let timer_processor_config = TimerProcessorConfig {
        batch_size: 100,
        concurrency: 16,
        max_sleep_duration: std::time::Duration::from_secs(30),
        min_sleep_duration: std::time::Duration::from_millis(10),
        stuck_threshold_secs: 30, // 30 seconds instead of 300 for faster recovery
        cleanup_interval: std::time::Duration::from_secs(10),
    };

    let orchestration_config = OrchestrationConfig {
        enable_processors: false, // We manually start processors with custom executors below
        shutdown_timeout_secs: 30,
        outbox_processor: outbox_processor_config,
        timer_processor: timer_processor_config,
        ..Default::default()
    };

    let orchestration_system = Arc::new(
        OrchestrationSystem::new_partitioned(
            Arc::new(pool.clone()),
            shard_pools.clone(),
            orchestration_config,
        )
        .await
        .expect("Failed to initialize OrchestrationSystem"),
    );
    info!("OrchestrationSystem initialized (processors will be started with custom executors)");

    // Get WorkflowCoordinator Arc from OrchestrationSystem
    let workflow_coordinator = orchestration_system.coordinator_arc();
    info!("WorkflowCoordinator Arc retrieved from OrchestrationSystem");

    // Configure shard routing on the coordinator's write path. With extra shard
    // databases (ORCHER_SHARD_DATABASE_URLS) this is a MultiPoolRouter splitting the
    // shard space across [primary, shard_1, …] — the switch that turns on
    // partitioned persistence. Otherwise, when clustering is on, a SinglePoolRouter
    // exercises the routing path as a no-op. Neither ⇒ writes use the primary pool
    // directly (unchanged).
    // Resolver retained for components built/started earlier than this block (the
    // timeout watcher and retry schedulers). They hold an `Arc<OnceLock>`, so setting it
    // here still reaches their already-spawned loops. `None` ⇒ unpartitioned.

    let shard_resolver: Option<
        std::sync::Arc<dyn orcher_storage::sharding::pool_routing::ShardPoolResolver>,
    > = if let Some(router) = placement.clone() {
        // One router instance drives both the coordinator's write path and the
        // repositories' shard-pool routing, so a workflow's ledger/journal/outbox and
        // its coordinator state co-locate on the same shard's database.
        // Namespace-aware placement: OSS ships a single shared default pool-set over
        // all pools (routing is namespace-agnostic, identical to a contiguous-range
        // router). A Cloud policy can later pin a namespace to a dedicated pool-set via
        // `with_override`. One instance drives both the coordinator's `ShardRouter` and
        // the repositories' `ShardPoolResolver`, so a workflow's state co-locates.
        workflow_coordinator.set_shard_router(router.clone());
        workflow_execution_repo.set_shard_resolver(router.clone());
        // Co-locate the rest of a workflow's state (its task rows and journal) on the
        // same shard so completion — which reads the task summary + journal and updates
        // task/journal/workflow rows — routes to the pool that holds them.
        task_execution_repo.set_shard_resolver(router.clone());
        journal_repo.set_shard_resolver(router.clone());
        // Timeout watcher (constructed + started earlier): route its sweeps + per-row
        // handling to the shards, so a hung/timed-out task on a shard is reaped and
        // rescheduled on its own pool rather than stranding.
        if let Some((ref timeout_watcher, _)) = timeout_watcher_handle {
            timeout_watcher.set_shard_resolver(router.clone());
        }
        info!(
            shard_db_count = shard_pools.len() + 1,
            "partitioned persistence enabled: shard writes routed across databases"
        );
        Some(
            router as std::sync::Arc<dyn orcher_storage::sharding::pool_routing::ShardPoolResolver>,
        )
    } else {
        // Single pool. The router is a no-op for *pool selection* — every shard
        // resolves to the one pool — but the repositories still need it, because
        // they ask it which shard a row belongs to and persist that as `shard_id`.
        //
        // A row's shard is a property of the workflow, not of how many databases
        // exist: ownership partitions work across *nodes*, which is orthogonal to
        // pool count. Gating this on multi-DB left `shard_id` NULL on every row in
        // single-pool deployments, which is every deployment we actually run.
        let router = single_router.clone();
        // Ungated for the same reason as the repositories below: the coordinator
        // writes `dispatch_task` outbox rows and derives their `shard_id` from this
        // router. Gating it on clustering left exactly those rows NULL while every
        // other row on the same workflow carried a shard.
        workflow_coordinator.set_shard_router(router.clone());
        workflow_execution_repo.set_shard_resolver(router.clone());
        task_execution_repo.set_shard_resolver(router.clone());
        journal_repo.set_shard_resolver(router.clone());
        if let Some((ref timeout_watcher, _)) = timeout_watcher_handle {
            timeout_watcher.set_shard_resolver(router.clone());
        }
        Some(
            router as std::sync::Arc<dyn orcher_storage::sharding::pool_routing::ShardPoolResolver>,
        )
    };

    // Each database's outbox processor claims only this node's shards, and
    // reads a database holding none of them only on a sweep poll (#246).
    if let (Some(scope), Some(resolver)) = (&claim_scope, &shard_resolver) {
        orchestration_system.set_claim_scope(scope.clone(), resolver.clone());
    }

    // Which databases have new runs for each queue, so a waiting poll reads
    // only those, and announcements of runs made ready on a database another
    // engine claims from (orcher-io/orcher#251).
    if let (Some(resolver), true) = (&shard_resolver, config.polling.full_look_every_ms > 0) {
        let signals = Arc::new(orcher_storage::sharding::work_signals::WorkSignals::new(
            resolver.clone(),
            std::time::Duration::from_millis(config.polling.full_look_every_ms),
        ));
        if let Some(scope) = &claim_scope {
            signals.set_claim_scope(scope.clone());
        }
        // A worker's poll reaches whichever engine its balancer picked, and
        // claims only this engine's shards. When another engine says runs
        // are ready on a shard this one does not own, one poll waiting here
        // relays itself to that shard's owner (orcher-io/orcher#283): a poll
        // of the runs' organization, which can claim them.
        if let (Some(shard_map), true) = (shard_map.clone(), owner_forwarder.is_some()) {
            let polling_manager = polling_manager.clone();
            signals.on_runs_elsewhere(Arc::new(
                move |namespace, task_queue, shard, organization| {
                    let Some(owner) = shard_map.owner_of(orcher_cluster::ShardId(shard as u32))
                    else {
                        return;
                    };
                    if !shard_map.owns(orcher_cluster::ShardId(shard as u32)) {
                        polling_manager.relay_or_owe(
                            organization,
                            task_queue,
                            namespace,
                            owner.as_str(),
                        );
                    }
                },
            ));
        }
        // And runs no announcement told this engine of, made ready while no
        // poll here could be relayed or before their shard changed hands: a
        // look each second, while polls that may be relayed wait here, finds
        // them, and one such poll goes to their owner.
        if let (Some(shard_map), true) = (shard_map.clone(), owner_forwarder.is_some()) {
            let polling_manager = polling_manager.clone();
            let runs = workflow_execution_repo.clone();
            let handle = tokio::spawn(async move {
                let mut every = tokio::time::interval(std::time::Duration::from_secs(1));
                every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    every.tick().await;
                    for (organization, task_queue, namespace) in polling_manager.relayable_queues()
                    {
                        let shards = match runs
                            .ready_shards_elsewhere(&task_queue, &namespace, organization, 8)
                            .await
                        {
                            Ok(shards) => shards,
                            Err(e) => {
                                tracing::debug!(error = %e, "could not look for ready runs elsewhere");
                                continue;
                            }
                        };
                        for shard in shards {
                            let shard = orcher_cluster::ShardId(shard as u32);
                            if shard_map.owns(shard) {
                                continue;
                            }
                            if let Some(owner) = shard_map.owner_of(shard) {
                                polling_manager.relay_a_waiting_poll(
                                    Some(organization),
                                    &task_queue,
                                    &namespace,
                                    owner.as_str(),
                                );
                            }
                        }
                    }
                }
            });
            engine_loops.watch("ready runs elsewhere", handle.abort_handle());
        }
        signals.start();
        // And each database's outbox processor claims when its database is
        // marked, as a committed dispatch or start marks it.
        orchestration_system.set_work_signals(signals.clone());
        workflow_execution_repo.set_work_signals(signals);
    }

    // A schedule's fires are kept beside it on the primary database; the runs
    // they started are looked for wherever the router put them.
    if let Some(resolver) = &shard_resolver {
        orchestration_system
            .schedule_processor()
            .set_shard_resolver(resolver.clone());
    }

    // Enable shard-ownership fencing on the coordinator's write path when clustering
    // is on (the ShardOwnership built above). Off → writes are unguarded.
    // Before any write path can acquire a shard: ownership is attached below.
    if let (Some(membership), Some(resolver)) = (&cluster_membership, &shard_resolver) {
        membership.set_data_pools(resolver.clone());
    }
    if let Some(ownership) = &shard_ownership {
        workflow_coordinator.set_shard_ownership(ownership.clone());
        // Also fence the repository's status writes. The coordinator's guard only
        // covers timer scheduling; workflow completion goes through the
        // repository, which is where a superseded owner could otherwise overwrite
        // state a live node now owns.
        workflow_execution_repo.set_write_fence(ownership.clone());
        info!("shard-ownership fencing enabled on the coordinator and workflow status writes");
    }

    // Create WorkflowExecutionService for workflow lifecycle management
    let workflow_execution_service = Arc::new(
        WorkflowExecutionService::new(
            workflow_execution_repo.clone(),
            journal_service.clone(),
            outbox_queue.clone(),
            event_bus.clone(),
            pool.clone(),
        )
        .with_polling_manager(polling_manager.clone()),
    );
    workflow_execution_service.set_queued_task_cancellation(
        orcher_core::retries::QueuedTaskCancellation::new(
            task_execution_repo.clone(),
            execution_log_repo.clone(),
        ),
    );
    info!("WorkflowExecutionService initialized with polling manager integration");

    // Create ChildWorkflowManager for child workflow orchestration
    let child_workflow_manager = Arc::new(ChildWorkflowManager::new(
        child_workflow_repo.clone(),
        journal_service.clone(),
        workflow_execution_service.clone(),
    ));
    info!("ChildWorkflowManager initialized");

    // Create TaskPollingManager BEFORE CommandProcessor so we can wire them together
    // This is critical for the TypeScript SDK task dispatch fix - when SCHEDULE_TASK
    // commands are processed, the CommandProcessor needs to notify TaskPollingManager
    // so task pollers are immediately woken up instead of waiting for poll timeout.
    use orcher_core::engine::dispatch::TaskPollingManager;
    let task_polling_manager = Arc::new(
        TaskPollingManager::new(Arc::clone(workflow_coordinator.outbox()))
            .with_max_waiters_per_queue(config.polling.max_waiters_per_queue),
    );
    info!(
        service = "grpc",
        component = "TaskPollingManager",
        "TaskPollingManager created for notification-based task polling"
    );

    // Create CommandProcessor with polling manager, task polling manager, and coordinator integration
    let command_processor = Arc::new(
        CommandProcessor::new(
            journal_service.clone(),
            child_workflow_manager.clone(),
            event_bus.clone(),
            execution_log_repo.clone(),
            task_execution_repo.clone(),
            workflow_execution_repo.clone(),
            Arc::new(pool.clone()),
        )
        .with_polling_manager(polling_manager.clone())
        .with_payload_limits(config.limits.payload_limits())
        // TODO: Add with_task_polling_manager support to CommandProcessor
        // .with_task_polling_manager(task_polling_manager.clone())
        .with_coordinator(workflow_coordinator.clone()),
    );
    info!(
        "CommandProcessor initialized with polling manager, task polling manager, coordinator, ExecutionLogRepository, and TaskExecutionRepository"
    );

    // Wire up TaskPollingManager to WorkflowCoordinator for notification-based dispatch
    workflow_coordinator
        .set_task_polling_manager(task_polling_manager.clone())
        .await;
    info!(
        service = "grpc",
        component = "WorkflowCoordinator",
        "TaskPollingManager wired to WorkflowCoordinator - notifications enabled for task dispatch"
    );

    // Start the task-retry dispatcher. When a task fails and is scheduled for retry, the
    // retry scheduler INSERTTs a new task_executions row (status=scheduled, attempt>1,
    // scheduled_at=now+backoff); this loop is the sole path that delivers that row to a
    // worker once its backoff has elapsed, reusing the coordinator's normal dispatch path.
    {
        use orcher_core::retries::{TaskRetryDispatcher, TaskRetryScheduler};
        let retry_scheduler = TaskRetryScheduler::new(pool.clone());
        // Route the dispatcher's ready-retry scan across shards so a backoff-elapsed
        // retry on any shard is picked up and delivered.
        if let Some(resolver) = &shard_resolver {
            retry_scheduler.set_shard_resolver(resolver.clone());
        }
        // In a cluster, each engine scans only its own shards' databases.
        if let Some(scope) = &claim_scope {
            retry_scheduler.set_claim_scope(scope.clone());
        }
        // The sweep for first attempts never dispatched looks back only as far
        // as completed outbox rows are kept; see `undispatched_repair_window`.
        workflow_coordinator
            .set_outbox_retention_days(config.background_jobs.retention_days.outbox_queue);
        let dispatcher = TaskRetryDispatcher::new(retry_scheduler, workflow_coordinator.clone());
        let task_retry_dispatcher_handle = dispatcher.start();
        engine_loops.watch(
            "task retry dispatcher",
            task_retry_dispatcher_handle.abort_handle(),
        );
        info!(
            component = "task_retry_dispatcher",
            "TaskRetryDispatcher started - scheduled task retries are delivered once their backoff elapses"
        );
    }

    // Create NamespaceRepository (shared between WorkflowService and NamespaceServiceImpl)
    let namespace_repo = Arc::new(
        orcher_storage::repositories::domains::namespace::NamespaceRepository::new(pool.clone()),
    );

    // Create WorkflowService first so we can share its completion notifier
    let workflow_service = WorkflowService::new(
        workflow_execution_service.clone(),
        workflow_execution_repo.clone(),
    )
    .with_event_support(journal_repo.clone(), polling_manager.clone())
    .with_namespace_repository(namespace_repo.clone())
    .with_child_repository(child_workflow_repo.clone())
    // A start with a cron schedule stores the schedule here; the schedule
    // processor fires it.
    .with_schedule_queue(Arc::new(orcher_core::engine::queues::ScheduleQueue::new(
        Arc::new(
            orcher_storage::repositories::domains::schedule::ScheduleRepository::new(pool.clone()),
        ),
    )))
    .with_payload_limits(config.limits.payload_limits())
    // Who polls a queue, for clients that warn when nothing does. Pollers
    // are recorded on the primary database.
    .with_task_queue_directory(orcher_core::grpc::services::workflow::TaskQueueDirectory {
        pollers: orcher_storage::repositories::domains::worker::WorkerInstanceRepository::new(
            pool.clone(),
        ),
    });
    // Each organization may have at most this many queries and updates
    // waiting on this engine at once.
    let workflow_service = workflow_service.with_waiting_question_limit(
        // Checked at start (env_settings): a value that is not a whole
        // number above 0 refuses to start.
        env_settings::number::<usize>("ORCHER_MAX_WAITING_QUESTIONS").unwrap_or(
            orcher_core::grpc::services::waiting_questions::DEFAULT_MAX_WAITING_QUESTIONS,
        ),
    );
    // A query or update is answered by the engine that owns its run.
    let workflow_service = match owner_forwarder.clone() {
        Some(forwarder) => workflow_service.with_owner_forwarder(forwarder),
        None => workflow_service,
    };

    // A client waiting on a run's result here hears of its end on another
    // engine when that engine says so, not at its next look (#280).
    if let Some(signals) = workflow_execution_repo.work_signals() {
        signals.on_run_ended(workflow_service.answer_runs_ended_elsewhere());
    }
    let stop_result_waits = workflow_service.result_waits_stopper();

    // Create ExecutionService for gRPC server with both polling managers
    let execution_service = ExecutionService::new(
        command_processor,
        polling_manager.clone(),
        execution_log_repo.clone(),
        journal_repo.clone(),
        workflow_execution_repo.clone(),
        task_execution_repo.clone(),
        pool.clone(),
    )
    .with_coordinator(workflow_coordinator.clone())
    .with_task_polling_manager(task_polling_manager.clone())
    .with_workflow_completion_notifier(workflow_service.completion_notifier())
    .with_pending_queries(workflow_service.pending_queries())
    .with_pending_updates(workflow_service.pending_updates())
    .with_namespace_repository(namespace_repo.clone())
    // A completion carrying an activation token is always held to it. This
    // decides only what happens to one carrying none — an SDK that predates
    // the token, or a failure report, which SDKs send with a token of their
    // own making — and it stays accepted until they all send the real one.
    .with_activation_token_required(
        env_settings::flag("ORCHER_REQUIRE_ACTIVATION_TOKEN").unwrap_or(false),
    )
    .with_default_heartbeat_timeout(default_heartbeat_timeout(&config))
    .with_payload_limits(config.limits.payload_limits())
    // A worker renews the claim of an activation it is still running, for
    // the run's task timeout or this claim timeout at a time, until the
    // activation has run for max_activation_secs.
    .with_claim_renewal(
        config.polling.claim_timeout_secs as i64,
        std::time::Duration::from_secs(config.polling.max_activation_secs),
    )
    // A worker that says it renews its claims is given a short term, so an
    // activation it never answers is handed out again within it.
    .with_renewing_claim_term(std::time::Duration::from_secs(
        config
            .polling
            .renewing_claim_timeout_secs
            .min(config.polling.claim_timeout_secs),
    ));
    let execution_service = match owner_forwarder.clone() {
        Some(forwarder) => execution_service.with_owner_forwarder(forwarder),
        None => execution_service,
    };
    // One fairness gate for every handout path (#12): the queues' claims ask
    // it in their repositories, direct handout here. It reads the
    // namespaces' caps every few seconds, and while any caps a key, what
    // each key has out a few times a second.
    let fairness_gate = Arc::new(orcher_core::fairness::FairnessGate::new());
    workflow_execution_repo.set_handout_gate(fairness_gate.clone());
    let execution_service = execution_service.with_fairness_gate(fairness_gate.clone());
    let _fairness_refresh = orcher_core::fairness::refresh::spawn(
        fairness_gate.clone(),
        orcher_core::fairness::refresh::GateSources {
            pool: pool.clone(),
            executions: workflow_execution_repo.clone(),
            tasks: task_execution_repo.clone(),
            live_engines: live_engines.clone(),
        },
    );
    // A worker's polls reach any replica, so each one listens for the workers
    // shut down through the others.
    let _worker_shutdown_listener = execution_service.start_worker_shutdown_listener();
    let stop_every_poll = execution_service.poll_stopper();

    // The child reconciliation sweep: delivers every child outcome the
    // completion paths did not — cancellations, timeouts, terminations, and
    // deliveries that failed part-way — and applies parent close policies. It
    // shares the completion path's delivery component, so both write the
    // same thing and either may repeat the other's work.
    let child_reconciler_handle = if config.child_reconciler.enabled {
        use orcher_core::workflows::{ChildReconciler, ChildReconcilerConfig};
        let reconciler = Arc::new(
            ChildReconciler::new(
                execution_service.child_outcome_delivery(),
                workflow_execution_repo.clone(),
                ChildReconcilerConfig {
                    poll_interval_secs: config.child_reconciler.poll_interval_secs,
                    batch_size: config.child_reconciler.batch_size,
                },
            )
            .with_cancellation(workflow_execution_service.clone()),
        );
        let handle = reconciler.clone().start();
        engine_loops.watch("child reconciler", handle.abort_handle());
        info!(
            component = "child_reconciler",
            poll_interval_secs = config.child_reconciler.poll_interval_secs,
            batch_size = config.child_reconciler.batch_size,
            "Child reconciler started"
        );
        Some((reconciler, handle))
    } else {
        warn!(
            "Child reconciler disabled - a child that is cancelled, times out or is \
             terminated is never reported to its parent, and parent close policies \
             are not applied."
        );
        None
    };

    // An activation handed out here and completed on another engine: that
    // engine, holding no permit for it, says so, and the permit taken here is
    // returned at once.
    if let Some(signals) = workflow_execution_repo.work_signals() {
        signals.on_permit_returned(execution_service.return_permits_completed_elsewhere());
    }

    // Return activation permits whose completion never came back here.
    //
    // A permit is returned by its activation's completion, but with more than
    // one replica that completion can reach another replica. Anything held
    // past the claim timeout — after which the activation is treated as lost
    // and handed out again anyway — is returned, so a worker's capacity on
    // this replica cannot drain away one cross-replica completion at a time.
    {
        let capacity = execution_service.capacity_registry();
        let ttl = std::time::Duration::from_secs(config.polling.claim_timeout_secs);
        let every =
            std::time::Duration::from_secs((config.polling.claim_timeout_secs / 4).clamp(5, 30));
        let mut stop = shutdown.subscribe();
        engine_loops.spawn("activation permit release", async move {
            let mut ticker = tokio::time::interval(every);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let returned = capacity.release_expired(ttl);
                        if returned > 0 {
                            info!(returned, "Returned activation permits held past the claim timeout");
                        }
                    }
                    _ = stop.recv() => break,
                }
            }
        });
    }

    // Hand out each delayed start's run once it is due. Every engine runs
    // this, each for its own shards; see
    // `orcher_core::engine::dispatch::delayed_starts`.
    {
        use orcher_core::engine::dispatch::DelayedStarts;
        let delayed_starts = DelayedStarts::new(
            workflow_execution_repo.clone(),
            polling_manager.clone(),
            workflow_execution_service.delayed_start_wake(),
        );
        let mut stop = shutdown.subscribe();
        engine_loops.spawn(
            "delayed starts",
            Arc::new(delayed_starts).run(async move {
                let _ = stop.recv().await;
            }),
        );
        info!("Delayed starts are handed out as they come due");
    }

    // Quotas at admission (#12): every start asks the namespace's limits
    // before its run is written. They are read every few seconds; while a
    // namespace caps its open runs, its held starts are released as runs make
    // room, and its open runs counted, twice a second.
    let _admission_refresh = orcher_core::admission::refresh::spawn(
        workflow_execution_service.admission(),
        orcher_core::admission::refresh::AdmissionSources {
            pool: pool.clone(),
            executions: workflow_execution_repo.clone(),
            polling: polling_manager.clone(),
            live_engines: live_engines.clone(),
        },
    );

    // Route the failure-driven retry (handle_task_failure → schedule_retry) to the
    // workflow's shard so a rescheduled attempt co-locates rather than stranding.
    if let Some(resolver) = &shard_resolver {
        execution_service.set_shard_resolver(resolver.clone());
    }

    info!(
        service = "grpc",
        component = "WorkflowService",
        endpoints = "StartWorkflow, GetWorkflowStatus, CancelWorkflow, etc.",
        "WorkflowService created successfully for client workflow API"
    );

    // Create QueryService for querying workflow executions
    let query_service = QueryService::new(
        workflow_execution_repo.clone(),
        journal_repo.clone(),
        workflow_logs_repo.clone(),
        task_execution_repo.clone(),
        coordination_repo.clone(),
    )
    .with_execution_log_repository(execution_log_repo.clone())
    .with_schedule_repository(Arc::new(
        orcher_storage::repositories::domains::schedule::ScheduleRepository::new(pool.clone()),
    ));

    info!(
        service = "grpc",
        component = "QueryService",
        endpoints = "ListWorkflows, SearchWorkflows, GetExecutionJournal, etc.",
        "QueryService created successfully for workflow query API"
    );

    // Initialize TaskDispatchService for outbox task execution
    use orcher_core::services::TaskDispatchService;

    let task_dispatch_service = if config.polling.use_sync_match {
        {
            // Sync-match: direct handoff to a waiting worker.
            info!("Task sync-match enabled");

            Arc::new(
                TaskDispatchService::with_sync_match(polling_manager.clone())
                    .with_repositories(workflow_execution_repo.clone(), journal_repo.clone()),
            )
        }
    } else {
        // NOTE: Sharding configuration is read from environment variables:
        //   - ORCHER_SHARDING_ENABLED (default: false)
        //   - ORCHER_SHARD_COUNT (default: 1)
        // These MUST match the worker configuration or performance will degrade!

        // Log sharding configuration prominently at startup
        let sharding_enabled = env_settings::flag("ORCHER_SHARDING_ENABLED").unwrap_or(false);
        let shard_count: u32 = env_settings::number("ORCHER_SHARD_COUNT").unwrap_or(1);

        if sharding_enabled {
            info!(
                shard_count,
                "Task queue sharding enabled; workers must set ORCHER_SHARDING_ENABLED=true, \
                 the same ORCHER_SHARD_COUNT and ORCHER_ASSIGNED_SHARDS"
            );
        } else {
            info!("Task queue sharding disabled; workers must not set ORCHER_SHARDING_ENABLED");
        }

        Arc::new(TaskDispatchService::new(polling_manager.clone()))
    };

    info!(
        sync_match_enabled = config.polling.use_sync_match,
        "TaskDispatchService initialized for task dispatch"
    );

    // Matching layer (opt-in via ORCHER_MATCHING_ENABLED). Delivery is separated from
    // partitioned persistence: the dispatch service (run by the per-shard outbox
    // processors) transfers a DispatchTask into its (namespace, task_queue) matching
    // partition, and the worker poll claims from that partition — so a worker reaches a
    // shard-resident task without scanning every shard. The store is on the coordination
    // database. Absent ⇒ the legacy primary-outbox path, unchanged.
    let mut pg_matching_store: Option<
        std::sync::Arc<orcher_storage::repositories::domains::matching::PgMatchingStore>,
    > = None;
    if matching_enabled {
        let mut store =
            orcher_storage::repositories::domains::matching::PgMatchingStore::new(pool.clone());
        // Each claim names this engine, for the release of a dead one's claims.
        if let Some(node_id) = &claim_node {
            store = store.with_node(node_id.clone());
        }
        // Its claims ask the fairness gate, as the workflow claims do.
        store.set_handout_gate(fairness_gate.clone());
        // A task waits on its workflow's database, the one that schedules it.
        if let Some(resolver) = &shard_resolver {
            store.set_shard_resolver(resolver.clone());
        }
        // In a cluster, claims read this engine's own databases first, and
        // its lease sweep only those.
        if let Some(scope) = &claim_scope {
            store.set_claim_scope(scope.clone());
        }
        let store = std::sync::Arc::new(store);
        pg_matching_store = Some(store.clone());
        let matching_store: std::sync::Arc<
            dyn orcher_storage::repositories::domains::matching::MatchingStore,
        > = store;
        task_dispatch_service.set_matching_store(matching_store.clone());
        task_polling_manager.set_matching_store(matching_store.clone());
        // Its reclaimer returns the rows whose lease ran out before their task
        // was taken.
        polling_manager.set_matching_store(matching_store);
        // A dispatch goes into its partition, on its workflow's database, in
        // the transaction that schedules it, ready for a poller at once, with
        // or without shard databases (orcher-io/orcher#18).
        workflow_coordinator.set_dispatch_into_matching();
        info!(
            shard_databases = shard_pools.len(),
            "matching layer enabled: DispatchTask delivery via (namespace, task_queue) partitions"
        );
    }

    // Release what a worker process held once nobody sees it polling. Its
    // unanswered activations are handed out again within seconds, and its
    // task attempts timed out once their heartbeats stop too, rather than
    // both waiting out their timeouts. Every replica records the processes it
    // sees — one that does not release included, or the others would take
    // the workers polling it for dead — and the ones that release sweep; see
    // `orcher_core::engine::dispatch::lapsed_worker_claims`.
    {
        use orcher_core::engine::dispatch::{LapsedWorkerClaims, LivenessSettings};
        let settings = LivenessSettings {
            refresh: Duration::from_secs(config.worker_liveness.refresh_interval_secs.max(1)),
            missed_refreshes: config.worker_liveness.missed_refreshes,
            claim_timeout_secs: config.polling.claim_timeout_secs as i64,
        };
        let mut release = LapsedWorkerClaims::new(
            execution_service.worker_liveness(),
            orcher_storage::repositories::domains::worker::WorkerInstanceRepository::new(
                pool.clone(),
            ),
            workflow_execution_repo.clone(),
            polling_manager.clone(),
            settings,
        )
        .releasing(config.worker_liveness.enabled);
        // Which processes are connected to this engine, recorded for the
        // others, under the id its heartbeat is recorded with.
        if let Some((node_id, stale_after_secs, _)) = cluster_node.as_ref().or(solo_node.as_ref()) {
            release = release.with_engine(
                node_id.clone(),
                Duration::from_secs((*stale_after_secs).max(1) as u64),
            );
        }
        if config.worker_liveness.enabled && config.worker_liveness.disconnect_grace_ms > 0 {
            release = release.release_on_disconnect(Duration::from_millis(
                config.worker_liveness.disconnect_grace_ms,
            ));
        }
        if let Some((ref timeout_watcher, _)) = timeout_watcher_handle {
            release = release.with_tasks(timeout_watcher.clone());
        }
        if let Some(store) = &pg_matching_store {
            release = release.with_matching(
                store.clone(),
                task_execution_repo.clone(),
                task_polling_manager.clone(),
            );
        }
        let mut stop = shutdown.subscribe();
        engine_loops.spawn(
            "worker claim release",
            Arc::new(release).run(async move {
                let _ = stop.recv().await;
            }),
        );
        if config.worker_liveness.enabled {
            info!(
                refresh_interval_secs = settings.refresh.as_secs(),
                lapse_secs = settings.lapse_secs(),
                disconnect_grace_ms = config.worker_liveness.disconnect_grace_ms,
                "A worker process's claims are released once it stops polling or drops its connections"
            );
        } else {
            warn!(
                "worker_liveness disabled - a worker process that dies holding an activation \
                 leaves its workflow claimed until the claim timeout"
            );
        }
    }

    // A member is treated as dead one heartbeat interval after it drops out
    // of the live set — about four missed heartbeats. By then a worker that
    // got an activation from it just before it died has almost always
    // completed it through another engine, and is not made to repeat it; the
    // wait costs seconds where the claim timeout costs minutes.
    if let (Some((node_id, stale_after_secs, heartbeat_secs)), Some(membership)) =
        (&cluster_node, &cluster_membership)
    {
        let grace_secs = *heartbeat_secs;
        let mut release = orcher_core::engine::dispatch::DeadNodeClaims::new(
            node_id.clone(),
            membership.clone(),
            workflow_execution_repo.clone(),
            polling_manager.clone(),
            *stale_after_secs,
            grace_secs,
            config.polling.claim_timeout_secs as i64,
        );
        if let Some(store) = &pg_matching_store {
            release = release.with_tasks(
                store.clone(),
                task_execution_repo.clone(),
                task_polling_manager.clone(),
            );
        }
        let release = Arc::new(release);
        // Before this process serves anything: an earlier process under
        // this node id, restarted in place, left its claims recorded here.
        if let Err(e) = release.release_earlier_life().await {
            warn!(
                error = %e,
                "cluster: could not release what an earlier process under this node id left \
                 claimed; its claims wait out the claim timeout"
            );
        }
        let _ = dead_node_claims.set(release);
        info!(
            stale_after_secs,
            grace_secs, "cluster: a dead member's outstanding claims are released"
        );
    }

    // A single engine: heartbeat this run, and release what a run that
    // stopped heartbeating left claimed. The grace is one heartbeat, as in a
    // cluster: a worker that did get an activation from the run that died
    // completes it through this one meanwhile, and is not made to repeat it.
    if let Some((node_id, stale_after_secs, heartbeat_secs)) = &solo_node {
        use orcher_storage::repositories::domains::cluster::ClusterMembershipRepository;
        let membership = Arc::new(ClusterMembershipRepository::new(pool.clone()));
        let mut release = orcher_core::engine::dispatch::DeadNodeClaims::new(
            node_id.clone(),
            membership.clone(),
            workflow_execution_repo.clone(),
            polling_manager.clone(),
            *stale_after_secs,
            *heartbeat_secs,
            config.polling.claim_timeout_secs as i64,
        );
        if let Some(store) = &pg_matching_store {
            release = release.with_tasks(
                store.clone(),
                task_execution_repo.clone(),
                task_polling_manager.clone(),
            );
        }
        let release = Arc::new(release);
        let node_id = node_id.clone();
        let every = Duration::from_secs(*heartbeat_secs as u64);
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        let solo_loop = engine_loops.spawn("engine run heartbeat", async move {
            let mut tick = tokio::time::interval(every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        // Recorded first, so no engine takes this run for dead
                        // while it sweeps; a sweep only on a tick that recorded.
                        let recorded = match membership.heartbeat(&node_id).await {
                            Ok(true) => true,
                            Ok(false) => membership.upsert_solo_member(&node_id).await.is_ok(),
                            Err(e) => {
                                warn!(error = %e, "Could not record this engine run's heartbeat");
                                false
                            }
                        };
                        if !recorded {
                            continue;
                        }
                        // Bounded by the tick, so a slow database delays the
                        // next heartbeat by at most that.
                        match tokio::time::timeout(every, release.sweep()).await {
                            Ok(Ok(_)) => {}
                            Ok(Err(e)) => warn!(
                                error = %e,
                                "Could not release what a stopped engine run left claimed"
                            ),
                            Err(_) => warn!(
                                "Releasing what a stopped engine run left claimed took too \
                                 long; the next tick tries again"
                            ),
                        }
                    }
                    _ = stop_rx.changed() => break,
                }
            }
        });
        membership_stop = Some((stop_tx, solo_loop));
        info!(
            stale_after_secs,
            heartbeat_secs, "What an engine run that stops heartbeating left claimed is released"
        );
    }

    // Wire sync-match fast path into WorkflowExecutionService.
    // This allows start_workflow to dispatch directly to waiting workers
    // instead of waiting for the outbox processor poll cycle.
    workflow_execution_service.set_task_dispatch(task_dispatch_service.clone());
    workflow_coordinator.set_task_dispatch_service(task_dispatch_service.clone());
    // Let the dispatch service wake the activity task pollers directly (their waiters
    // live in TaskPollingManager, not polling_manager) — otherwise a dispatched task is
    // only picked up on the poller's ~200ms retry.
    task_dispatch_service.set_task_polling_manager(task_polling_manager.clone());
    info!("Sync-match fast path wired to WorkflowExecutionService and WorkflowCoordinator");

    // Initialize TimerExecutionService for timer task execution
    use orcher_core::services::TimerExecutionService;
    let timer_execution_service = Arc::new(TimerExecutionService::new(
        workflow_execution_repo.clone(),
        journal_service.clone(),
        polling_manager.clone(),
    ));
    info!("TimerExecutionService initialized for timer execution");

    // Initialize ScheduleExecutionService for cron-based workflow scheduling
    use orcher_core::services::ScheduleExecutionService;
    let schedule_execution_service = Arc::new(ScheduleExecutionService::new(
        workflow_execution_service.clone(),
        polling_manager.clone(),
    ));
    info!("ScheduleExecutionService initialized for cron schedule execution");

    // Start OutboxProcessor with TaskDispatchService executor
    // Using the new method that properly tracks handles for health checks
    info!("Starting OutboxProcessor with TaskDispatchService");
    {
        let task_dispatch = task_dispatch_service.clone();
        let outbox_executor = move |task: orcher_core::engine::queues::OutboxTask| {
            let service = task_dispatch.clone();
            async move { service.execute_task(task).await }
        };

        orchestration_system
            .start_outbox_processor_with_executor(outbox_executor)
            .await
            .expect("Failed to start OutboxProcessor");

        info!("OutboxProcessor started successfully with TaskDispatchService (handle tracked)");
    }

    // Start TimerProcessor with TimerExecutionService executor
    // Using the new method that properly tracks handles for health checks
    info!("Starting TimerProcessor with TimerExecutionService");
    {
        let timer_execution = timer_execution_service.clone();
        let timer_executor = move |task: orcher_core::engine::queues::TimerTask| {
            let service = timer_execution.clone();
            async move { service.execute_task(task).await }
        };

        orchestration_system
            .start_timer_processor_with_executor(timer_executor)
            .await
            .expect("Failed to start TimerProcessor");

        info!("TimerProcessor started successfully with TimerExecutionService (handle tracked)");
    }

    // Start ScheduleProcessor with ScheduleExecutionService executor
    info!("Starting ScheduleProcessor with ScheduleExecutionService");
    {
        let schedule_execution = schedule_execution_service.clone();
        let schedule_executor = move |schedule: orcher_storage::schema::types::Schedule,
                                      replacing: Vec<String>|
              -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = orcher_common::OrcherResult<orcher_common::uuid::Uuid>,
                    > + Send,
            >,
        > {
            let service = schedule_execution.clone();
            Box::pin(async move { service.execute_schedule(schedule, replacing).await })
        };

        orchestration_system
            .start_schedule_processor_with_executor(schedule_executor)
            .await
            .expect("Failed to start ScheduleProcessor");

        info!(
            "ScheduleProcessor started successfully with ScheduleExecutionService (handle tracked)"
        );
    }

    // Start BatchProcessor for bulk workflow operations
    info!("Starting BatchProcessor");
    {
        let batch_processor = std::sync::Arc::new(
            orcher_core::engine::processors::BatchProcessor::new(
                pool.clone(),
                workflow_execution_repo.clone(),
                workflow_execution_service.clone(),
                orcher_core::engine::processors::BatchProcessorConfig::default(),
            )
            // A send_event operation delivers to each run as SendEvent does.
            .with_event_delivery(
                orcher_core::workflows::event_delivery::EventDelivery::new(
                    journal_repo.clone(),
                    workflow_execution_repo.clone(),
                )
                .with_wake(polling_manager.clone()),
            ),
        );
        let bp = batch_processor.clone();
        engine_loops.spawn("batch operations", async move {
            if let Err(e) = bp.start().await {
                tracing::error!("BatchProcessor failed: {}", e);
            }
        });
        info!("BatchProcessor started successfully");
    }

    // Initialize ActorService for actor operations
    info!(
        service = "grpc",
        component = "ActorService",
        "Initializing ActorService for stateful actor operations"
    );

    // Initialize actor state storage
    let actor_storage = Arc::new(ActorStateStorage::new(pool.clone()));
    info!("ActorStateStorage initialized");

    // Where actor workers' handler registrations are kept. A worker's
    // register, heartbeat and poll may each reach a different engine of a
    // cluster, and an invoke yet another, so with clustering on they are kept
    // in the database every engine reads; one engine alone keeps them in
    // memory.
    // One engine alone also tells from it when a worker that took
    // operations has gone.
    let memory_registry = cluster_node
        .is_none()
        .then(|| Arc::new(ServiceRegistry::new()));
    let actor_registry: Arc<dyn orcher_core::actor::HandlerDirectory> = match &memory_registry {
        Some(registry) => registry.clone(),
        None => {
            info!("Actor handler registrations kept in the database, shared by the cluster");
            Arc::new(orcher_core::actor::DbHandlerDirectory::new(pool.clone()))
        }
    };

    // Where admitted actor operations wait for a worker. A worker polls
    // whichever engine of a cluster it reaches, so with clustering on they
    // wait in the database, where a poll on any engine claims them, and a
    // completion is relayed to the engine whose invoker waits for it. That
    // relay needs owner forwarding; without it, as on one engine alone, they
    // wait in memory.
    let actor_ready = match (cluster_view.clone(), owner_forwarder.clone()) {
        (Some(view), Some(_)) => {
            let ready = orcher_core::actor::DbReadyOperations::start(pool.clone(), view)
                .await
                .map_err(|e| anyhow::anyhow!("start the shared actor operation queue: {e}"))?;
            info!("Actor operations wait in the database, for a worker on any engine");
            Some(ready)
        }
        (Some(_), None) => {
            warn!(
                "Actor operations wait in this engine's memory: with owner forwarding off, a \
                 worker must poll the engine its operations were invoked on"
            );
            None
        }
        _ => None,
    };

    // Initialize actor router (fair readers–writer scheduling per actor key:
    // exclusive ops serialize, shared ops run concurrently between barriers)
    // One engine alone keeps them in memory, and tells from its own
    // registrations when a worker that took one has gone.
    let actor_router = match (&actor_ready, &memory_registry) {
        (Some(ready), _) => ActorRouter::new().with_ready_operations(ready.clone()),
        (None, Some(registry)) => ActorRouter::new().with_ready_operations(Arc::new(
            orcher_core::actor::InMemoryReadyOperations::new().with_registry(registry.clone()),
        )),
        (None, None) => ActorRouter::new(),
    };
    // How many actor operations, and how many bytes of them, one
    // organization may have waiting or running on this engine.
    // Checked at start (env_settings): a value that is not a whole number
    // above 0 refuses to start.
    let actor_limit =
        |name: &str, default: usize| env_settings::number::<usize>(name).unwrap_or(default);
    let actor_router = actor_router.with_operation_limits(
        actor_limit(
            "ORCHER_ACTOR_MAX_OPERATIONS",
            orcher_core::actor::allowance::DEFAULT_MAX_OPERATIONS,
        ),
        actor_limit(
            "ORCHER_ACTOR_MAX_OPERATION_BYTES",
            orcher_core::actor::allowance::DEFAULT_MAX_BYTES,
        ),
    );
    let actor_router = Arc::new(actor_router);
    // Kept to drain at shutdown, before the gRPC server stops serving.
    let draining_actors = actor_router.clone();
    // An operation handed to a poll on an engine that has left, or to a
    // worker that stopped heartbeating, gets no answer: failed within
    // seconds, its instance moves on rather than at the completion timeout.
    // A worker whose every connection to this engine closed, and that did not
    // poll again within the disconnect grace, is taken for gone at once
    // rather than once its heartbeats stop: what this engine's polls took
    // for it is recorded lost, for the engine waiting on each to fail it.
    if actor_ready.is_some() || memory_registry.is_some() {
        let router = actor_router.clone();
        let worker_gone_after = ServiceRegistry::new()
            .heartbeat_timeout()
            .unsigned_abs()
            .saturating_mul(2);
        let disconnect_grace = (config.worker_liveness.disconnect_grace_ms > 0)
            .then(|| Duration::from_millis(config.worker_liveness.disconnect_grace_ms));
        // With the operations in the database, the engines of the cluster
        // record which workers poll over their connections, so that one
        // whose connections to an engine closed is known to have gone on
        // through another, rather than waiting out a heartbeat window.
        let shared_ready = actor_ready.clone().filter(|_| disconnect_grace.is_some());
        let polls = actor_router.poll_connections();
        if disconnect_grace.is_some() {
            polls.enable();
            if shared_ready.is_some() {
                polls.tell_connections();
            }
            let closed = polls.clone();
            execution_service
                .worker_liveness()
                .on_connection_closed(Arc::new(move |peer| closed.connection_closed(peer)));
        }
        let mut stop = shutdown.subscribe();
        engine_loops.spawn("lost actor operations", async move {
            let mut interval = tokio::time::interval(Duration::from_secs(2));
            interval.tick().await;
            let mut ticks: u64 = 0;
            loop {
                tokio::select! {
                    // Told at once, so that another engine whose connection
                    // from the worker closed finds it here.
                    _ = polls.changed(), if shared_ready.is_some() => {
                        if let Err(e) = router.record_poll_connections(false).await {
                            debug!(error = %e, "Could not record which actor workers are connected here");
                        }
                    }
                    _ = interval.tick() => {
                        ticks += 1;
                        if let Some(ready) = &shared_ready {
                            if let Err(e) = router.record_poll_connections(true).await {
                                warn!(error = %e, "Could not record which actor workers are connected here");
                            }
                            // About once a minute.
                            if ticks % 30 == 0 {
                                if let Err(e) = ready.forget_connections_of_stopped_engines().await {
                                    debug!(error = %e, "Could not remove the actor worker connections of stopped engines");
                                }
                            }
                        }
                        if let Some(grace) = disconnect_grace {
                            let marked = router
                                .mark_gone_workers(grace, ACTOR_WORKER_QUIET)
                                .await;
                            if marked > 0 {
                                info!(marked, "Recorded actor operations whose worker's connections closed");
                            }
                        }
                        let failed = router.fail_lost(worker_gone_after).await;
                        if failed > 0 {
                            info!(failed, "Failed actor operations whose engine or worker is gone");
                        }
                    }
                    _ = stop.recv() => break,
                }
            }
        });
    }
    info!("ActorRouter initialized with fair readers-writer per-key scheduling");

    // Create ActorServiceImpl (clone the registry Arc so the stale-service
    // reaper below shares the same registration state)
    // Actor streams: an operation appends through ExecutionService's
    // AppendRunStream, a client reads through ActorService. Both go to the
    // engine that admitted the operation, which alone knows whether it runs.
    let actor_streams = orcher_core::actor::ActorStreams::new(
        actor_router.clone(),
        orcher_storage::repositories::domains::actor::ActorStreamRepository::new(pool.clone()),
        config.actor_streams.settings(),
    );
    let actor_streams = Arc::new(match owner_forwarder.clone() {
        Some(forwarder) => actor_streams.with_owner_forwarder(forwarder),
        None => actor_streams,
    });
    {
        let trimmer = actor_streams.clone();
        let mut trim_shutdown = shutdown.subscribe();
        engine_loops.spawn("actor stream trimming", async move {
            trimmer
                .run_trimmer(async move {
                    let _ = trim_shutdown.recv().await;
                })
                .await;
        });
    }
    let execution_service = execution_service.with_actor_streams(actor_streams.clone());

    // Calls made with an idempotency key run once: each is recorded where
    // every engine reads it, and its answer is kept for the window for
    // repeats. An engine no longer alive answers nothing it admitted. One
    // with no node id is the only engine: its earlier starts went under the
    // same name, so that it ends the calls they left running.
    let call_key_node = claim_node.clone().unwrap_or_else(|| "solo".to_string());
    let call_key_live: orcher_core::actor::call_keys::LiveNodes = match cluster_view.clone() {
        Some(view) => Arc::new(move || {
            view.live_nodes()
                .into_iter()
                .map(|node| node.as_str().to_string())
                .collect()
        }),
        None => Arc::new(Vec::new),
    };
    // Checked at start (env_settings): a whole number of seconds above 0.
    let call_key_window = env_settings::number::<u64>("ORCHER_ACTOR_IDEMPOTENCY_WINDOW_SECS")
        .map(std::time::Duration::from_secs)
        .unwrap_or(orcher_core::actor::call_keys::DEFAULT_WINDOW);
    let call_keys = Arc::new(
        orcher_core::actor::CallKeys::new(pool.clone(), call_key_node, call_key_live)
            .with_window(call_key_window),
    );
    // The calls an earlier start of this engine left running are ended as
    // unknown before any repeat waits on them, and, once a minute, those
    // whose end could not be written.
    match call_keys.settle().await {
        Ok(0) => {}
        Ok(ended) => info!(
            ended,
            "Ended as unknown the keyed actor calls an earlier start of this engine left running"
        ),
        Err(e) => warn!(error = %e, "Could not end the keyed actor calls of an earlier start"),
    }
    {
        let call_keys = call_keys.clone();
        tokio::spawn(async move {
            let mut every = tokio::time::interval(std::time::Duration::from_secs(60));
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                match call_keys.settle().await {
                    Ok(0) => {}
                    Ok(ended) => warn!(
                        ended,
                        "Ended as unknown keyed actor calls whose end could not be written"
                    ),
                    Err(e) => warn!(error = %e, "Could not end keyed actor calls no longer held"),
                }
                match call_keys.sweep().await {
                    Ok(0) => {}
                    Ok(deleted) => debug!(deleted, "Swept expired actor call idempotency keys"),
                    Err(e) => warn!(error = %e, "Could not sweep actor call idempotency keys"),
                }
            }
        });
    }

    let actor_service = ActorServiceImpl::new(actor_router, actor_storage, actor_registry.clone())
        .with_streams(actor_streams)
        .with_call_keys(call_keys);
    let actor_service = match owner_forwarder.clone() {
        Some(forwarder) => actor_service.with_owner_forwarder(forwarder),
        None => actor_service,
    };

    info!(
        service = "grpc",
        component = "ActorService",
        endpoints =
            "InvokeOperation, ExecuteOperation, GetState, SetState, RegisterHandlers, Heartbeat",
        "ActorService created successfully for actor operations"
    );

    // Create WorkerServiceImpl for worker registration with DB persistence
    let worker_repo = WorkerRepository::new(pool.clone());
    let worker_service =
        WorkerServiceImpl::new(worker_registry.clone()).with_worker_repository(worker_repo.clone());

    info!(
        service = "grpc",
        component = "WorkerService",
        endpoints = "RegisterWorker, WorkerHeartbeat, DeregisterWorker",
        "WorkerService created successfully for worker registration"
    );

    // Create NamespaceServiceImpl for namespace CRUD operations (reuses shared namespace_repo)
    let namespace_service =
        orcher_core::grpc::services::namespace::NamespaceServiceImpl::new(namespace_repo.clone());

    info!(
        service = "grpc",
        component = "NamespaceService",
        endpoints = "CreateNamespace, GetNamespace, ListNamespaces, UpdateNamespace, DeprecateNamespace, DeleteNamespace",
        "NamespaceService created successfully"
    );

    // Spawn background task to clean up stale workers every 60 seconds
    {
        let registry = worker_registry.clone();
        // The in-memory cleanup below drops a silent worker from the registry
        // but leaves its row untouched, so the workers list kept showing dead
        // pods as idle and healthy. Age the rows out on the same tick.
        let worker_rows = worker_repo.clone();
        let mut cleanup_shutdown = shutdown.subscribe();
        engine_loops.spawn("stale worker cleanup", async move {
            let mut interval = tokio::time::interval(Duration::from_secs(60));
            interval.tick().await; // skip immediate tick
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let removed = registry.cleanup_stale_workers().await;
                        if removed > 0 {
                            info!(removed = removed, "Stale worker cleanup completed");
                        }
                        match worker_rows
                            .age_out_silent_workers(
                                WORKER_DEGRADED_AFTER_SECS,
                                WORKER_OFFLINE_AFTER_SECS,
                            )
                            .await
                        {
                            Ok((degraded, offline)) if degraded + offline > 0 => info!(
                                degraded = degraded,
                                offline = offline,
                                "Aged out workers that stopped heartbeating"
                            ),
                            Ok(_) => {}
                            Err(e) => warn!(error = %e, "Failed to age out silent workers"),
                        }
                    }
                    _ = cleanup_shutdown.recv() => {
                        info!("Worker cleanup task shutting down");
                        break;
                    }
                }
            }
        });
        info!("Worker stale-cleanup background task started (60s interval)");
    }

    // Spawn background task to reap stale actor service registrations every
    // 60 seconds. Dead workers' handler registrations otherwise linger
    // forever: a stale exclusive declaration can outvote the live fleet when
    // resolving an operation's mode, and InvokeOperation's fast-fail cannot
    // tell that an actor's only workers have died. The registry reaps a
    // service after 2× its heartbeat timeout (60s by default) of silence.
    {
        let registry = actor_registry.clone();
        let ready = actor_ready.clone();
        let mut cleanup_shutdown = shutdown.subscribe();
        engine_loops.spawn("stale actor service cleanup", async move {
            let mut interval = tokio::time::interval(Duration::from_secs(60));
            interval.tick().await; // skip immediate tick
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        match registry.forget_gone().await {
                            Ok(0) => {}
                            Ok(removed) => {
                                info!(removed = removed, "Stale actor service cleanup completed");
                            }
                            Err(e) => warn!(error = %e, "Stale actor service cleanup failed"),
                        }
                        // Operations offered by engines that have left: no
                        // one waits for them.
                        if let Some(ready) = &ready {
                            match ready.forget_gone_owners().await {
                                Ok(0) => {}
                                Ok(removed) => info!(
                                    removed,
                                    "Forgot actor operations of engines that left the cluster"
                                ),
                                Err(e) => warn!(
                                    error = %e,
                                    "Forgetting gone engines' actor operations failed"
                                ),
                            }
                            // Instances' last operations no live worker
                            // holds: otherwise kept until the instance is
                            // used again.
                            match ready.forget_abandoned_holders().await {
                                Ok(0) => {}
                                Ok(removed) => info!(
                                    removed,
                                    "Forgot actor key holders no live worker holds"
                                ),
                                Err(e) => warn!(
                                    error = %e,
                                    "Forgetting abandoned actor key holders failed"
                                ),
                            }
                        }
                    }
                    _ = cleanup_shutdown.recv() => {
                        info!("Actor service cleanup task shutting down");
                        break;
                    }
                }
            }
        });
        info!("Actor service stale-cleanup background task started (60s interval)");
    }

    // Initialize result consumer if queue is enabled
    // Install the global Prometheus metrics recorder so all counter!/gauge!/histogram!
    // calls are captured in a real prometheus::Registry (not a no-op sink).
    let prometheus_registry =
        orcher_monitoring::exporters::prometheus::install_prometheus_recorder();
    info!(
        component = "metrics",
        format = "prometheus",
        "Prometheus metrics recorder installed"
    );

    // The primary pool's connections (in use, idle, total, max) and whether
    // it answers a query, every 15 seconds.
    {
        let pool = pool.clone();
        let monitor = {
            let (sized, idle) = (pool.clone(), pool.clone());
            orcher_monitoring::metrics::storage::DbPoolMonitor::from_pool_fns(
                move || sized.size(),
                move || u32::try_from(idle.num_idle()).unwrap_or(u32::MAX),
                pg_max_connections,
            )
        };
        let mut pool_metrics_shutdown = shutdown.subscribe();
        engine_loops.spawn("database pool metrics", async move {
            let mut interval = tokio::time::interval(Duration::from_secs(15));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        monitor.collect();
                        let answered = tokio::time::timeout(
                            Duration::from_secs(5),
                            sqlx::query("SELECT 1").execute(&pool),
                        )
                        .await;
                        monitor.record_health_check(matches!(answered, Ok(Ok(_))));
                        orcher_monitoring::metrics::storage::update_last_health_check(
                            monitor.seconds_since_last_health_check(),
                        );
                    }
                    _ = pool_metrics_shutdown.recv() => break,
                }
            }
        });
    }

    // Create health manager with OrchestrationSystem integration and Prometheus registry
    let health = Arc::new(
        health::HealthManager::with_orchestration_system(orchestration_system.clone())
            .with_prometheus_registry(prometheus_registry)
            // Every database holding executions, so in-flight workflows are
            // counted where they live rather than tracked in memory.
            .with_metric_pools(
                std::iter::once(pool.clone())
                    .chain(shard_pools.iter().map(|shard| (**shard).clone()))
                    .collect(),
            )
            .with_jobs(engine_loops.clone()),
    );
    info!("Health manager initialized with OrchestrationSystem integration");

    // Initialize authentication layer
    let (auth_layer, authenticator) = {
        use orcher_core::auth::{
            ApiKeyAuthenticator, AuthCacheConfig, Authenticator, CachedAuthenticator, KeyOrToken,
            NoAuthenticator, OidcAuthenticator,
        };
        use orcher_core::grpc::auth_layer::{AuthLayer, AuthMode};
        use std::sync::Arc;

        let auth_mode = config.security.auth_mode.clone();
        let tenancy = config.security.tenancy;
        info!(auth_mode = ?auth_mode, tenancy = ?tenancy, "Configuring gRPC authentication");

        let cache = AuthCacheConfig {
            ttl: Duration::from_secs(config.security.api_key_cache_ttl_secs),
            max_entries: config.security.api_key_cache_max_entries,
        };
        let tokens: Option<Arc<dyn Authenticator>> = config.security.oidc.clone().map(|oidc| {
            info!(issuer = %oidc.issuer, audience = %oidc.audience, "Accepting OIDC tokens");
            Arc::new(OidcAuthenticator::new(oidc)) as Arc<dyn Authenticator>
        });
        // Unset, a deployment serves one tenant. Refused when its own data
        // says it serves several: then every caller without an organization
        // would see every tenant's runs.
        if tenancy.is_none() {
            refuse_undeclared_tenants(&pool, &config.security).await?;
            info!("security.tenancy is not set: serving a single tenant");
        }

        let authenticator: Arc<dyn Authenticator> = match &auth_mode {
            AuthMode::Oidc => Arc::new(CachedAuthenticator::with_config(
                tokens.clone().expect("validated: oidc mode has a provider"),
                cache.clone(),
            )),
            AuthMode::ApiKey | AuthMode::ApiKeyAndMtls => {
                // Keys live in the `api_keys` table of the primary database.
                warn_of_unscoped_keys(&pool).await;
                let keys = ApiKeyAuthenticator::new(pool.clone());
                let keys: Arc<dyn Authenticator> = Arc::new(keys);
                let accepted: Arc<dyn Authenticator> = match tokens.clone() {
                    Some(tokens) => Arc::new(KeyOrToken::new(keys, tokens)),
                    None => keys,
                };
                let cached = Arc::new(CachedAuthenticator::with_config(accepted, cache.clone()));
                // A key revoked anywhere is forgotten here at once, rather
                // than accepted until its cache entry expires.
                orcher_core::auth::keys::follow_revocations(pool.clone(), cached.clone());
                cached
            }
            // No credential is asked for: the layer never consults it.
            AuthMode::None | AuthMode::Mtls => Arc::new(NoAuthenticator),
        };
        (
            AuthLayer::new(authenticator.clone(), auth_mode).with_tenancy(tenancy),
            authenticator,
        )
    };

    // The REST API, served on the HTTP address. Its handlers call the gRPC
    // services over an in-process connection, which the gRPC server serves
    // behind the same authentication as its socket, so a REST caller is
    // granted exactly what the same credential is granted over gRPC.
    let (loopback, rest_api) = if config.serves_rest_api() {
        let (dialer, incoming) = orcher_core::grpc::loopback::loopback();
        let orchestrator = orcher_server::config::OrchestratorConfig {
            endpoint: "in-process".to_string(),
            ..orcher_server::config::OrchestratorConfig::development()
        };
        let mut state = orcher_server::state::AppState::with_orchestrator_channel(
            pool.clone(),
            orchestrator,
            dialer.channel(),
        );
        state.set_authenticator(authenticator);
        state.set_tenancy(config.security.tenancy);
        let rest_api = orcher_server::server::Server::new(
            orcher_server::server::ServerConfig {
                host: String::new(),
                port: 0,
                // Without sign-in, a request's Host is all that tells a
                // browser's page of a rebound name from a local caller.
                request_origins:
                    orcher_server::middleware::request_origin::RequestOrigins::from_env(
                        config.security.auth_mode == orcher_core::grpc::auth_layer::AuthMode::None,
                        config
                            .server
                            .http_addr
                            .rsplit_once(':')
                            .map_or(config.server.http_addr.as_str(), |(host, _)| host),
                    ),
                ..Default::default()
            },
            state,
        )
        .router();
        (Some(incoming), Some(rest_api))
    } else {
        info!(
            auth_mode = ?config.security.auth_mode,
            "The REST API is not served: this deployment requires a client certificate, which \
             only gRPC connections present"
        );
        drop(authenticator);
        (None, None)
    };

    // Tells open worker sessions when the engine stops (see the shutdown).
    let stop_sessions = orcher_core::grpc::services::worker_session::EngineStop::default();
    // Start gRPC server with all services
    let grpc_manager = server::GrpcServerManager::new(
        config.server.clone(),
        config.limits.grpc_max_message_bytes,
        auth_layer,
        config.security.tls.clone(),
        execution_service,
        workflow_service,
        query_service,
        actor_service,
        worker_service,
        namespace_service,
    )
    .with_database(pool.clone())
    .with_release_service(
        orcher_core::grpc::services::release::ReleaseServiceImpl::new(
            workflow_execution_repo.clone(),
        ),
    )
    .with_worker_sessions(config.worker_sessions.enabled.then(|| {
        orcher_core::grpc::services::worker_session::SessionSettings {
            stop: stop_sessions.clone(),
            resume_window: std::time::Duration::from_millis(
                config.worker_liveness.disconnect_grace_ms,
            ),
            worker_instances: Some(
                orcher_storage::repositories::domains::worker::WorkerInstanceRepository::new(
                    pool.clone(),
                ),
            ),
            ..Default::default()
        }
    }));
    // External payload storage. Its references can be in any database a run
    // or an actor state is in.
    let payload_storage = {
        let mut ref_pools = vec![pool.clone()];
        ref_pools.extend(shard_pools.iter().map(|p| (**p).clone()));
        Arc::new(
            orcher_core::payloads::PayloadStorage::new(
                config.payload_storage.clone(),
                pool.clone(),
                ref_pools,
            )
            .map_err(|e| anyhow::anyhow!("payload_storage: {e}"))?,
        )
    };
    if payload_storage.enabled() {
        info!(
            backend = %config.payload_storage.backend,
            offload_above_bytes = config.payload_storage.offload_above_bytes,
            "External payload storage is on"
        );
        let mut collector_shutdown = shutdown.subscribe();
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        tokio::spawn(async move {
            let _ = collector_shutdown.recv().await;
            let _ = stop_tx.send(true);
        });
        let collector = tokio::spawn(payload_storage.clone().run_collector(stop_rx));
        engine_loops.watch("payload_collector", collector.abort_handle());
    }
    let grpc_manager = grpc_manager.with_payload_service(
        orcher_core::payloads::PayloadServiceImpl::new(payload_storage),
    );
    let grpc_manager = match loopback {
        Some(incoming) => grpc_manager.with_loopback(incoming),
        None => grpc_manager,
    };
    // From here on the servers answer, so a stop signal must be caught, not
    // left to kill the process: listen before they start.
    let stop_signals = shutdown::StopSignals::listen()?;
    // The gRPC server stops serving only once what this engine admitted has
    // been answered (see the shutdown below), within one drain deadline.
    let stop_serving = shutdown::ShutdownCoordinator::new();
    let drain_deadline = Arc::new(std::sync::OnceLock::new());
    let grpc_manager = grpc_manager.with_drain_deadline(drain_deadline.clone());
    let mut grpc_handle = grpc_manager.start(stop_serving.subscribe()).await?;
    info!(
        protocol = "grpc",
        address = %config.server.grpc_addr,
        services = "ExecutionService, WorkflowService, QueryService, ActorService, WorkerService, NamespaceService, ReleaseService",
        max_concurrent_streams = config.server.max_concurrent_streams,
        "gRPC server started"
    );

    // Start HTTP server with health endpoints
    let serves_rest_api = rest_api.is_some();
    let http_manager = server::HttpServerManager::new(config.server.clone(), (*health).clone());
    let http_manager = match rest_api {
        Some(rest_api) => http_manager.with_rest_api(rest_api),
        None => http_manager,
    };
    // The dashboard calls the REST API, so it is served only beside it
    let dashboard = match ui::Dashboard::from_config(&config.ui) {
        ui::Dashboard::Serve(dir) if serves_rest_api => Some(dir),
        ui::Dashboard::Serve(_) => {
            info!("The dashboard is not served: it needs the REST API, which this deployment does not serve");
            None
        }
        ui::Dashboard::Off => {
            info!("The dashboard is off (ui.enabled = false)");
            None
        }
        ui::Dashboard::Missing(dir) => {
            info!(
                dir = %dir.display(),
                "No dashboard to serve (no index.html in ui.dir): serving the API only"
            );
            None
        }
    };
    let serves_dashboard = dashboard.is_some();
    let http_manager = match dashboard {
        Some(dir) => http_manager.with_dashboard(dir),
        None => http_manager,
    };
    let mut http_handle = http_manager.start(shutdown.subscribe()).await?;
    info!(
        protocol = "http",
        address = %config.server.http_addr,
        endpoints = match (serves_rest_api, serves_dashboard) {
            (true, true) => "health,api/v1,dashboard",
            (true, false) => "health,api/v1",
            _ => "health",
        },
        metrics_address = %config.server.metrics_addr,
        "HTTP server started"
    );

    // Log OrchestrationSystem summary
    let system_summary = orchestration_system.summary().await;
    info!(
        component = "orchestration_system",
        summary = %system_summary,
        "OrchestrationSystem operational"
    );

    // Mark service as ready
    health.set_ready(true).await;
    // Check OrchestrationSystem health
    let system_health = orchestration_system.health().await;
    info!(
        status = "ready",
        grpc_addr = %config.server.grpc_addr,
        http_addr = %config.server.http_addr,
        orchestration_healthy = system_health.healthy,
        orchestration_operational = system_health.is_operational(),
        "Orchestrator service initialized successfully - all components ready"
    );

    // Subscribed before the signal handler starts, so a signal that arrives at
    // once is not sent before anyone listens for it.
    let mut shutdown_rx = shutdown.subscribe();

    // Spawn signal handler
    let shutdown_clone = shutdown.clone();
    let stopping_health = health.clone();
    tokio::spawn(async move {
        stop_signals.recv().await;
        stopping_health.set_stopping();
        shutdown_clone.trigger();
    });

    // Wait for shutdown signal, or for either server to stop on its own
    let server_failure = wait_for_stop(&mut shutdown_rx, &mut grpc_handle, &mut http_handle).await;
    if let Some(ref error) = server_failure {
        tracing::error!(error = %format!("{error:#}"), "A server stopped unexpectedly; shutting down");
        health.set_stopping();
        shutdown.trigger();
    }

    info!(
        signal = "shutdown",
        "Shutdown signal received, stopping services"
    );
    // Waiting polls are answered now, with nothing, and none is handed more
    // work, while the gRPC server lets the calls in flight finish.
    // Worker sessions take no more work either, and ask their workers to
    // move to another engine: a stream never ends by itself, and the gRPC
    // server stops only once every call has. Those still open a moment
    // before the drain deadline are closed, so the server can stop in time.
    let drain = std::time::Duration::from_secs(config.server.drain_timeout_secs);
    // Polls first: from then on no answer hands out work, so a session that
    // hears of the stop waits only for the answers already under way.
    stop_every_poll();
    stop_sessions.stop(
        tokio::time::Instant::now()
            + drain
                .saturating_sub(SESSION_CLOSE_MARGIN)
                .max(SESSION_CLOSE_MARGIN),
    );
    stop_result_waits(
        std::time::Instant::now()
            + drain
                .saturating_sub(SESSION_CLOSE_MARGIN)
                .max(SESSION_CLOSE_MARGIN),
    );

    // Still served, this engine finishes the actor operations it admitted
    // and admits no more: their workers answer them here or through another
    // engine, and the others take its instances over once it has left.
    // Stopped serving first, every call reaching it until it exited, its
    // peers' relays included, waited for nothing.
    let _ = drain_deadline.set(tokio::time::Instant::now() + drain);
    let unfinished = draining_actors.drain(drain).await;
    if unfinished > 0 {
        warn!(
            unfinished,
            "Actor operations still running at the drain deadline were failed for their callers to call again"
        );
    }
    stop_serving.trigger();

    // Mark service as not ready
    health.set_ready(false).await;
    info!(status = "draining", "Service marked as not ready");

    // Stop background jobs gracefully
    info!(jobs_count = job_handles.len(), "Stopping background jobs");
    for (_, handle) in job_handles {
        if let Err(e) = tokio::time::timeout(std::time::Duration::from_secs(10), handle).await {
            warn!("Background job did not complete within timeout: {}", e);
        }
    }
    info!("Background jobs stopped");

    // Stop TimeoutWatcher gracefully
    if let Some((timeout_watcher, watcher_handle)) = timeout_watcher_handle {
        info!("Stopping TimeoutWatcher...");
        timeout_watcher.stop().await;

        match tokio::time::timeout(std::time::Duration::from_secs(10), watcher_handle).await {
            Ok(Ok(_)) => info!("TimeoutWatcher stopped successfully"),
            Ok(Err(e)) => warn!("TimeoutWatcher stopped with error: {}", e),
            Err(_) => warn!("TimeoutWatcher did not stop within timeout, continuing shutdown"),
        }
    }

    // Stop WorkflowRetryScheduler gracefully
    if let Some((workflow_retry_scheduler, scheduler_handle)) = workflow_retry_scheduler_handle {
        info!("Stopping WorkflowRetryScheduler...");
        workflow_retry_scheduler.stop().await;

        match tokio::time::timeout(std::time::Duration::from_secs(10), scheduler_handle).await {
            Ok(Ok(_)) => info!("WorkflowRetryScheduler stopped successfully"),
            Ok(Err(e)) => warn!("WorkflowRetryScheduler stopped with error: {}", e),
            Err(_) => {
                warn!("WorkflowRetryScheduler did not stop within timeout, continuing shutdown")
            }
        }
    }

    // Stop the child reconciler after the current pass
    if let Some((child_reconciler, reconciler_handle)) = child_reconciler_handle {
        info!("Stopping child reconciler...");
        child_reconciler.stop();
        match tokio::time::timeout(std::time::Duration::from_secs(10), reconciler_handle).await {
            Ok(Ok(_)) => info!("Child reconciler stopped successfully"),
            Ok(Err(e)) => warn!("Child reconciler stopped with error: {}", e),
            Err(_) => warn!("Child reconciler did not stop within timeout, continuing shutdown"),
        }
    }

    // Stop the timers whatever holds the system: a timer claimed and not
    // fired would otherwise wait for another engine's stuck-timer sweep.
    info!("Stopping timer processors");
    orchestration_system
        .stop_timers(std::time::Duration::from_secs(10))
        .await;

    // Shutdown OrchestrationSystem gracefully
    info!("Shutting down OrchestrationSystem");
    if let Ok(system) = Arc::try_unwrap(orchestration_system) {
        if let Err(e) = system.shutdown().await {
            warn!("Error during OrchestrationSystem shutdown: {}", e);
        } else {
            info!("OrchestrationSystem shut down successfully");
        }
    } else {
        info!("OrchestrationSystem has multiple references, skipping graceful shutdown");
    }

    // Wait for servers to stop. A handle that already resolved above has been
    // consumed and must not be polled again.
    for handle in [grpc_handle, http_handle] {
        if !handle.is_finished() || server_failure.is_none() {
            let _ = handle.await;
        }
    }

    // Nothing can be handed out any more: give back what the prefetch buffer
    // still holds, then stop heartbeating and say this node has left, so the
    // others take over its shards now rather than once it has gone stale.
    let released = polling_manager.release_prefetched().await;
    if released > 0 {
        info!(released, "Released the prefetched claims no poll will take");
    }
    if let Some((stop, membership_loop)) = membership_stop {
        // Stopped before the row is marked, so no last heartbeat marks it
        // active again.
        let _ = stop.send(true);
        let _ = membership_loop.await;
        if let (Some(membership), Some((node_id, _, _))) = (&cluster_membership, &cluster_node) {
            if let Err(e) = membership.set_member_status(node_id, "offline").await {
                warn!(error = %e, "cluster: could not mark this node as left");
            }
        }
    }

    info!(
        status = "shutdown",
        duration = "graceful",
        "Orchestrator service shut down successfully"
    );
    match server_failure {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// This node's id in the cluster: `ORCHER_NODE_ID`, else the gRPC bind
/// address when it names a host of this machine alone, else the address it
/// advertises. A wildcard bind address (`0.0.0.0:50051`) or a loopback one
/// (`127.0.0.1:50051`, the default) is the same on every machine, so engines
/// taking it as their id would take each other's shards and claims: with
/// none of the three, the engine does not start.
fn node_id(
    from_env: Option<String>,
    advertised: Option<&str>,
    grpc_addr: &str,
) -> Result<String, String> {
    use orcher_cluster::address::{is_dialable, is_loopback};
    if let Some(id) = from_env
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
    {
        return Ok(id);
    }
    // The bind address first, as before, so a node that had an id keeps it.
    if is_dialable(grpc_addr) && !is_loopback(grpc_addr) {
        return Ok(grpc_addr.to_string());
    }
    if let Some(advertised) = advertised {
        return Ok(advertised.to_string());
    }
    Err(format!(
        "cluster: this engine has no id of its own. ORCHER_NODE_ID is not set, no \
         advertise address is set, and the gRPC bind address {grpc_addr} is a wildcard or \
         loopback address, the same on every engine, so engines would take each other's \
         shards and claims. Set ORCHER_NODE_ID to a name unique to this engine, or \
         ORCHER_ADVERTISE_ADDR to the address other engines reach it at"
    ))
}

/// The address this node advertises to its peers, if it has one they can dial:
/// `ORCHER_ADVERTISE_ADDR`, else the config file's `cluster.advertise_address`,
/// else the gRPC bind address when that names a concrete host. A wildcard bind
/// address (`0.0.0.0:50051`) is where this node listens, not where a peer can
/// reach it, so it yields `None`.
fn advertise_address(
    from_env: Option<String>,
    configured: Option<&str>,
    grpc_addr: &str,
) -> Option<String> {
    let explicit = from_env
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .or_else(|| {
            configured
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        });
    use orcher_cluster::address::{is_loopback, normalize};
    match explicit {
        // Explicit, it is taken as meant — loopback included, which is what
        // several engines on one machine need.
        Some(address) => {
            let normalized = normalize(&address);
            if normalized.is_none() {
                warn!(
                    address = %address,
                    "cluster: the configured advertise address cannot be dialed by a peer; ignoring it"
                );
            }
            normalized
        }
        // The bind address only when it names a host peers elsewhere can
        // reach: never the wildcard, and never loopback, which on another
        // machine means that machine.
        None => normalize(grpc_addr).filter(|a| !is_loopback(a)),
    }
}

/// Waits until the engine is asked to stop, or until a server stops first,
/// and returns why in the second case.
///
/// An engine whose gRPC server has died still runs its background work and
/// still reports ready, but no worker can reach it; exiting with an error lets
/// the supervisor restart it.
///
/// A shutdown wins whenever it has been asked for: the servers stop as soon as
/// they hear it, so by the time this looks, a server that stopped because of
/// it may be finished too. Taken at random between the two, that ordinary stop
/// was reported as a server failure and the engine exited with an error.
async fn wait_for_stop(
    shutdown: &mut tokio::sync::broadcast::Receiver<()>,
    grpc: &mut tokio::task::JoinHandle<Result<()>>,
    http: &mut tokio::task::JoinHandle<Result<()>>,
) -> Option<anyhow::Error> {
    tokio::select! {
        biased;
        _ = shutdown.recv() => None,
        exit = grpc => Some(server_exit_error("gRPC", exit)),
        exit = http => Some(server_exit_error("HTTP", exit)),
    }
}

/// Why a server task ended before the engine asked it to.
fn server_exit_error(
    server: &str,
    exit: Result<Result<()>, tokio::task::JoinError>,
) -> anyhow::Error {
    match exit {
        Ok(Ok(())) => anyhow::anyhow!("{server} server stopped without a shutdown signal"),
        Ok(Err(error)) => error.context(format!("{server} server stopped")),
        Err(join) => anyhow::anyhow!("{server} server task panicked: {join}"),
    }
}

/// How long after its claim an activation counts as in flight: a wake-up that
/// arrives sooner is left for that activation's completion to take, and one
/// that arrives later releases the claim.
///
/// `ORCHER_ACTIVATION_IN_FLIGHT_SECS` if set; otherwise half the workflow claim
/// timeout, which follows whatever that is configured to. The bound is a
/// trade-off both ways. Too long, and a workflow completed by an engine from
/// before activation numbering, or by a worker that died mid-activation, holds
/// every wake-up for that long. Too short, and an activation that really runs
/// longer than the bound can be superseded by a wake-up: the workflow is handed
/// to a second worker, and the first one's completion is then acknowledged
/// without being applied — the second replays and does the same work. Half the
/// claim timeout keeps the first well inside the time a lost activation is
/// already allowed, and leaves the second to activations that are close to
/// being taken back by the reclaimer anyway.
///
/// It is the bound for every run without a task timeout of its own. A run with
/// one is given half of it when that is longer, and no run is given more than
/// its claim's term (see `release_claim_to_resume_on`).
fn activation_in_flight_bound(claim_timeout_secs: u64) -> std::time::Duration {
    std::time::Duration::from_secs(
        env_settings::number::<u64>("ORCHER_ACTIVATION_IN_FLIGHT_SECS")
            .filter(|secs| *secs > 0)
            .unwrap_or((claim_timeout_secs / 2).max(1)),
    )
}

/// Marks a task of the membership loop (a dead-member sweep, or shard
/// maintenance) as running for as long as it lives, so the loop never starts
/// a second one beside it.
struct LoopTaskRunning(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Drop for LoopTaskRunning {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// Warn when a key that belongs to no organization, and may not name one, can
/// be used beside keys that do belong to one.
///
/// A request with such a key acts for no organization, and a caller acting for
/// none is served every organization's work: its polls claim any execution and
/// any task, as a single-tenant deployment needs. Where organizations exist,
/// that key reaches all of them. It is left working, since refusing it would
/// break single-tenant setups that later add an organization, but said once
/// at startup so it is not a surprise. A failed check is only logged.
/// Refuses to serve, with tenancy unset, a deployment whose own data says it
/// has tenants: an active API key bound to an organization, or an identity
/// provider whose tokens name one. Unset tenancy is single-tenant, under which
/// a caller without an organization sees every organization's runs.
///
/// Only the engine's own `api_keys` is read; which organizations exist is not
/// the engine's to know.
async fn refuse_undeclared_tenants(
    pool: &sqlx::PgPool,
    security: &config::SecurityConfig,
) -> Result<()> {
    let tokens_name_tenants = matches!(
        security.auth_mode,
        orcher_core::grpc::auth_layer::AuthMode::Oidc
            | orcher_core::grpc::auth_layer::AuthMode::ApiKey
            | orcher_core::grpc::auth_layer::AuthMode::ApiKeyAndMtls
    ) && security
        .oidc
        .as_ref()
        .is_some_and(|oidc| oidc.organization_claim.is_some());
    anyhow::ensure!(
        !tokens_name_tenants,
        "security.oidc.organization_claim names each caller's organization, so this \
         deployment serves several tenants, but security.tenancy is not set. Set \
         security.tenancy = \"multi\"."
    );

    if !matches!(
        security.auth_mode,
        orcher_core::grpc::auth_layer::AuthMode::ApiKey
            | orcher_core::grpc::auth_layer::AuthMode::ApiKeyAndMtls
    ) {
        return Ok(());
    }
    let bound: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM api_keys \
         WHERE organization_id IS NOT NULL AND is_active AND revoked_at IS NULL \
           AND (expires_at IS NULL OR expires_at > NOW())",
    )
    .fetch_one(pool)
    .await
    .map_err(|e| anyhow::anyhow!("Failed to read the API keys: {e}"))?;
    anyhow::ensure!(
        bound == 0,
        "{bound} active API key(s) are bound to an organization, so this deployment serves \
         several tenants, but security.tenancy is not set. Set security.tenancy = \"multi\" \
         (or \"single\", if every caller without an organization should see every \
         organization's runs)."
    );
    Ok(())
}

async fn warn_of_unscoped_keys(pool: &sqlx::PgPool) {
    let counted: Result<(i64, i64), sqlx::Error> = sqlx::query_as(
        r#"
        SELECT
            COUNT(*) FILTER (WHERE organization_id IS NULL AND NOT can_delegate_organization),
            COUNT(*) FILTER (WHERE organization_id IS NOT NULL)
        FROM api_keys
        WHERE is_active AND (expires_at IS NULL OR expires_at > NOW())
        "#,
    )
    .fetch_one(pool)
    .await;
    match counted {
        Ok((unscoped, scoped)) if unscoped > 0 && scoped > 0 => warn!(
            unscoped_keys = unscoped,
            organization_keys = scoped,
            "Some API keys belong to no organization and may not name one, beside keys that \
             do belong to one. A worker using such a key acts for no organization and is \
             handed every organization's executions and tasks. Give each key an \
             organization unless that is intended."
        ),
        Ok(_) => {}
        Err(e) => debug!(error = %e, "Could not check for API keys without an organization"),
    }
}

/// How long a shard database may take to answer when the engine starts
/// before it is started without, counted down.
const SHARD_ANSWERS_AT_START_WITHIN: std::time::Duration = std::time::Duration::from_secs(5);

/// Why a shard database could not be used when the engine started.
enum ShardStart {
    /// It answered and refused: a mistake in the configuration.
    Refused(sqlx::Error),
    /// It did not answer, or is starting or stopping.
    DoesNotAnswer(String),
}

/// Whether the shard database behind `pool` answers, within
/// [`SHARD_ANSWERS_AT_START_WITHIN`].
async fn shard_answers(pool: &sqlx::PgPool) -> Result<(), ShardStart> {
    let asked = tokio::time::timeout(
        SHARD_ANSWERS_AT_START_WITHIN,
        sqlx::query("SELECT 1").fetch_one(pool),
    )
    .await;
    match asked {
        Ok(Ok(_)) => Ok(()),
        // Starting up, shutting down or in recovery (class 57): it will answer.
        Ok(Err(sqlx::Error::Database(e)))
            if e.code().is_some_and(|code| code.starts_with("57")) =>
        {
            Err(ShardStart::DoesNotAnswer(e.to_string()))
        }
        Ok(Err(e @ sqlx::Error::Database(_))) => Err(ShardStart::Refused(e)),
        Ok(Err(e)) => Err(ShardStart::DoesNotAnswer(e.to_string())),
        Err(_) => Err(ShardStart::DoesNotAnswer(format!(
            "no answer within {} s",
            SHARD_ANSWERS_AT_START_WITHIN.as_secs()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A server task that stops cleanly as soon as it hears the shutdown, as
    /// the gRPC and HTTP servers do.
    fn server(
        mut shutdown: tokio::sync::broadcast::Receiver<()>,
    ) -> tokio::task::JoinHandle<Result<()>> {
        tokio::spawn(async move {
            let _ = shutdown.recv().await;
            Ok(())
        })
    }

    #[tokio::test]
    async fn a_shutdown_is_not_taken_for_a_server_failure() {
        // Each round has a 1 in 2 chance of going wrong when the order is
        // left to chance, so 200 rounds miss it with odds of 2^-200.
        for round in 0..200 {
            let shutdown = shutdown::ShutdownCoordinator::new();
            let mut grpc = server(shutdown.subscribe());
            let mut http = server(shutdown.subscribe());
            let mut waiting = shutdown.subscribe();
            shutdown.trigger();
            // Let both servers hear it and finish before the engine looks.
            while !grpc.is_finished() || !http.is_finished() {
                tokio::task::yield_now().await;
            }
            if let Some(error) = wait_for_stop(&mut waiting, &mut grpc, &mut http).await {
                panic!("round {round}: a shutdown was reported as {error:#}");
            }
        }
    }

    #[tokio::test]
    async fn a_server_that_stops_on_its_own_is_a_failure() {
        let shutdown = shutdown::ShutdownCoordinator::new();
        let mut waiting = shutdown.subscribe();
        let mut grpc = tokio::spawn(async { anyhow::bail!("listener closed") });
        let mut http = server(shutdown.subscribe());
        let error = wait_for_stop(&mut waiting, &mut grpc, &mut http)
            .await
            .expect("a server failure");
        assert!(
            format!("{error:#}").contains("gRPC server stopped"),
            "{error:#}"
        );
    }

    /// A pool that is never connected: the OIDC branch of the guard decides
    /// before it reads anything.
    fn unconnected_pool() -> sqlx::PgPool {
        sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://nobody@127.0.0.1:1/none")
            .expect("a lazy pool")
    }

    fn oidc(organization_claim: Option<&str>) -> orcher_core::auth::OidcConfig {
        serde_json::from_value(serde_json::json!({
            "issuer": "https://idp.example.com",
            "audience": "orcher",
            "organization_claim": organization_claim,
        }))
        .expect("an OIDC configuration")
    }

    #[tokio::test]
    async fn tokens_that_name_organizations_need_a_declared_tenancy() {
        let mut security = config::OrchestratorConfig::default().security;
        security.auth_mode = orcher_core::grpc::auth_layer::AuthMode::Oidc;
        security.oidc = Some(oidc(Some("org_id")));
        let refused = refuse_undeclared_tenants(&unconnected_pool(), &security)
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("security.tenancy"), "{refused}");

        // Tokens that name no organization: a single tenant, and no key is
        // read in OIDC mode.
        security.oidc = Some(oidc(None));
        refuse_undeclared_tenants(&unconnected_pool(), &security)
            .await
            .expect("single-tenant tokens start");
    }

    #[test]
    fn test_cli_parsing() {
        let cli = Cli::parse_from(["orchestrator", "--log-level", "debug"]);
        assert_eq!(cli.log_level.as_deref(), Some("debug"));
    }

    #[test]
    fn test_default_config() {
        let config = config::OrchestratorConfig::default();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn the_environment_wins_over_the_file_and_the_bind_address() {
        assert_eq!(
            advertise_address(
                Some("10.0.0.7:50051".into()),
                Some("10.0.0.8:50051"),
                "10.0.0.9:50051"
            )
            .as_deref(),
            Some("10.0.0.7:50051")
        );
        assert_eq!(
            advertise_address(None, Some("10.0.0.8:50051"), "0.0.0.0:50051").as_deref(),
            Some("10.0.0.8:50051")
        );
    }

    #[test]
    fn a_concrete_bind_address_is_advertised_and_a_wildcard_or_loopback_is_not() {
        assert_eq!(
            advertise_address(None, None, "10.0.0.9:50051").as_deref(),
            Some("10.0.0.9:50051")
        );
        assert_eq!(advertise_address(None, None, "0.0.0.0:50051"), None);
        assert_eq!(
            advertise_address(Some("  ".into()), None, "[::]:50051"),
            None
        );
        assert_eq!(
            advertise_address(None, None, "127.0.0.1:50151"),
            None,
            "a loopback bind address means this machine only"
        );
        assert_eq!(advertise_address(None, None, "[::1]:50051"), None);
    }

    #[test]
    fn an_explicit_loopback_address_is_advertised() {
        // Several engines on one machine, as the multi-node harness runs them.
        assert_eq!(
            advertise_address(Some("127.0.0.1:50151".into()), None, "0.0.0.0:50151").as_deref(),
            Some("127.0.0.1:50151")
        );
    }

    #[test]
    fn an_unbracketed_ipv6_pod_address_is_advertised_bracketed() {
        assert_eq!(
            advertise_address(Some("fd00:10:244::5:50051".into()), None, "[::]:50051").as_deref(),
            Some("[fd00:10:244::5]:50051")
        );
    }

    #[test]
    fn an_undialable_advertise_address_is_not_used() {
        assert_eq!(
            advertise_address(Some("0.0.0.0:50051".into()), None, "10.0.0.9:50051"),
            None,
            "an explicit but useless setting is a mistake, not a cue to guess"
        );
    }

    /// Without an id of its own, a clustered engine whose bind address is the
    /// same on every machine does not start, and says what to set.
    #[test]
    fn an_engine_bound_to_a_wildcard_or_loopback_address_needs_an_id() {
        for bind in [
            "0.0.0.0:50051",
            "[::]:50051",
            "127.0.0.1:50051",
            "localhost:50051",
        ] {
            for unset in [None, Some(String::new()), Some("  ".into())] {
                let refused = node_id(unset, None, bind).expect_err(bind);
                assert!(refused.contains("ORCHER_NODE_ID"), "{refused}");
                assert!(refused.contains("ORCHER_ADVERTISE_ADDR"), "{refused}");
                assert!(refused.contains(bind), "{refused}");
            }
        }
    }

    /// An id given, a specific bind address, or an advertise address is used.
    #[test]
    fn an_explicit_id_or_a_specific_address_names_the_engine() {
        assert_eq!(
            node_id(Some(" node-1 ".into()), None, "0.0.0.0:50051").unwrap(),
            "node-1"
        );
        assert_eq!(
            node_id(None, Some("10.0.0.9:50051"), "10.0.0.9:50051").unwrap(),
            "10.0.0.9:50051"
        );
        // The bind address before the advertised one, as before.
        assert_eq!(
            node_id(None, Some("10.0.0.8:50051"), "10.0.0.9:50051").unwrap(),
            "10.0.0.9:50051"
        );
        assert_eq!(
            node_id(None, Some("10.244.0.5:50051"), "0.0.0.0:50051").unwrap(),
            "10.244.0.5:50051"
        );
        assert_eq!(
            node_id(None, Some("127.0.0.1:50151"), "127.0.0.1:50151").unwrap(),
            "127.0.0.1:50151",
            "an advertise address set by hand is taken as meant"
        );
    }
}
