//! Health check endpoints for Kubernetes probes and monitoring

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use orcher_core::engine::loops::Loops;
use orcher_core::engine::system::DATABASE_CHECK_TIMEOUT;
use orcher_core::engine::OrchestrationSystem;
use serde::Serialize;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Manages health check state for the orchestrator service
#[derive(Clone)]
pub struct HealthManager {
    state: Arc<RwLock<HealthState>>,
    orchestration_system: Option<Arc<OrchestrationSystem>>,
    prometheus_registry: Option<prometheus::Registry>,
    /// Every database that holds workflow executions — the main pool and any
    /// shard pools — so in-flight workflows can be counted where they live,
    /// and readiness can ask each of them to answer.
    metric_pools: Vec<sqlx::PgPool>,
    /// The engine's background jobs started outside the orchestration system,
    /// each of which should run until the engine stops.
    jobs: Arc<Loops>,
}

/// What the readiness checks found.
#[derive(Default)]
struct Checked {
    /// Why the engine is not ready: empty when it is.
    problems: Vec<String>,
    /// Shard databases that do not answer: their runs wait, the rest go on.
    missing: Vec<String>,
    /// Whether each database answered, the primary first.
    answered: Vec<bool>,
}

struct HealthState {
    ready: bool,
    live: bool,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    ready: bool,
    live: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    orchestration: Option<OrchestrationHealthStatus>,
    /// Why the engine is not ready, if it is not.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    problems: Vec<String>,
    /// Shard databases that do not answer. The engine stays ready and passes
    /// over them: their runs wait until they answer, the others' go on.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    degraded: Vec<String>,
}

#[derive(Serialize)]
struct OrchestrationHealthStatus {
    healthy: bool,
    operational: bool,
    coordinator_healthy: bool,
    outbox_state: String,
    timer_state: String,
}

impl HealthManager {
    /// Create a new health manager
    pub fn new() -> Self {
        Self {
            state: Arc::new(RwLock::new(HealthState {
                ready: false,
                live: true,
            })),
            orchestration_system: None,
            prometheus_registry: None,
            metric_pools: Vec::new(),
            jobs: Arc::new(Loops::new()),
        }
    }

    /// Create a new health manager with OrchestrationSystem integration
    pub fn with_orchestration_system(orchestration_system: Arc<OrchestrationSystem>) -> Self {
        Self {
            state: Arc::new(RwLock::new(HealthState {
                ready: false,
                live: true,
            })),
            orchestration_system: Some(orchestration_system),
            prometheus_registry: None,
            metric_pools: Vec::new(),
            jobs: Arc::new(Loops::new()),
        }
    }

    /// Set the Prometheus registry for rendering crate-level metrics
    pub fn with_prometheus_registry(mut self, registry: prometheus::Registry) -> Self {
        self.prometheus_registry = Some(registry);
        self
    }

    /// Count in-flight workflows from these databases when metrics are scraped.
    pub fn with_metric_pools(mut self, pools: Vec<sqlx::PgPool>) -> Self {
        self.metric_pools = pools;
        self
    }

    /// Set the readiness state
    pub async fn set_ready(&self, ready: bool) {
        self.state.write().await.ready = ready;
    }

    /// The engine's background jobs: while the engine runs, one ending makes
    /// it neither ready nor live.
    pub fn with_jobs(mut self, jobs: Arc<Loops>) -> Self {
        self.jobs = jobs;
        self
    }

    /// Say the engine is stopping: it is no longer ready, and the jobs it
    /// stops on the way out are not mistaken for jobs that died.
    pub fn set_stopping(&self) {
        self.jobs.stop();
    }

    /// The background loops — the watched jobs and the orchestration
    /// system's processors — that have ended while the engine runs. Asks
    /// nothing of the database.
    fn dead_loops(&self) -> Vec<&'static str> {
        let mut dead = self.jobs.exited();
        if let Some(ref system) = self.orchestration_system {
            dead.extend(system.exited_loops());
        }
        dead
    }

    /// Why the engine should not be sent work, if there is a reason: it has
    /// not finished starting or is stopping, the primary database does not
    /// answer, or a background loop has died. Also the shard databases that
    /// do not answer: they hold up only their own runs, which the engine
    /// passes over until they answer, so they do not make it unready. When
    /// one shard database made every engine unready, a balancer had no engine
    /// left to send the other databases' work to.
    async fn not_ready(&self) -> Checked {
        let mut checked = Checked::default();
        if !self.state.read().await.ready || self.jobs.stopping() {
            checked
                .problems
                .push("the engine is starting or stopping".to_string());
        }

        let mut pings = tokio::task::JoinSet::new();
        for (index, pool) in self.metric_pools.iter().cloned().enumerate() {
            pings.spawn(async move {
                let answered = matches!(
                    tokio::time::timeout(
                        DATABASE_CHECK_TIMEOUT,
                        sqlx::query("SELECT 1").execute(&pool)
                    )
                    .await,
                    Ok(Ok(_))
                );
                (index, answered)
            });
        }
        checked.answered = vec![true; self.metric_pools.len()];
        let mut failed = false;
        while let Some(ping) = pings.join_next().await {
            match ping {
                Ok((index, answered)) => checked.answered[index] = answered,
                Err(_) => failed = true,
            }
        }
        if checked.answered.first() == Some(&false) {
            checked
                .problems
                .push("the database does not answer".to_string());
        }
        if failed {
            checked.problems.push("a database check failed".to_string());
        }
        checked.missing = checked
            .answered
            .iter()
            .enumerate()
            .skip(1)
            .filter(|(_, answered)| !**answered)
            .map(|(shard, _)| format!("shard database {shard} does not answer"))
            .collect();

        for name in self.dead_loops() {
            checked
                .problems
                .push(format!("the {name} loop has stopped"));
        }
        checked
    }

    /// Create the health check router
    pub fn router(self) -> Router {
        Router::new()
            .route("/health/ready", get(readiness_handler))
            .route("/health/live", get(liveness_handler))
            .route("/health", get(health_handler))
            .with_state(self)
    }

    /// The metrics endpoints, served on the metrics address
    /// (`server.metrics_addr`), apart from the API.
    pub fn metrics_router(self) -> Router {
        Router::new()
            .route("/metrics/orchestration", get(orchestration_summary_handler))
            .route("/metrics", get(prometheus_metrics_handler))
            .with_state(self)
    }
}

impl Default for HealthManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Ready to be sent work: started and not stopping, the primary database
/// answers, and every background loop runs. It used to report a flag set once at
/// start, so an engine whose database was gone, or whose timer loop had
/// died, stayed in rotation.
async fn readiness_handler(State(health): State<HealthManager>) -> impl IntoResponse {
    let problems = health.not_ready().await.problems;
    if problems.is_empty() {
        (StatusCode::OK, "ready".to_string())
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, problems.join("\n"))
    }
}

/// Alive unless a background loop has died while the engine runs: nothing
/// restarts one but restarting the engine. A database that does not answer
/// fails readiness, not this, since a restart does not bring it back.
async fn liveness_handler(State(health): State<HealthManager>) -> impl IntoResponse {
    let live = health.state.read().await.live;
    let dead = health.dead_loops();
    if !live {
        (StatusCode::SERVICE_UNAVAILABLE, "not live".to_string())
    } else if dead.is_empty() {
        (StatusCode::OK, "live".to_string())
    } else {
        let names: Vec<String> = dead
            .iter()
            .map(|name| format!("the {name} loop has stopped"))
            .collect();
        (StatusCode::SERVICE_UNAVAILABLE, names.join("\n"))
    }
}

async fn health_handler(State(health): State<HealthManager>) -> impl IntoResponse {
    // Copied out rather than held: `not_ready` reads the state again, and a
    // second read queued behind a waiting writer would never be granted.
    let (ready, live) = {
        let state = health.state.read().await;
        (state.ready, state.live)
    };
    let Checked {
        problems, missing, ..
    } = health.not_ready().await;

    // Get OrchestrationSystem health if available
    let orchestration_health = if let Some(ref system) = health.orchestration_system {
        let system_health = system.health().await;
        Some(OrchestrationHealthStatus {
            healthy: system_health.healthy,
            operational: system_health.is_operational(),
            coordinator_healthy: system_health.coordinator_healthy,
            outbox_state: format!("{:?}", system_health.outbox_state),
            timer_state: format!("{:?}", system_health.timer_state),
        })
    } else {
        None
    };

    let overall_healthy =
        live && problems.is_empty() && orchestration_health.as_ref().is_none_or(|h| h.healthy);

    let response = HealthResponse {
        status: if overall_healthy {
            "healthy"
        } else {
            "unhealthy"
        },
        ready: ready && problems.is_empty(),
        live: live && health.dead_loops().is_empty(),
        orchestration: orchestration_health,
        problems,
        degraded: missing,
    };
    Json(response)
}

async fn orchestration_summary_handler(State(health): State<HealthManager>) -> impl IntoResponse {
    if let Some(ref system) = health.orchestration_system {
        let summary = system.summary().await;
        (StatusCode::OK, format!("{}", summary))
    } else {
        (
            StatusCode::NOT_FOUND,
            "OrchestrationSystem not available".to_string(),
        )
    }
}

/// Prometheus metrics endpoint handler
/// Returns metrics in Prometheus text exposition format
async fn prometheus_metrics_handler(State(health): State<HealthManager>) -> impl IntoResponse {
    use std::fmt::Write;

    let mut output = String::new();

    // Everything read from a database is read at once, each read bounded on
    // its own, so a database that does not answer holds the scrape for one
    // timeout rather than the sum of them, and the scrape still answers,
    // within a scraper's timeout, with the database reported down. Read one
    // after the other they took ten seconds, Prometheus' default scrape
    // timeout, so the scrape failed just when its alerts were needed. `live`
    // is copied out first, not held: `not_ready` reads the state again, and
    // a second read queued behind a waiting writer would never be granted.
    let live = health.state.read().await.live && health.dead_loops().is_empty();
    let (system_health, not_ready, executing, oldest) = tokio::join!(
        async {
            match health.orchestration_system {
                Some(ref system) => Some(system.health().await),
                None => None,
            }
        },
        health.not_ready(),
        async {
            let mut out = String::new();
            write_workflows_executing(&mut out, &health.metric_pools).await;
            out
        },
        async {
            let mut out = String::new();
            write_oldest_ready(&mut out, &health.metric_pools).await;
            out
        },
    );

    // Add orchestration system metrics if available
    if let Some(system_health) = system_health {
        // Coordinator health
        writeln!(
            output,
            "# HELP orcher_coordinator_healthy Whether the coordinator is healthy (1=healthy, 0=unhealthy)"
        )
        .unwrap();
        writeln!(output, "# TYPE orcher_coordinator_healthy gauge").unwrap();
        writeln!(
            output,
            "orcher_coordinator_healthy {}",
            if system_health.coordinator_healthy {
                1
            } else {
                0
            }
        )
        .unwrap();

        // Overall system health
        writeln!(
            output,
            "# HELP orcher_system_healthy Whether the orchestration system is healthy"
        )
        .unwrap();
        writeln!(output, "# TYPE orcher_system_healthy gauge").unwrap();
        writeln!(
            output,
            "orcher_system_healthy {}",
            if system_health.healthy { 1 } else { 0 }
        )
        .unwrap();

        // System operational status
        writeln!(
            output,
            "# HELP orcher_system_operational Whether the orchestration system is operational"
        )
        .unwrap();
        writeln!(output, "# TYPE orcher_system_operational gauge").unwrap();
        writeln!(
            output,
            "orcher_system_operational {}",
            if system_health.is_operational() { 1 } else { 0 }
        )
        .unwrap();

        // Processor states (0=Stopped, 1=Starting, 2=Running, 3=ShuttingDown)
        writeln!(
            output,
            "# HELP orcher_outbox_processor_state State of the outbox processor"
        )
        .unwrap();
        writeln!(output, "# TYPE orcher_outbox_processor_state gauge").unwrap();
        writeln!(
            output,
            "orcher_outbox_processor_state {}",
            processor_state_value(&system_health.outbox_state)
        )
        .unwrap();

        writeln!(
            output,
            "# HELP orcher_timer_processor_state State of the timer processor"
        )
        .unwrap();
        writeln!(output, "# TYPE orcher_timer_processor_state gauge").unwrap();
        writeln!(
            output,
            "orcher_timer_processor_state {}",
            processor_state_value(&system_health.timer_state)
        )
        .unwrap();
    }

    // Add basic service info
    writeln!(
        output,
        "# HELP orcher_info Orcher orchestrator service info"
    )
    .unwrap();
    writeln!(output, "# TYPE orcher_info gauge").unwrap();
    writeln!(
        output,
        "orcher_info{{version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION")
    )
    .unwrap();

    // Readiness and liveness, by the same checks as /health/ready and
    // /health/live. They used to report the flags set at start, so the gauge
    // said ready while the endpoint answered 503.
    let ready = not_ready.problems.is_empty();
    writeln!(
        output,
        "# HELP orcher_ready Whether the engine is ready to be sent work, as /health/ready says"
    )
    .unwrap();
    writeln!(output, "# TYPE orcher_ready gauge").unwrap();
    writeln!(output, "orcher_ready {}", u8::from(ready)).unwrap();

    writeln!(
        output,
        "# HELP orcher_live Whether the engine is live, as /health/live says"
    )
    .unwrap();
    writeln!(output, "# TYPE orcher_live gauge").unwrap();
    writeln!(output, "orcher_live {}", u8::from(live)).unwrap();

    // Each database on its own: a shard database that does not answer keeps
    // the engine ready, so this is what tells it is missing.
    if !not_ready.answered.is_empty() {
        writeln!(
            output,
            "# HELP orcher_database_up Whether a database answered this scrape's check (1) or not (0): \"primary\", or \"shard N\" counted from 1 as listed in the shard database URLs"
        )
        .unwrap();
        writeln!(output, "# TYPE orcher_database_up gauge").unwrap();
        for (index, answered) in not_ready.answered.iter().enumerate() {
            let database = match index {
                0 => "primary".to_string(),
                shard => format!("shard {shard}"),
            };
            writeln!(
                output,
                "orcher_database_up{{database=\"{database}\"}} {}",
                u8::from(*answered)
            )
            .unwrap();
        }
    }

    output.push_str(&executing);
    output.push_str(&oldest);

    // Append all crate-level metrics from the Prometheus registry
    if let Some(ref registry) = health.prometheus_registry {
        let encoder = prometheus::TextEncoder::new();
        let metric_families = registry.gather();
        if let Ok(crate_metrics) = encoder.encode_to_string(&metric_families) {
            writeln!(output).unwrap();
            output.push_str(&crate_metrics);
        }
    }

    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        output,
    )
}

/// Convert processor state to numeric value for Prometheus
fn processor_state_value(state: &orcher_core::engine::ProcessorState) -> i32 {
    use orcher_core::engine::ProcessorState;
    match state {
        ProcessorState::Stopped => 0,
        ProcessorState::Starting => 1,
        ProcessorState::Running => 2,
        ProcessorState::ShuttingDown => 3,
        ProcessorState::Failed => 4,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn test_health_manager_creation() {
        let manager = HealthManager::new();
        let state = manager.state.read().await;
        assert!(!state.ready);
        assert!(state.live);
    }

    #[tokio::test]
    async fn test_set_ready() {
        let manager = HealthManager::new();
        manager.set_ready(true).await;
        let state = manager.state.read().await;
        assert!(state.ready);
    }

    #[tokio::test]
    async fn test_readiness_endpoint_not_ready() {
        let manager = HealthManager::new();
        let app = manager.router();

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/health/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn test_readiness_endpoint_ready() {
        let manager = HealthManager::new();
        manager.set_ready(true).await;
        let app = manager.router();

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/health/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_liveness_endpoint() {
        let manager = HealthManager::new();
        let app = manager.router();

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/health/live")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_health_json_endpoint() {
        let manager = HealthManager::new();
        manager.set_ready(true).await;
        let app = manager.router();

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[test]
    fn test_default_impl() {
        let _manager = HealthManager::default();
    }

    async fn probe(manager: &HealthManager, uri: &str) -> (StatusCode, String) {
        let response = manager
            .clone()
            .router()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    /// A background job that ends while the engine runs takes it out of
    /// rotation and fails its liveness, naming the job; both used to stay 200.
    #[tokio::test]
    async fn a_dead_job_makes_the_engine_neither_ready_nor_live() {
        let jobs = Arc::new(Loops::new());
        let manager = HealthManager::new().with_jobs(jobs.clone());
        manager.set_ready(true).await;
        let _running = jobs.spawn("reclaimer", std::future::pending::<()>());
        assert_eq!(probe(&manager, "/health/ready").await.0, StatusCode::OK);
        assert_eq!(probe(&manager, "/health/live").await.0, StatusCode::OK);

        let _dead = jobs.spawn("timeout watcher", async { panic!("the watcher broke") });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let (status, body) = probe(&manager, "/health/ready").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("timeout watcher"), "{body}");
        let (status, body) = probe(&manager, "/health/live").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("timeout watcher"), "{body}");
        let (_, body) = probe(&manager, "/health").await;
        assert!(body.contains("\"status\":\"unhealthy\""), "{body}");
    }

    /// Jobs ending as the engine stops are not mistaken for jobs that died:
    /// the engine stops being ready, and stays live while it drains.
    #[tokio::test]
    async fn jobs_stopped_on_the_way_out_keep_the_engine_live() {
        let jobs = Arc::new(Loops::new());
        let manager = HealthManager::new().with_jobs(jobs.clone());
        manager.set_ready(true).await;
        manager.set_stopping();
        let _stopped = jobs.spawn("reclaimer", async {});
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert_eq!(probe(&manager, "/health/live").await.0, StatusCode::OK);
        assert_eq!(
            probe(&manager, "/health/ready").await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    /// A database that does not answer takes the engine out of rotation, but
    /// does not fail its liveness: restarting the engine does not bring the
    /// database back.
    #[tokio::test]
    async fn an_unreachable_database_fails_readiness_not_liveness() {
        let unreachable = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(500))
            .connect_lazy("postgresql://orcher@127.0.0.1:1/orcher")
            .unwrap();
        let manager = HealthManager::new().with_metric_pools(vec![unreachable]);
        manager.set_ready(true).await;

        let (status, body) = probe(&manager, "/health/ready").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("database does not answer"), "{body}");
        assert_eq!(probe(&manager, "/health/live").await.0, StatusCode::OK);

        // The gauges say what the endpoints say.
        let response = manager
            .clone()
            .metrics_router()
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(body.lines().any(|line| line == "orcher_ready 0"), "{body}");
        assert!(body.lines().any(|line| line == "orcher_live 1"), "{body}");
    }

    /// A scrape answers within a scraper's timeout while the database is
    /// down, with the database reported down: each database read is waited
    /// for once, together, not one after the other.
    #[tokio::test]
    async fn a_scrape_answers_quickly_while_the_database_is_down() {
        // As a pool waits for a database that is down: for its whole
        // acquire timeout, retrying.
        let down = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_secs(30))
            .connect_lazy("postgresql://orcher@127.0.0.1:1/orcher")
            .unwrap();
        let manager = HealthManager::new().with_metric_pools(vec![down]);
        manager.set_ready(true).await;

        let started = std::time::Instant::now();
        let response = manager
            .clone()
            .metrics_router()
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let took = started.elapsed();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(
            took < std::time::Duration::from_secs(3),
            "the scrape took {took:?}"
        );
        assert!(body.lines().any(|line| line == "orcher_ready 0"), "{body}");
        assert!(
            body.lines()
                .any(|line| line == "orcher_workflows_executing_count_ok 0"),
            "{body}"
        );
    }
}

/// Statuses an execution is in while it is still in flight. The same set as the
/// `idx_workflow_exec_active` partial index, which this count reads.
const ACTIVE_STATUSES: &str = "'pending','queued','running','retrying','waiting'";

/// How long one database may take to answer before the count is given up for
/// this scrape. A metrics endpoint that hangs is worse than one that says it
/// could not count.
const COUNT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Write `orcher_workflows_executing`, counted from the database.
///
/// This used to be an up/down gauge in process memory. It read zero after every
/// restart while workflows were still running, only one of the ways an
/// execution is created incremented it while every completion decremented it,
/// and the two sides used different labels — which panicked the completion RPC
/// wherever the Prometheus recorder was installed. The number lives in the
/// database, so it is read from there.
///
/// Every replica reports the same absolute count; aggregate with `max`, not
/// `sum`. `orcher_workflows_executing_count_ok` says whether this scrape's count
/// succeeded, so a failing count is visible rather than merely absent.
async fn write_workflows_executing(output: &mut String, pools: &[sqlx::PgPool]) {
    use std::collections::BTreeMap;
    use std::fmt::Write;

    if pools.is_empty() {
        return;
    }

    let sql = format!(
        "SELECT namespace, COALESCE(NULLIF(workflow_type, ''), 'unknown'), count(*) \
         FROM workflow_executions \
         WHERE status IN ({ACTIVE_STATUSES}) AND cancelled_at IS NULL \
         GROUP BY 1, 2"
    );

    let mut totals: BTreeMap<(String, String), i64> = BTreeMap::new();
    let mut ok = true;
    // One timeout for the whole count, however many databases it reads.
    let deadline = tokio::time::Instant::now() + COUNT_TIMEOUT;
    for pool in pools {
        let query =
            sqlx::query_as::<_, (String, String, i64)>(sqlx::AssertSqlSafe(&*sql)).fetch_all(pool);
        match tokio::time::timeout_at(deadline, query).await {
            Ok(Ok(rows)) => {
                for (namespace, workflow_type, n) in rows {
                    *totals.entry((namespace, workflow_type)).or_default() += n;
                }
            }
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "Could not count in-flight workflows for metrics");
                ok = false;
                break;
            }
            Err(_) => {
                tracing::warn!("Counting in-flight workflows for metrics timed out");
                ok = false;
                break;
            }
        }
    }

    writeln!(
        output,
        "# HELP orcher_workflows_executing_count_ok Whether in-flight workflows could be counted on this scrape"
    )
    .unwrap();
    writeln!(output, "# TYPE orcher_workflows_executing_count_ok gauge").unwrap();
    writeln!(
        output,
        "orcher_workflows_executing_count_ok {}",
        u8::from(ok)
    )
    .unwrap();

    if !ok {
        return;
    }

    writeln!(
        output,
        "# HELP orcher_workflows_executing Workflow executions in flight, counted from the database"
    )
    .unwrap();
    writeln!(output, "# TYPE orcher_workflows_executing gauge").unwrap();
    for ((namespace, workflow_type), n) in totals {
        writeln!(
            output,
            "orcher_workflows_executing{{namespace=\"{}\",workflow_type=\"{}\"}} {}",
            escape_label(&namespace),
            escape_label(&workflow_type),
            n
        )
        .unwrap();
    }
}

/// Write how long the oldest *ready* workflow and task have been waiting to be
/// picked up, per namespace, counted from the database.
///
/// This is the stall signal. "Work in flight and nothing completing" is not:
/// a workflow waiting hours on a timer or an external event is in flight and
/// healthy, and at low volume nothing completing for an hour is normal, so an
/// alert built on that fires on healthy systems and gets ignored. Ready work
/// that nobody picks up is never healthy, whatever the cause — no worker on the
/// queue, a worker with no capacity left, a namespace or release it cannot see.
///
/// A timing histogram cannot stand in for this either: it only records when
/// work *starts*, so work that never starts leaves it empty and an alert on it
/// stays silent in exactly the case it exists for.
///
/// Parked workflows are `waiting`, not ready, and are excluded; a retry is ready
/// only once its time has come. Series are written only for namespaces that have
/// ready work, so absence means nothing is waiting.
async fn write_oldest_ready(output: &mut String, pools: &[sqlx::PgPool]) {
    use std::collections::BTreeMap;
    use std::fmt::Write;

    if pools.is_empty() {
        return;
    }

    // Ready = unclaimed, not cancelled, and runnable now. `updated_at` is when
    // the row last changed state, which for an unclaimed row is when it became
    // ready; `submitted_at` would make a long-lived workflow look stalled every
    // time it was requeued.
    const WORKFLOWS: &str = "SELECT namespace, \
            EXTRACT(EPOCH FROM (NOW() - min(updated_at)))::float8 \
         FROM workflow_executions \
         WHERE claimed_at IS NULL AND cancelled_at IS NULL \
           AND (status IN ('pending', 'queued', 'running') \
                OR (status = 'retrying' AND (next_retry_at IS NULL OR next_retry_at <= NOW()))) \
         GROUP BY namespace";
    const TASKS: &str = "SELECT namespace, \
            EXTRACT(EPOCH FROM (NOW() - min(scheduled_at)))::float8 \
         FROM task_executions \
         WHERE status = 'scheduled' AND scheduled_at <= NOW() \
         GROUP BY namespace";

    // One timeout for both ages, however many databases they read.
    let deadline = tokio::time::Instant::now() + COUNT_TIMEOUT;
    for (metric, help, sql) in [
        (
            "orcher_workflows_oldest_ready_seconds",
            "Age of the oldest workflow execution ready to run and not picked up",
            WORKFLOWS,
        ),
        (
            "orcher_tasks_oldest_ready_seconds",
            "Age of the oldest task ready to run and not picked up",
            TASKS,
        ),
    ] {
        let mut oldest: BTreeMap<String, f64> = BTreeMap::new();
        let mut ok = true;
        for pool in pools {
            let query = sqlx::query_as::<_, (String, f64)>(sql).fetch_all(pool);
            match tokio::time::timeout_at(deadline, query).await {
                Ok(Ok(rows)) => {
                    for (namespace, age) in rows {
                        let entry = oldest.entry(namespace).or_insert(age);
                        *entry = entry.max(age);
                    }
                }
                _ => {
                    tracing::warn!(metric, "Could not read ready-work age for metrics");
                    ok = false;
                    break;
                }
            }
        }
        if !ok {
            // Say nothing rather than something false. The executing count's
            // `_count_ok` gauge reports the database as unreachable.
            continue;
        }
        writeln!(output, "# HELP {metric} {help}").unwrap();
        writeln!(output, "# TYPE {metric} gauge").unwrap();
        for (namespace, age) in oldest {
            writeln!(
                output,
                "{metric}{{namespace=\"{}\"}} {:.3}",
                escape_label(&namespace),
                age.max(0.0)
            )
            .unwrap();
        }
    }
}

/// Escape a label value for the Prometheus text format. Namespace and workflow
/// type names come from callers, and an unescaped quote or newline in one would
/// make the whole scrape unparsable.
fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod executing_tests {
    use super::escape_label;

    #[test]
    fn label_values_are_escaped_for_the_text_format() {
        assert_eq!(escape_label(r#"a"b"#), r#"a\"b"#);
        assert_eq!(escape_label("a\\b"), "a\\\\b");
        assert_eq!(escape_label("a\nb"), "a\\nb");
        assert_eq!(escape_label("plain"), "plain");
    }
}
