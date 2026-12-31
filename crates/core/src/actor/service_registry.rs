//! Service registration and handler tracking for actors.
//!
//! This is the in-memory registry, which one engine serves alone. With
//! clustering on, registrations are kept in the database instead, behind the
//! same [`HandlerDirectory`](super::handler_directory::HandlerDirectory).

use dashmap::DashMap;
use jiff::SignedDuration;
use orcher_common::types::time::Timestamptz;
use orcher_common::OrcherResult;
use orcher_proto::orcher::v1::{OperationMode, WorkerMetrics, WorkerStatus};
use orcher_storage::repositories::domains::actor::DEFAULT_NAMESPACE;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, info, warn};
use uuid::Uuid;

/// Handler information
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerInfo {
    /// Actor type name (e.g., "ShoppingCart")
    pub actor_name: String,

    /// Operation name (e.g., "add_item")
    pub operation: String,

    /// Operation mode (exclusive or shared)
    pub mode: OperationMode,

    /// Optional handler metadata
    pub metadata: HashMap<String, String>,
}

/// Service information
///
/// Represents a deployed service (execution runtime) that can execute
/// actor handlers. Services are applications written by developers using Orcher SDKs.
#[derive(Debug, Clone)]
pub struct ServiceInfo {
    /// Unique service identifier (e.g., "order-service-1", "cart-service-prod-2")
    pub service_id: String,

    /// The organization the service registered for, if it named one. Two
    /// organizations' services may share a service id; they are different
    /// services.
    pub organization_id: Option<Uuid>,

    /// The namespace the service runs actors in. A service id names one
    /// service per namespace, and a service is handed only operations
    /// invoked in its namespace.
    pub namespace: String,

    /// Service endpoint for RPC calls
    pub endpoint: String,

    /// List of handlers this service provides
    pub handlers: Vec<HandlerInfo>,

    /// Current service status (from proto)
    pub status: i32,

    /// Registration timestamp
    pub registered_at: Timestamptz,

    /// Last heartbeat timestamp
    pub last_heartbeat: Timestamptz,

    /// Service metadata (version, environment, region, etc.)
    pub metadata: HashMap<String, String>,

    /// Latest service metrics
    pub metrics: Option<WorkerMetrics>,
    /// How often the service said it heartbeats, within
    /// [`HEARTBEAT_INTERVALS`]; `None` when it said nothing.
    pub heartbeat_interval: Option<Duration>,
}

/// The heartbeat interval a worker is taken to keep when it names none, and
/// the one the engine's waits are counted for: a worker naming another has
/// each wait scaled by its own interval over this one.
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

/// The heartbeat intervals a worker may name. One outside is taken as the
/// nearest of these, so that no worker is taken for gone between two of its
/// heartbeats, and none can name an interval so long it is never found gone.
pub const HEARTBEAT_INTERVALS: std::ops::RangeInclusive<Duration> =
    Duration::from_secs(1)..=Duration::from_secs(60);

/// The interval a registration names, within [`HEARTBEAT_INTERVALS`]; `None`
/// for none, zero or less, which leaves the engine's own waits as they are.
pub fn heartbeat_interval(named: Option<&prost_types::Duration>) -> Option<Duration> {
    let named = named?;
    if named.seconds < 0 || (named.seconds == 0 && named.nanos <= 0) {
        return None;
    }
    let named = Duration::from_secs(named.seconds as u64)
        .saturating_add(Duration::from_nanos(named.nanos.max(0) as u64));
    Some(named.clamp(*HEARTBEAT_INTERVALS.start(), *HEARTBEAT_INTERVALS.end()))
}

/// `wait`, counted for [`DEFAULT_HEARTBEAT_INTERVAL`], for a worker that
/// heartbeats every `interval`: longer for a longer interval, never shorter.
/// A worker whose connections are open is not taken for gone sooner than
/// one that names no interval, since a database failover or a stalled
/// engine silences every worker alike.
pub fn scaled_wait(wait: SignedDuration, interval: Option<Duration>) -> SignedDuration {
    match interval {
        Some(interval) if interval > DEFAULT_HEARTBEAT_INTERVAL => SignedDuration::from_secs_f64(
            wait.as_secs_f64() * interval.as_secs_f64() / DEFAULT_HEARTBEAT_INTERVAL.as_secs_f64(),
        ),
        _ => wait,
    }
}

/// How long a worker whose connections here closed must have been silent
/// before it is taken for gone: `quiet`, counted for
/// [`DEFAULT_HEARTBEAT_INTERVAL`], moved by two of the worker's own
/// intervals against two default ones. 25 s for the default stays 25 s; a
/// worker heartbeating every second gets 7 s, every minute 125 s.
pub fn quiet_wait(quiet: Duration, interval: Option<Duration>) -> Duration {
    match interval {
        Some(interval) => (quiet + 2 * interval).saturating_sub(2 * DEFAULT_HEARTBEAT_INTERVAL),
        None => quiet,
    }
}

/// A registration ended for a worker that finishes what it holds.
#[derive(Debug, Clone, Copy)]
struct Draining {
    last_heartbeat: Timestamptz,
    heartbeat_interval: Option<Duration>,
}

impl ServiceInfo {
    /// Check if service is healthy (recent heartbeat)
    /// within `timeout`, scaled by its own heartbeat interval
    pub fn is_healthy(&self, timeout: SignedDuration) -> bool {
        let now = Timestamptz::now();
        let elapsed = now - self.last_heartbeat;
        elapsed < self.wait(timeout) && self.status == (WorkerStatus::Healthy as i32)
    }

    /// `wait`, counted for [`DEFAULT_HEARTBEAT_INTERVAL`], for this service.
    pub fn wait(&self, wait: SignedDuration) -> SignedDuration {
        scaled_wait(wait, self.heartbeat_interval)
    }

    /// Check if service can handle a specific operation
    pub fn can_handle(&self, actor_name: &str, operation: &str) -> bool {
        self.handlers
            .iter()
            .any(|h| h.actor_name == actor_name && h.operation == operation)
    }

    /// Compute a load score for service selection (lower = less loaded = preferred).
    ///
    /// Primary signal: `operations_in_progress` (×1000).
    /// Secondary signal: `cpu_usage` (×10, to keep it sub-primary).
    /// No metrics reported → `u64::MAX` (deprioritised, used as round-robin fallback).
    pub fn load_score(&self) -> u64 {
        match &self.metrics {
            Some(m) => {
                let ops = m.operations_in_progress as u64;
                let cpu = (m.cpu_usage * 10.0) as u64;
                ops * 1_000 + cpu
            }
            None => u64::MAX,
        }
    }

    /// Get operation mode for a handler
    pub fn get_operation_mode(&self, actor_name: &str, operation: &str) -> Option<OperationMode> {
        self.handlers
            .iter()
            .find(|h| h.actor_name == actor_name && h.operation == operation)
            .map(|h| h.mode)
    }
}

/// Whether a service registered for `registered` takes the operations a
/// caller of `caller` invokes.
///
/// The router hands an operation only to a worker that may act on it: one of
/// the invoker's organization, or one that names none. So those are the
/// services that count as handling the operation, and the only ones whose
/// declared mode does.
pub(crate) fn takes_operations_of(registered: Option<Uuid>, caller: Option<Uuid>) -> bool {
    registered.is_none() || registered == caller
}

/// A service: its organization, if it named one, and its service id.
/// A service is named by its organization, its namespace and its id.
type ServiceKey = (Option<Uuid>, String, String);

/// A registration ended for a worker that finishes what it holds: the
/// service's key and the registration's id.
type DrainingKey = (Option<Uuid>, String, String, String);

/// Service registry for tracking active services and their handlers
///
/// In Orcher terminology:
/// - "Service" = Execution runtime that runs handlers
/// - "Handler" = Actor operation implementation
/// - "Registration" = Service announcing its capabilities
#[derive(Debug, Clone)]
pub struct ServiceRegistry {
    /// Map of service → ServiceInfo
    services: Arc<DashMap<ServiceKey, ServiceInfo>>,

    /// Map of (actor_name, operation) → the services handling it
    handlers: Arc<DashMap<(String, String), Vec<ServiceKey>>>,

    /// Map of registration_id → service
    registrations: Arc<DashMap<String, ServiceKey>>,

    /// Registrations ended for a worker still finishing the operations it
    /// was handed, and when the worker was last heard from. Its heartbeats
    /// keep those operations from being taken for lost while it does.
    draining: Arc<DashMap<DrainingKey, Draining>>,

    /// Heartbeat timeout duration (default: 30 seconds)
    heartbeat_timeout: SignedDuration,

    /// Monotonically increasing counter used for round-robin tiebreaking.
    /// Shared across all clones so rotation is global.
    round_robin_counter: Arc<AtomicUsize>,
}

impl ServiceRegistry {
    /// Create a new service registry
    pub fn new() -> Self {
        Self::new_with_timeout(SignedDuration::from_secs(30))
    }

    /// Create a new service registry with custom heartbeat timeout
    pub fn new_with_timeout(heartbeat_timeout: SignedDuration) -> Self {
        Self {
            services: Arc::new(DashMap::new()),
            handlers: Arc::new(DashMap::new()),
            registrations: Arc::new(DashMap::new()),
            draining: Arc::new(DashMap::new()),
            heartbeat_timeout,
            round_robin_counter: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// How long a service may go without a heartbeat and still count as
    /// healthy.
    pub fn heartbeat_timeout(&self) -> SignedDuration {
        self.heartbeat_timeout
    }

    /// Register a service and its handlers, replacing what the same service
    /// registered before.
    ///
    /// Returns a unique registration ID
    pub async fn register(&self, service_info: ServiceInfo) -> OrcherResult<String> {
        let key: ServiceKey = (
            service_info.organization_id,
            service_info.namespace.clone(),
            service_info.service_id.clone(),
        );
        let registration_id = Uuid::new_v4().to_string();

        info!(
            "Registering service: id={}, endpoint={}, handlers={}",
            key.2,
            service_info.endpoint,
            service_info.handlers.len()
        );

        // Registering again replaces the operations registered before: an
        // operation the service no longer lists must stop counting as handled.
        // A service id serves one namespace of its organization at a time,
        // as the database keeps registrations: registering it in another
        // namespace moves it there.
        let registered_in: Vec<String> = self
            .services
            .iter()
            .filter(|entry| entry.key().0 == key.0 && entry.key().2 == key.2)
            .map(|entry| entry.key().1.clone())
            .collect();
        for namespace in registered_in {
            self.unregister_for(key.0, &namespace, &key.2).await?;
        }

        // Register each handler
        for handler in &service_info.handlers {
            let index = (handler.actor_name.clone(), handler.operation.clone());
            let mut services = self.handlers.entry(index).or_default();
            if !services.contains(&key) {
                services.push(key.clone());
            }

            debug!(
                "Registered handler: actor={}, operation={}, service={}",
                handler.actor_name, handler.operation, key.2
            );
        }

        // Store service info
        self.services.insert(key.clone(), service_info);

        // Store registration mapping
        self.registrations
            .insert(registration_id.clone(), key.clone());

        info!(
            "Service registered successfully: id={}, registration_id={}",
            key.2, registration_id
        );

        Ok(registration_id)
    }

    /// Unregister a service that named no organization
    pub async fn unregister(&self, service_id: &str) -> OrcherResult<bool> {
        self.unregister_for(None, DEFAULT_NAMESPACE, service_id)
            .await
    }

    /// Unregister the service `service_id` of `organization_id`
    pub async fn unregister_for(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
    ) -> OrcherResult<bool> {
        let key: ServiceKey = (
            organization_id,
            namespace.to_string(),
            service_id.to_string(),
        );

        // Remove service info
        let service_info = match self.services.remove(&key) {
            Some((_, info)) => info,
            None => return Ok(false),
        };
        info!("Unregistering service: id={}", service_id);

        // Remove handler mappings
        for handler in &service_info.handlers {
            let index = (handler.actor_name.clone(), handler.operation.clone());
            if let Some(mut services) = self.handlers.get_mut(&index) {
                services.retain(|s| s != &key);
                if services.is_empty() {
                    drop(services);
                    self.handlers
                        .remove_if(&index, |_, services| services.is_empty());
                }
            }
        }

        // Remove registration mappings
        self.registrations.retain(|_, v| v != &key);

        info!("Service unregistered successfully: id={}", service_id);

        Ok(true)
    }

    /// The current registration of the service `service_id` of
    /// `organization_id`, if it is registered.
    pub async fn registration_for(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
    ) -> Option<String> {
        let key: ServiceKey = (
            organization_id,
            namespace.to_string(),
            service_id.to_string(),
        );
        self.registrations
            .iter()
            .find(|entry| entry.value() == &key)
            .map(|entry| entry.key().clone())
    }

    /// Unregister the service `service_id` of `organization_id` if
    /// `registration_id` is its current registration. False when it is not:
    /// the service registered again since, or was already unregistered.
    pub async fn unregister_registration(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        registration_id: &str,
    ) -> OrcherResult<bool> {
        self.end_registration(
            organization_id,
            namespace,
            service_id,
            registration_id,
            false,
        )
        .await
    }

    /// [`unregister_registration`](Self::unregister_registration); with
    /// `draining`, the worker goes on finishing what it holds, and its
    /// heartbeats are still counted for that registration until it stops
    /// sending them.
    pub async fn end_registration(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        registration_id: &str,
        draining: bool,
    ) -> OrcherResult<bool> {
        let key: ServiceKey = (
            organization_id,
            namespace.to_string(),
            service_id.to_string(),
        );
        let current = self
            .registrations
            .get(registration_id)
            .is_some_and(|entry| entry.value() == &key);
        if !current {
            return Ok(false);
        }
        let heartbeat_interval = self
            .services
            .get(&key)
            .and_then(|service| service.heartbeat_interval);
        let ended = self
            .unregister_for(organization_id, namespace, service_id)
            .await?;
        if ended && draining {
            self.draining.insert(
                (
                    organization_id,
                    namespace.to_string(),
                    service_id.to_string(),
                    registration_id.to_string(),
                ),
                Draining {
                    last_heartbeat: Timestamptz::now(),
                    heartbeat_interval,
                },
            );
        }
        Ok(ended)
    }

    /// Whether the service `service_id` of `organization_id` heartbeated
    /// within `within`, scaled by its heartbeat interval, under a current
    /// registration: `registration_id`, or any when `None`.
    pub fn heard_from(
        &self,
        organization_id: Option<Uuid>,
        service_id: &str,
        registration_id: Option<&str>,
        within: SignedDuration,
    ) -> bool {
        self.heard_within(organization_id, service_id, registration_id, |service| {
            service.wait(within)
        })
    }

    /// Whether the service, whose connections here closed `disconnected`
    /// ago, heartbeated since or within its [`quiet_wait`] of `quiet`, under
    /// a current registration: `registration_id`, or any when `None`.
    pub fn heard_from_since_closed(
        &self,
        organization_id: Option<Uuid>,
        service_id: &str,
        registration_id: Option<&str>,
        disconnected: Duration,
        quiet: Duration,
    ) -> bool {
        self.heard_within(organization_id, service_id, registration_id, |service| {
            SignedDuration::try_from(
                disconnected.max(quiet_wait(quiet, service.heartbeat_interval)),
            )
            .unwrap_or(SignedDuration::MAX)
        })
    }

    fn heard_within(
        &self,
        organization_id: Option<Uuid>,
        service_id: &str,
        registration_id: Option<&str>,
        wait: impl Fn(&ServiceInfo) -> SignedDuration,
    ) -> bool {
        let now = Timestamptz::now();
        let recent = |key: &ServiceKey| {
            self.services
                .get(key)
                .is_some_and(|service| now - service.last_heartbeat < wait(&service))
        };
        match registration_id {
            Some(registration_id) => self.registrations.get(registration_id).is_some_and(|key| {
                key.0 == organization_id && key.2 == service_id && recent(key.value())
            }),
            None => self.services.iter().any(|entry| {
                entry.key().0 == organization_id
                    && entry.key().2 == service_id
                    && now - entry.value().last_heartbeat < wait(entry.value())
            }),
        }
    }

    /// Whether the service `service_id` of `organization_id` is finishing
    /// what it holds after ending a registration: `registration_id`, or any
    /// when `None`; and, with `within`, heartbeated within it, scaled by its
    /// heartbeat interval.
    pub fn draining_heard_from(
        &self,
        organization_id: Option<Uuid>,
        service_id: &str,
        registration_id: Option<&str>,
        within: Option<SignedDuration>,
    ) -> bool {
        let now = Timestamptz::now();
        self.draining.iter().any(|entry| {
            let (registered, _, id, registration) = entry.key();
            *registered == organization_id
                && id == service_id
                && registration_id.is_none_or(|r| r == registration)
                && within.is_none_or(|within| {
                    let draining = entry.value();
                    now - draining.last_heartbeat < scaled_wait(within, draining.heartbeat_interval)
                })
        })
    }

    /// Get a service that named no organization
    pub async fn get_service(&self, service_id: &str) -> Option<ServiceInfo> {
        self.get_service_for(None, DEFAULT_NAMESPACE, service_id)
            .await
    }

    /// Get the service `service_id` of `organization_id`
    pub async fn get_service_for(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
    ) -> Option<ServiceInfo> {
        self.services
            .get(&(
                organization_id,
                namespace.to_string(),
                service_id.to_string(),
            ))
            .map(|entry| entry.value().clone())
    }

    /// Get service by registration ID
    pub async fn get_service_by_registration(&self, registration_id: &str) -> Option<ServiceInfo> {
        let key = self.registrations.get(registration_id)?.value().clone();
        self.services.get(&key).map(|entry| entry.value().clone())
    }

    /// Find services that can handle a specific operation
    pub async fn find_services(&self, actor_name: &str, operation: &str) -> Vec<ServiceInfo> {
        let key = (actor_name.to_string(), operation.to_string());

        let service_keys = match self.handlers.get(&key) {
            Some(keys) => keys.value().clone(),
            None => {
                debug!(
                    "No services found for handler: actor={}, operation={}",
                    actor_name, operation
                );
                return Vec::new();
            }
        };

        let mut services = Vec::new();
        for service_key in service_keys {
            if let Some(service_info) = self.services.get(&service_key) {
                if service_info.is_healthy(self.heartbeat_timeout) {
                    services.push(service_info.value().clone());
                } else {
                    debug!("Skipping unhealthy service: id={}", service_key.2);
                }
            }
        }

        debug!(
            "Found {} healthy services for actor={}, operation={}",
            services.len(),
            actor_name,
            operation
        );

        services
    }

    /// Select the best healthy service for an operation.
    ///
    /// Strategy:
    /// 1. Sort candidates by `load_score` (operations_in_progress × 1000 + cpu × 10).
    /// 2. Among services tied on the lowest score, apply round-robin rotation so
    ///    traffic spreads evenly across equally-loaded instances.
    /// 3. Services that report no metrics are sorted last and also round-robined.
    pub async fn select_service(&self, actor_name: &str, operation: &str) -> Option<ServiceInfo> {
        let mut services = self.find_services(actor_name, operation).await;

        if services.is_empty() {
            return None;
        }

        if services.len() == 1 {
            return services.into_iter().next();
        }

        // Sort by load score ascending so the least-loaded candidate comes first
        services.sort_by_key(|s| s.load_score());

        let best_score = services[0].load_score();
        let tied: Vec<ServiceInfo> = services
            .into_iter()
            .take_while(|s| s.load_score() == best_score)
            .collect();

        // Round-robin among tied candidates
        let idx = self.round_robin_counter.fetch_add(1, Ordering::Relaxed) % tied.len();

        debug!(
            actor = %actor_name,
            operation = %operation,
            candidates = tied.len(),
            selected_idx = idx,
            load_score = best_score,
            "Selected service via least-loaded + round-robin"
        );

        tied.into_iter().nth(idx)
    }

    /// Update the heartbeat of a service that named no organization
    pub async fn heartbeat(
        &self,
        service_id: &str,
        status: i32,
        metrics: Option<WorkerMetrics>,
    ) -> OrcherResult<bool> {
        self.heartbeat_for(None, DEFAULT_NAMESPACE, service_id, status, metrics)
            .await
    }

    /// Update the heartbeat of the service `service_id` of `organization_id`
    pub async fn heartbeat_for(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        status: i32,
        metrics: Option<WorkerMetrics>,
    ) -> OrcherResult<bool> {
        let mut service = match self.services.get_mut(&(
            organization_id,
            namespace.to_string(),
            service_id.to_string(),
        )) {
            Some(s) => s,
            None => {
                // A worker that ended its registration to stop, finishing
                // what it holds: heard from, and not asked to register again.
                let mut draining = false;
                for mut entry in self.draining.iter_mut() {
                    let (registered, in_namespace, id, _) = entry.key();
                    if *registered == organization_id
                        && in_namespace == namespace
                        && id == service_id
                    {
                        entry.value_mut().last_heartbeat = Timestamptz::now();
                        draining = true;
                    }
                }
                if draining {
                    debug!("Heartbeat from a stopping service: id={}", service_id);
                    return Ok(true);
                }
                warn!(
                    "Heartbeat received from unregistered service: id={}",
                    service_id
                );
                return Ok(false);
            }
        };

        service.last_heartbeat = Timestamptz::now();
        service.status = status;
        if let Some(m) = metrics {
            service.metrics = Some(m);
        }

        debug!("Heartbeat updated for service: id={}", service_id);

        Ok(true)
    }

    /// Get all registered services
    pub async fn list_services(&self) -> Vec<ServiceInfo> {
        self.services
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// Get all healthy services
    pub async fn list_healthy_services(&self) -> Vec<ServiceInfo> {
        self.services
            .iter()
            .filter(|entry| entry.value().is_healthy(self.heartbeat_timeout))
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// Get count of registered services
    pub async fn service_count(&self) -> usize {
        self.services.len()
    }

    /// Get count of healthy services
    pub async fn healthy_service_count(&self) -> usize {
        self.services
            .iter()
            .filter(|entry| entry.value().is_healthy(self.heartbeat_timeout))
            .count()
    }

    /// Clean up stale services (no heartbeat within timeout)
    pub async fn cleanup_stale_services(&self) -> usize {
        let now = Timestamptz::now();
        let mut removed = 0;
        self.draining.retain(|_, draining| {
            now - draining.last_heartbeat
                <= scaled_wait(self.heartbeat_timeout * 2, draining.heartbeat_interval)
        });

        let stale_services: Vec<ServiceKey> = self
            .services
            .iter()
            .filter(|entry| {
                let elapsed = now - entry.value().last_heartbeat;
                elapsed > entry.value().wait(self.heartbeat_timeout * 2) // 2x timeout = stale
            })
            .map(|entry| entry.key().clone())
            .collect();

        for (organization_id, namespace, service_id) in stale_services {
            info!("Removing stale service: id={}", service_id);
            if self
                .unregister_for(organization_id, &namespace, &service_id)
                .await
                .unwrap_or(false)
            {
                removed += 1;
            }
        }

        if removed > 0 {
            info!("Cleaned up {} stale services", removed);
        }

        removed
    }

    /// Get handler statistics
    pub async fn handler_stats(&self) -> HashMap<(String, String), usize> {
        self.handlers
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().len()))
            .collect()
    }

    /// Check if a handler is registered by a service that takes the
    /// operations of a caller with no organization
    pub async fn has_handler(&self, actor_name: &str, operation: &str) -> bool {
        self.has_handler_for(None, DEFAULT_NAMESPACE, actor_name, operation)
            .await
    }

    /// Check if a handler is registered by a service that takes the
    /// operations a caller of `organization_id` invokes
    pub async fn has_handler_for(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        operation: &str,
    ) -> bool {
        let key = (actor_name.to_string(), operation.to_string());
        self.handlers.get(&key).is_some_and(|services| {
            services.iter().any(|(registered, in_namespace, _)| {
                in_namespace == namespace && takes_operations_of(*registered, organization_id)
            })
        })
    }

    /// [`resolve_operation_mode_for`](Self::resolve_operation_mode_for) a
    /// caller with no organization.
    pub async fn resolve_operation_mode(&self, actor_name: &str, operation: &str) -> OperationMode {
        self.resolve_operation_mode_for(None, DEFAULT_NAMESPACE, actor_name, operation)
            .await
    }

    /// Resolve the effective operation mode for `(actor_name, operation)`
    /// across the registered workers that take the operations a caller of
    /// `organization_id` invokes.
    ///
    /// The handler's declared mode (from `#[operation(shared)]`,
    /// `@operation(mode=SHARED)`, `@Operation({mode: 'shared'})`) is the
    /// authoritative source — callers cannot request a mode.
    ///
    /// Resolution is deliberately conservative for mixed fleets (e.g. a
    /// rolling deploy where old and new workers declare different modes for
    /// the same operation): if ANY registered handler declares the operation
    /// exclusive — or the operation is unknown — it runs exclusive. Only a
    /// unanimous `Shared` declaration yields `Shared`.
    pub async fn resolve_operation_mode_for(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        operation: &str,
    ) -> OperationMode {
        let key = (actor_name.to_string(), operation.to_string());

        let service_keys = match self.handlers.get(&key) {
            Some(keys) => keys.value().clone(),
            None => return OperationMode::Exclusive,
        };

        let declarations = service_keys
            .iter()
            .filter(|(registered, in_namespace, _)| {
                in_namespace == namespace && takes_operations_of(*registered, organization_id)
            })
            .filter_map(|service_key| {
                let service = self.services.get(service_key)?;
                // Only the CURRENT fleet votes: dead workers' registrations
                // linger until reaped, and a stale exclusive declaration must
                // not pin an operation exclusive forever.
                if !service.is_healthy(self.heartbeat_timeout) {
                    return None;
                }
                service.get_operation_mode(actor_name, operation)
            });
        resolve_mode(declarations)
    }
}

/// The mode an operation runs in, given the modes the current fleet declared
/// it with: shared only when every declaration is shared, exclusive otherwise
/// — concurrent execution must be unanimously opted into.
pub(crate) fn resolve_mode(declarations: impl IntoIterator<Item = OperationMode>) -> OperationMode {
    let mut saw_shared = false;
    for mode in declarations {
        match mode {
            OperationMode::Shared => saw_shared = true,
            // Any exclusive (or unspecified) declaration wins.
            _ => return OperationMode::Exclusive,
        }
    }
    if saw_shared {
        OperationMode::Shared
    } else {
        OperationMode::Exclusive
    }
}

impl Default for ServiceRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a registration names is kept within the bounds, and nothing,
    /// zero or less is nothing.
    #[test]
    fn a_named_heartbeat_interval_is_kept_within_bounds() {
        let named = |seconds: i64, nanos: i32| {
            heartbeat_interval(Some(&prost_types::Duration { seconds, nanos }))
        };
        assert_eq!(heartbeat_interval(None), None);
        assert_eq!(named(0, 0), None);
        assert_eq!(named(-5, 0), None);
        assert_eq!(named(0, 1_000), Some(Duration::from_secs(1)));
        assert_eq!(named(0, 500_000_000), Some(Duration::from_secs(1)));
        assert_eq!(named(30, 0), Some(Duration::from_secs(30)));
        assert_eq!(named(2, 500_000_000), Some(Duration::from_millis(2500)));
        assert_eq!(named(3600, 0), Some(Duration::from_secs(60)));
        assert_eq!(named(i64::MAX, 0), Some(Duration::from_secs(60)));
        // Waits on open connections are never shorter than the default's;
        // the quiet time after they close moves by two intervals.
        let wait = SignedDuration::from_secs(60);
        assert_eq!(scaled_wait(wait, Some(Duration::from_secs(1))), wait);
        assert_eq!(scaled_wait(wait, None), wait);
        assert_eq!(
            scaled_wait(wait, Some(Duration::from_secs(60))),
            SignedDuration::from_secs(360)
        );
        let quiet = Duration::from_secs(25);
        assert_eq!(quiet_wait(quiet, None), quiet);
        assert_eq!(quiet_wait(quiet, Some(Duration::from_secs(10))), quiet);
        assert_eq!(
            quiet_wait(quiet, Some(Duration::from_secs(1))),
            Duration::from_secs(7)
        );
        assert_eq!(
            quiet_wait(quiet, Some(Duration::from_secs(60))),
            Duration::from_secs(125)
        );
        // The database counts the same default (V136).
        assert_eq!(DEFAULT_HEARTBEAT_INTERVAL, Duration::from_secs(10));
    }

    /// Each wait is scaled by the worker's interval over the default one.
    #[tokio::test]
    async fn a_workers_waits_follow_its_heartbeat_interval() {
        let registry = ServiceRegistry::new();
        let gone_after = registry.heartbeat_timeout() * 2;
        let ago = |secs: i64| Timestamptz::now() - SignedDuration::from_secs(secs);
        for (id, interval, secs_ago, heard, healthy) in [
            ("unnamed", None, 40, true, false),
            ("unnamed-old", None, 70, false, false),
            ("quick", Some(Duration::from_secs(1)), 40, true, false),
            ("quick-old", Some(Duration::from_secs(1)), 70, false, false),
            ("slow", Some(Duration::from_secs(60)), 170, true, true),
            ("slow-old", Some(Duration::from_secs(60)), 400, false, false),
        ] {
            let mut service = create_test_service(id);
            service.heartbeat_interval = interval;
            registry.register(service).await.unwrap();
            registry
                .services
                .get_mut(&(None, DEFAULT_NAMESPACE.to_string(), id.to_string()))
                .unwrap()
                .last_heartbeat = ago(secs_ago);
            assert_eq!(
                registry.heard_from(None, id, None, gone_after),
                heard,
                "{id}"
            );
            let service = registry.get_service(id).await.unwrap();
            assert_eq!(
                service.is_healthy(registry.heartbeat_timeout()),
                healthy,
                "{id}"
            );
        }
        registry.cleanup_stale_services().await;
        let mut left: Vec<String> = registry
            .list_services()
            .await
            .into_iter()
            .map(|s| s.service_id)
            .collect();
        left.sort();
        assert_eq!(left, vec!["quick", "slow", "unnamed"]);
    }

    fn create_test_service(service_id: &str) -> ServiceInfo {
        ServiceInfo {
            service_id: service_id.to_string(),
            organization_id: None,
            namespace: DEFAULT_NAMESPACE.to_string(),
            endpoint: format!("http://{}.local:8080", service_id),
            handlers: vec![HandlerInfo {
                actor_name: "TestActor".to_string(),
                operation: "test_operation".to_string(),
                mode: OperationMode::Exclusive,
                metadata: HashMap::new(),
            }],
            status: (WorkerStatus::Healthy as i32),
            registered_at: Timestamptz::now(),
            last_heartbeat: Timestamptz::now(),
            metadata: HashMap::new(),
            metrics: None,
            heartbeat_interval: None,
        }
    }

    #[tokio::test]
    async fn test_register_service() {
        let registry = ServiceRegistry::new();
        let service = create_test_service("order-service-1");

        let registration_id = registry.register(service).await.unwrap();
        assert!(!registration_id.is_empty());

        let count = registry.service_count().await;
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn test_find_services() {
        let registry = ServiceRegistry::new();
        let service = create_test_service("order-service-1");
        registry.register(service).await.unwrap();

        let services = registry.find_services("TestActor", "test_operation").await;
        assert_eq!(services.len(), 1);
        assert_eq!(services[0].service_id, "order-service-1");
    }

    #[tokio::test]
    async fn test_has_handler() {
        let registry = ServiceRegistry::new();

        // Unknown operation before any registration.
        assert!(!registry.has_handler("TestActor", "test_operation").await);

        registry
            .register(create_test_service("order-service-1"))
            .await
            .unwrap();

        // Registered operation is now known; unrelated ones are not.
        assert!(registry.has_handler("TestActor", "test_operation").await);
        assert!(!registry.has_handler("TestActor", "other_operation").await);
        assert!(!registry.has_handler("OtherActor", "test_operation").await);
    }

    #[tokio::test]
    async fn test_has_handler_false_after_unregister() {
        let registry = ServiceRegistry::new();
        registry
            .register(create_test_service("order-service-1"))
            .await
            .unwrap();
        assert!(registry.has_handler("TestActor", "test_operation").await);

        registry.unregister("order-service-1").await.unwrap();
        // The handler index entry is dropped when its last service leaves.
        assert!(!registry.has_handler("TestActor", "test_operation").await);
    }

    #[tokio::test]
    async fn registering_again_replaces_the_operations() {
        let registry = ServiceRegistry::new();
        registry
            .register(create_test_service("order-service-1"))
            .await
            .unwrap();
        let mut renamed = create_test_service("order-service-1");
        renamed.handlers[0].operation = "renamed_operation".to_string();
        registry.register(renamed).await.unwrap();

        assert!(registry.has_handler("TestActor", "renamed_operation").await);
        assert!(
            !registry.has_handler("TestActor", "test_operation").await,
            "an operation the service no longer lists is not handled"
        );
        assert_eq!(
            registry
                .handler_stats()
                .await
                .get(&("TestActor".to_string(), "renamed_operation".to_string())),
            Some(&1),
            "the service is listed once"
        );
    }

    #[tokio::test]
    async fn test_unregister_service() {
        let registry = ServiceRegistry::new();
        let service = create_test_service("order-service-1");
        registry.register(service).await.unwrap();

        let removed = registry.unregister("order-service-1").await.unwrap();
        assert!(removed);

        let count = registry.service_count().await;
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn test_heartbeat() {
        let registry = ServiceRegistry::new();
        let mut service = create_test_service("order-service-1");
        service.last_heartbeat = Timestamptz::now() - SignedDuration::from_mins(5);
        registry.register(service).await.unwrap();

        let updated = registry
            .heartbeat("order-service-1", WorkerStatus::Healthy as i32, None)
            .await
            .unwrap();
        assert!(updated);

        let service_info = registry.get_service("order-service-1").await.unwrap();
        assert!(service_info.is_healthy(SignedDuration::from_secs(30)));
    }

    #[tokio::test]
    async fn test_cleanup_stale_services() {
        let registry = ServiceRegistry::new_with_timeout(SignedDuration::from_secs(5));

        let mut service = create_test_service("order-service-1");
        service.last_heartbeat = Timestamptz::now() - SignedDuration::from_secs(20); // Very stale
        registry.register(service).await.unwrap();

        let removed = registry.cleanup_stale_services().await;
        assert_eq!(removed, 1);

        let count = registry.service_count().await;
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn cleanup_stale_services_clears_the_handler_index() {
        // Reaping a dead service must also drop its handler-index entry, so
        // that operation-mode resolution and InvokeOperation's fast-fail see
        // only the live fleet — not just the service count.
        let registry = ServiceRegistry::new_with_timeout(SignedDuration::from_secs(5));

        let mut service = create_test_service("order-service-1");
        service.last_heartbeat = Timestamptz::now() - SignedDuration::from_secs(20);
        registry.register(service).await.unwrap();
        assert!(registry.has_handler("TestActor", "test_operation").await);

        let removed = registry.cleanup_stale_services().await;
        assert_eq!(removed, 1);
        assert!(!registry.has_handler("TestActor", "test_operation").await);
    }

    #[test]
    fn test_service_is_healthy() {
        let mut service = create_test_service("order-service-1");
        assert!(service.is_healthy(SignedDuration::from_secs(30)));

        service.last_heartbeat = Timestamptz::now() - SignedDuration::from_mins(5);
        assert!(!service.is_healthy(SignedDuration::from_secs(30)));
    }

    #[test]
    fn test_service_can_handle() {
        let service = create_test_service("order-service-1");
        assert!(service.can_handle("TestActor", "test_operation"));
        assert!(!service.can_handle("OtherActor", "test_operation"));
        assert!(!service.can_handle("TestActor", "other_operation"));
    }

    fn make_service_with_metrics(id: &str, ops: u32, cpu: f64) -> ServiceInfo {
        let mut s = create_test_service(id);
        s.metrics = Some(WorkerMetrics {
            operations_in_progress: ops,
            cpu_usage: cpu,
            ..Default::default()
        });
        s
    }

    #[test]
    fn test_load_score_ordering() {
        let idle = make_service_with_metrics("a", 0, 5.0);
        let busy = make_service_with_metrics("b", 3, 10.0);
        let no_metrics = create_test_service("c");

        assert!(idle.load_score() < busy.load_score());
        assert!(busy.load_score() < no_metrics.load_score());
    }

    #[tokio::test]
    async fn test_select_service_picks_least_loaded() {
        let registry = ServiceRegistry::new();

        let idle = make_service_with_metrics("idle-svc", 0, 5.0);
        let busy = make_service_with_metrics("busy-svc", 5, 80.0);

        registry.register(idle).await.unwrap();
        registry.register(busy).await.unwrap();

        // Should always pick the idle service
        for _ in 0..5 {
            let selected = registry
                .select_service("TestActor", "test_operation")
                .await
                .unwrap();
            assert_eq!(selected.service_id, "idle-svc");
        }
    }

    fn create_test_service_with_mode(service_id: &str, mode: OperationMode) -> ServiceInfo {
        let mut service = create_test_service(service_id);
        service.handlers[0].mode = mode;
        service
    }

    #[tokio::test]
    async fn resolve_mode_unknown_operation_is_exclusive() {
        let registry = ServiceRegistry::new();
        assert_eq!(
            registry.resolve_operation_mode("NoSuchActor", "nope").await,
            OperationMode::Exclusive
        );
    }

    #[tokio::test]
    async fn resolve_mode_unanimous_shared_is_shared() {
        let registry = ServiceRegistry::new();
        registry
            .register(create_test_service_with_mode(
                "svc-1",
                OperationMode::Shared,
            ))
            .await
            .unwrap();
        registry
            .register(create_test_service_with_mode(
                "svc-2",
                OperationMode::Shared,
            ))
            .await
            .unwrap();

        assert_eq!(
            registry
                .resolve_operation_mode("TestActor", "test_operation")
                .await,
            OperationMode::Shared
        );
    }

    #[tokio::test]
    async fn resolve_mode_mixed_fleet_degrades_to_exclusive() {
        // A rolling deploy where one worker still declares the operation
        // exclusive must degrade the whole fleet to exclusive.
        let registry = ServiceRegistry::new();
        registry
            .register(create_test_service_with_mode(
                "svc-old",
                OperationMode::Exclusive,
            ))
            .await
            .unwrap();
        registry
            .register(create_test_service_with_mode(
                "svc-new",
                OperationMode::Shared,
            ))
            .await
            .unwrap();

        assert_eq!(
            registry
                .resolve_operation_mode("TestActor", "test_operation")
                .await,
            OperationMode::Exclusive
        );
    }

    #[tokio::test]
    async fn test_select_service_round_robins_on_tie() {
        let registry = ServiceRegistry::new();

        // Both services equally idle
        let a = make_service_with_metrics("svc-a", 0, 0.0);
        let b = make_service_with_metrics("svc-b", 0, 0.0);

        registry.register(a).await.unwrap();
        registry.register(b).await.unwrap();

        let mut seen_a = false;
        let mut seen_b = false;
        for _ in 0..10 {
            let selected = registry
                .select_service("TestActor", "test_operation")
                .await
                .unwrap();
            if selected.service_id == "svc-a" {
                seen_a = true;
            } else {
                seen_b = true;
            }
        }
        assert!(
            seen_a && seen_b,
            "Round-robin should distribute across tied services"
        );
    }
}
