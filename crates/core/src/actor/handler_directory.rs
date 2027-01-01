//! Where actor handler registrations are kept.
//!
//! A worker running actors registers the operations it handles, heartbeats,
//! and polls; an invoke asks whether any worker handles its operation and in
//! which mode. One engine alone keeps all of that in memory
//! ([`ServiceRegistry`]). Behind a balancer, though, a worker's register,
//! heartbeat and poll may each reach a different engine, and an invoke yet
//! another, so with clustering on the registrations are kept in the database
//! ([`DbHandlerDirectory`]), where every engine sees the same ones.
//!
//! A worker is named by its organization, namespace and service id, and an
//! invoke counts only the workers in its namespace.
//!
//! Both answer the same way: a worker counts until it has gone twice the
//! heartbeat timeout without a heartbeat, only healthy workers vote on an
//! operation's mode, and an invoke counts only the workers that would be
//! handed its operation — those of the caller's organization and those that
//! name none.

use async_trait::async_trait;
use jiff::SignedDuration;
use orcher_common::OrcherResult;
use orcher_proto::orcher::v1::{OperationMode, WorkerMetrics, WorkerStatus};

use crate::actor::service_registry::HandlerInfo;
use orcher_storage::repositories::domains::actor::ServedByOthers;
use orcher_storage::repositories::domains::actor::{ActorHandlerRepository, HandlerRow};
use sqlx::PgPool;
use uuid::Uuid;

use super::service_registry::{resolve_mode, ServiceInfo, ServiceRegistry};

/// Where actor handler registrations are kept.
#[async_trait]
pub trait HandlerDirectory: Send + Sync {
    /// Record `service` and the operations it handles, replacing what the
    /// same service registered before. Returns the registration's id.
    async fn register(&self, service: ServiceInfo) -> OrcherResult<String>;

    /// Count the service as heard from now. False when it is not registered,
    /// or was forgotten, so the worker is asked to register again.
    async fn heartbeat(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        status: i32,
        metrics: Option<WorkerMetrics>,
    ) -> OrcherResult<bool>;

    /// The `(actor_name, operation)` pairs the service handles; none when it
    /// is not registered.
    async fn operations_of(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
    ) -> OrcherResult<Vec<(String, String)>>;

    /// The mode `actor_name`.`operation` runs in for a caller of
    /// `organization_id`, or `None` when no worker that would be handed it
    /// is registered for it.
    async fn operation_mode(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        operation: &str,
    ) -> OrcherResult<Option<OperationMode>>;

    /// Forget the services gone twice the heartbeat timeout without a
    /// heartbeat. Returns how many were forgotten.
    async fn forget_gone(&self) -> OrcherResult<usize>;

    /// What live services other than `service_id` declare in `namespace` for
    /// the actors of `handlers`, of those whose operations a caller of
    /// `organization_id` could be handed: the first operation of `handlers`
    /// they give another mode, and the sets of operations they serve each
    /// actor with, bounded. What a new registration of `handlers` is checked
    /// against ([`crate::actor::name_checks`]).
    async fn served_by_others(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        handlers: &[HandlerInfo],
    ) -> OrcherResult<ServedByOthers>;

    /// The service's current registration; none when it is not registered.
    async fn registration_of(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
    ) -> OrcherResult<Option<String>>;

    /// End the service's registration `registration_id`, for a worker that
    /// is shutting down. False when that is not its current registration:
    /// it had already ended, or the service registered again since, and
    /// that later registration is left as it is.
    ///
    /// With `draining`, the worker finishes the operations it holds, and
    /// while it heartbeats they are not taken for lost; without, it holds
    /// none that will be answered.
    async fn deregister(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        registration_id: &str,
        draining: bool,
    ) -> OrcherResult<bool>;
}

#[async_trait]
impl HandlerDirectory for ServiceRegistry {
    async fn register(&self, service: ServiceInfo) -> OrcherResult<String> {
        ServiceRegistry::register(self, service).await
    }

    async fn heartbeat(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        status: i32,
        metrics: Option<WorkerMetrics>,
    ) -> OrcherResult<bool> {
        self.heartbeat_for(organization_id, namespace, service_id, status, metrics)
            .await
    }

    async fn operations_of(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
    ) -> OrcherResult<Vec<(String, String)>> {
        Ok(self
            .get_service_for(organization_id, namespace, service_id)
            .await
            .map(|service| {
                service
                    .handlers
                    .into_iter()
                    .map(|h| (h.actor_name, h.operation))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn operation_mode(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        operation: &str,
    ) -> OrcherResult<Option<OperationMode>> {
        if !self
            .has_handler_for(organization_id, namespace, actor_name, operation)
            .await
        {
            return Ok(None);
        }
        Ok(Some(
            self.resolve_operation_mode_for(organization_id, namespace, actor_name, operation)
                .await,
        ))
    }

    async fn forget_gone(&self) -> OrcherResult<usize> {
        Ok(self.cleanup_stale_services().await)
    }

    async fn served_by_others(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        handlers: &[HandlerInfo],
    ) -> OrcherResult<ServedByOthers> {
        Ok(self
            .served_by_others_for(organization_id, namespace, service_id, handlers)
            .await)
    }

    async fn registration_of(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
    ) -> OrcherResult<Option<String>> {
        Ok(self
            .registration_for(organization_id, namespace, service_id)
            .await)
    }

    async fn deregister(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        registration_id: &str,
        draining: bool,
    ) -> OrcherResult<bool> {
        self.end_registration(
            organization_id,
            namespace,
            service_id,
            registration_id,
            draining,
        )
        .await
    }
}

/// Handler registrations in the database, which every engine reads and
/// writes alike.
#[derive(Debug, Clone)]
pub struct DbHandlerDirectory {
    repository: ActorHandlerRepository,
    heartbeat_timeout: SignedDuration,
}

impl DbHandlerDirectory {
    /// Registrations on `pool`, the primary database, with the same 30 second
    /// heartbeat timeout as [`ServiceRegistry::new`].
    pub fn new(pool: PgPool) -> Self {
        Self::with_heartbeat_timeout(pool, ServiceRegistry::new().heartbeat_timeout())
    }

    /// Registrations on `pool` with the given heartbeat timeout.
    pub fn with_heartbeat_timeout(pool: PgPool, heartbeat_timeout: SignedDuration) -> Self {
        Self {
            repository: ActorHandlerRepository::new(pool),
            heartbeat_timeout,
        }
    }

    fn healthy_within_secs(&self) -> f64 {
        self.heartbeat_timeout.as_secs_f64()
    }

    /// A service not heard from for this long is gone, as the in-memory
    /// registry reaps it.
    fn gone_after_secs(&self) -> f64 {
        2.0 * self.heartbeat_timeout.as_secs_f64()
    }
}

/// The key the database keeps a service under: the nil UUID for none.
fn organization_key(organization_id: Option<Uuid>) -> Uuid {
    organization_id.unwrap_or(Uuid::nil())
}

#[async_trait]
impl HandlerDirectory for DbHandlerDirectory {
    async fn register(&self, service: ServiceInfo) -> OrcherResult<String> {
        let registration_id = Uuid::new_v4().to_string();
        let handlers: Vec<HandlerRow> = service
            .handlers
            .iter()
            .map(|h| HandlerRow {
                actor_name: h.actor_name.clone(),
                operation: h.operation.clone(),
                mode: h.mode as i32,
            })
            .collect();
        self.repository
            .register(
                organization_key(service.organization_id),
                &service.namespace,
                &service.service_id,
                &registration_id,
                service.status,
                &handlers,
            )
            .await?;
        Ok(registration_id)
    }

    async fn heartbeat(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        status: i32,
        _metrics: Option<WorkerMetrics>,
    ) -> OrcherResult<bool> {
        self.repository
            .heartbeat(
                organization_key(organization_id),
                namespace,
                service_id,
                status,
            )
            .await
    }

    async fn operations_of(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
    ) -> OrcherResult<Vec<(String, String)>> {
        Ok(self
            .repository
            .handlers_of(
                organization_key(organization_id),
                namespace,
                service_id,
                self.gone_after_secs(),
            )
            .await?
            .into_iter()
            .map(|h| (h.actor_name, h.operation))
            .collect())
    }

    async fn operation_mode(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        operation: &str,
    ) -> OrcherResult<Option<OperationMode>> {
        // The caller's own workers and those that name no organization.
        let mut organizations = vec![Uuid::nil()];
        if let Some(organization_id) = organization_id {
            organizations.push(organization_id);
        }
        let declarations = self
            .repository
            .declarations(
                &organizations,
                namespace,
                actor_name,
                operation,
                self.healthy_within_secs(),
                self.gone_after_secs(),
                WorkerStatus::Healthy as i32,
            )
            .await?;
        if declarations.is_empty() {
            return Ok(None);
        }
        Ok(Some(resolve_mode(
            declarations
                .into_iter()
                .filter(|d| d.healthy)
                .map(|d| OperationMode::try_from(d.mode).unwrap_or(OperationMode::Exclusive)),
        )))
    }

    async fn forget_gone(&self) -> OrcherResult<usize> {
        Ok(self
            .repository
            .forget_older_than(self.gone_after_secs())
            .await? as usize)
    }

    async fn served_by_others(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        handlers: &[HandlerInfo],
    ) -> OrcherResult<ServedByOthers> {
        // As `operation_mode` reads them: the caller's own services and
        // those that name no organization.
        let mut organizations = vec![Uuid::nil()];
        if let Some(organization_id) = organization_id {
            organizations.push(organization_id);
        }
        self.repository
            .served_by_others(
                &organizations,
                namespace,
                service_id,
                &handlers
                    .iter()
                    .map(|h| (h.actor_name.clone(), h.operation.clone(), h.mode as i32))
                    .collect::<Vec<_>>(),
                self.gone_after_secs(),
                crate::actor::name_checks::MAX_ROWS_READ,
            )
            .await
    }

    async fn registration_of(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
    ) -> OrcherResult<Option<String>> {
        self.repository
            .registration_of(
                organization_key(organization_id),
                namespace,
                service_id,
                self.gone_after_secs(),
            )
            .await
    }

    async fn deregister(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        registration_id: &str,
        draining: bool,
    ) -> OrcherResult<bool> {
        self.repository
            .deregister(
                organization_key(organization_id),
                namespace,
                service_id,
                registration_id,
                draining,
            )
            .await
    }
}
