//! Where admitted actor operations wait for a worker.
//!
//! The router admits an actor instance's operations one after another and
//! offers each admitted one here; a worker's poll takes it. One engine alone
//! keeps them in memory ([`InMemoryReadyOperations`]). Behind a balancer,
//! though, a worker polls whichever engine it reaches, which need not be the
//! one that admitted the operation, so with clustering on they wait in the
//! database ([`DbReadyOperations`]), where a poll on any engine claims them.
//!
//! The engine that admitted an operation is the one waiting for its
//! completion, and the operation id says which engine that is
//! ([`owner_of_operation`]), so a completion reaching another engine is
//! relayed there.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use orcher_cluster::{Membership, NodeId};
use orcher_common::OrcherResult;
use orcher_proto::orcher::v1::ActorOperation;
use orcher_storage::repositories::domains::actor::{
    ActorReadyOperationRepository, ReadyOperationRow, ACTOR_READY_CHANNEL,
};
use sqlx::PgPool;
use tokio::sync::{Mutex, Notify};
use tracing::{debug, warn};
use uuid::Uuid;

/// The `(actor_name, operation)` pairs a worker handles.
pub type Handlers = HashSet<(String, String)>;

/// Where admitted actor operations wait for a worker.
#[async_trait]
pub trait ReadyOperations: Send + Sync {
    /// An id for an operation admitted here.
    fn new_operation_id(&self) -> String;

    /// Offer an admitted operation, invoked by `organization_id`, to workers.
    async fn offer(
        &self,
        organization_id: Option<Uuid>,
        operation: ActorOperation,
    ) -> OrcherResult<()>;

    /// Take, oldest first, up to `max` operations a worker of
    /// `organization_id` handling `handlers` may be handed, waiting up to
    /// `timeout` for one to be offered.
    async fn take(
        &self,
        organization_id: Option<Uuid>,
        handlers: &Handlers,
        max: usize,
        timeout: Duration,
    ) -> OrcherResult<Vec<ActorOperation>>;

    /// Take back an operation no worker has taken: its invoker has stopped
    /// waiting.
    async fn withdraw(&self, operation_id: &str);
}

/// The engine that admitted the operation `operation_id`, when the id names
/// one: those [`DbReadyOperations`] gives out, `<node>.<uuid>`.
pub fn owner_of_operation(operation_id: &str) -> Option<NodeId> {
    let (node, id) = operation_id.rsplit_once('.')?;
    (!node.is_empty() && Uuid::parse_str(id).is_ok()).then(|| NodeId::new(node))
}

/// Whether a worker of `organization_id` handling `handlers` may be handed
/// `operation`, invoked by `invoker`.
fn may_take(
    invoker: Option<Uuid>,
    operation: &ActorOperation,
    organization_id: Option<Uuid>,
    handlers: &Handlers,
) -> bool {
    crate::grpc::tenant::may_act_on(invoker, organization_id)
        && handlers.contains(&(operation.actor_name.clone(), operation.operation.clone()))
}

/// Admitted operations kept in this engine's memory.
#[derive(Default)]
pub struct InMemoryReadyOperations {
    queue: Mutex<Vec<(Option<Uuid>, ActorOperation)>>,
    offered: Notify,
}

impl InMemoryReadyOperations {
    /// An empty queue.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ReadyOperations for InMemoryReadyOperations {
    fn new_operation_id(&self) -> String {
        Uuid::new_v4().to_string()
    }

    async fn offer(
        &self,
        organization_id: Option<Uuid>,
        operation: ActorOperation,
    ) -> OrcherResult<()> {
        self.queue.lock().await.push((organization_id, operation));
        // Every waiting poll looks: the first to wake may not handle it.
        self.offered.notify_waiters();
        Ok(())
    }

    async fn take(
        &self,
        organization_id: Option<Uuid>,
        handlers: &Handlers,
        max: usize,
        timeout: Duration,
    ) -> OrcherResult<Vec<ActorOperation>> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            // Listening before looking, so an offer made in between is not
            // missed.
            let offered = self.offered.notified();
            tokio::pin!(offered);
            offered.as_mut().enable();
            {
                let mut queue = self.queue.lock().await;
                let mut taken = Vec::new();
                let mut i = 0;
                // In queue order; what this worker does not handle stays for
                // one that does.
                while i < queue.len() && taken.len() < max {
                    let (invoker, operation) = &queue[i];
                    if may_take(*invoker, operation, organization_id, handlers) {
                        taken.push(queue.remove(i).1);
                    } else {
                        i += 1;
                    }
                }
                if !taken.is_empty() {
                    return Ok(taken);
                }
            }
            tokio::select! {
                _ = &mut offered => {}
                _ = tokio::time::sleep_until(deadline) => return Ok(Vec::new()),
            }
        }
    }

    async fn withdraw(&self, operation_id: &str) {
        self.queue
            .lock()
            .await
            .retain(|(_, operation)| operation.operation_id != operation_id);
    }
}

/// How often a waiting poll looks again even without being woken, in case the
/// announcement of an offer was missed.
const LOOK_AGAIN_EVERY: Duration = Duration::from_secs(1);

/// Admitted operations kept in the database, where a poll on any engine
/// claims them.
pub struct DbReadyOperations {
    repository: ActorReadyOperationRepository,
    membership: Arc<dyn Membership>,
    /// Woken when any engine offers an operation.
    offered: Arc<Notify>,
}

impl DbReadyOperations {
    /// Operations on `pool`, the primary database, admitted by this node of
    /// `membership`.
    ///
    /// Deletes what this node offered before it last stopped, since nobody
    /// waits for those any more, and starts following offers made anywhere.
    pub async fn start(pool: PgPool, membership: Arc<dyn Membership>) -> OrcherResult<Arc<Self>> {
        let repository = ActorReadyOperationRepository::new(pool.clone());
        let forgotten = repository
            .forget_owner(membership.this_node().as_str())
            .await?;
        if forgotten > 0 {
            debug!(
                forgotten,
                "Forgot actor operations this node offered before it restarted"
            );
        }
        let offered = Arc::new(Notify::new());
        tokio::spawn(follow_offers(pool, offered.clone()));
        Ok(Arc::new(Self {
            repository,
            membership,
            offered,
        }))
    }

    /// Delete the operations offered by nodes that have left the cluster.
    /// Returns how many were deleted.
    pub async fn forget_gone_owners(&self) -> OrcherResult<u64> {
        self.repository.forget_all_but(&self.live_owners()).await
    }

    /// The nodes whose offers may be handed out: the live ones, and this one,
    /// which is waiting on its own whether or not it has been seen yet.
    fn live_owners(&self) -> Vec<String> {
        let this = self.membership.this_node();
        let mut live: Vec<String> = self
            .membership
            .live_nodes()
            .into_iter()
            .map(|node| node.as_str().to_string())
            .collect();
        if !live.iter().any(|node| node == this.as_str()) {
            live.push(this.as_str().to_string());
        }
        live
    }
}

#[async_trait]
impl ReadyOperations for DbReadyOperations {
    fn new_operation_id(&self) -> String {
        format!(
            "{}.{}",
            self.membership.this_node().as_str(),
            Uuid::new_v4()
        )
    }

    async fn offer(
        &self,
        organization_id: Option<Uuid>,
        operation: ActorOperation,
    ) -> OrcherResult<()> {
        self.repository
            .offer(&ReadyOperationRow {
                operation_id: operation.operation_id,
                owner_node: self.membership.this_node().as_str().to_string(),
                organization_id,
                actor_name: operation.actor_name,
                operation: operation.operation,
                key: operation.key,
                payload: operation.payload,
                mode: operation.mode,
                execution_id: operation.execution_id,
                metadata: operation.metadata,
            })
            .await
    }

    async fn take(
        &self,
        organization_id: Option<Uuid>,
        handlers: &Handlers,
        max: usize,
        timeout: Duration,
    ) -> OrcherResult<Vec<ActorOperation>> {
        if handlers.is_empty() {
            // Nothing could be claimed; wait as a poll does.
            tokio::time::sleep(timeout).await;
            return Ok(Vec::new());
        }
        let handlers: Vec<(String, String)> = handlers.iter().cloned().collect();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let offered = self.offered.notified();
            tokio::pin!(offered);
            offered.as_mut().enable();
            let claimed = self
                .repository
                .claim(organization_id, &handlers, &self.live_owners(), max as i64)
                .await?;
            if !claimed.is_empty() {
                return Ok(claimed
                    .into_iter()
                    .map(|row| ActorOperation {
                        operation_id: row.operation_id,
                        actor_name: row.actor_name,
                        key: row.key,
                        operation: row.operation,
                        payload: row.payload,
                        mode: row.mode,
                        execution_id: row.execution_id,
                        metadata: row.metadata,
                    })
                    .collect());
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Ok(Vec::new());
            }
            tokio::select! {
                _ = &mut offered => {}
                _ = tokio::time::sleep_until(deadline.min(now + LOOK_AGAIN_EVERY)) => {}
            }
        }
    }

    async fn withdraw(&self, operation_id: &str) {
        if let Err(e) = self.repository.withdraw(operation_id).await {
            // Its owner is this node, so the next restart deletes it; until
            // then a worker that claims it is answered "not found".
            warn!(operation_id, error = %e, "Could not withdraw an actor operation");
        }
    }
}

/// Wake `offered`'s waiters whenever any engine offers an operation. Runs
/// until the process ends, reconnecting if the connection drops; on
/// reconnecting it wakes them anyway, since an offer may have been missed.
async fn follow_offers(pool: PgPool, offered: Arc<Notify>) {
    use sqlx::postgres::PgListener;
    loop {
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(listener) => listener,
            Err(e) => {
                warn!(error = %e, "Cannot follow actor operation offers; retrying");
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
        };
        if let Err(e) = listener.listen(ACTOR_READY_CHANNEL).await {
            warn!(error = %e, "Cannot follow actor operation offers; retrying");
            tokio::time::sleep(Duration::from_secs(5)).await;
            continue;
        }
        offered.notify_waiters();
        loop {
            match listener.recv().await {
                Ok(_) => offered.notify_waiters(),
                Err(e) => {
                    warn!(error = %e, "Lost the actor operation offers feed; reconnecting");
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_operation_id_names_the_node_that_admitted_it() {
        let id = format!("10.0.0.7:50051.{}", Uuid::new_v4());
        assert_eq!(owner_of_operation(&id), Some(NodeId::new("10.0.0.7:50051")));
        assert_eq!(owner_of_operation(&Uuid::new_v4().to_string()), None);
        assert_eq!(owner_of_operation("node.not-a-uuid"), None);
        assert_eq!(owner_of_operation(&format!(".{}", Uuid::new_v4())), None);
    }
}
