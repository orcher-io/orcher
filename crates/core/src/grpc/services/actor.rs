//! Actor operations gRPC service.

use async_trait::async_trait;
use orcher_proto::orcher::v1::{
    actor_service_server::ActorService, CompleteActorOperationRequest,
    CompleteActorOperationResponse, DeleteStateRequest, DeleteStateResponse,
    DeregisterHandlersRequest, DeregisterHandlersResponse, ExecutionStatus, GetStateRequest,
    GetStateResponse, HeartbeatRequest, HeartbeatResponse, InvokeOperationRequest,
    InvokeOperationResponse, ListStateKeysRequest, ListStateKeysResponse, OperationMode,
    PollActorOperationRequest, PollActorOperationResponse, RegisterHandlersRequest,
    RegisterHandlersResponse, SetStateRequest, SetStateResponse, WorkerStatus,
};
use std::sync::Arc;
use tonic::{Request, Response, Status};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

/// What a call about one operation is answered when the node that admitted
/// it, the only one that can answer it, cannot be reached now: retryable.
fn admitting_node_unreachable(node: &NodeId) -> Status {
    Status::unavailable(format!(
        "the engine that admitted this actor operation ({}) cannot be reached; try again",
        node.as_str()
    ))
}

/// What a stopping engine answers an invoke it will not admit or wait for.
const ENGINE_STOPPING: &str =
    "this engine is stopping and admits no actor operation; call again, another engine will take it";

use crate::actor::handler_directory::HandlerDirectory;
use crate::actor::ready_operations::owner_of_operation;
use crate::actor::router::{ActorRouter, GivenUp, PollRegistration, StateWriteRefusal};
use crate::actor::service_registry::{HandlerInfo, ServiceInfo};
use crate::actor::state_storage::ActorStateStorage;
use crate::grpc::forward::{OwnerForwarder, Relayed, Route};
use crate::grpc::service_auth::{ServiceIdentity, ServiceOperation};
use orcher_cluster::NodeId;
use orcher_common::types::time::Timestamptz;

/// Actor service gRPC implementation
///
/// Handles all RPC methods for the actor system including:
/// - Operation invocation (client → server)
/// - State access (service → server)
/// - Handler registration and heartbeat (service lifecycle)
///
/// Note: Using ORCHER terminology - "Service" not "Worker"
#[derive(Clone)]
pub struct ActorServiceImpl {
    /// Actor router for operation routing and single-writer enforcement
    router: Arc<ActorRouter>,

    /// Actor state storage for state operations
    storage: Arc<ActorStateStorage>,

    /// Where the workers' handler registrations are kept
    registry: Arc<dyn HandlerDirectory>,

    /// Relays a request to the node it belongs to. Set only when clustering
    /// and forwarding are both on.
    owner_forwarder: Option<Arc<OwnerForwarder>>,

    /// The instances' streams. Absent, a stream read is refused as
    /// unimplemented.
    streams: Option<Arc<crate::actor::ActorStreams>>,

    /// Where calls made with an idempotency key are recorded. Absent, the
    /// key is not read, as before V143.
    call_keys: Option<Arc<crate::actor::CallKeys>>,
}

/// What a call with an idempotency key does: runs, as the first with it,
/// or is answered as the first was.
enum First {
    Runs(crate::actor::KeyedCall),
    Answered(InvokeOperationResponse),
}

/// How many times a call claims its idempotency key again, after the call
/// that had it let it go without running.
const KEY_CLAIMS: usize = 3;

/// How much longer than the first call can run a repeat that set no
/// timeout waits for it.
const KEY_WAIT_SLACK: std::time::Duration = std::time::Duration::from_secs(5);

/// The metadata on a refusal that says why, for SDKs to tell it apart.
pub const REFUSED_MARKER: &str = "x-orcher-refused";

/// [`REFUSED_MARKER`]'s value when an idempotency key was used before for
/// another operation or payload on the same instance.
pub const KEY_REUSED: &str = "idempotency-key-reused";

/// [`REFUSED_MARKER`]'s value when the call that first had the idempotency
/// key was lost, with its engine or worker, and may have run in part.
pub const OUTCOME_UNKNOWN: &str = "outcome-unknown";

/// A refusal with `code` and `message`, marked with `why`.
fn refused(code: tonic::Code, message: &str, why: &'static str) -> Status {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert(
        REFUSED_MARKER,
        tonic::metadata::MetadataValue::from_static(why),
    );
    Status::with_metadata(code, message, metadata)
}

impl ActorServiceImpl {
    /// End the actor handler registration of a worker session whose stream
    /// has ended: the operations it held will not be answered.
    pub(crate) async fn deregister_handlers_of_ended_session(
        &self,
        request: Request<DeregisterHandlersRequest>,
    ) -> Result<Response<DeregisterHandlersResponse>, Status> {
        self.end_registration(request, false).await
    }

    /// End the registration `request` names; see
    /// [`HandlerDirectory::deregister`] for `draining`.
    async fn end_registration(
        &self,
        request: Request<DeregisterHandlersRequest>,
        draining: bool,
    ) -> Result<Response<DeregisterHandlersResponse>, Status> {
        authorize(&request, ServiceOperation::PollActivityTasks)?;
        // Before `into_inner()`: the registration is the organization's.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let namespace = namespace_of(&request, &request.get_ref().namespace)?;
        let req = request.into_inner();
        if req.service_id.is_empty() || req.registration_id.is_empty() {
            return Err(Status::invalid_argument(
                "service_id and registration_id are required",
            ));
        }

        let ended = self
            .registry
            .deregister(
                caller,
                &namespace,
                &req.service_id,
                &req.registration_id,
                draining,
            )
            .await
            .map_err(|e| {
                Status::unavailable(format!("Failed to end the actor registration: {e}"))
            })?;
        info!(
            service_id = %req.service_id,
            registration_id = %req.registration_id,
            ended,
            "DeregisterHandlers"
        );
        if ended {
            // Its open polls, on every engine, find it ended and return.
            self.router.wake_polls().await;
        }
        Ok(Response::new(DeregisterHandlersResponse { ended }))
    }

    /// Hand back the actor operation `request` names, that its worker was
    /// handed and will not run, for another worker to be handed at once.
    /// Refused with FAILED_PRECONDITION once the worker has begun on it (it
    /// read or wrote its instance's state, or appended to its streams), and
    /// for one this engine does not hold: the worker completes it instead.
    pub(crate) async fn release_actor_operation(
        &self,
        request: Request<orcher_proto::orcher::v1::ReleaseActorOperation>,
    ) -> Result<(), Status> {
        authorize(&request, ServiceOperation::CompleteActivityTask)?;
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let req = request.into_inner();
        match self.router.hand_back(caller, &req.operation_id).await {
            Ok(()) => {
                info!(
                    operation_id = %req.operation_id,
                    reason = %req.reason,
                    "Actor operation handed back by its worker"
                );
                Ok(())
            }
            Err(crate::actor::router::HandBackRefusal::Begun) => Err(Status::failed_precondition(
                "the operation has begun: it read or wrote its actor's state, or appended to \
                 its streams. Complete it instead",
            )),
            Err(crate::actor::router::HandBackRefusal::NotRunning) => {
                Err(Status::failed_precondition(
                    "this engine holds no running operation by that id to hand back: \
                     complete it instead",
                ))
            }
        }
    }

    /// Claim `key` for the call `operation_id`, or, if a call that asked
    /// for the same has it, wait for that one, for as long as this caller
    /// waits, and answer with its answer.
    #[allow(clippy::too_many_arguments, clippy::result_large_err)]
    async fn first_with_key(
        &self,
        call_keys: &Arc<crate::actor::CallKeys>,
        key: orcher_storage::repositories::domains::actor::CallKey,
        hash: &[u8],
        operation_id: &str,
        execution_id: &str,
        wait: Option<std::time::Duration>,
        start_time: std::time::Instant,
        caller: Option<uuid::Uuid>,
        bytes: usize,
    ) -> Result<First, Status> {
        use crate::actor::call_keys::{Claim, Waited};
        // A call that let the key go is claimed again, a few times at most.
        for _ in 0..KEY_CLAIMS {
            let claimed = call_keys
                .claim(key.clone(), hash, operation_id, execution_id)
                .await
                .map_err(|e| {
                    warn!(error = %e, "Could not record an actor call's idempotency key");
                    Status::unavailable("could not record the call's idempotency key; retry")
                })?;
            let row =
                match claimed {
                    Claim::New(call) => return Ok(First::Runs(call)),
                    Claim::Different => return Err(refused(
                        tonic::Code::InvalidArgument,
                        "this idempotency key was used for another operation or payload on this \
                         actor instance",
                        KEY_REUSED,
                    )),
                    Claim::Same(row) => row,
                };
            // A repeat waiting for the first holds a place in its
            // organization's allowance, as the call itself would.
            let _place = self
                .router
                .allowance()
                .take(caller, bytes)
                .map_err(|e| over_allowance(&e))?;
            // As long as this caller waits; with no timeout of its own, as
            // long as the first call can run.
            let left = wait
                .unwrap_or_else(|| self.router.completion_timeout() + KEY_WAIT_SLACK)
                .saturating_sub(start_time.elapsed());
            match call_keys.wait(&key, row, left).await {
                Waited::Answered(answer, first_execution_id) => {
                    return Ok(First::Answered(InvokeOperationResponse {
                        result: answer.result,
                        status: answer.status,
                        error_message: answer.error_message,
                        error_code: answer.error_code,
                        execution_id: first_execution_id,
                        duration_ms: start_time.elapsed().as_millis() as u64,
                    }))
                }
                Waited::Unknown => {
                    return Err(refused(
                        tonic::Code::FailedPrecondition,
                        "the call first made with this idempotency key was lost with the engine \
                         or worker running it, and may have run in part: it is not run again",
                        OUTCOME_UNKNOWN,
                    ))
                }
                Waited::TimedOut => {
                    return Ok(First::Answered(InvokeOperationResponse {
                        result: Vec::new(),
                        status: ExecutionStatus::Timeout as i32,
                        error_message: format!(
                            "no answer within {} ms; the call first made with this idempotency \
                             key still runs",
                            start_time.elapsed().as_millis()
                        ),
                        error_code: "TIMEOUT".to_string(),
                        execution_id: execution_id.to_string(),
                        duration_ms: start_time.elapsed().as_millis() as u64,
                    }))
                }
                Waited::Released => continue,
            }
        }
        Err(Status::unavailable(
            "the call's idempotency key changed hands while it was claimed; retry",
        ))
    }

    /// Create a new actor service implementation
    pub fn new(
        router: Arc<ActorRouter>,
        storage: Arc<ActorStateStorage>,
        registry: Arc<dyn HandlerDirectory>,
    ) -> Self {
        info!("Initializing ActorServiceImpl");
        Self {
            router,
            storage,
            registry,
            owner_forwarder: None,
            streams: None,
            call_keys: None,
        }
    }

    /// Run calls made with an idempotency key once, recording them in
    /// `call_keys`.
    pub fn with_call_keys(mut self, call_keys: Arc<crate::actor::CallKeys>) -> Self {
        self.call_keys = Some(call_keys);
        self
    }

    /// Serve reads of the instances' streams from `streams`.
    pub fn with_streams(mut self, streams: Arc<crate::actor::ActorStreams>) -> Self {
        self.streams = Some(streams);
        self
    }

    /// Relay requests to the node they belong to: an invoke and a state
    /// write to the node owning their actor instance, and an operation's
    /// completion to the node that admitted it.
    ///
    /// An instance's operations are queued one after another, and its state
    /// refuses writes while shared operations run, in the memory of the node
    /// that admitted them. Behind a balancer, two invokes of one instance
    /// reached two nodes and ran at once, and a write reached a node that did
    /// not know a shared operation was running. With operations offered
    /// through the database, a worker may take one on any node and answer it
    /// on any node, while its invoker waits on the node that admitted it.
    pub fn with_owner_forwarder(mut self, forwarder: Arc<OwnerForwarder>) -> Self {
        self.owner_forwarder = Some(forwarder);
        self
    }

    /// Refuses a state write the actor instance may not take now: one from an
    /// operation this engine is not running on the instance (a retryable
    /// `ABORTED`, so the operation fails and its invoke is retried), or one
    /// made while the instance only reads. Decided on the instance's owner,
    /// where its operations are admitted.
    #[allow(clippy::too_many_arguments, clippy::result_large_err)]
    fn refuse_state_write(
        &self,
        rpc: &str,
        caller: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        key: &str,
        state_key: &str,
        operation_id: &str,
    ) -> Result<(), Status> {
        let Some(refusal) =
            self.router
                .state_write_refusal_for(caller, namespace, actor_name, key, operation_id)
        else {
            return Ok(());
        };
        warn!(
            "{} refused ({:?}): actor={}, key={}, state_key={}, operation_id={}",
            rpc, refusal, actor_name, key, state_key, operation_id
        );
        Err(match refusal {
            StateWriteRefusal::SharedWindow | StateWriteRefusal::SharedOperation => {
                Status::failed_precondition(
                    "state writes are not permitted while shared (read-only) operations are in flight for this actor; perform writes from an exclusive operation",
                )
            }
            StateWriteRefusal::NotAdmitted => Status::aborted(format!(
                "operation {operation_id} is not running on this actor instance here: it was admitted by an engine that no longer owns the instance, or it has finished; the write is refused so it cannot race the instance's current operation"
            )),
        })
    }

    /// The node owning the actor instance, when that is another node a
    /// request can be relayed to.
    fn owner_elsewhere(
        &self,
        metadata: &tonic::metadata::MetadataMap,
        caller: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        key: &str,
    ) -> Option<(&Arc<OwnerForwarder>, NodeId, String)> {
        let forwarder = self.owner_forwarder.as_ref()?;
        let instance = ActorRouter::instance_key(caller, namespace, actor_name, key);
        match forwarder.route_key(&instance, metadata) {
            Route::Owner { node, address } => Some((forwarder, node, address)),
            Route::Local => None,
        }
    }

    /// The node a state write is decided on, when that is another node a
    /// request can be relayed to: the node that admitted the operation
    /// making it, which alone knows whether that operation is still running,
    /// or, for a write naming no operation, the instance's owner. Once the
    /// instance has moved, a write from an operation admitted before the
    /// move is so still decided by the node waiting for that operation, and
    /// the database refuses it if a later operation has taken the instance.
    #[allow(clippy::too_many_arguments)]
    fn write_home(
        &self,
        metadata: &tonic::metadata::MetadataMap,
        caller: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        key: &str,
        operation_id: &str,
    ) -> Result<Option<(&Arc<OwnerForwarder>, NodeId, String)>, Status> {
        let Some(forwarder) = self.owner_forwarder.as_ref() else {
            return Ok(None);
        };
        match owner_of_operation(operation_id) {
            Some(admitted_by) => {
                match forwarder.route_to_admitting(admitted_by.clone(), metadata) {
                    Some(Route::Owner { node, address }) => Ok(Some((forwarder, node, address))),
                    Some(Route::Local) => Ok(None),
                    None => Err(admitting_node_unreachable(&admitted_by)),
                }
            }
            None => Ok(self.owner_elsewhere(metadata, caller, namespace, actor_name, key)),
        }
    }

    /// Create a gRPC server for this service
    ///
    /// This method follows the Orcher pattern for converting service implementations
    /// into tonic gRPC servers.
    pub fn into_server(
        self,
    ) -> orcher_proto::orcher::v1::actor_service_server::ActorServiceServer<Self> {
        orcher_proto::orcher::v1::actor_service_server::ActorServiceServer::new(self)
    }

    /// Get reference to router
    pub fn router(&self) -> &Arc<ActorRouter> {
        &self.router
    }

    /// Get reference to storage
    pub fn storage(&self) -> &Arc<ActorStateStorage> {
        &self.storage
    }

    /// Get reference to registry
    pub fn registry(&self) -> &Arc<dyn HandlerDirectory> {
        &self.registry
    }
}

/// The answer to a state write from an operation another has replaced on its
/// instance: a retryable `ABORTED`, so the operation fails, its caller is
/// told, and the invoke may be made again, instead of its write overwriting
/// state the later operation read.
fn superseded(
    rpc: &str,
    actor_name: &str,
    key: &str,
    error: &orcher_common::error::OrcherError,
) -> Status {
    warn!(actor = %actor_name, key = %key, error = %error, "{rpc} refused: the operation no longer holds the instance");
    Status::aborted(error.to_string())
}

/// The namespace a request is in: the one it names, or "default". A
/// credential limited to one namespace reaches only that namespace's actors,
/// as it reaches only its workflows and tasks. A request with no
/// authenticated identity is a deployment without authentication.
#[allow(clippy::result_large_err)]
fn namespace_of<T>(request: &Request<T>, requested: &str) -> Result<String, Status> {
    let namespace = crate::actor::namespace_of(requested);
    if let Some(identity) = request.extensions().get::<ServiceIdentity>() {
        crate::grpc::auth::check_namespace(identity, namespace)?;
    }
    Ok(namespace.to_string())
}

/// Check an authenticated caller's permission for an operation, as the task
/// RPCs do. The organization is checked against the operation itself. A
/// request with no authenticated identity is a deployment without
/// authentication.
#[allow(clippy::result_large_err)]
fn authorize<T>(request: &Request<T>, operation: ServiceOperation) -> Result<(), Status> {
    if let Some(identity) = request.extensions().get::<ServiceIdentity>() {
        crate::grpc::auth::check_operation(identity, operation)?;
    }
    Ok(())
}

#[async_trait]
impl ActorService for ActorServiceImpl {
    /// Poll for actor operations (service → server)
    ///
    /// Services call this to poll for available work. This is a long-poll
    /// that blocks until work is available or timeout.
    async fn poll_actor_operation(
        &self,
        request: Request<PollActorOperationRequest>,
    ) -> Result<Response<PollActorOperationResponse>, Status> {
        authorize(&request, ServiceOperation::PollActivityTasks)?;
        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let namespace = namespace_of(&request, &request.get_ref().namespace)?;
        let connection = request.remote_addr();
        let req = request.into_inner();
        debug!(
            "PollActorOperation: service_id={}, max_operations={}, timeout_ms={}",
            req.service_id, req.max_operations, req.timeout_ms
        );

        let timeout = std::time::Duration::from_millis(req.timeout_ms);
        let max_operations = req.max_operations.clamp(1, 100) as usize; // Cap at 100

        // Capability-aware dispatch: a worker only receives operations for the
        // handlers it registered. Dispatch is otherwise a single global queue,
        // so without this filter a worker in a fleet running a different actor
        // catalog would be handed an operation it cannot execute and reject it.
        // A worker that has not registered (unknown service_id) can handle
        // nothing and simply long-polls until its registration lands.
        let handlers: crate::actor::ready_operations::Handlers = self
            .registry
            .operations_of(caller, &namespace, &req.service_id)
            .await
            .map_err(|e| {
                Status::unavailable(format!("Failed to read the worker's actor handlers: {e}"))
            })?
            .into_iter()
            .collect();

        // A poll made under a registration that has ended, or been replaced
        // by a later one, is handed nothing: its worker is shutting down, or
        // registered again and polls under the new registration next. That
        // is an answer, not an error, so the worker does not back off.
        let registration = if req.registration_id.is_empty() {
            None
        } else {
            let registration = Arc::new(CurrentRegistration {
                registry: self.registry.clone(),
                organization_id: caller,
                namespace: namespace.clone(),
                service_id: req.service_id.clone(),
                registration_id: req.registration_id.clone(),
            });
            if !registration.is_current().await {
                debug!(
                    service_id = %req.service_id,
                    registration_id = %req.registration_id,
                    "Poll under a registration that is no longer current; handed nothing"
                );
                return Ok(Response::new(PollActorOperationResponse::default()));
            }
            // Which connection the worker polls over, so that once it closes
            // and the worker does not come back, the operations taken for it
            // here are known to get no answer. Only under a current
            // registration, so made-up service ids are not kept.
            if let Some(peer) = connection {
                self.router.poll_connections().seen(
                    peer,
                    &crate::actor::ActorTaker {
                        organization_id: caller.unwrap_or_else(Uuid::nil),
                        service_id: req.service_id.clone(),
                        registration_id: req.registration_id.clone(),
                    },
                );
            }
            Some(registration as Arc<dyn PollRegistration>)
        };

        match self
            .router
            .poll_operations_under(
                caller,
                &namespace,
                &req.service_id,
                max_operations,
                timeout,
                &handlers,
                registration,
            )
            .await
        {
            Ok(operations) => {
                if !operations.is_empty() {
                    info!(
                        "Dispatched operations: service_id={}, count={}",
                        req.service_id,
                        operations.len()
                    );
                } else {
                    debug!("Poll timeout: service_id={}", req.service_id);
                }

                Ok(Response::new(PollActorOperationResponse { operations }))
            }
            Err(e) => {
                error!("Poll failed: service_id={}, error={}", req.service_id, e);
                Err(Status::internal(format!(
                    "Failed to poll operations: {}",
                    e
                )))
            }
        }
    }

    /// Complete an actor operation (service → server)
    ///
    /// Services call this after executing an operation to report the result.
    async fn complete_actor_operation(
        &self,
        request: Request<CompleteActorOperationRequest>,
    ) -> Result<Response<CompleteActorOperationResponse>, Status> {
        authorize(&request, ServiceOperation::CompleteActivityTask)?;
        // Before `into_inner()`, which drops the metadata the tenant lives in.
        // An operation id is all it takes to name an operation, so without the
        // caller's organization anyone could answer another tenant's
        // invocation with a result of their choosing.
        let received_at = std::time::Instant::now();
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let (metadata, _, mut req) = request.into_parts();

        // The invoker waits on the node that admitted the operation, which
        // its id names. That node checks the caller as if it had been sent
        // the completion directly. Where it cannot be reached, the operation
        // is answered here, as unknown: its invoker is gone with it.
        let owner = self
            .owner_forwarder
            .as_ref()
            .zip(owner_of_operation(&req.operation_id));
        if let Some((forwarder, owner)) = owner {
            let route = forwarder
                .route_to_admitting(owner.clone(), &metadata)
                .ok_or_else(|| admitting_node_unreachable(&owner))?;
            if let Route::Owner { node, address } = route {
                debug!(
                    operation_id = %req.operation_id,
                    owner = %node.as_str(),
                    "Relaying actor completion to the node that admitted the operation"
                );
                match forwarder
                    .complete_actor_operation(&node, &address, &metadata, req, received_at)
                    .await
                {
                    Relayed::Answered(answer) => return answer,
                    // Still a member, it may be back in a moment: the worker
                    // sends the completion again. Answered here, it would
                    // find nothing waiting, and be dropped.
                    Relayed::NotSent(_) => return Err(admitting_node_unreachable(&node)),
                    Relayed::Unsupported(body) => req = body,
                }
            }
        }

        debug!(
            "CompleteActorOperation: service_id={}, operation_id={}, status={:?}",
            req.service_id,
            req.operation_id,
            ExecutionStatus::try_from(req.status).unwrap_or(ExecutionStatus::Unspecified)
        );

        let result = crate::actor::router::OperationResult {
            result: req.result,
            status: ExecutionStatus::try_from(req.status).unwrap_or(ExecutionStatus::Error),
            error_message: req.error_message,
            error_code: req.error_code,
            duration_ms: req.duration_ms,
        };

        match self
            .router
            .complete_operation_as(caller, req.operation_id.clone(), result)
            .await
        {
            Ok(_) => {
                debug!(
                    "Operation completed: service_id={}, operation_id={}",
                    req.service_id, req.operation_id
                );

                Ok(Response::new(CompleteActorOperationResponse {
                    success: true,
                    error_message: String::new(),
                }))
            }
            Err(e) => {
                error!(
                    "Failed to complete operation: service_id={}, operation_id={}, error={}",
                    req.service_id, req.operation_id, e
                );

                Ok(Response::new(CompleteActorOperationResponse {
                    success: false,
                    error_message: format!("Failed to complete operation: {}", e),
                }))
            }
        }
    }

    /// Get actor state (service → server)
    ///
    /// Services call this during handler execution to retrieve state.
    async fn get_state(
        &self,
        request: Request<GetStateRequest>,
    ) -> Result<Response<GetStateResponse>, Status> {
        // Before `into_inner()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let namespace = namespace_of(&request, &request.get_ref().namespace)?;
        let req = request.into_inner();

        // Its operation has begun on the instance, and can no longer be
        // handed back to run elsewhere.
        self.router
            .begun(caller, &req.actor_name, &req.key, &req.execution_id);

        debug!(
            "GetState: actor={}, key={}, state_key={}, execution_id={}",
            req.actor_name, req.key, req.state_key, req.execution_id
        );

        // The storage builds the row key from the organisation in scope, and
        // nothing scoped one for these calls, so every caller's key was the
        // unscoped one and two organisations shared one row. See
        // `ActorState::build_key` for what that key is and why.
        match crate::grpc::tenant::with_organization(
            caller,
            self.storage
                .get_state(&namespace, &req.actor_name, &req.key, &req.state_key),
        )
        .await
        {
            Ok(Some(state)) => {
                debug!(
                    "State found: actor={}, key={}, state_key={}, size={} bytes",
                    req.actor_name,
                    req.key,
                    req.state_key,
                    state.value.len()
                );

                Ok(Response::new(GetStateResponse {
                    value: state.value,
                    exists: true,
                    version: state.version.to_string(),
                }))
            }
            Ok(None) => {
                debug!(
                    "State not found: actor={}, key={}, state_key={}",
                    req.actor_name, req.key, req.state_key
                );

                Ok(Response::new(GetStateResponse {
                    value: Vec::new(),
                    exists: false,
                    version: String::new(),
                }))
            }
            Err(e) => {
                error!(
                    "Failed to get state: actor={}, key={}, state_key={}, error={}",
                    req.actor_name, req.key, req.state_key, e
                );

                Err(Status::internal(format!("Failed to get state: {}", e)))
            }
        }
    }

    /// Set actor state (service → server)
    ///
    /// Services call this during handler execution to persist state.
    async fn set_state(
        &self,
        request: Request<SetStateRequest>,
    ) -> Result<Response<SetStateResponse>, Status> {
        // The shared window being checked is the caller's own actor instance.
        let received_at = std::time::Instant::now();
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let namespace = namespace_of(&request, &request.get_ref().namespace)?;
        let (metadata, _, mut req) = request.into_parts();

        // Whether the operation is still running, and whether shared ones
        // are, is known where they were admitted.
        let req_operation_id = req.operation_id.clone();
        if let Some((forwarder, node, address)) = self.write_home(
            &metadata,
            caller,
            &namespace,
            &req.actor_name,
            &req.key,
            &req.operation_id,
        )? {
            match forwarder
                .set_state(&node, &address, &metadata, req, received_at)
                .await
            {
                Relayed::Answered(answer) => return answer,
                // Decided only where the operation was admitted.
                Relayed::NotSent(_) if owner_of_operation(&req_operation_id).is_some() => {
                    return Err(admitting_node_unreachable(&node))
                }
                // The owner is gone, and with it what it admitted.
                Relayed::NotSent(body) | Relayed::Unsupported(body) => req = body,
            }
        }

        // Its operation has begun on the instance, and can no longer be
        // handed back to run elsewhere.
        self.router
            .begun(caller, &req.actor_name, &req.key, &req.execution_id);

        debug!(
            "SetState: actor={}, key={}, state_key={}, size={} bytes, execution_id={}",
            req.actor_name,
            req.key,
            req.state_key,
            req.value.len(),
            req.execution_id
        );

        self.refuse_state_write(
            "SetState",
            caller,
            &namespace,
            &req.actor_name,
            &req.key,
            &req.state_key,
            &req.operation_id,
        )?;

        // If expected_version is provided and non-zero, use optimistic locking.
        // Version "0" or empty string means "blind write" (no version check).
        let expected = req
            .expected_version
            .parse::<i32>()
            .ok()
            .filter(|expected| *expected > 0);
        // Scoped to the caller's organisation, as `get_state` is; accepted
        // only while the operation holds the instance.
        let write = self.storage.set_state_for(
            &namespace,
            &req.actor_name,
            &req.key,
            &req.state_key,
            &req.value,
            expected,
            &req.operation_id,
        );
        let result = crate::grpc::tenant::with_organization(caller, write).await;

        if let Err(e) = &result {
            if orcher_storage::repositories::domains::actor::is_superseded(e) {
                return Err(superseded("SetState", &req.actor_name, &req.key, e));
            }
        }
        match result {
            Ok(state) => {
                info!(
                    "State set: actor={}, key={}, state_key={}, version={}",
                    req.actor_name, req.key, req.state_key, state.version
                );

                Ok(Response::new(SetStateResponse {
                    success: true,
                    version: state.version.to_string(),
                    error_message: String::new(),
                }))
            }
            Err(e) if e.to_string().contains("Version mismatch") => {
                warn!(
                    "Version conflict: actor={}, key={}, state_key={}, expected={}",
                    req.actor_name, req.key, req.state_key, req.expected_version
                );
                Ok(Response::new(SetStateResponse {
                    success: false,
                    version: String::new(),
                    error_message: format!("version_conflict: {}", e),
                }))
            }
            Err(e) => {
                error!(
                    "Failed to set state: actor={}, key={}, state_key={}, error={}",
                    req.actor_name, req.key, req.state_key, e
                );

                Ok(Response::new(SetStateResponse {
                    success: false,
                    version: String::new(),
                    error_message: format!("Failed to set state: {}", e),
                }))
            }
        }
    }

    /// Delete actor state (service → server)
    async fn delete_state(
        &self,
        request: Request<DeleteStateRequest>,
    ) -> Result<Response<DeleteStateResponse>, Status> {
        // The shared window being checked is the caller's own actor instance.
        let received_at = std::time::Instant::now();
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let namespace = namespace_of(&request, &request.get_ref().namespace)?;
        let (metadata, _, mut req) = request.into_parts();

        // A deletion is a write, decided where `set_state` is.
        let req_operation_id = req.operation_id.clone();
        if let Some((forwarder, node, address)) = self.write_home(
            &metadata,
            caller,
            &namespace,
            &req.actor_name,
            &req.key,
            &req.operation_id,
        )? {
            match forwarder
                .delete_state(&node, &address, &metadata, req, received_at)
                .await
            {
                Relayed::Answered(answer) => return answer,
                // Decided only where the operation was admitted.
                Relayed::NotSent(_) if owner_of_operation(&req_operation_id).is_some() => {
                    return Err(admitting_node_unreachable(&node))
                }
                Relayed::NotSent(body) | Relayed::Unsupported(body) => req = body,
            }
        }

        // Its operation has begun on the instance, and can no longer be
        // handed back to run elsewhere.
        self.router
            .begun(caller, &req.actor_name, &req.key, &req.execution_id);

        debug!(
            "DeleteState: actor={}, key={}, state_key={}, execution_id={}",
            req.actor_name, req.key, req.state_key, req.execution_id
        );

        self.refuse_state_write(
            "DeleteState",
            caller,
            &namespace,
            &req.actor_name,
            &req.key,
            &req.state_key,
            &req.operation_id,
        )?;

        // Scoped to the caller's organisation, as `get_state` is.
        match crate::grpc::tenant::with_organization(
            caller,
            self.storage.delete_state_for(
                &namespace,
                &req.actor_name,
                &req.key,
                &req.state_key,
                &req.operation_id,
            ),
        )
        .await
        {
            Err(e) if orcher_storage::repositories::domains::actor::is_superseded(&e) => {
                Err(superseded("DeleteState", &req.actor_name, &req.key, &e))
            }
            Ok(existed) => {
                info!(
                    "State deleted: actor={}, key={}, state_key={}, existed={}",
                    req.actor_name, req.key, req.state_key, existed
                );

                Ok(Response::new(DeleteStateResponse {
                    success: true,
                    existed,
                }))
            }
            Err(e) => {
                error!(
                    "Failed to delete state: actor={}, key={}, state_key={}, error={}",
                    req.actor_name, req.key, req.state_key, e
                );

                Err(Status::internal(format!("Failed to delete state: {}", e)))
            }
        }
    }

    /// List state keys for an actor instance (service → server)
    async fn list_state_keys(
        &self,
        request: Request<ListStateKeysRequest>,
    ) -> Result<Response<ListStateKeysResponse>, Status> {
        // From the metadata, as the other state RPCs read it; the auth layer
        // writes the authenticated organization there.
        let org_id = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let namespace = namespace_of(&request, &request.get_ref().namespace)?;
        let req = request.into_inner();

        // Its operation has begun on the instance, and can no longer be
        // handed back to run elsewhere.
        self.router
            .begun(org_id, &req.actor_name, &req.key, &req.execution_id);

        debug!(
            "ListStateKeys: actor={}, key={}, prefix={:?}, execution_id={}",
            req.actor_name, req.key, req.prefix, req.execution_id
        );

        let prefix = if req.prefix.is_empty() {
            None
        } else {
            Some(req.prefix.as_str())
        };

        match self
            .storage
            .list_keys(org_id, &namespace, &req.actor_name, &req.key, prefix)
            .await
        {
            Ok(keys) => {
                // Answered as the state keys the caller uses, not the rows'
                // storage keys: SDKs pass a listed key straight back to
                // GetState and DeleteState, which build the storage key from
                // it again, so a full key addressed a row that does not exist
                // and clearing an actor's state silently deleted nothing.
                let row_prefix = orcher_storage::schema::types::actor::ActorState::key_prefix_in(
                    org_id,
                    &namespace,
                    &req.actor_name,
                    &req.key,
                );
                let keys: Vec<String> = keys
                    .into_iter()
                    .filter_map(|key| key.strip_prefix(&row_prefix).map(str::to_string))
                    .collect();
                debug!(
                    "Listed {} state keys: actor={}, key={}",
                    keys.len(),
                    req.actor_name,
                    req.key
                );

                Ok(Response::new(ListStateKeysResponse { keys }))
            }
            Err(e) => {
                error!(
                    "Failed to list state keys: actor={}, key={}, error={}",
                    req.actor_name, req.key, e
                );

                Err(Status::internal(format!(
                    "Failed to list state keys: {}",
                    e
                )))
            }
        }
    }

    /// Invoke an actor operation (client → server)
    ///
    /// External clients call this to invoke actor operations.
    /// The server queues the operation and waits for a service to poll and execute it.
    async fn invoke_operation(
        &self,
        request: Request<InvokeOperationRequest>,
    ) -> Result<Response<InvokeOperationResponse>, Status> {
        // The invoking organization owns the operation: only its workers are
        // handed it, and only they may answer it.
        let start_time = std::time::Instant::now();
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let namespace = namespace_of(&request, &request.get_ref().namespace)?;
        let (metadata, _, mut req) = request.into_parts();
        // Before anything is relayed or stored.
        crate::actor::router::check_names(&namespace, &req.actor_name, &req.key, &req.operation)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        // How long the caller waits for the answer; 0 is as long as the
        // engine waits for a worker, its completion timeout.
        let wait = (req.timeout_ms > 0).then(|| std::time::Duration::from_millis(req.timeout_ms));

        // The instance's operations are queued one after another on the node
        // owning it, so the invoke is made there. The owner answers once a
        // worker has run the operation, so the relay waits as long as the
        // owner would: its completion timeout, and the default relay timeout
        // again for the time queued behind earlier operations.
        if let Some((forwarder, node, address)) =
            self.owner_elsewhere(&metadata, caller, &namespace, &req.actor_name, &req.key)
        {
            debug!(
                actor = %req.actor_name,
                key = %req.key,
                owner = %node.as_str(),
                "Relaying actor invoke to the instance's owner"
            );
            let relay_timeout = wait
                .unwrap_or_else(|| self.router.completion_timeout())
                .min(self.router.completion_timeout())
                + forwarder.default_timeout();
            // A relay waiting on the owner holds a place here, so that this
            // engine holds no more waiting relays than it would operations.
            // The owner counts the operation again in its own allowance.
            let relay_place = self
                .router
                .allowance()
                .take(caller, invoke_bytes(&req, &namespace))
                .map_err(|e| over_allowance(&e))?;
            let relayed = forwarder
                .invoke_operation(&node, &address, &metadata, req, start_time, relay_timeout)
                .await;
            drop(relay_place);
            match relayed {
                Relayed::Answered(answer) => return answer,
                // The owner is gone, so nothing it admitted is still queued:
                // the operation is queued here instead.
                Relayed::NotSent(body) | Relayed::Unsupported(body) => req = body,
            }
        }

        // A stopping engine admits nothing: the call goes to another engine,
        // which takes over the instance once this one has left.
        if self.router.is_stopping() {
            return Err(Status::unavailable(ENGINE_STOPPING));
        }

        let execution_id = orcher_common::types::identifiers::new_record_id().to_string();

        info!(
            "InvokeOperation: actor={}, key={}, operation={}, execution_id={}",
            req.actor_name, req.key, req.operation, execution_id
        );

        // Fast-fail if no worker that would be handed this operation — one of
        // the caller's organization, or one that names none — has registered a
        // handler for it. Otherwise the operation queues and, with
        // capability-aware dispatch, no worker will ever poll it: it is only
        // failed by the router's completion timeout minutes later, even though
        // we can tell right now that nothing will execute it.
        //
        // A registration counts until its worker has gone twice the heartbeat
        // timeout without a heartbeat, so a worker that died moments ago still
        // counts and its operations still wait out the completion timeout.
        //
        // The operation's mode comes from the same registrations (the
        // operation's author declares read-only operations as shared) —
        // callers cannot request a mode. Mixed fleets resolve to exclusive,
        // the safe mode.
        let mode = self
            .registry
            .operation_mode(caller, &namespace, &req.actor_name, &req.operation)
            .await
            .map_err(|e| {
                Status::unavailable(format!(
                    "Failed to read who handles {}.{}: {e}",
                    req.actor_name, req.operation
                ))
            })?;
        let Some(mode) = mode else {
            warn!(
                "InvokeOperation rejected: no registered handler for {}.{} in namespace {}",
                req.actor_name, req.operation, namespace
            );
            let duration_ms = start_time.elapsed().as_millis() as u64;
            return Ok(Response::new(InvokeOperationResponse {
                result: Vec::new(),
                status: ExecutionStatus::Error as i32,
                error_message: format!(
                    "no worker is registered for operation {}.{} in namespace {}",
                    req.actor_name, req.operation, namespace
                ),
                error_code: "NO_HANDLER".to_string(),
                execution_id,
                duration_ms,
            }));
        };

        // A call with an idempotency key runs once: a repeat waits for the
        // first, and gets its answer.
        let mut keyed = None;
        if !req.idempotency_key.is_empty() {
            if let Some(refusal) = crate::actor::call_keys::key_refusal(&req.idempotency_key) {
                return Err(Status::invalid_argument(refusal));
            }
            if let Some(call_keys) = &self.call_keys {
                let key = orcher_storage::repositories::domains::actor::CallKey {
                    organization_id: caller,
                    namespace: namespace.clone(),
                    actor_name: req.actor_name.clone(),
                    instance_key: req.key.clone(),
                    idempotency_key: req.idempotency_key.clone(),
                };
                let hash = crate::actor::call_keys::request_hash(&req.operation, &req.payload);
                let operation_id = self.router.new_operation_id();
                match self
                    .first_with_key(
                        call_keys,
                        key,
                        &hash,
                        &operation_id,
                        &execution_id,
                        wait,
                        start_time,
                        caller,
                        invoke_bytes(&req, &namespace),
                    )
                    .await?
                {
                    First::Runs(call) => keyed = Some(call),
                    First::Answered(response) => return Ok(Response::new(response)),
                }
            }
        }

        // Invoke operation (queues it for polling)
        match self
            .router
            .invoke_operation_for(
                caller,
                &namespace,
                req.actor_name.clone(),
                req.key.clone(),
                req.operation.clone(),
                req.payload,
                mode,
                execution_id.clone(),
                req.metadata,
                req.priority,
                keyed,
            )
            .await
        {
            Ok((operation_id, mut result_rx)) => {
                debug!(
                    "Operation queued: actor={}, key={}, operation={}, operation_id={}",
                    req.actor_name, req.key, req.operation, operation_id
                );

                // Until the caller stops waiting, by hanging up or at its
                // timeout: then what no worker has taken yet does not run.
                let mut waiting = GiveUpOnDrop {
                    router: Some(self.router.clone()),
                    operation_id: operation_id.clone(),
                };
                let answered = match wait {
                    Some(wait) => {
                        let left = wait.saturating_sub(start_time.elapsed());
                        tokio::time::timeout(left, &mut result_rx).await.ok()
                    }
                    None => Some((&mut result_rx).await),
                };
                let answered = match answered {
                    Some(answered) => answered,
                    None => {
                        waiting.router = None;
                        let given_up = self.router.give_up(&operation_id).await;
                        // One that ended as the time passed has its answer
                        // on its way: the caller gets that, not a timeout.
                        let late = if given_up == GivenUp::Ended {
                            tokio::time::timeout(LATE_ANSWER_WAIT, &mut result_rx)
                                .await
                                .ok()
                        } else {
                            None
                        };
                        match late {
                            Some(answered) => answered,
                            None => {
                                let ran = given_up != GivenUp::NotRun;
                                let duration_ms = start_time.elapsed().as_millis() as u64;
                                warn!(
                                    actor = %req.actor_name,
                                    key = %req.key,
                                    operation = %req.operation,
                                    execution_id = %execution_id,
                                    timeout_ms = req.timeout_ms,
                                    ran,
                                    "Actor call timed out"
                                );
                                return Ok(Response::new(InvokeOperationResponse {
                                    result: Vec::new(),
                                    status: ExecutionStatus::Timeout as i32,
                                    error_message: if ran {
                                        format!(
                                "no answer within {} ms; a worker had taken the operation, and it runs to its end",
                                req.timeout_ms
                            )
                                    } else {
                                        format!(
                                "no answer within {} ms; no worker had taken the operation, and it will not run",
                                req.timeout_ms
                            )
                                    },
                                    error_code: "TIMEOUT".to_string(),
                                    execution_id,
                                    duration_ms,
                                }));
                            }
                        }
                    }
                };
                waiting.router = None;
                match answered {
                    Ok(Ok(result)) => {
                        let duration_ms = start_time.elapsed().as_millis() as u64;
                        info!(
                            "Operation completed successfully: actor={}, key={}, operation={}, execution_id={}, duration_ms={}",
                            req.actor_name, req.key, req.operation, execution_id, duration_ms
                        );

                        Ok(Response::new(InvokeOperationResponse {
                            result,
                            status: ExecutionStatus::Success as i32,
                            error_message: String::new(),
                            error_code: String::new(),
                            execution_id,
                            duration_ms,
                        }))
                    }
                    // Not run, or not waited for, as this engine stopped:
                    // the caller may call again on another.
                    Ok(Err(e)) if crate::actor::router::is_engine_stopping(&e) => {
                        warn!(
                            "Operation not waited for, the engine is stopping: actor={}, key={}, operation={}, execution_id={}",
                            req.actor_name, req.key, req.operation, execution_id
                        );
                        Err(Status::unavailable(ENGINE_STOPPING))
                    }
                    Ok(Err(e)) => {
                        let duration_ms = start_time.elapsed().as_millis() as u64;
                        error!(
                            "Operation failed: actor={}, key={}, operation={}, execution_id={}, error={}",
                            req.actor_name, req.key, req.operation, execution_id, e
                        );

                        Ok(Response::new(InvokeOperationResponse {
                            result: Vec::new(),
                            status: ExecutionStatus::Error as i32,
                            error_message: e.to_string(),
                            error_code: crate::actor::router::EXECUTION_ERROR.to_string(),
                            execution_id,
                            duration_ms,
                        }))
                    }
                    Err(_) => {
                        let duration_ms = start_time.elapsed().as_millis() as u64;
                        error!(
                            "Operation result channel closed: actor={}, key={}, operation={}, execution_id={}",
                            req.actor_name, req.key, req.operation, execution_id
                        );

                        Ok(Response::new(InvokeOperationResponse {
                            result: Vec::new(),
                            status: ExecutionStatus::Error as i32,
                            error_message: "Operation result channel closed".to_string(),
                            error_code: "CHANNEL_CLOSED".to_string(),
                            execution_id,
                            duration_ms,
                        }))
                    }
                }
            }
            // Its organization has as many operations here as it may: refused
            // at once, and nothing was stored.
            Err(e @ orcher_common::error::OrcherError::RateLimit { .. }) => {
                debug!(
                    actor = %req.actor_name,
                    key = %req.key,
                    operation = %req.operation,
                    "Actor call refused: its organization is at its limit on this engine"
                );
                Err(over_allowance(&e))
            }
            Err(e) => {
                let duration_ms = start_time.elapsed().as_millis() as u64;
                error!(
                    "Failed to queue operation: actor={}, key={}, operation={}, execution_id={}, error={}",
                    req.actor_name, req.key, req.operation, execution_id, e
                );

                Ok(Response::new(InvokeOperationResponse {
                    result: Vec::new(),
                    status: ExecutionStatus::Error as i32,
                    error_message: e.to_string(),
                    error_code: "QUEUE_ERROR".to_string(),
                    execution_id,
                    duration_ms,
                }))
            }
        }
    }

    /// Register actor handlers (service → server)
    ///
    /// Services call this on startup to register their available handlers.
    async fn register_handlers(
        &self,
        request: Request<RegisterHandlersRequest>,
    ) -> Result<Response<RegisterHandlersResponse>, Status> {
        // Before `into_inner()`, which drops the metadata the tenant lives in.
        // The registration is the organization's: only its invokes count it.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let namespace = namespace_of(&request, &request.get_ref().namespace)?;
        let req = request.into_inner();
        // A handler under a name no call may use could never be called.
        for h in &req.handlers {
            crate::actor::router::check_names(&namespace, &h.actor_name, "", &h.operation)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
        }

        info!(
            "RegisterHandlers: service_id={}, namespace={}, handlers={}",
            req.service_id,
            namespace,
            req.handlers.len()
        );

        // Convert proto handlers to internal format
        let handlers: Vec<HandlerInfo> = req
            .handlers
            .into_iter()
            .map(|h| HandlerInfo {
                actor_name: h.actor_name,
                operation: h.operation,
                mode: OperationMode::try_from(h.mode).unwrap_or(OperationMode::Exclusive),
                metadata: h.metadata,
            })
            .collect();

        let handlers_registered = handlers.len() as u32;
        let service_info = ServiceInfo {
            service_id: req.service_id.clone(),
            organization_id: caller,
            namespace,
            endpoint: String::new(), // Not needed in polling model
            handlers,
            status: WorkerStatus::Healthy as i32,
            registered_at: Timestamptz::now(),
            last_heartbeat: Timestamptz::now(),
            metadata: req.metadata,
            metrics: None,
            heartbeat_interval: crate::actor::service_registry::heartbeat_interval(
                req.heartbeat_interval.as_ref(),
            ),
        };

        match self.registry.register(service_info).await {
            Ok(registration_id) => {
                info!(
                    "Service registered: service_id={}, registration_id={}",
                    req.service_id, registration_id
                );

                Ok(Response::new(RegisterHandlersResponse {
                    success: true,
                    registration_id,
                    handlers_registered,
                    error_message: String::new(),
                }))
            }
            Err(e) => {
                error!(
                    "Failed to register service: service_id={}, error={}",
                    req.service_id, e
                );

                Ok(Response::new(RegisterHandlersResponse {
                    success: false,
                    registration_id: String::new(),
                    handlers_registered: 0,
                    error_message: format!("Failed to register service: {}", e),
                }))
            }
        }
    }

    /// Service heartbeat (service → server)
    ///
    /// Services send periodic heartbeats to indicate they are alive and healthy.
    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        // Before `into_inner()`: the registration is looked up within the
        // caller's organization and namespace, where it was made.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let namespace = namespace_of(&request, &request.get_ref().namespace)?;
        let req = request.into_inner();

        debug!(
            "Heartbeat: service_id={}, registration_id={}, status={:?}",
            req.service_id, req.registration_id, req.status
        );

        let status = req.status;

        match self
            .registry
            .heartbeat(caller, &namespace, &req.service_id, status, req.metrics)
            .await
        {
            Ok(true) => {
                debug!("Heartbeat updated: service_id={}", req.service_id);

                Ok(Response::new(HeartbeatResponse {
                    success: true,
                    re_register: false,
                    timestamp: Timestamptz::now().timestamp(),
                }))
            }
            Ok(false) => {
                warn!(
                    "Heartbeat from unregistered service: service_id={}",
                    req.service_id
                );

                Ok(Response::new(HeartbeatResponse {
                    success: false,
                    re_register: true,
                    timestamp: Timestamptz::now().timestamp(),
                }))
            }
            Err(e) => {
                error!(
                    "Failed to process heartbeat: service_id={}, error={}",
                    req.service_id, e
                );

                Err(Status::internal(format!(
                    "Failed to process heartbeat: {}",
                    e
                )))
            }
        }
    }

    /// End a handler registration (service → server)
    ///
    /// A service that is shutting down ends its registration: its open polls
    /// end at once, handed nothing, and invokes stop counting it. Only the
    /// current registration is ended, so a late notice from an older process
    /// leaves a newer one's registration alone.
    async fn deregister_handlers(
        &self,
        request: Request<DeregisterHandlersRequest>,
    ) -> Result<Response<DeregisterHandlersResponse>, Status> {
        // A worker that ends its registration itself is stopping, and
        // finishes the operations it holds.
        self.end_registration(request, true).await
    }

    /// Read an actor instance's stream (client → server)
    ///
    /// Returns chunks from an offset, waiting for one as long as the request
    /// asks. See [`crate::actor::streams`].
    async fn read_actor_stream(
        &self,
        request: Request<orcher_proto::orcher::v1::ReadActorStreamRequest>,
    ) -> Result<Response<orcher_proto::orcher::v1::ReadActorStreamResponse>, Status> {
        let Some(streams) = self.streams.clone() else {
            return Err(Status::unimplemented(
                "This server does not serve actor streams",
            ));
        };
        let received_at = std::time::Instant::now();
        // Before `into_parts()`, which drops the metadata the tenant lives in.
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        namespace_of(&request, &request.get_ref().namespace)?;
        let (metadata, _, req) = request.into_parts();
        streams
            .read(caller, &metadata, req, received_at)
            .await
            .map(Response::new)
    }
}

/// The registration a poll was made under, checked against the worker's
/// current one.
struct CurrentRegistration {
    registry: Arc<dyn HandlerDirectory>,
    organization_id: Option<Uuid>,
    namespace: String,
    service_id: String,
    registration_id: String,
}

#[async_trait]
impl PollRegistration for CurrentRegistration {
    async fn is_current(&self) -> bool {
        match self
            .registry
            .registration_of(self.organization_id, &self.namespace, &self.service_id)
            .await
        {
            Ok(current) => current.as_deref() == Some(self.registration_id.as_str()),
            // Unknown, so the poll goes on; a claim would fail the same way.
            Err(e) => {
                warn!(
                    service_id = %self.service_id,
                    error = %e,
                    "Could not read a worker's actor registration"
                );
                true
            }
        }
    }

    fn id(&self) -> &str {
        &self.registration_id
    }
}

/// The bytes an invoke is counted as in its organization's allowance.
fn invoke_bytes(req: &InvokeOperationRequest, namespace: &str) -> usize {
    crate::actor::allowance::operation_bytes(
        &req.payload,
        &req.metadata,
        &[namespace, &req.actor_name, &req.key, &req.operation],
    )
}

/// A call refused because its organization is at its limit, as
/// `RESOURCE_EXHAUSTED` with the seconds to wait in `retry-after`, as a
/// start over its quota is answered. An engine that is stopping answers
/// `UNAVAILABLE` instead.
fn over_allowance(e: &orcher_common::error::OrcherError) -> Status {
    let orcher_common::error::OrcherError::RateLimit {
        message,
        retry_after_secs,
    } = e
    else {
        return Status::internal(e.to_string());
    };
    let mut metadata = tonic::metadata::MetadataMap::new();
    if let Some(value) = retry_after_secs.and_then(|secs| secs.to_string().parse().ok()) {
        metadata.insert("retry-after", value);
    }
    Status::with_metadata(tonic::Code::ResourceExhausted, message.clone(), metadata)
}

/// How long a call whose time passed as its operation ended waits for that
/// operation's answer, which is then already on its way.
const LATE_ANSWER_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

/// Gives up an actor call's operation when the call ends without its
/// answer, its caller having hung up: see [`ActorRouter::give_up`].
struct GiveUpOnDrop {
    router: Option<Arc<ActorRouter>>,
    operation_id: String,
}

impl Drop for GiveUpOnDrop {
    fn drop(&mut self) {
        let Some(router) = self.router.take() else {
            return;
        };
        let operation_id = std::mem::take(&mut self.operation_id);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                router.give_up(&operation_id).await;
            });
        }
    }
}

/// An actor operation belongs to the organization that invoked it.
///
/// Operations wait in one queue shared by every tenant and are answered by
/// operation id alone, so a worker of any organization was handed any
/// organization's operation, and any caller that learned an operation id could
/// complete it with a result of its choosing.
#[cfg(test)]
mod tenancy {
    use super::*;
    use crate::actor::ServiceRegistry;
    use orcher_proto::orcher::v1::ActorHandler;
    use std::time::Duration;

    const ACTOR: &str = "Ledger";
    const OPERATION: &str = "post";

    fn service() -> ActorServiceImpl {
        // The state storage is never touched here; a lazy pool never connects.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/unused")
            .expect("a lazy pool");
        ActorServiceImpl::new(
            Arc::new(ActorRouter::new().with_completion_timeout(Duration::from_secs(10))),
            Arc::new(ActorStateStorage::new(pool)),
            Arc::new(ServiceRegistry::new()),
        )
    }

    fn from<T>(message: T, organization: Uuid) -> Request<T> {
        let mut request = Request::new(message);
        crate::grpc::tenant::set_organization(&mut request, &organization);
        request
    }

    async fn register(service: &ActorServiceImpl, service_id: &str, organization: Uuid) {
        let registered = service
            .register_handlers(from(
                RegisterHandlersRequest {
                    service_id: service_id.to_string(),
                    handlers: vec![ActorHandler {
                        actor_name: ACTOR.to_string(),
                        operation: OPERATION.to_string(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                organization,
            ))
            .await
            .expect("register handlers")
            .into_inner();
        assert!(registered.success);
    }

    async fn poll(
        service: &ActorServiceImpl,
        service_id: &str,
        organization: Uuid,
        timeout_ms: u64,
    ) -> Vec<orcher_proto::orcher::v1::ActorOperation> {
        service
            .poll_actor_operation(from(
                PollActorOperationRequest {
                    service_id: service_id.to_string(),
                    max_operations: 10,
                    timeout_ms,
                    ..Default::default()
                },
                organization,
            ))
            .await
            .expect("poll")
            .into_inner()
            .operations
    }

    async fn complete(
        service: &ActorServiceImpl,
        operation_id: &str,
        organization: Uuid,
        result: &[u8],
    ) -> CompleteActorOperationResponse {
        service
            .complete_actor_operation(from(
                CompleteActorOperationRequest {
                    service_id: "worker".to_string(),
                    operation_id: operation_id.to_string(),
                    result: result.to_vec(),
                    status: ExecutionStatus::Success as i32,
                    ..Default::default()
                },
                organization,
            ))
            .await
            .expect("complete")
            .into_inner()
    }

    #[tokio::test]
    async fn another_organization_can_neither_take_nor_answer_an_operation() {
        let service = service();
        let owner = Uuid::new_v4();
        let intruder = Uuid::new_v4();
        register(&service, "owner-worker", owner).await;
        register(&service, "intruder-worker", intruder).await;

        let invoker = service.clone();
        let invocation = tokio::spawn(async move {
            invoker
                .invoke_operation(from(
                    InvokeOperationRequest {
                        actor_name: ACTOR.to_string(),
                        key: "account-1".to_string(),
                        operation: OPERATION.to_string(),
                        payload: b"credit 10".to_vec(),
                        ..Default::default()
                    },
                    owner,
                ))
                .await
                .expect("invoke")
                .into_inner()
        });

        // Wait until the operation is queued, then check it is not handed to
        // the other organization's worker.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while service.router().pending_results_count() == 0 {
            assert!(tokio::time::Instant::now() < deadline, "never queued");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            poll(&service, "intruder-worker", intruder, 200)
                .await
                .is_empty(),
            "another organization's worker is handed nothing"
        );

        let taken = poll(&service, "owner-worker", owner, 2_000).await;
        assert_eq!(taken.len(), 1, "the owner's worker is handed it");
        let operation_id = taken[0].operation_id.clone();

        let refused = complete(&service, &operation_id, intruder, b"forged").await;
        assert!(
            !refused.success,
            "another organization cannot answer the operation"
        );

        let answered = complete(&service, &operation_id, owner, b"posted").await;
        assert!(answered.success, "{}", answered.error_message);

        let response = invocation.await.expect("invocation task");
        assert_eq!(
            response.result, b"posted",
            "the invoker receives its own worker's answer, not the forged one"
        );
    }

    /// The same actor name and key in two organizations are two instances:
    /// one organization's exclusive operation, waiting for a worker of its
    /// own, does not hold up the other's.
    #[tokio::test]
    async fn one_organizations_waiting_operation_does_not_block_another() {
        let service = service();
        let absent = Uuid::new_v4();
        let present = Uuid::new_v4();
        // `absent`'s worker is registered but never polls, so its operation
        // can only wait.
        register(&service, "absent-worker", absent).await;
        register(&service, "present-worker", present).await;

        let invoke = |organization: Uuid, payload: &'static [u8]| {
            let invoker = service.clone();
            tokio::spawn(async move {
                invoker
                    .invoke_operation(from(
                        InvokeOperationRequest {
                            actor_name: ACTOR.to_string(),
                            key: "account-1".to_string(),
                            operation: OPERATION.to_string(),
                            payload: payload.to_vec(),
                            ..Default::default()
                        },
                        organization,
                    ))
                    .await
                    .expect("invoke")
                    .into_inner()
            })
        };
        let waiting = invoke(absent, b"absent");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while service.router().pending_results_count() == 0 {
            assert!(tokio::time::Instant::now() < deadline, "never dispatched");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let answered = invoke(present, b"present");

        let taken = poll(&service, "present-worker", present, 2_000).await;
        assert_eq!(
            taken.len(),
            1,
            "the other organization's operation is dispatched at once"
        );
        assert_eq!(taken[0].payload, b"present");
        let done = complete(&service, &taken[0].operation_id, present, b"ok").await;
        assert!(done.success, "{}", done.error_message);
        assert_eq!(answered.await.expect("invocation task").result, b"ok");

        waiting.abort();
    }

    /// An invoke counts only the workers that would be handed its operation.
    /// Another organization's worker for the same operation is never handed
    /// it, so it is refused at once rather than left to wait out the
    /// completion timeout.
    #[tokio::test]
    async fn another_organizations_worker_does_not_count_as_a_handler() {
        let service = service();
        let theirs = Uuid::new_v4();
        let caller = Uuid::new_v4();
        register(&service, "their-worker", theirs).await;

        let response = tokio::time::timeout(
            Duration::from_secs(2),
            service.invoke_operation(from(
                InvokeOperationRequest {
                    actor_name: ACTOR.to_string(),
                    key: "account-1".to_string(),
                    operation: OPERATION.to_string(),
                    ..Default::default()
                },
                caller,
            )),
        )
        .await
        .expect("answered at once")
        .expect("invoke")
        .into_inner();
        assert_eq!(response.error_code, "NO_HANDLER");
    }

    /// Two organizations' workers may share a service id; each keeps its own
    /// registration and is handed its own organization's operations.
    #[tokio::test]
    async fn a_service_id_shared_by_two_organizations_is_two_workers() {
        let service = service();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        register(&service, "worker", first).await;
        register(&service, "worker", second).await;

        let invoker = service.clone();
        let invocation = tokio::spawn(async move {
            invoker
                .invoke_operation(from(
                    InvokeOperationRequest {
                        actor_name: ACTOR.to_string(),
                        key: "account-1".to_string(),
                        operation: OPERATION.to_string(),
                        ..Default::default()
                    },
                    first,
                ))
                .await
                .expect("invoke")
                .into_inner()
        });
        let taken = poll(&service, "worker", first, 2_000).await;
        assert_eq!(
            taken.len(),
            1,
            "the first organization's worker is still registered"
        );
        let done = complete(&service, &taken[0].operation_id, first, b"ok").await;
        assert!(done.success, "{}", done.error_message);
        assert_eq!(invocation.await.expect("invocation task").result, b"ok");
    }

    async fn call(
        service: &ActorServiceImpl,
        key: &str,
        organization: Uuid,
        timeout_ms: u64,
    ) -> InvokeOperationResponse {
        service
            .invoke_operation(from(
                InvokeOperationRequest {
                    actor_name: ACTOR.to_string(),
                    key: key.to_string(),
                    operation: OPERATION.to_string(),
                    timeout_ms,
                    ..Default::default()
                },
                organization,
            ))
            .await
            .expect("invoke")
            .into_inner()
    }

    /// A call no worker takes within its `timeout_ms` is answered TIMEOUT
    /// then, and its operation is not run later: the key's next call is
    /// the one a worker is handed.
    #[tokio::test]
    async fn a_call_no_worker_took_in_time_times_out_and_does_not_run() {
        let service = service();
        let org = Uuid::new_v4();
        register(&service, "worker", org).await;

        let started = tokio::time::Instant::now();
        let timed_out = call(&service, "acct", org, 300).await;
        assert_eq!(timed_out.status, ExecutionStatus::Timeout as i32);
        assert_eq!(timed_out.error_code, "TIMEOUT");
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(service.router().pending_results_count(), 0);

        let caller = service.clone();
        let next = tokio::spawn(async move { call(&caller, "acct", org, 5_000).await });
        let taken = poll(&service, "worker", org, 2_000).await;
        assert_eq!(taken.len(), 1, "only the waited-for call is handed out");
        assert!(
            complete(&service, &taken[0].operation_id, org, b"ok")
                .await
                .success
        );
        let answered = next.await.expect("call");
        assert_eq!(answered.result, b"ok");
        assert!(poll(&service, "worker", org, 100).await.is_empty());
    }

    /// A call whose worker is still running its operation at `timeout_ms`
    /// is answered TIMEOUT, but the operation keeps its instance until it
    /// ends: the key's next operation does not start beside it.
    #[tokio::test]
    async fn a_timed_out_call_s_running_operation_keeps_its_instance() {
        let service = service();
        let org = Uuid::new_v4();
        register(&service, "worker", org).await;

        let caller = service.clone();
        let first = tokio::spawn(async move { call(&caller, "acct", org, 400).await });
        let taken = poll(&service, "worker", org, 2_000).await;
        assert_eq!(taken.len(), 1);
        let timed_out = first.await.expect("call");
        assert_eq!(timed_out.status, ExecutionStatus::Timeout as i32);
        assert!(
            timed_out.error_message.contains("runs to its end"),
            "{}",
            timed_out.error_message
        );

        let caller = service.clone();
        let second = tokio::spawn(async move { call(&caller, "acct", org, 5_000).await });
        assert!(
            poll(&service, "worker", org, 300).await.is_empty(),
            "the key is still held by the running operation"
        );
        assert!(
            complete(&service, &taken[0].operation_id, org, b"late")
                .await
                .success
        );
        let next = poll(&service, "worker", org, 2_000).await;
        assert_eq!(next.len(), 1, "the next operation starts once it ended");
        assert!(
            complete(&service, &next[0].operation_id, org, b"second")
                .await
                .success
        );
        assert_eq!(second.await.expect("call").result, b"second");
    }

    /// A call queued behind its instance's running operation, whose caller
    /// stops waiting, never runs.
    #[tokio::test]
    async fn a_queued_call_whose_caller_stopped_waiting_never_runs() {
        let service = service();
        let org = Uuid::new_v4();
        register(&service, "worker", org).await;

        let caller = service.clone();
        let first = tokio::spawn(async move { call(&caller, "acct", org, 5_000).await });
        let taken = poll(&service, "worker", org, 2_000).await;
        assert_eq!(taken.len(), 1);

        let queued = call(&service, "acct", org, 200).await;
        assert_eq!(queued.status, ExecutionStatus::Timeout as i32);
        assert!(
            queued.error_message.contains("will not run"),
            "{}",
            queued.error_message
        );
        // And one whose caller hangs up.
        let caller = service.clone();
        let hung_up = tokio::spawn(async move { call(&caller, "acct", org, 0).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        hung_up.abort();
        let _ = hung_up.await;

        assert!(
            complete(&service, &taken[0].operation_id, org, b"one")
                .await
                .success
        );
        assert_eq!(first.await.expect("call").result, b"one");
        assert!(
            poll(&service, "worker", org, 300).await.is_empty(),
            "neither queued call is handed out"
        );
    }

    #[tokio::test]
    async fn a_namespace_too_long_is_refused_to_workers_and_callers() {
        let service = service();
        let org = Uuid::new_v4();
        let long = "n".repeat(crate::actor::router::MAX_NAME_BYTES + 1);
        let refused = service
            .register_handlers(from(
                RegisterHandlersRequest {
                    service_id: "worker".to_string(),
                    namespace: long.clone(),
                    handlers: vec![ActorHandler {
                        actor_name: ACTOR.to_string(),
                        operation: OPERATION.to_string(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                org,
            ))
            .await
            .expect_err("a namespace over the limit");
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
        let refused = service
            .invoke_operation(from(
                InvokeOperationRequest {
                    namespace: long,
                    actor_name: ACTOR.to_string(),
                    key: "account-1".to_string(),
                    operation: OPERATION.to_string(),
                    ..Default::default()
                },
                org,
            ))
            .await
            .expect_err("a namespace over the limit");
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
        assert_eq!(service.router.allowance().used(Some(org)), (0, 0));
        assert_eq!(service.router.open_queues(), 0);
    }
}
