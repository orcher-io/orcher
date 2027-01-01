//! Server-side actor coordination (routing, state, service registry).

pub mod allowance;
pub mod call_keys;
pub mod handler_directory;
pub mod poll_connections;
pub mod ready_operations;
pub mod router;
pub mod service_registry;
pub mod state_storage;
pub mod streams;

// Re-export main types
pub use allowance::OperationAllowance;
pub use call_keys::{CallKeys, KeyedCall};
pub use handler_directory::{DbHandlerDirectory, HandlerDirectory};
pub use poll_connections::{ActorPollConnections, ActorTaker};
pub use ready_operations::{DbReadyOperations, InMemoryReadyOperations, Poll, ReadyOperations};
pub use router::{ActorRouter, StateWriteRefusal};
pub use service_registry::{ServiceInfo, ServiceRegistry};
pub use state_storage::{ActorStateStorage, StateStorage};
pub use streams::{ActorStreamSettings, ActorStreams};

// Note: ActorServiceImpl is in crate::grpc::services::actor following core crate patterns
// Import it via: use orcher_core::grpc::services::ActorServiceImpl;

/// The namespace an actor request is in: the one it names, or "default"
/// when it names none, as requests made before actors were kept apart by
/// namespace do.
pub fn namespace_of(requested: &str) -> &str {
    if requested.is_empty() {
        orcher_storage::repositories::domains::actor::DEFAULT_NAMESPACE
    } else {
        requested
    }
}
