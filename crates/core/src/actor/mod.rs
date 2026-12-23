//! Server-side actor coordination (routing, state, service registry).

pub mod handler_directory;
pub mod ready_operations;
pub mod router;
pub mod service_registry;
pub mod state_storage;
pub mod streams;

// Re-export main types
pub use handler_directory::{DbHandlerDirectory, HandlerDirectory};
pub use ready_operations::{DbReadyOperations, InMemoryReadyOperations, Poll, ReadyOperations};
pub use router::ActorRouter;
pub use service_registry::{ServiceInfo, ServiceRegistry};
pub use state_storage::{ActorStateStorage, StateStorage};
pub use streams::{ActorStreamSettings, ActorStreams};

// Note: ActorServiceImpl is in crate::grpc::services::actor following core crate patterns
// Import it via: use orcher_core::grpc::services::ActorServiceImpl;
