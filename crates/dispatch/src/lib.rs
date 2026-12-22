//! Task dispatch infrastructure: polling, capacity and eager dispatch.

#![allow(missing_docs)]

pub mod capacity;
pub mod eager;
pub mod polling;
pub mod support;
pub mod traits;

pub mod prelude {
    pub use orcher_common::types::dispatch::*;

    pub use crate::capacity::{CapacityRegistry, TaskPermits};
    pub use crate::eager::{EagerTaskDispatcher, WorkflowPredictor};
    pub use crate::polling::{Claimer, Notifier, Reclaimer};
}

pub use capacity::{CapacityRegistry, TaskPermits};
pub use eager::{
    EagerDispatchConfig, EagerDispatchIntegration, EagerDispatchIntegrationBuilder,
    EagerDispatchable, EagerTask, EagerTaskDispatcher, PredictedTask, SelectionReason,
    WorkflowPredictor,
};
pub use polling::{Claimer, Notifier, Reclaimer};
pub use support::AsyncWriter;
pub use traits::{JournalCache, TaskOutbox};
