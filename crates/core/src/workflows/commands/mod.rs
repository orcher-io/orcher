//! Workflow command processing and routing.

mod handlers;
mod processor;
mod result;

pub mod eager;
pub use eager::{EagerReturn, EagerStart};
pub use processor::CommandProcessor;
pub use result::CommandProcessingResult;
