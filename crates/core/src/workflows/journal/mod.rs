//! Workflow journal (event sourcing).

pub mod agent_view;
mod mapper;
mod service;
mod step;

pub use mapper::JournalMapper;
pub use service::JournalService;
pub use step::{result_value, SettledStep, STEP_COMPLETED};

/// The journal's entry for a patch marker: the run reached `patched(id)` on
/// code with the patch. Not a step.
pub const PATCH_RECORDED: &str = "PatchRecorded";

/// The label a run with a patch marker is indexed under, so runs on each
/// branch of a patch can be counted and searched.
pub fn patch_label(patch_id: &str) -> String {
    format!("orcher.patch.{patch_id}")
}
