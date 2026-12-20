//! A run's standing activation refusal, as clients read it: workers whose
//! code does not replay the run's history are handing its activations back,
//! so the run is blocked, not idle.

use orcher_proto::orcher::v1::{ActivationRefusal as ProtoRefusal, ReplayDiverged};
use orcher_storage::repositories::domains::workflow_execution::ActivationRefusal;

fn timestamp(t: orcher_common::types::time::Timestamptz) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: t.timestamp(),
        nanos: t.timestamp_subsec_nanos() as i32,
    }
}

/// `refusal` as the status and description of a run carry it.
pub(crate) fn to_proto(refusal: ActivationRefusal) -> ProtoRefusal {
    ProtoRefusal {
        divergence: Some(ReplayDiverged {
            kind: refusal.kind,
            step_id: refusal.step_id.unwrap_or_default(),
            entry_id: refusal.entry_id.unwrap_or_default(),
            description: refusal.description,
            expected: refusal.expected.unwrap_or_default(),
            actual: refusal.actual.unwrap_or_default(),
        }),
        attempts: refusal.attempts.max(0) as u32,
        first_refused_at: Some(timestamp(refusal.first_refused_at)),
        last_refused_at: Some(timestamp(refusal.last_refused_at)),
        worker_identity: refusal.worker_identity,
        version_id: refusal.version_id.unwrap_or_default(),
    }
}
