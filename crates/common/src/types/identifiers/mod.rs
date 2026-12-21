//! Strongly-typed identifier types for the ORCHER platform.

pub mod traits;

pub mod auth;
pub mod event;
pub mod node;
pub mod organization;
pub mod schedule;
pub mod task;
pub mod user;
pub mod worker;
pub mod workflow;

pub use auth::{CertificateId, CryptoKeyId, PermissionId, PolicyId, RefreshTokenId, RoleId};
pub use event::{AggregateId, CorrelationId, EventId, RequestId, SnapshotId};
pub use node::{ClusterId, NodeId};
pub use organization::{OrganizationId, OrganizationInvitationId, OrganizationMemberId};
pub use schedule::ScheduleId;
pub use task::{TaskExecutionId, TaskId};
pub use user::{ApiKeyId, SessionId, UserId};
pub use worker::WorkerId;
pub use workflow::{ExecutionId, WorkflowId};

pub use traits::{Identifier, IdentifierError, IdentifierPrefix, IdentifierValidation};

/// A new id for a record the engine stores: a run, a task attempt, a
/// dispatch, a schedule.
///
/// Time-ordered (UUIDv7: a millisecond timestamp, then a counter and random
/// bits), so records made together sort together. Each index keyed by such
/// an id takes new entries on its last few pages, however large the table
/// has grown. A random (v4) id puts each new entry on an arbitrary page, and
/// the first change to a page after a checkpoint writes the whole page to
/// the WAL: with random ids the WAL written per step grew with the history
/// kept (orcher-io/orcher#203).
///
/// Not for secrets or tokens: the timestamp is readable and only part of the
/// id is random.
pub fn new_record_id() -> uuid::Uuid {
    uuid::Uuid::now_v7()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Record ids are UUIDv7 and come out in order, so a table's indexes
    /// take them on their last pages.
    #[test]
    fn record_ids_are_time_ordered() {
        let ids: Vec<uuid::Uuid> = (0..1000).map(|_| new_record_id()).collect();
        assert!(ids.iter().all(|id| id.get_version_num() == 7));
        assert!(
            ids.windows(2).all(|pair| pair[0] < pair[1]),
            "record ids made one after another are not in order"
        );
    }

    #[test]
    fn run_and_task_ids_are_record_ids() {
        assert_eq!(WorkflowId::generate().as_uuid().get_version_num(), 7);
        assert_eq!(ExecutionId::generate().as_uuid().get_version_num(), 7);
        assert_eq!(TaskId::generate().as_uuid().get_version_num(), 7);
        assert_eq!(TaskExecutionId::generate().as_uuid().get_version_num(), 7);
    }
}
