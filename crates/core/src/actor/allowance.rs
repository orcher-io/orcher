//! How many actor operations, and how many bytes of them, each organization
//! may have on this engine at once.
//!
//! An operation takes a [`Place`] before it is stored anywhere: on its key's
//! queue, in the ready operations, or as a relay waiting on the engine that
//! owns its key. The place is given back when the [`Place`] is dropped, which
//! is when the operation ends however it ends: answered, timed out, failed,
//! given up because its caller went, or failed by an engine stopping. An
//! operation that finds its organization at either limit is refused at once
//! and stores nothing.
//!
//! The count is by organization, not by key. Operations that name no
//! organization share one allowance. The bytes of every organization
//! together are bounded too, by [`default_total_bytes`], of which one
//! organization holds at most half: an operation's call no longer holds
//! room in the receive budget once it is counted here, so this is what
//! bounds the memory operations waiting on an engine take.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use orcher_common::error::OrcherError;
use uuid::Uuid;

/// Operations one organization may have on an engine at once.
pub const DEFAULT_MAX_OPERATIONS: usize = 10_000;

/// Bytes of operations one organization may have on an engine at once.
pub const DEFAULT_MAX_BYTES: usize = 256 * 1024 * 1024;

/// The bytes of operations every organization together may have on an
/// engine at once, unless set: half the receive budget's memory figure
/// ([`total_from_env`](crate::grpc::receive_budget::total_from_env)).
pub fn default_total_bytes() -> usize {
    (crate::grpc::receive_budget::total_from_env() / 2).max(1)
}

/// Seconds a refused caller is told to wait before it calls again.
const RETRY_AFTER_SECS: u64 = 1;

/// The allowance of every organization on this engine.
#[derive(Debug)]
pub struct OperationAllowance {
    max_operations: usize,
    max_bytes: usize,
    max_total_bytes: usize,
    used: Mutex<HashMap<Option<Uuid>, Used>>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Used {
    operations: usize,
    bytes: usize,
}

impl Default for OperationAllowance {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_OPERATIONS, DEFAULT_MAX_BYTES)
    }
}

impl OperationAllowance {
    /// An allowance of `max_operations` operations and `max_bytes` bytes for
    /// each organization, within [`default_total_bytes`] for all of them.
    /// Each is at least 1.
    pub fn new(max_operations: usize, max_bytes: usize) -> Self {
        Self::with_total(max_operations, max_bytes, default_total_bytes())
    }

    /// [`new`](Self::new), within `max_total_bytes` for every organization
    /// together, of which one holds at most half.
    pub fn with_total(max_operations: usize, max_bytes: usize, max_total_bytes: usize) -> Self {
        let max_total_bytes = max_total_bytes.max(1);
        Self {
            max_operations: max_operations.max(1),
            max_bytes: max_bytes.max(1).min((max_total_bytes / 2).max(1)),
            max_total_bytes,
            used: Mutex::new(HashMap::new()),
        }
    }

    /// A place for an operation of `bytes` bytes of `organization_id`, or
    /// the refusal to answer its caller with when the organization is at a
    /// limit.
    pub fn take(
        self: &Arc<Self>,
        organization_id: Option<Uuid>,
        bytes: usize,
    ) -> Result<Place, OrcherError> {
        let mut used = self.used.lock().expect("allowance lock");
        let total: usize = used.values().map(|u| u.bytes).sum();
        let now = used.entry(organization_id).or_default();
        let operations_left = now.operations < self.max_operations;
        // One operation larger than the whole allowance is still let in on
        // its own, so that no call is refused for ever; the message size
        // limit bounds it.
        let bytes_left = now.bytes == 0 || now.bytes.saturating_add(bytes) <= self.max_bytes;
        let total_left = total == 0 || total.saturating_add(bytes) <= self.max_total_bytes;
        if !operations_left || !bytes_left || !total_left {
            return Err(OrcherError::RateLimit {
                message: format!(
                    "too many actor operations waiting or running for this organization \
                     (at most {} operations and {} bytes on an engine); call again later",
                    self.max_operations, self.max_bytes
                ),
                retry_after_secs: Some(RETRY_AFTER_SECS),
            });
        }
        now.operations += 1;
        now.bytes = now.bytes.saturating_add(bytes);
        Ok(Place {
            allowance: Arc::clone(self),
            organization_id,
            bytes,
        })
    }

    /// The operations and bytes `organization_id` has now.
    pub fn used(&self, organization_id: Option<Uuid>) -> (usize, usize) {
        let used = self.used.lock().expect("allowance lock");
        used.get(&organization_id)
            .map_or((0, 0), |u| (u.operations, u.bytes))
    }

    fn give_back(&self, organization_id: Option<Uuid>, bytes: usize) {
        let mut used = self.used.lock().expect("allowance lock");
        if let Some(now) = used.get_mut(&organization_id) {
            now.operations = now.operations.saturating_sub(1);
            now.bytes = now.bytes.saturating_sub(bytes);
            if now.operations == 0 {
                used.remove(&organization_id);
            }
        }
    }
}

/// One operation's place in its organization's allowance, given back when
/// dropped.
#[derive(Debug)]
pub struct Place {
    allowance: Arc<OperationAllowance>,
    organization_id: Option<Uuid>,
    bytes: usize,
}

impl Drop for Place {
    fn drop(&mut self) {
        self.allowance.give_back(self.organization_id, self.bytes);
    }
}

/// The bytes an operation is counted as: what it carries, and its names.
pub fn operation_bytes(
    payload: &[u8],
    metadata: &HashMap<String, String>,
    names: &[&str],
) -> usize {
    payload.len()
        + metadata
            .iter()
            .map(|(k, v)| k.len() + v.len())
            .sum::<usize>()
        + names.iter().map(|n| n.len()).sum::<usize>()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_organization_at_its_limit_is_refused_and_another_is_not() {
        let allowance = Arc::new(OperationAllowance::new(2, 1_000));
        let a = Some(Uuid::new_v4());
        let b = Some(Uuid::new_v4());
        let first = allowance.take(a, 10).expect("first");
        let _second = allowance.take(a, 10).expect("second");
        let refused = allowance.take(a, 10).expect_err("over the count");
        assert!(matches!(
            refused,
            OrcherError::RateLimit {
                retry_after_secs: Some(_),
                ..
            }
        ));
        let _other = allowance.take(b, 10).expect("another organization");
        drop(first);
        let _third = allowance.take(a, 10).expect("a place came back");
    }

    #[test]
    fn every_organization_together_is_bounded_and_one_holds_at_most_half() {
        let allowance = Arc::new(OperationAllowance::with_total(100, 1_000, 100));
        let (a, b, c) = (
            Some(Uuid::new_v4()),
            Some(Uuid::new_v4()),
            Some(Uuid::new_v4()),
        );
        let _a = allowance.take(a, 50).expect("half");
        allowance
            .take(a, 1)
            .expect_err("one organization holds at most half");
        let _b = allowance.take(b, 40).expect("fits");
        allowance.take(c, 20).expect_err("over the total");
        let _c = allowance.take(c, 10).expect("fits exactly");
    }

    #[test]
    fn bytes_are_limited_too() {
        let allowance = Arc::new(OperationAllowance::new(100, 100));
        let org = None;
        let _big = allowance.take(org, 80).expect("fits");
        allowance.take(org, 30).expect_err("over the bytes");
        let _small = allowance.take(org, 20).expect("fits exactly");
    }

    #[test]
    fn one_operation_larger_than_the_allowance_is_let_in_alone() {
        let allowance = Arc::new(OperationAllowance::new(100, 100));
        let huge = allowance.take(None, 500).expect("alone");
        allowance.take(None, 1).expect_err("nothing beside it");
        drop(huge);
        assert_eq!(allowance.used(None), (0, 0));
    }

    #[test]
    fn every_place_given_back_leaves_nothing_counted() {
        let allowance = Arc::new(OperationAllowance::new(10, 1_000));
        let org = Some(Uuid::new_v4());
        let places: Vec<_> = (0..10).map(|_| allowance.take(org, 7).unwrap()).collect();
        assert_eq!(allowance.used(org), (10, 70));
        drop(places);
        assert_eq!(allowance.used(org), (0, 0));
    }
}
