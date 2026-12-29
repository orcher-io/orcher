//! How many queries and updates each organization may have waiting on this
//! engine at once.
//!
//! A query or update holds its caller's call open until a worker answers it
//! or it times out, and one relayed to the run's owner holds a stream of the
//! connection between the two engines as long. Each takes a [`Seat`] when it
//! arrives, before it is relayed or waits, and gives it back when the call
//! ends, however it ends. One that finds its organization at the limit is
//! refused at once, so one organization's unanswered questions cannot keep
//! another's off the engine.
//!
//! Questions that name no organization share one allowance.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use orcher_common::error::OrcherError;
use uuid::Uuid;

/// Queries and updates one organization may have waiting on an engine at
/// once.
pub const DEFAULT_MAX_WAITING_QUESTIONS: usize = 256;

/// Seconds a refused caller is told to wait before it asks again.
const RETRY_AFTER_SECS: u64 = 1;

/// The waiting questions of every organization on this engine.
#[derive(Debug)]
pub struct WaitingQuestions {
    max: usize,
    waiting: Mutex<HashMap<Option<Uuid>, usize>>,
}

impl Default for WaitingQuestions {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_WAITING_QUESTIONS)
    }
}

impl WaitingQuestions {
    /// At most `max` waiting questions for each organization; at least 1.
    pub fn new(max: usize) -> Self {
        Self {
            max: max.max(1),
            waiting: Mutex::new(HashMap::new()),
        }
    }

    /// A seat for one question of `organization_id`, or the refusal to
    /// answer its caller with when the organization is at the limit.
    pub fn take(self: &Arc<Self>, organization_id: Option<Uuid>) -> Result<Seat, OrcherError> {
        let mut waiting = self.waiting.lock().unwrap_or_else(|e| e.into_inner());
        let now = waiting.entry(organization_id).or_default();
        if *now >= self.max {
            return Err(OrcherError::RateLimit {
                message: format!(
                    "too many queries and updates waiting for this organization (at most {} \
                     on an engine); ask again later",
                    self.max
                ),
                retry_after_secs: Some(RETRY_AFTER_SECS),
            });
        }
        *now += 1;
        Ok(Seat {
            questions: Arc::clone(self),
            organization_id,
        })
    }

    /// How many questions `organization_id` has waiting now.
    pub fn waiting(&self, organization_id: Option<Uuid>) -> usize {
        let waiting = self.waiting.lock().unwrap_or_else(|e| e.into_inner());
        waiting.get(&organization_id).copied().unwrap_or(0)
    }

    fn give_back(&self, organization_id: Option<Uuid>) {
        let mut waiting = self.waiting.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(now) = waiting.get_mut(&organization_id) {
            *now = now.saturating_sub(1);
            if *now == 0 {
                waiting.remove(&organization_id);
            }
        }
    }
}

/// One waiting question's seat, given back when dropped.
#[derive(Debug)]
pub struct Seat {
    questions: Arc<WaitingQuestions>,
    organization_id: Option<Uuid>,
}

impl Drop for Seat {
    fn drop(&mut self) {
        self.questions.give_back(self.organization_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An organization at the limit is refused, with a time to ask again
    /// after; another organization is not; a seat given back lets the next
    /// in.
    #[test]
    fn an_organization_at_the_limit_is_refused_and_others_are_not() {
        let questions = Arc::new(WaitingQuestions::new(2));
        let ours = Some(Uuid::new_v4());
        let theirs = Some(Uuid::new_v4());
        let first = questions.take(ours).expect("first");
        let _second = questions.take(ours).expect("second");
        match questions.take(ours) {
            Err(OrcherError::RateLimit {
                retry_after_secs: Some(_),
                ..
            }) => {}
            other => panic!("a third should be refused: {other:?}"),
        }
        let _theirs = questions.take(theirs).expect("another organization");
        drop(first);
        assert_eq!(questions.waiting(ours), 1);
        let _third = questions.take(ours).expect("a seat given back");
    }
}
