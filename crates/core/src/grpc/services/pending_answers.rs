//! Questions put to a running workflow and waiting for its worker's answer.
//!
//! A query or update named to a run is held here until a worker answers it.
//! The engine attaches it to the run's next activation, and the answer is
//! taken back from the completion of that activation or from
//! `RespondQueryTask` / `RespondUpdateTask`.
//!
//! An entry is keyed by the run's execution id and the question's id, and an
//! answer is accepted only for a run the answering caller was shown to act for:
//! the run of an admitted completion, or the run an activation token names and
//! the caller may reach. Keyed by the question's id alone, an answer reached
//! any run whose question had that id, and an update's id is the client's to
//! choose.
//!
//! Callers that ask the same run with the same id share one entry and one
//! answer: an update id is the client's idempotency key, so asking again while
//! the first is waiting joins it instead of replacing it.

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use std::sync::Arc;
use tokio::sync::watch;

/// A question waiting for its answer.
struct Pending<Q, A> {
    request: Q,
    /// The run's internal id, for journal writes.
    workflow_id: String,
    /// Taken by the first answer; later ones are ignored.
    answered: bool,
    /// The activation of the run this engine last handed out with it, by
    /// number.
    carried_in: Option<i64>,
    /// Callers waiting on the answer. The entry goes when the last one leaves.
    waiters: usize,
    answer: Arc<watch::Sender<Option<A>>>,
}

/// The questions of every run waiting on this engine.
pub struct PendingAnswers<Q, A> {
    entries: DashMap<(String, String), Pending<Q, A>>,
}

/// The right to deliver one question's answer, held by the first answer for it.
pub struct Answering<Q, A> {
    /// The question being answered.
    pub request: Q,
    /// The run's internal id.
    pub workflow_id: String,
    answer: Arc<watch::Sender<Option<A>>>,
}

impl<Q, A> Answering<Q, A> {
    /// Hand the answer to every caller waiting for it.
    pub fn deliver(self, answer: A) {
        self.answer.send_replace(Some(answer));
    }
}

impl<Q: Clone, A: Clone> Default for PendingAnswers<Q, A> {
    fn default() -> Self {
        Self {
            entries: DashMap::new(),
        }
    }
}

impl<Q: Clone, A: Clone> PendingAnswers<Q, A> {
    /// Wait on `id` of the run `execution_id`, asking it unless a caller
    /// already has: `ask` makes the question and is called only then. Every
    /// call must be matched by a [`leave`](Self::leave).
    pub fn join(
        &self,
        execution_id: &str,
        id: &str,
        workflow_id: &str,
        ask: impl FnOnce() -> Q,
    ) -> watch::Receiver<Option<A>> {
        match self
            .entries
            .entry((execution_id.to_string(), id.to_string()))
        {
            Entry::Occupied(mut entry) => {
                let pending = entry.get_mut();
                pending.waiters += 1;
                pending.answer.subscribe()
            }
            Entry::Vacant(entry) => {
                let (answer, receiver) = watch::channel(None);
                entry.insert(Pending {
                    request: ask(),
                    workflow_id: workflow_id.to_string(),
                    answered: false,
                    carried_in: None,
                    waiters: 1,
                    answer: Arc::new(answer),
                });
                receiver
            }
        }
    }

    /// Stop waiting on `id` of the run `execution_id`.
    pub fn leave(&self, execution_id: &str, id: &str) {
        if let Entry::Occupied(mut entry) = self
            .entries
            .entry((execution_id.to_string(), id.to_string()))
        {
            let pending = entry.get_mut();
            pending.waiters = pending.waiters.saturating_sub(1);
            if pending.waiters == 0 {
                entry.remove();
            }
        }
    }

    /// The unanswered questions of the run `execution_id`, for its activation.
    pub fn questions_for(&self, execution_id: &str) -> Vec<Q> {
        self.entries
            .iter()
            .filter(|entry| entry.key().0 == execution_id && !entry.value().answered)
            .map(|entry| entry.value().request.clone())
            .collect()
    }

    /// [`questions_for`](Self::questions_for), for activation `activation`
    /// of the run, which this engine hands out: each is recorded as carried
    /// in it.
    pub fn carry(&self, execution_id: &str, activation: i64) -> Vec<Q> {
        self.entries
            .iter_mut()
            .filter(|entry| entry.key().0 == execution_id && !entry.value().answered)
            .map(|mut entry| {
                entry.value_mut().carried_in = Some(activation);
                entry.value().request.clone()
            })
            .collect()
    }

    /// Whether the run `execution_id` has a question waiting that its
    /// activation `activation`, just completed, did not carry: none carried
    /// it, or another did. With clustering on, another engine's sweep may
    /// hand out the run's activation without the questions waiting here, and
    /// an activation that carried one may be handed back unrun or lost; this
    /// engine must then ask for another. `None`, for a completion that names
    /// no activation, counts only a question none carried.
    pub fn has_uncarried(&self, execution_id: &str, activation: Option<i64>) -> bool {
        self.entries.iter().any(|entry| {
            let pending = entry.value();
            entry.key().0 == execution_id
                && !pending.answered
                && match (pending.carried_in, activation) {
                    (None, _) => true,
                    (Some(carried), Some(completed)) => carried != completed,
                    (Some(_), None) => false,
                }
        })
    }

    /// Take the right to answer `id` of the run `execution_id`. `None` when
    /// that run has no such question waiting, or it has been answered.
    pub fn answer(&self, execution_id: &str, id: &str) -> Option<Answering<Q, A>> {
        let mut pending = self
            .entries
            .get_mut(&(execution_id.to_string(), id.to_string()))?;
        if pending.answered {
            return None;
        }
        pending.answered = true;
        Some(Answering {
            request: pending.request.clone(),
            workflow_id: pending.workflow_id.clone(),
            answer: pending.answer.clone(),
        })
    }
}

/// Wait for the answer, for at most `timeout`. `None` when none came.
pub async fn wait_for_answer<A: Clone>(
    receiver: &mut watch::Receiver<Option<A>>,
    timeout: std::time::Duration,
) -> Option<A> {
    match tokio::time::timeout(timeout, receiver.wait_for(Option::is_some)).await {
        Ok(Ok(answer)) => answer.clone(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    type Registry = PendingAnswers<&'static str, &'static str>;

    #[tokio::test]
    async fn an_answer_reaches_only_the_run_it_is_for() {
        let registry = Registry::default();
        let mut a = registry.join("run-a", "approve", "wf-a", || "a's question");
        let mut b = registry.join("run-b", "approve", "wf-b", || "b's question");

        assert!(registry.answer("run-c", "approve").is_none());
        registry
            .answer("run-b", "approve")
            .expect("b's question")
            .deliver("b's answer");

        assert_eq!(
            wait_for_answer(&mut b, Duration::from_secs(1)).await,
            Some("b's answer")
        );
        assert_eq!(
            wait_for_answer(&mut a, Duration::from_millis(50)).await,
            None
        );
        assert_eq!(registry.questions_for("run-a"), vec!["a's question"]);
        assert!(registry.questions_for("run-b").is_empty());
    }

    #[tokio::test]
    async fn asking_again_with_the_same_id_joins_the_first() {
        let registry = Registry::default();
        let mut first = registry.join("run", "approve", "wf", || "first");
        let mut second = registry.join("run", "approve", "wf", || "second");
        assert_eq!(registry.questions_for("run"), vec!["first"]);

        let answering = registry.answer("run", "approve").expect("waiting");
        assert!(registry.answer("run", "approve").is_none(), "answered once");
        answering.deliver("yes");

        assert_eq!(
            wait_for_answer(&mut first, Duration::from_secs(1)).await,
            Some("yes")
        );
        assert_eq!(
            wait_for_answer(&mut second, Duration::from_secs(1)).await,
            Some("yes")
        );
    }

    #[tokio::test]
    async fn the_question_goes_when_its_last_caller_leaves() {
        let registry = Registry::default();
        let _first = registry.join("run", "approve", "wf", || "q");
        let _second = registry.join("run", "approve", "wf", || "q");
        registry.leave("run", "approve");
        assert_eq!(registry.questions_for("run"), vec!["q"]);
        registry.leave("run", "approve");
        assert!(registry.questions_for("run").is_empty());
        assert!(registry.answer("run", "approve").is_none());
    }
}

#[cfg(test)]
mod carried_tests {
    use super::*;

    /// A question the completed activation did not carry is told apart from
    /// one it did, and from one answered.
    #[test]
    fn a_question_the_completed_activation_did_not_carry_is_told_apart() {
        let pending: PendingAnswers<String, String> = PendingAnswers::default();
        let _waiting = pending.join("run", "q1", "wf", || "q1".to_string());
        assert!(pending.has_uncarried("run", Some(1)));
        assert!(pending.has_uncarried("run", None));
        assert_eq!(pending.questions_for("run"), vec!["q1".to_string()]);
        assert!(
            pending.has_uncarried("run", Some(1)),
            "looking is not carrying"
        );
        assert_eq!(pending.carry("run", 1), vec!["q1".to_string()]);
        assert!(!pending.has_uncarried("run", Some(1)));
        assert!(!pending.has_uncarried("run", None));
        // Activation 1 handed back unrun, and 2 handed out elsewhere.
        assert!(
            pending.has_uncarried("run", Some(2)),
            "carried by another activation"
        );
        let _later = pending.join("run", "q2", "wf", || "q2".to_string());
        assert!(
            pending.has_uncarried("run", Some(1)),
            "asked after the activation"
        );
        pending
            .answer("run", "q2")
            .expect("q2 waits")
            .deliver("a".to_string());
        assert!(!pending.has_uncarried("run", Some(1)), "answered");
        assert!(!pending.has_uncarried("another run", Some(1)));
    }
}
