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
//!
//! A question is answered from the history its activation carries, so it must
//! not go out with a history older than the updates answered before it was
//! asked. Each answered update is numbered on a clock ([`record_answered`]),
//! each question keeps the number of its run's last answered update when it
//! was asked, and an activation is given only the questions whose number is
//! no later than the clock when its history was read
//! ([`questions_for`]). The others wait for the run's next activation.
//!
//! [`record_answered`]: PendingAnswers::record_answered
//! [`questions_for`]: PendingAnswers::questions_for

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// How long a run's last answered update is remembered on its own. After
/// that it is forgotten, and the run counts as answered at the newest of the
/// forgotten numbers: a question can only wait one activation longer.
const ANSWERED_KEPT_FOR: Duration = Duration::from_secs(600);

/// How many runs' last answered updates are kept before old ones are
/// forgotten.
const ANSWERED_KEPT_RUNS: usize = 10_000;

/// A question waiting for its answer.
struct Pending<Q, A> {
    request: Q,
    /// The run's internal id, for journal writes.
    workflow_id: String,
    /// Taken by the first answer; later ones are ignored.
    answered: bool,
    /// Callers waiting on the answer. The entry goes when the last one leaves.
    waiters: usize,
    answer: Arc<watch::Sender<Option<A>>>,
    /// The number of the run's last answered update when this was asked.
    asked_after: u64,
}

/// The questions of every run waiting on this engine.
pub struct PendingAnswers<Q, A> {
    entries: DashMap<(String, String), Pending<Q, A>>,
    /// Numbers each answered update; never goes back.
    clock: AtomicU64,
    /// Each run's last answered update: its number, and when.
    answered: DashMap<String, (u64, Instant)>,
    /// The newest number forgotten from `answered`.
    forgotten: AtomicU64,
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
            clock: AtomicU64::new(0),
            answered: DashMap::new(),
            forgotten: AtomicU64::new(0),
        }
    }
}

impl<Q: Clone, A: Clone> PendingAnswers<Q, A> {
    /// Wait on `id` of the run `execution_id`, asking it unless a caller
    /// already has: `ask` makes the question and is called only then. Every
    /// call must be matched by a [`leave`](Self::leave). `asked_after` is
    /// the run's [`last_answered`](Self::last_answered) update, as the
    /// registry that holds its updates gives it.
    pub fn join(
        &self,
        execution_id: &str,
        id: &str,
        workflow_id: &str,
        asked_after: u64,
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
                    waiters: 1,
                    answer: Arc::new(answer),
                    asked_after,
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

    /// The clock now: read it before an activation's history is read, and
    /// pass it to [`questions_for`](Self::questions_for).
    pub fn now(&self) -> u64 {
        self.clock.load(Ordering::SeqCst)
    }

    /// The number of the run's last answered update, 0 for none.
    pub fn last_answered(&self, execution_id: &str) -> u64 {
        match self.answered.get(execution_id) {
            Some(answered) => answered.0,
            None => self.forgotten.load(Ordering::SeqCst),
        }
    }

    /// Number an update of the run `execution_id` as answered. Call it once
    /// the update is in the run's history and before its answer is
    /// delivered, so that a question asked after the answer is never given
    /// a history without the update.
    pub fn record_answered(&self, execution_id: &str) {
        let number = self.clock.fetch_add(1, Ordering::SeqCst) + 1;
        self.answered
            .insert(execution_id.to_string(), (number, Instant::now()));
        if self.answered.len() > ANSWERED_KEPT_RUNS {
            let forgotten = &self.forgotten;
            self.answered.retain(|_, (number, at)| {
                let keep = at.elapsed() < ANSWERED_KEPT_FOR;
                if !keep {
                    forgotten.fetch_max(*number, Ordering::SeqCst);
                }
                keep
            });
        }
    }

    /// The unanswered questions of the run `execution_id` for an activation
    /// whose history was read when the clock showed `history_read_at`, and
    /// whether any was left for a later activation because it was asked
    /// after an update that history may not have.
    pub fn questions_for(&self, execution_id: &str, history_read_at: u64) -> (Vec<Q>, bool) {
        let mut questions = Vec::new();
        let mut held_back = false;
        for entry in self.entries.iter() {
            if entry.key().0 != execution_id || entry.value().answered {
                continue;
            }
            if entry.value().asked_after > history_read_at {
                held_back = true;
            } else {
                questions.push(entry.value().request.clone());
            }
        }
        (questions, held_back)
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
        let mut a = registry.join("run-a", "approve", "wf-a", 0, || "a's question");
        let mut b = registry.join("run-b", "approve", "wf-b", 0, || "b's question");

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
        assert_eq!(
            registry.questions_for("run-a", registry.now()).0,
            vec!["a's question"]
        );
        assert!(registry.questions_for("run-b", registry.now()).0.is_empty());
    }

    #[tokio::test]
    async fn asking_again_with_the_same_id_joins_the_first() {
        let registry = Registry::default();
        let mut first = registry.join("run", "approve", "wf", 0, || "first");
        let mut second = registry.join("run", "approve", "wf", 0, || "second");
        assert_eq!(
            registry.questions_for("run", registry.now()).0,
            vec!["first"]
        );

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
        let _first = registry.join("run", "approve", "wf", 0, || "q");
        let _second = registry.join("run", "approve", "wf", 0, || "q");
        registry.leave("run", "approve");
        assert_eq!(registry.questions_for("run", registry.now()).0, vec!["q"]);
        registry.leave("run", "approve");
        assert!(registry.questions_for("run", registry.now()).0.is_empty());
        assert!(registry.answer("run", "approve").is_none());
    }

    #[tokio::test]
    async fn a_question_asked_after_an_answered_update_waits_for_a_newer_history() {
        let registry = Registry::default();
        // An activation's history is read; then an update is answered.
        let history_read_at = registry.now();
        registry.record_answered("run");
        // Asked after that answer, the question must see the update.
        let _later = registry.join("run", "count", "wf", registry.last_answered("run"), || {
            "count"
        });
        assert_eq!(
            registry.questions_for("run", history_read_at),
            (vec![], true)
        );
        // The next activation reads a history that has the update.
        assert_eq!(
            registry.questions_for("run", registry.now()),
            (vec!["count"], false)
        );
        // Another run's answers hold nothing back here.
        registry.record_answered("other");
        let _mine = registry.join(
            "mine",
            "count",
            "wf",
            registry.last_answered("mine"),
            || "mine",
        );
        assert_eq!(
            registry.questions_for("mine", history_read_at),
            (vec!["mine"], false)
        );
    }
}
