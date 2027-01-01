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
//! asked. Each run's last answered update is kept by its journal entry
//! ([`record_answered`]), each question keeps that entry as it was when the
//! question was asked, and an activation is given only the questions whose
//! entry its history reaches ([`questions_for`]). The others wait for the
//! run's next activation.
//!
//! [`record_answered`]: PendingAnswers::record_answered
//! [`questions_for`]: PendingAnswers::questions_for

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

pub use orcher_storage::repositories::domains::workflow_execution::{
    question_id_is_usable, ANSWER_KIND_QUERY, ANSWER_KIND_UPDATE, MAX_QUESTION_ID_BYTES,
};

/// How long a run's last answered update is remembered here. Every
/// activation claimed since has that update in its history, and the journal
/// keeps it for questions asked later.
const ANSWERED_KEPT_FOR: Duration = Duration::from_secs(600);

/// How often old entries are swept from the runs' last answered updates.
const ANSWERED_SWEEP_EVERY: Duration = Duration::from_secs(30);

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
    /// Whether an activation this engine handed out carried it, recorded with
    /// the run ([`recorded`](PendingAnswers::recorded)), once or more: its
    /// worker may answer it with a later activation, whichever engine hands
    /// that out.
    carried_once: bool,
    /// How many times it went out recorded as carried: a check of what
    /// became of it, begun before the last of them, is of an earlier carry.
    carries: u64,
    /// Callers waiting on the answer. The entry goes when the last one leaves.
    waiters: usize,
    /// A caller has stepped out of it ([`step_out`](PendingAnswers::step_out))
    /// to ask it elsewhere: no activation carries it from then on, so the
    /// callers left step out too.
    leaving: bool,
    answer: Arc<watch::Sender<Option<A>>>,
    /// The journal entry of the run's last answered update when this was
    /// asked: the activation that carries it must reach that entry.
    asked_after: i64,
    /// Asked under an id the run may know already, and not yet looked up
    /// ([`join_to_look_up`](PendingAnswers::join_to_look_up)): it goes out
    /// with no activation, asks for none and does not move, until the
    /// lookup tells whether it is new.
    looking_up: bool,
}

/// The questions of every run waiting on this engine.
pub struct PendingAnswers<Q, A> {
    entries: DashMap<(String, String), Pending<Q, A>>,
    /// Each run's last answered update: its journal entry, and when.
    answered: DashMap<String, (i64, Instant)>,
    /// When `answered` was last swept.
    swept: std::sync::Mutex<Instant>,
}

/// A question an earlier activation carried; see
/// [`PendingAnswers::carried_before`].
pub struct CarriedBefore {
    /// The question's id.
    pub id: String,
    /// The activation that carried it.
    pub activation: i64,
    /// The run's internal id.
    pub workflow_id: String,
}

/// One caller's wait on a question; see [`PendingAnswers::leaving`].
pub struct Leaving<'r, Q: Clone, A: Clone> {
    registry: &'r PendingAnswers<Q, A>,
    execution_id: String,
    id: String,
    /// Whether the caller is counted in, so leaving counts it out.
    joined: bool,
}

impl<Q: Clone, A: Clone> Leaving<'_, Q, A> {
    /// The caller's question was taken back
    /// ([`PendingAnswers::take_back`]): it no longer counts here, and a
    /// question of the same id asked here since is another caller's.
    pub fn taken_back(&mut self) {
        self.joined = false;
    }

    /// The caller has joined the question again.
    pub fn joined_again(&mut self) {
        self.joined = true;
    }
}

impl<Q: Clone, A: Clone> Drop for Leaving<'_, Q, A> {
    fn drop(&mut self) {
        if self.joined {
            self.registry.leave(&self.execution_id, &self.id);
        }
    }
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
            answered: DashMap::new(),
            swept: std::sync::Mutex::new(Instant::now()),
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
        asked_after: i64,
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
                    carried_once: false,
                    carries: 0,
                    waiters: 1,
                    leaving: false,
                    answer: Arc::new(answer),
                    asked_after,
                    looking_up: false,
                });
                receiver
            }
        }
    }

    /// [`join`](Self::join), for a question asked under an id its run may
    /// know already: a new entry is held as being looked up, and so is one
    /// still being looked up for an earlier caller. `true` with the receiver
    /// when this caller must look it up, then end that with
    /// [`answer`](Self::answer), [`carried_elsewhere`](Self::carried_elsewhere)
    /// or [`looked_up`](Self::looked_up). Joined before the lookup, a caller
    /// cannot miss the answer of an earlier one: answered and gone before
    /// this joins, it is in the journal the lookup reads; answered after, it
    /// reaches this entry.
    pub fn join_to_look_up(
        &self,
        execution_id: &str,
        id: &str,
        workflow_id: &str,
        asked_after: i64,
        ask: impl FnOnce() -> Q,
    ) -> (watch::Receiver<Option<A>>, bool) {
        match self
            .entries
            .entry((execution_id.to_string(), id.to_string()))
        {
            Entry::Occupied(mut entry) => {
                let pending = entry.get_mut();
                pending.waiters += 1;
                let look_up = pending.looking_up && !pending.answered;
                (pending.answer.subscribe(), look_up)
            }
            Entry::Vacant(entry) => {
                let (answer, receiver) = watch::channel(None);
                entry.insert(Pending {
                    request: ask(),
                    workflow_id: workflow_id.to_string(),
                    answered: false,
                    carried_in: None,
                    carried_once: false,
                    carries: 0,
                    waiters: 1,
                    leaving: false,
                    answer: Arc::new(answer),
                    asked_after,
                    looking_up: true,
                });
                (receiver, true)
            }
        }
    }

    /// `id` of the run `execution_id` was looked up and is new to the run:
    /// it goes out as any question does.
    pub fn looked_up(&self, execution_id: &str, id: &str) {
        if let Some(mut pending) = self
            .entries
            .get_mut(&(execution_id.to_string(), id.to_string()))
        {
            pending.looking_up = false;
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

    /// What calls [`leave`](Self::leave) for one [`join`](Self::join) when
    /// it is dropped: take it right after joining, so the caller is counted
    /// out however its wait ends, by an answer, a timeout, an error, or its
    /// caller going away and the handler being dropped mid-wait. A question
    /// whose every caller has gone is forgotten.
    pub fn leaving(&self, execution_id: &str, id: &str) -> Leaving<'_, Q, A> {
        Leaving {
            registry: self,
            execution_id: execution_id.to_string(),
            id: id.to_string(),
            joined: true,
        }
    }

    /// The journal entry of the run's last answered update, 0 for none.
    pub fn last_answered(&self, execution_id: &str) -> i64 {
        self.answered
            .get(execution_id)
            .map_or(0, |answered| answered.0)
    }

    /// Keep `entry`, the journal entry that records an update of the run
    /// `execution_id` as answered. Call it once that entry is written and
    /// before the answer is delivered, so that a question asked after the
    /// answer is never given a history without the update.
    pub fn record_answered(&self, execution_id: &str, entry: i64) {
        self.answered
            .entry(execution_id.to_string())
            .and_modify(|answered| *answered = (answered.0.max(entry), Instant::now()))
            .or_insert((entry, Instant::now()));
        // At most one sweep every so often, however many runs are kept.
        let due = match self.swept.try_lock() {
            Ok(mut swept) if swept.elapsed() >= ANSWERED_SWEEP_EVERY => {
                *swept = Instant::now();
                true
            }
            _ => false,
        };
        if due {
            self.answered
                .retain(|_, (_, at)| at.elapsed() < ANSWERED_KEPT_FOR);
        }
    }

    /// The unanswered questions of the run `execution_id` for an activation
    /// whose history reaches journal entry `history_reaches`, and whether
    /// any was left for a later activation because it was asked after an
    /// update that history does not have.
    pub fn questions_for(&self, execution_id: &str, history_reaches: i64) -> (Vec<Q>, bool) {
        let mut questions = Vec::new();
        let mut held_back = false;
        for entry in self.entries.iter() {
            if entry.key().0 != execution_id || entry.value().answered || entry.value().looking_up {
                continue;
            }
            if entry.value().asked_after > history_reaches {
                held_back = true;
            } else {
                questions.push(entry.value().request.clone());
            }
        }
        (questions, held_back)
    }

    /// [`questions_for`](Self::questions_for), for activation `activation`
    /// of the run, which this engine hands out: each question it carries is
    /// recorded as carried in it. One held back is not, so the activation's
    /// completion asks for another that can carry it.
    pub fn carry(
        &self,
        execution_id: &str,
        history_reaches: i64,
        activation: i64,
    ) -> (Vec<Q>, bool) {
        self.carry_except(execution_id, history_reaches, activation, &[])
    }

    /// [`carry`](Self::carry), leaving out the questions `except` names.
    pub fn carry_except(
        &self,
        execution_id: &str,
        history_reaches: i64,
        activation: i64,
        except: &[String],
    ) -> (Vec<Q>, bool) {
        let mut questions = Vec::new();
        let mut held_back = false;
        for mut entry in self.entries.iter_mut() {
            if entry.key().0 != execution_id
                || entry.value().answered
                || entry.value().looking_up
                || entry.value().leaving
                || except.contains(&entry.key().1)
            {
                continue;
            }
            if entry.value().asked_after > history_reaches {
                held_back = true;
            } else {
                entry.value_mut().carried_in = Some(activation);
                questions.push(entry.value().request.clone());
            }
        }
        (questions, held_back)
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
                && !pending.looking_up
                && match (pending.carried_in, activation) {
                    (None, _) => true,
                    (Some(carried), Some(completed)) => carried != completed,
                    (Some(_), None) => false,
                }
        })
    }

    /// Count the questions of the run `execution_id` that activation
    /// `activation` carried as carried by none, now that the activation is
    /// over and no answer from it to them is kept or journaled anywhere (see
    /// `update_dispatch::update_carried_elsewhere`). Unanswered, they go out
    /// with a later activation, or move to the run's owner; answered
    /// meanwhile, they keep their answer.
    /// `true` when any was.
    pub fn uncarry(&self, execution_id: &str, activation: i64) -> bool {
        let mut any = false;
        for mut entry in self.entries.iter_mut() {
            if entry.key().0 == execution_id
                && !entry.value().answered
                && entry.value().carried_in == Some(activation)
            {
                entry.value_mut().carried_in = None;
                any = true;
            }
        }
        any
    }

    /// Count `id` of the run `execution_id` as carried by none, if activation
    /// `activation` carried it: it could not be recorded as carried, so the
    /// activation goes out without it.
    pub fn uncarry_one(&self, execution_id: &str, id: &str, activation: i64) {
        if let Some(mut pending) = self
            .entries
            .get_mut(&(execution_id.to_string(), id.to_string()))
        {
            if !pending.answered && pending.carried_in == Some(activation) {
                pending.carried_in = None;
            }
        }
    }

    /// The question `id` of the run `execution_id`, while it waits here
    /// unanswered.
    pub fn waiting(&self, execution_id: &str, id: &str) -> Option<Q> {
        self.entries
            .get(&(execution_id.to_string(), id.to_string()))
            .filter(|pending| !pending.answered)
            .map(|pending| pending.request.clone())
    }

    /// The questions of the run `execution_id` waiting here unanswered that
    /// an activation before `activation` carried, with that activation: about
    /// to go out again, in `activation`.
    pub fn carried_before(&self, execution_id: &str, activation: i64) -> Vec<CarriedBefore> {
        self.entries
            .iter()
            .filter(|entry| {
                let pending = entry.value();
                entry.key().0 == execution_id
                    && !pending.answered
                    && pending
                        .carried_in
                        .is_some_and(|carried| carried < activation)
            })
            .filter_map(|entry| {
                Some(CarriedBefore {
                    id: entry.key().1.clone(),
                    activation: entry.value().carried_in?,
                    workflow_id: entry.value().workflow_id.clone(),
                })
            })
            .collect()
    }

    /// The questions of the run `execution_id` waiting here unanswered that
    /// an activation carried once and none carries now, by id and the run's
    /// internal id: a worker may have answered one with an activation another
    /// engine handed out.
    pub fn carried_once(&self, execution_id: &str) -> Vec<(String, String)> {
        self.entries
            .iter()
            .filter(|entry| {
                let pending = entry.value();
                entry.key().0 == execution_id
                    && !pending.answered
                    && pending.carried_once
                    && pending.carried_in.is_none()
            })
            .map(|entry| (entry.key().1.clone(), entry.value().workflow_id.clone()))
            .collect()
    }

    /// Whether `id` of the run `execution_id` waits here unanswered, carried
    /// once by an activation and by none now; see
    /// [`carried_once`](Self::carried_once).
    pub fn waits_carried_once(&self, execution_id: &str, id: &str) -> bool {
        self.entries
            .get(&(execution_id.to_string(), id.to_string()))
            .is_some_and(|pending| {
                !pending.answered && pending.carried_once && pending.carried_in.is_none()
            })
    }

    /// The activation that carries `id` of the run `execution_id`, while it
    /// waits here unanswered.
    pub fn carried_in(&self, execution_id: &str, id: &str) -> Option<i64> {
        self.entries
            .get(&(execution_id.to_string(), id.to_string()))
            .filter(|pending| !pending.answered)
            .and_then(|pending| pending.carried_in)
    }

    /// Whether `id` of the run `execution_id` waits here, unanswered, with no
    /// activation carrying it.
    pub fn waits_uncarried(&self, execution_id: &str, id: &str) -> bool {
        self.entries
            .get(&(execution_id.to_string(), id.to_string()))
            .is_some_and(|pending| {
                !pending.answered && !pending.looking_up && pending.carried_in.is_none()
            })
    }

    /// Stop waiting on `id` of the run `execution_id` here, so that its one
    /// caller can ask it on the engine that owns the run now. Only a question
    /// no activation has carried and none has answered can move: no worker
    /// has it, so it cannot be answered twice. With other callers joined,
    /// it stays, and its answer comes back here. `true` when it was taken:
    /// the caller must not [`leave`](Self::leave) it after that.
    pub fn take_back(&self, execution_id: &str, id: &str) -> bool {
        match self
            .entries
            .entry((execution_id.to_string(), id.to_string()))
        {
            Entry::Occupied(entry)
                if !entry.get().answered
                    && !entry.get().looking_up
                    && entry.get().carried_in.is_none()
                    && entry.get().waiters == 1 =>
            {
                entry.remove();
                true
            }
            _ => false,
        }
    }

    /// Count one caller of `id` of the run `execution_id` out, so that it
    /// can ask it elsewhere, while this engine hands out no more activations
    /// (it is stopping): with none carrying it now and none having carried
    /// it, none will, so no worker has it, and each of its callers may go,
    /// whatever the others do. The last to go takes it; until then no
    /// activation carries it, a poll that began before the stop included, so
    /// that it cannot reach a worker here while a caller asks it elsewhere.
    /// `true` when the caller was counted out: it must not
    /// [`leave`](Self::leave) it after.
    pub fn step_out(&self, execution_id: &str, id: &str) -> bool {
        match self
            .entries
            .entry((execution_id.to_string(), id.to_string()))
        {
            Entry::Occupied(mut entry)
                if !entry.get().answered
                    && !entry.get().looking_up
                    && entry.get().carried_in.is_none()
                    && !entry.get().carried_once =>
            {
                let pending = entry.get_mut();
                pending.waiters = pending.waiters.saturating_sub(1);
                pending.leaving = true;
                if pending.waiters == 0 {
                    entry.remove();
                }
                true
            }
            _ => false,
        }
    }

    /// Whether `id` of the run `execution_id` is held here at all, answered
    /// or not: a caller that asks it again joins it, and is answered with
    /// its answer if it has one.
    pub fn holds(&self, execution_id: &str, id: &str) -> bool {
        self.entries
            .contains_key(&(execution_id.to_string(), id.to_string()))
    }

    /// `id` of the run `execution_id` goes out recorded with the run as
    /// carried: see [`carried_once`](Self::carried_once).
    pub fn recorded(&self, execution_id: &str, id: &str) {
        if let Some(mut pending) = self
            .entries
            .get_mut(&(execution_id.to_string(), id.to_string()))
        {
            pending.carried_once = true;
            pending.carries += 1;
        }
    }

    /// `id` of the run `execution_id`, just asked here again, is recorded
    /// with the run as carried by an activation, `activation` when one
    /// carries it still (see `carried_update`): an earlier caller asked it,
    /// here or on another engine, and its worker may have it. It waits for
    /// that activation's answer rather than going out with another, and it
    /// does not move.
    pub fn carried_elsewhere(&self, execution_id: &str, id: &str, activation: Option<i64>) {
        if let Some(mut pending) = self
            .entries
            .get_mut(&(execution_id.to_string(), id.to_string()))
        {
            pending.looking_up = false;
            if pending.answered {
                return;
            }
            pending.carried_once = true;
            pending.carries += 1;
            if pending.carried_in.is_none() {
                pending.carried_in = activation;
            }
        }
    }

    /// How many times `id` of the run `execution_id` went out recorded as
    /// carried, for [`forget_carried`](Self::forget_carried); 0 when it
    /// does not wait here.
    pub fn carries(&self, execution_id: &str, id: &str) -> u64 {
        self.entries
            .get(&(execution_id.to_string(), id.to_string()))
            .map_or(0, |pending| pending.carries)
    }

    /// Forget that an activation carried `id` of the run `execution_id`:
    /// every one that did was handed back unrun, so no worker may run it.
    /// `seen` is what [`carries`](Self::carries) said before that was found
    /// out: if it went out again since, the finding is of an earlier carry,
    /// and the later one is not forgotten.
    pub fn forget_carried(&self, execution_id: &str, id: &str, seen: u64) {
        if let Some(mut pending) = self
            .entries
            .get_mut(&(execution_id.to_string(), id.to_string()))
        {
            if pending.carries == seen {
                pending.carried_once = false;
            }
        }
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

    #[test]
    fn a_question_a_caller_stepped_out_of_goes_out_with_no_activation() {
        let registry = Registry::default();
        let _a = registry.join("run", "u", "wf", 0, || "update");
        let _b = registry.join("run", "u", "wf", 0, || "update");
        assert!(registry.step_out("run", "u"));
        assert!(
            registry.carry("run", i64::MAX, 7).0.is_empty(),
            "went out after a caller was told it had not"
        );
        assert!(registry.step_out("run", "u"), "the other steps out too");
        assert!(!registry.holds("run", "u"));
    }

    #[test]
    fn an_answered_question_still_held_is_held() {
        let registry = Registry::default();
        let _a = registry.join("run", "u", "wf", 0, || "update");
        registry.answer("run", "u").unwrap().deliver("done");
        assert!(registry.waiting("run", "u").is_none());
        assert!(
            registry.holds("run", "u"),
            "asked again, it would be refused"
        );
    }

    #[test]
    fn each_caller_steps_out_of_a_question_no_activation_had() {
        let registry = Registry::default();
        let _a = registry.join("run", "q", "wf", 0, || "question");
        let _b = registry.join("run", "q", "wf", 0, || "question");
        assert!(!registry.take_back("run", "q"), "two callers");
        assert!(registry.step_out("run", "q"));
        assert!(registry.waiting("run", "q").is_some(), "one caller left");
        assert!(registry.step_out("run", "q"));
        assert!(registry.waiting("run", "q").is_none(), "the last took it");

        let _c = registry.join("run", "u", "wf", 0, || "update");
        registry.carry("run", i64::MAX, 7);
        registry.recorded("run", "u");
        assert!(!registry.step_out("run", "u"), "carried now");
        registry.uncarry("run", 7);
        assert!(
            !registry.step_out("run", "u"),
            "carried once: a worker may run it"
        );
    }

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
            registry.questions_for("run-a", i64::MAX).0,
            vec!["a's question"]
        );
        assert!(registry.questions_for("run-b", i64::MAX).0.is_empty());
    }

    #[tokio::test]
    async fn asking_again_with_the_same_id_joins_the_first() {
        let registry = Registry::default();
        let mut first = registry.join("run", "approve", "wf", 0, || "first");
        let mut second = registry.join("run", "approve", "wf", 0, || "second");
        assert_eq!(registry.questions_for("run", i64::MAX).0, vec!["first"]);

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
        assert_eq!(registry.questions_for("run", i64::MAX).0, vec!["q"]);
        registry.leave("run", "approve");
        assert!(registry.questions_for("run", i64::MAX).0.is_empty());
        assert!(registry.answer("run", "approve").is_none());
    }

    /// A caller that goes away mid-wait is counted out when its handler is
    /// dropped; the question is forgotten once every caller has gone.
    #[tokio::test]
    async fn a_question_is_forgotten_when_its_callers_hang_up() {
        let registry = Registry::default();
        let waiter = |registry: &'static Registry| async move {
            let mut answer = registry.join("run", "approve", "wf", 0, || "q");
            let _leaving = registry.leaving("run", "approve");
            let _ = answer.changed().await;
        };
        let registry: &'static Registry = Box::leak(Box::new(registry));
        let first = tokio::spawn(waiter(registry));
        let second = tokio::spawn(waiter(registry));
        tokio::task::yield_now().await;
        while registry.questions_for("run", i64::MAX).0.is_empty() {
            tokio::task::yield_now().await;
        }
        first.abort();
        let _ = first.await;
        assert_eq!(
            registry.questions_for("run", i64::MAX).0.len(),
            1,
            "the other caller still waits"
        );
        second.abort();
        let _ = second.await;
        assert!(
            registry.questions_for("run", i64::MAX).0.is_empty(),
            "nobody waits on it any more"
        );
    }

    #[tokio::test]
    async fn a_question_asked_after_an_answered_update_waits_for_a_history_with_it() {
        let registry = Registry::default();
        // An update is answered, recorded at entry 7 of the run's journal.
        registry.record_answered("run", 7);
        // Asked after that answer, the question must see the update.
        let _later = registry.join("run", "count", "wf", registry.last_answered("run"), || {
            "count"
        });
        // A history read before entry 7 was written does not get it.
        assert_eq!(registry.questions_for("run", 6), (vec![], true));
        // One that reaches entry 7 does.
        assert_eq!(registry.questions_for("run", 7), (vec!["count"], false));
        // An older answer recorded late does not move the run back.
        registry.record_answered("run", 5);
        assert_eq!(registry.last_answered("run"), 7);
        // Another run's answers hold nothing back here.
        let _mine = registry.join(
            "mine",
            "count",
            "wf",
            registry.last_answered("mine"),
            || "mine",
        );
        assert_eq!(registry.questions_for("mine", 0), (vec!["mine"], false));
    }
}

#[cfg(test)]
mod carried_tests {
    use super::*;

    /// A question moves to the run's new owner only while no activation has
    /// carried it, nobody answered it, and no other caller waits on it here.
    #[test]
    fn only_an_uncarried_question_with_one_caller_is_taken_back() {
        let pending: PendingAnswers<String, String> = PendingAnswers::default();
        let _q = pending.join("run", "q", "wf", 0, || "q".to_string());
        assert!(pending.waits_uncarried("run", "q"));
        assert!(pending.take_back("run", "q"));
        assert!(!pending.waits_uncarried("run", "q"));
        assert!(pending.questions_for("run", i64::MAX).0.is_empty());
        assert!(!pending.take_back("run", "q"), "gone");

        let _carried = pending.join("run", "c", "wf", 0, || "c".to_string());
        pending.carry("run", i64::MAX, 1);
        assert!(!pending.take_back("run", "c"), "a worker has it");
        // Its activation handed back unrun on another engine: free to move.
        assert!(!pending.uncarry("run", 2), "another activation");
        assert!(pending.uncarry("run", 1));
        assert!(pending.take_back("run", "c"));

        let _first = pending.join("run", "j", "wf", 0, || "j".to_string());
        let _second = pending.join("run", "j", "wf", 0, || "j".to_string());
        assert!(!pending.take_back("run", "j"), "another caller waits");

        let _answered = pending.join("other", "a", "wf", 0, || "a".to_string());
        let answering = pending.answer("other", "a").expect("waits");
        assert!(!pending.take_back("other", "a"), "answered");
        answering.deliver("x".to_string());
    }

    /// A question joined to be looked up goes out with no activation, asks
    /// for none and does not move until the lookup ends; a caller joining it
    /// meanwhile looks it up too, and one joining after does not.
    #[test]
    fn a_question_being_looked_up_stays_out_until_it_is() {
        let pending: PendingAnswers<String, String> = PendingAnswers::default();
        let (_first, look_up) = pending.join_to_look_up("run", "u", "wf", 0, || "u".to_string());
        assert!(look_up, "new: looked up");
        let (_second, look_up) = pending.join_to_look_up("run", "u", "wf", 0, || "u".to_string());
        assert!(look_up, "still being looked up");
        assert!(pending.questions_for("run", i64::MAX).0.is_empty());
        assert!(
            pending.carry("run", i64::MAX, 1).0.is_empty(),
            "not carried"
        );
        assert!(
            !pending.has_uncarried("run", None),
            "asks for no activation"
        );
        assert!(!pending.waits_uncarried("run", "u"));
        pending.leave("run", "u");
        assert!(!pending.take_back("run", "u"), "does not move");

        pending.looked_up("run", "u");
        let (_third, look_up) = pending.join_to_look_up("run", "u", "wf", 0, || "u".to_string());
        assert!(!look_up, "looked up already");
        assert_eq!(pending.carry("run", i64::MAX, 2).0, vec!["u".to_string()]);

        // Found carried by an activation out now: it waits for that one.
        let (_c, _) = pending.join_to_look_up("run", "c", "wf", 0, || "c".to_string());
        pending.carried_elsewhere("run", "c", Some(3));
        assert_eq!(pending.carried_in("run", "c"), Some(3));
        assert!(!pending.take_back("run", "c"));
    }

    /// A question carried once is told apart until that is forgotten.
    #[test]
    fn a_question_carried_once_is_told_apart_until_forgotten() {
        let pending: PendingAnswers<String, String> = PendingAnswers::default();
        let _r = pending.join("run", "r", "wf", 0, || "r".to_string());
        assert!(!pending.waits_carried_once("run", "r"));
        pending.carry("run", i64::MAX, 1);
        assert!(pending.uncarry("run", 1));
        assert!(!pending.waits_carried_once("run", "r"), "not recorded");
        pending.carry("run", i64::MAX, 2);
        pending.recorded("run", "r");
        assert!(!pending.waits_carried_once("run", "r"), "carried now");
        assert!(pending.uncarry("run", 2));
        assert!(pending.waits_carried_once("run", "r"));
        let seen = pending.carries("run", "r");
        pending.forget_carried("run", "r", seen);
        assert!(!pending.waits_carried_once("run", "r"));
        assert!(pending.waits_uncarried("run", "r"));
    }

    /// A finding that every activation carrying a question was handed back,
    /// made before it went out again, does not forget the later carry: its
    /// worker may run it.
    #[test]
    fn a_later_carry_is_not_forgotten_by_an_earlier_finding() {
        let pending: PendingAnswers<String, String> = PendingAnswers::default();
        let _r = pending.join("run", "r", "wf", 0, || "r".to_string());
        pending.carry("run", i64::MAX, 1);
        pending.recorded("run", "r");
        assert!(pending.uncarry("run", 1));
        // A check begins, and finds the first carry handed back...
        let seen = pending.carries("run", "r");
        // ...while a poll here sends it out again, and that completes.
        pending.carry("run", i64::MAX, 2);
        pending.recorded("run", "r");
        assert!(pending.uncarry("run", 2));
        pending.forget_carried("run", "r", seen);
        assert!(
            pending.waits_carried_once("run", "r"),
            "the second carry is not forgotten"
        );
        pending.forget_carried("run", "r", pending.carries("run", "r"));
        assert!(!pending.waits_carried_once("run", "r"));
    }

    /// A question the completed activation did not carry is told apart from
    /// one it did, and from one answered.
    #[test]
    fn a_question_the_completed_activation_did_not_carry_is_told_apart() {
        let pending: PendingAnswers<String, String> = PendingAnswers::default();
        let _waiting = pending.join("run", "q1", "wf", 0, || "q1".to_string());
        assert!(pending.has_uncarried("run", Some(1)));
        assert!(pending.has_uncarried("run", None));
        assert_eq!(
            pending.questions_for("run", i64::MAX).0,
            vec!["q1".to_string()]
        );
        assert!(
            pending.has_uncarried("run", Some(1)),
            "looking is not carrying"
        );
        assert_eq!(
            pending.carry("run", i64::MAX, 1),
            (vec!["q1".to_string()], false)
        );
        assert!(!pending.has_uncarried("run", Some(1)));
        assert!(!pending.has_uncarried("run", None));
        // Activation 1 handed back unrun, and 2 handed out elsewhere.
        assert!(
            pending.has_uncarried("run", Some(2)),
            "carried by another activation"
        );
        let _later = pending.join("run", "q2", "wf", 0, || "q2".to_string());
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

    /// A question held back for a history that has the update before it is
    /// not carried, so the activation's completion asks for another.
    #[test]
    fn a_held_back_question_is_not_carried() {
        let pending: PendingAnswers<String, String> = PendingAnswers::default();
        pending.record_answered("run", 7);
        let _waiting = pending.join("run", "q", "wf", pending.last_answered("run"), || {
            "q".to_string()
        });
        assert_eq!(pending.carry("run", 6, 1), (vec![], true));
        assert!(
            pending.has_uncarried("run", Some(1)),
            "held back, not carried"
        );
        assert_eq!(pending.carry("run", 7, 2), (vec!["q".to_string()], false));
        assert!(!pending.has_uncarried("run", Some(2)));
    }
}
