//! Worker stream metrics: the sessions workers hold open with the engine, how
//! they end, and the work handed back when a worker drops or resumes.
//!
//! Work pushed over a session is claimed by the same code as a poll's, so
//! it is counted in the poll and schedule-to-start metrics, whose
//! `transport` label tells the two apart ([`super::polling::Transport`]).
//! Labels are small fixed sets: no worker, session or queue names.

use metrics::{counter, describe_counter, describe_gauge, gauge};

pub mod names {
    /// Worker sessions open on this engine now.
    pub const SESSIONS_OPEN: &str = "orcher_worker_sessions_open";
    /// Worker sessions opened, by whether each resumed an earlier one
    /// (`resumed`: true or false).
    pub const SESSIONS_OPENED_TOTAL: &str = "orcher_worker_sessions_opened_total";
    /// Worker sessions ended, by `reason`: `shutdown` (the worker drained
    /// before its stream closed), `disconnected` (the stream closed or failed
    /// without a drain), `error` (the engine ended it, for a message it could
    /// not accept), `refused` (it never opened: a bad hello, or a failed
    /// registration).
    pub const SESSIONS_ENDED_TOTAL: &str = "orcher_worker_sessions_ended_total";
    /// Work handed back for another worker after a worker dropped it, by
    /// `kind`: `task` or `activation`.
    pub const WORK_HANDED_BACK_TOTAL: &str = "orcher_worker_session_work_handed_back_total";
}

/// Why a worker session ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionEnd {
    /// The worker drained before its stream closed.
    Shutdown,
    /// The stream closed or failed without a drain.
    Disconnected,
    /// The engine ended it, for a message it could not accept.
    Error,
    /// It never opened.
    Refused,
}

impl SessionEnd {
    pub fn as_str(self) -> &'static str {
        match self {
            SessionEnd::Shutdown => "shutdown",
            SessionEnd::Disconnected => "disconnected",
            SessionEnd::Error => "error",
            SessionEnd::Refused => "refused",
        }
    }
}

/// What was handed back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandedBack {
    Task,
    Activation,
}

impl HandedBack {
    pub fn as_str(self) -> &'static str {
        match self {
            HandedBack::Task => "task",
            HandedBack::Activation => "activation",
        }
    }
}

/// Register metric descriptions. Call once at startup.
pub fn describe_worker_session_metrics() {
    describe_gauge!(names::SESSIONS_OPEN, "Worker sessions open on this engine");
    describe_counter!(
        names::SESSIONS_OPENED_TOTAL,
        "Worker sessions opened, by whether each resumed an earlier one"
    );
    describe_counter!(
        names::SESSIONS_ENDED_TOTAL,
        "Worker sessions ended, by reason: shutdown, disconnected, error or refused"
    );
    describe_counter!(
        names::WORK_HANDED_BACK_TOTAL,
        "Tasks and activations handed back for another worker after a worker dropped them"
    );
}

/// A session opened.
pub fn record_session_opened(resumed: bool) {
    counter!(names::SESSIONS_OPENED_TOTAL, "resumed" => resumed.to_string()).increment(1);
    gauge!(names::SESSIONS_OPEN).increment(1.0);
}

/// A session ended. One that opened is no longer open; a refused one never
/// was.
pub fn record_session_ended(end: SessionEnd) {
    counter!(names::SESSIONS_ENDED_TOTAL, "reason" => end.as_str()).increment(1);
    if end != SessionEnd::Refused {
        gauge!(names::SESSIONS_OPEN).decrement(1.0);
    }
}

/// `count` items of `kind` handed back.
pub fn record_handed_back(kind: HandedBack, count: usize) {
    if count > 0 {
        counter!(names::WORK_HANDED_BACK_TOTAL, "kind" => kind.as_str()).increment(count as u64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::testing::Recorded;

    #[test]
    fn a_session_is_open_from_its_opening_to_its_end() {
        let recorded = Recorded::capture(|| {
            record_session_opened(false);
            record_session_opened(true);
            record_session_ended(SessionEnd::Disconnected);
            record_session_ended(SessionEnd::Refused);
        });
        assert_eq!(recorded.gauge(names::SESSIONS_OPEN), Some(1.0));
        assert_eq!(recorded.counter(names::SESSIONS_OPENED_TOTAL), 2);
        assert_eq!(
            recorded.counter_with(names::SESSIONS_OPENED_TOTAL, "resumed", "true"),
            1
        );
        assert_eq!(
            recorded.counter_with(names::SESSIONS_ENDED_TOTAL, "reason", "disconnected"),
            1
        );
        assert_eq!(
            recorded.counter_with(names::SESSIONS_ENDED_TOTAL, "reason", "refused"),
            1
        );
    }

    #[test]
    fn handed_back_work_is_counted_by_kind() {
        let recorded = Recorded::capture(|| {
            record_handed_back(HandedBack::Task, 3);
            record_handed_back(HandedBack::Activation, 2);
            record_handed_back(HandedBack::Task, 0);
        });
        assert_eq!(
            recorded.counter_with(names::WORK_HANDED_BACK_TOTAL, "kind", "task"),
            3
        );
        assert_eq!(
            recorded.counter_with(names::WORK_HANDED_BACK_TOTAL, "kind", "activation"),
            2
        );
    }
}
