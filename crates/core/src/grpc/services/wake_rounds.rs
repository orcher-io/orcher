//! Wake-ups of one execution, run one round at a time.
//!
//! Every task completion that leaves a workflow ready to continue wakes it:
//! one `UPDATE` of the workflow's row that releases its claim, or records the
//! wake-up for the activation still out. When a fan-out's tasks finish
//! together, each of those updates waits on the same row lock, held in turn
//! by each of the others and by the activation being applied. The waits, not
//! the statements, were most of a fan-out's run.
//!
//! A wake-up reads the row as it is when it runs, so one that starts after
//! another was asked for covers it. Here the first wake-up of an execution
//! starts a round on a task of its own. Those asked for while it runs share
//! one more round, started once it ends. Each caller returns once a round
//! that started after it asked has ended, as it did when it ran its own.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;

struct Rounds {
    /// The number of the latest round started.
    started: u64,
    /// Whether a wake-up was asked for after `started` began.
    again: bool,
    /// The number of the latest round ended.
    ended: watch::Sender<u64>,
}

/// The executions with a round running, keyed by execution id.
#[derive(Default, Clone)]
pub(crate) struct WakeRounds {
    running: Arc<Mutex<HashMap<String, Rounds>>>,
}

impl WakeRounds {
    /// Run `wake` for `key` in a round that starts after this call, sharing
    /// it with every other call for `key` made before it starts, and return
    /// once it has ended.
    pub async fn wake<F, Fut>(&self, key: &str, wake: F)
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let (target, mut ended) = {
            let mut running = self.running.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(rounds) = running.get_mut(key) {
                // The running round may have read the row already: this
                // wake-up needs the next one.
                rounds.again = true;
                (rounds.started + 1, rounds.ended.subscribe())
            } else {
                let (ended, rx) = watch::channel(0);
                running.insert(
                    key.to_string(),
                    Rounds {
                        started: 1,
                        again: false,
                        ended,
                    },
                );
                tokio::spawn(run(self.running.clone(), key.to_string(), wake));
                (1, rx)
            }
        };
        // Closed only once the rounds are over, the last of them covering
        // this call: there is nothing more to wait for.
        let _ = ended.wait_for(|n| *n >= target).await;
    }

    /// Executions with a round running.
    #[cfg(test)]
    pub fn running(&self) -> usize {
        self.running.lock().unwrap_or_else(|p| p.into_inner()).len()
    }
}

async fn run<F, Fut>(running: Arc<Mutex<HashMap<String, Rounds>>>, key: String, wake: F)
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    // Should a round panic, the entry goes, so later wake-ups start afresh
    // instead of waiting on rounds that will never run, and those waiting
    // are let go.
    struct Leave {
        running: Arc<Mutex<HashMap<String, Rounds>>>,
        key: String,
    }
    impl Drop for Leave {
        fn drop(&mut self) {
            self.running
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&self.key);
        }
    }
    let _leave = Leave {
        running: running.clone(),
        key: key.clone(),
    };
    let mut round = 1;
    loop {
        wake().await;
        let mut map = running.lock().unwrap_or_else(|p| p.into_inner());
        let Some(rounds) = map.get_mut(&key) else {
            return;
        };
        rounds.ended.send_replace(round);
        if !rounds.again {
            map.remove(&key);
            return;
        }
        rounds.again = false;
        rounds.started += 1;
        round = rounds.started;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn wake_ups_asked_for_together_share_rounds_and_each_is_covered() {
        let rounds = WakeRounds::default();
        let ran = Arc::new(AtomicUsize::new(0));
        let asked = Arc::new(AtomicUsize::new(0));
        // Each round records how many wake-ups had been asked for when it
        // started; every caller must return only after a round that started
        // after it asked.
        let seen_at_start = Arc::new(Mutex::new(Vec::<usize>::new()));
        let mut calls = Vec::new();
        for _ in 0..50 {
            let rounds = rounds.clone();
            let ran = ran.clone();
            let asked = asked.clone();
            let seen = seen_at_start.clone();
            let check = seen_at_start.clone();
            calls.push(tokio::spawn(async move {
                let me = asked.fetch_add(1, Ordering::SeqCst) + 1;
                rounds
                    .wake("run", move || {
                        let ran = ran.clone();
                        let asked = asked.clone();
                        let seen = seen.clone();
                        async move {
                            seen.lock().unwrap().push(asked.load(Ordering::SeqCst));
                            tokio::time::sleep(Duration::from_millis(5)).await;
                            ran.fetch_add(1, Ordering::SeqCst);
                        }
                    })
                    .await;
                // Some round that started once this call had asked has ended.
                let seen = check.lock().unwrap().clone();
                assert!(
                    seen.iter().any(|&n| n >= me),
                    "call {me} returned before a round that covers it: {seen:?}"
                );
            }));
        }
        for call in calls {
            call.await.unwrap();
        }
        let ran = ran.load(Ordering::SeqCst);
        assert!((1..50).contains(&ran), "50 wake-ups ran {ran} rounds");
        assert_eq!(rounds.running(), 0, "no round is left running");
    }

    #[tokio::test]
    async fn a_wake_up_after_the_rounds_end_runs_a_round_of_its_own() {
        let rounds = WakeRounds::default();
        let ran = Arc::new(AtomicUsize::new(0));
        for expected in 1..=3 {
            let ran2 = ran.clone();
            rounds
                .wake("run", move || {
                    let ran = ran2.clone();
                    async move {
                        ran.fetch_add(1, Ordering::SeqCst);
                    }
                })
                .await;
            assert_eq!(ran.load(Ordering::SeqCst), expected);
        }
        assert_eq!(rounds.running(), 0);
    }

    #[tokio::test]
    async fn a_round_that_panics_lets_its_callers_go_and_the_next_starts_afresh() {
        let rounds = WakeRounds::default();
        rounds
            .wake("run", || async { panic!("the wake-up failed") })
            .await;
        assert_eq!(rounds.running(), 0);
        let ran = Arc::new(AtomicUsize::new(0));
        let ran2 = ran.clone();
        rounds
            .wake("run", move || {
                let ran = ran2.clone();
                async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                }
            })
            .await;
        assert_eq!(ran.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn executions_wake_independently() {
        let rounds = WakeRounds::default();
        let ran = Arc::new(AtomicUsize::new(0));
        let mut calls = Vec::new();
        for i in 0..10 {
            let rounds = rounds.clone();
            let ran = ran.clone();
            calls.push(tokio::spawn(async move {
                rounds
                    .wake(&format!("run-{i}"), move || {
                        let ran = ran.clone();
                        async move {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                            ran.fetch_add(1, Ordering::SeqCst);
                        }
                    })
                    .await;
            }));
        }
        for call in calls {
            call.await.unwrap();
        }
        assert_eq!(ran.load(Ordering::SeqCst), 10);
    }
}
