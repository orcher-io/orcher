//! Cancellations pushed to the sessions running the tasks they stop.
//!
//! A polling worker learns that a task it runs has been asked to stop from
//! its next heartbeat's answer. A session is told at once instead: every task
//! a session pushes is watched here until the worker reports it, and when its
//! workflow's cancellation stops it, the session is sent `CancelRequested`.
//!
//! The watch is one per engine, whatever the number of sessions: every
//! `interval` while anything is watched, one statement per database asks
//! which of the watched task attempts a cancellation has stopped, the same
//! judgement a heartbeat's answer makes. So a cancellation reaches the
//! worker within about `interval` of being recorded, on whichever engine.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
use tokio::sync::{mpsc, Notify};
use tracing::debug;

/// How often the watch looks while anything is watched, unless woken sooner.
pub const DEFAULT_INTERVAL: Duration = Duration::from_secs(1);

/// Which watched attempts a cancellation has stopped, by index.
#[async_trait::async_trait]
pub(crate) trait StoppedTasks: Send + Sync + 'static {
    /// Each attempt as its raw task token and its run's routing id.
    async fn stopped(&self, attempts: &[(String, String)]) -> Vec<usize>;
}

#[async_trait::async_trait]
impl StoppedTasks for TaskExecutionRepository {
    async fn stopped(&self, attempts: &[(String, String)]) -> Vec<usize> {
        self.stopped_by_cancellation_among(attempts)
            .await
            .unwrap_or_else(|e| {
                debug!(error = %e, "cancel watch: could not read stopped tasks; trying again");
                Vec::new()
            })
    }
}

struct Watched {
    attempt: (String, String),
    token: Vec<u8>,
    to: mpsc::UnboundedSender<Vec<u8>>,
}

/// The engine's watch over the tasks its sessions run.
pub struct CancelWatch {
    tasks: Arc<dyn StoppedTasks>,
    interval: Duration,
    watched: Mutex<HashMap<u64, Watched>>,
    next_id: AtomicU64,
    running: AtomicBool,
    wake: Notify,
}

/// A task being watched; dropping it ends the watch.
pub struct Watching {
    watch: Weak<CancelWatch>,
    id: u64,
}

impl Drop for Watching {
    fn drop(&mut self) {
        if let Some(watch) = self.watch.upgrade() {
            watch.watched.lock().expect("watch lock").remove(&self.id);
        }
    }
}

impl CancelWatch {
    /// A watch reading task state from `tasks`.
    pub fn new(tasks: Arc<TaskExecutionRepository>) -> Arc<Self> {
        Self::with(tasks, DEFAULT_INTERVAL)
    }

    pub(crate) fn with(tasks: Arc<dyn StoppedTasks>, interval: Duration) -> Arc<Self> {
        Arc::new(Self {
            tasks,
            interval,
            watched: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            running: AtomicBool::new(false),
            wake: Notify::new(),
        })
    }

    /// Watch the task the token names until the returned guard is dropped,
    /// sending the token to `to` once, when a cancellation stops it. `None`
    /// for a token that names no task this engine can read.
    pub fn watch(
        self: &Arc<Self>,
        token: &[u8],
        to: mpsc::UnboundedSender<Vec<u8>>,
    ) -> Option<Watching> {
        let decoded = crate::grpc::task_token::decode(token).ok()?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let first = {
            let mut watched = self.watched.lock().expect("watch lock");
            let first = watched.is_empty();
            watched.insert(
                id,
                Watched {
                    attempt: (decoded.raw, decoded.workflow_id),
                    token: token.to_vec(),
                    to,
                },
            );
            first
        };
        if !self.running.swap(true, Ordering::AcqRel) {
            tokio::spawn(Arc::clone(self).run());
        }
        // Only a watch with nothing to look at is woken: one already looking
        // takes the new task in at its next look, within `interval`. Woken
        // for every task, it read the whole watch once for each task pushed,
        // dozens of times a second under load, instead of once a second.
        if first {
            self.wake.notify_one();
        }
        Some(Watching {
            watch: Arc::downgrade(self),
            id,
        })
    }

    async fn run(self: Arc<Self>) {
        loop {
            let snapshot: Vec<(u64, (String, String))> = self
                .watched
                .lock()
                .expect("watch lock")
                .iter()
                .map(|(id, w)| (*id, w.attempt.clone()))
                .collect();
            if snapshot.is_empty() {
                self.wake.notified().await;
                continue;
            }
            let attempts: Vec<_> = snapshot.iter().map(|(_, a)| a.clone()).collect();
            for index in self.tasks.stopped(&attempts).await {
                let id = snapshot[index].0;
                if let Some(watched) = self.watched.lock().expect("watch lock").remove(&id) {
                    let _ = watched.to.send(watched.token);
                }
            }
            tokio::select! {
                () = tokio::time::sleep(self.interval) => {}
                () = self.wake.notified() => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[derive(Default)]
    struct Stopped(Mutex<Vec<String>>, AtomicU64);

    #[async_trait::async_trait]
    impl StoppedTasks for Stopped {
        async fn stopped(&self, attempts: &[(String, String)]) -> Vec<usize> {
            self.1.fetch_add(1, Ordering::Relaxed);
            let stopped = self.0.lock().unwrap();
            attempts
                .iter()
                .enumerate()
                .filter(|(_, (raw, _))| {
                    let task_id = crate::grpc::task_token::decode(raw.as_bytes())
                        .map(|t| t.task_id)
                        .unwrap_or_default();
                    stopped.contains(&task_id)
                })
                .map(|(i, _)| i)
                .collect()
        }
    }

    fn token(task_id: &str) -> Vec<u8> {
        crate::grpc::task_token::encode(&crate::grpc::task_token::NewTaskToken {
            workflow_id: &Uuid::new_v4().to_string(),
            execution_id: "exec",
            task_id,
            attempt: 1,
            started_at_ms: 0,
            organization_id: None,
        })
        .into_bytes()
    }

    /// A watched task a cancellation stops is sent once; the others are not.
    #[tokio::test]
    async fn a_stopped_task_is_sent_once() {
        let stopped = Arc::new(Stopped::default());
        let watch = CancelWatch::with(stopped.clone(), Duration::from_millis(10));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let charge = token("charge");
        let _a = watch.watch(&charge, tx.clone()).expect("watched");
        let _b = watch.watch(&token("ship"), tx).expect("watched");
        stopped.0.lock().unwrap().push("charge".into());
        let sent = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("in time");
        assert_eq!(sent, Some(charge));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err(), "sent twice, or the other task too");
    }

    /// A watch that was dropped sends nothing.
    #[tokio::test]
    async fn a_dropped_watch_sends_nothing() {
        let stopped = Arc::new(Stopped::default());
        let watch = CancelWatch::with(stopped.clone(), Duration::from_millis(10));
        let (tx, mut rx) = mpsc::unbounded_channel();
        drop(watch.watch(&token("charge"), tx).expect("watched"));
        stopped.0.lock().unwrap().push("charge".into());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err());
    }

    /// Tasks pushed one after another while the watch looks are taken in at
    /// its next look: the watch looks about once an interval, not once for
    /// each task.
    #[tokio::test]
    async fn tasks_pushed_meanwhile_wait_for_the_next_look() {
        let stopped = Arc::new(Stopped::default());
        let watch = CancelWatch::with(stopped.clone(), Duration::from_millis(200));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let tokens: Vec<Vec<u8>> = (0..50).map(|i| token(&format!("task-{i}"))).collect();
        let mut watching = Vec::new();
        for token in &tokens {
            watching.push(watch.watch(token, tx.clone()).expect("watched"));
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let looks = stopped.1.load(Ordering::Relaxed);
        assert!(
            looks <= 2,
            "looked {looks} times for 50 tasks within one interval"
        );
        // The last of them is still seen, at the next look.
        stopped.0.lock().unwrap().push("task-49".into());
        let sent = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("in time");
        assert_eq!(sent.as_ref(), tokens.last());
    }
}
