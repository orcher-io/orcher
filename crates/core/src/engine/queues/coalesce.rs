//! Commit queue-row completions that arrive together in one statement.
//!
//! The outbox and timer processors mark each row completed once its work is
//! done. Rows finished at the same time, as in a burst of starts or timers due
//! together, used to commit one by one, each waiting on its own WAL flush.
//! A [`Coalescer`] takes the ids handed to it and writes them with one
//! statement: the first caller writes its id right away, and ids handed in
//! while a write is under way go together in the next one. A lone completion
//! is written as soon as it arrives, as before.

use orcher_common::error::{OrcherError, OrcherResult};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;
use uuid::Uuid;

/// Most ids written by one statement.
const MAX_BATCH: usize = 256;

type Flush =
    dyn Fn(Vec<Uuid>) -> Pin<Box<dyn Future<Output = OrcherResult<()>> + Send>> + Send + Sync;

struct State {
    waiting: Vec<(Uuid, oneshot::Sender<Result<(), String>>)>,
    writing: bool,
}

/// Writes completions handed to it in batches; see the module docs.
pub(crate) struct Coalescer {
    state: Mutex<State>,
    flush: Box<Flush>,
    what: &'static str,
}

impl Coalescer {
    /// A coalescer that writes each batch with `flush`. `what` names the rows
    /// in errors.
    pub(crate) fn new<F, Fut>(what: &'static str, flush: F) -> Arc<Self>
    where
        F: Fn(Vec<Uuid>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = OrcherResult<()>> + Send + 'static,
    {
        Arc::new(Self {
            state: Mutex::new(State {
                waiting: Vec::new(),
                writing: false,
            }),
            flush: Box::new(move |ids| Box::pin(flush(ids))),
            what,
        })
    }

    /// Complete `id`, together with any others handed in meanwhile. Returns
    /// once the statement that wrote it has committed, or with its error.
    pub(crate) async fn complete(self: &Arc<Self>, id: Uuid) -> OrcherResult<()> {
        let (tx, rx) = oneshot::channel();
        let lead = {
            let mut state = self.state.lock().expect("coalescer state poisoned");
            state.waiting.push((id, tx));
            !std::mem::replace(&mut state.writing, true)
        };
        if lead {
            // Written by a task of its own, so a caller that stops waiting
            // does not strand the ids that joined its batch.
            let this = self.clone();
            tokio::spawn(async move { this.write_until_empty().await });
        }
        match rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(message)) => Err(OrcherError::internal(message)),
            Err(_) => Err(OrcherError::internal(format!(
                "{} completion was dropped before it was written",
                self.what
            ))),
        }
    }

    async fn write_until_empty(self: Arc<Self>) {
        loop {
            let batch: Vec<_> = {
                let mut state = self.state.lock().expect("coalescer state poisoned");
                if state.waiting.is_empty() {
                    state.writing = false;
                    return;
                }
                let n = state.waiting.len().min(MAX_BATCH);
                state.waiting.drain(..n).collect()
            };
            let ids = batch.iter().map(|(id, _)| *id).collect();
            let outcome = (self.flush)(ids).await.map_err(|e| e.to_string());
            for (_, tx) in batch {
                let _ = tx.send(outcome.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    #[tokio::test]
    async fn a_lone_completion_is_written_alone() {
        let batches = Arc::new(Mutex::new(Vec::<Vec<Uuid>>::new()));
        let seen = batches.clone();
        let c = Coalescer::new("test", move |ids| {
            let seen = seen.clone();
            async move {
                seen.lock().unwrap().push(ids);
                Ok(())
            }
        });
        let id = Uuid::new_v4();
        c.complete(id).await.unwrap();
        assert_eq!(*batches.lock().unwrap(), vec![vec![id]]);
    }

    #[tokio::test]
    async fn completions_arriving_during_a_write_share_the_next_one() {
        let release = Arc::new(Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let sizes = Arc::new(Mutex::new(Vec::new()));
        let (r, k, s) = (release.clone(), calls.clone(), sizes.clone());
        let c = Coalescer::new("test", move |ids| {
            let (r, k, s) = (r.clone(), k.clone(), s.clone());
            async move {
                s.lock().unwrap().push(ids.len());
                // Hold the first write open until the rest have queued.
                if k.fetch_add(1, Ordering::SeqCst) == 0 {
                    r.notified().await;
                }
                Ok(())
            }
        });
        let first = tokio::spawn({
            let c = c.clone();
            async move { c.complete(Uuid::new_v4()).await }
        });
        while calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let rest: Vec<_> = (0..10)
            .map(|_| {
                let c = c.clone();
                tokio::spawn(async move { c.complete(Uuid::new_v4()).await })
            })
            .collect();
        while c.state.lock().unwrap().waiting.len() < 10 {
            tokio::task::yield_now().await;
        }
        release.notify_one();
        first.await.unwrap().unwrap();
        for r in rest {
            r.await.unwrap().unwrap();
        }
        assert_eq!(*sizes.lock().unwrap(), vec![1, 10]);
    }

    #[tokio::test]
    async fn every_caller_of_a_failed_write_gets_its_error() {
        let c = Coalescer::new("test", |_ids| async {
            Err(OrcherError::internal("disk on fire"))
        });
        let err = c.complete(Uuid::new_v4()).await.unwrap_err();
        assert!(err.to_string().contains("disk on fire"));
        // And the coalescer is not left stuck: a later completion is written.
        assert!(c.complete(Uuid::new_v4()).await.is_err());
    }
}
