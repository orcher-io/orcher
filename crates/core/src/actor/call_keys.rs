//! Actor calls made with an idempotency key run once.
//!
//! The engine that admits a keyed call records it (V143) before the call
//! is queued. A repeat with the key, on any engine, finds the record: while
//! the first call runs it waits for it, and once it has ended it gets the
//! first call's answer, the worker's result or its handler's error, as the
//! first caller got it. A call whose outcome is not known, because the
//! engine or the worker running it was lost, is refused when repeated,
//! since it may have run in part. A call that never reached a worker
//! leaves no record, so a repeat runs it.
//!
//! A running record never expires. It is ended when its call ends, or, if
//! that cannot be written, by the engine that admitted it, which ends as
//! unknown each of its running records it no longer holds: at start, those
//! of its earlier starts, and then once a minute. A repeat waiting on a
//! call whose engine has left the cluster ends it as unknown itself.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orcher_common::OrcherResult;
use orcher_storage::repositories::domains::actor::{
    ActorCallKeyRepository, CallKey, CallKeyRow, CallKeyState, Claimed, StoredAnswer,
};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tracing::warn;
use uuid::Uuid;

/// How long an ended keyed call's answer is kept for repeats, by default.
pub const DEFAULT_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);

/// The longest idempotency key accepted, in bytes.
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 256;

/// How many expired records one statement of a sweep deletes at most.
const SWEEP_BATCH: i64 = 1_000;

/// How often a repeat looks again at a call that is still running, at
/// first and at most.
const WAIT_FIRST: Duration = Duration::from_millis(50);
const WAIT_MOST: Duration = Duration::from_millis(500);

/// The engines that are alive now, by node id.
pub type LiveNodes = Arc<dyn Fn() -> Vec<String> + Send + Sync>;

/// Why an idempotency key is refused, if it is.
pub fn key_refusal(key: &str) -> Option<String> {
    if key.len() > MAX_IDEMPOTENCY_KEY_BYTES {
        Some(format!(
            "idempotency keys are at most {MAX_IDEMPOTENCY_KEY_BYTES} bytes"
        ))
    } else if key.contains('\0') {
        Some("an idempotency key may not contain a NUL character".to_string())
    } else {
        None
    }
}

/// What a keyed call asks for, as a repeat must ask for it too: the
/// operation's name and its payload.
pub fn request_hash(operation: &str, payload: &[u8]) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update((operation.len() as u64).to_be_bytes());
    hash.update(operation.as_bytes());
    hash.update(payload);
    hash.finalize().to_vec()
}

/// The keyed calls of this engine, and their answers.
pub struct CallKeys {
    repository: ActorCallKeyRepository,
    window: Duration,
    node: String,
    /// This start of the engine, told apart from others under its node id.
    start: String,
    live: LiveNodes,
    /// The operations of the running keyed calls this start holds.
    held: Mutex<HashSet<String>>,
}

impl std::fmt::Debug for CallKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallKeys")
            .field("window", &self.window)
            .field("node", &self.node)
            .field("start", &self.start)
            .finish()
    }
}

/// What [`CallKeys::claim`] found.
#[derive(Debug)]
pub enum Claim {
    /// The key is this call's: it runs, and its answer is kept.
    New(KeyedCall),
    /// A call that asked for the same has the key: see [`CallKeys::wait`].
    Same(CallKeyRow),
    /// A call that asked for something else has the key.
    Different,
}

/// What [`CallKeys::wait`] ended with.
#[derive(Debug, PartialEq, Eq)]
pub enum Waited {
    /// The call ended with this answer, under this execution id.
    Answered(StoredAnswer, String),
    /// Whether the call ran is not known.
    Unknown,
    /// The call never reached a worker, and let the key go: a repeat may
    /// claim it again.
    Released,
    /// The call still runs.
    TimedOut,
}

impl CallKeys {
    /// Keyed calls kept on `pool`, the primary database, by the engine
    /// `node`; `live` names the engines alive now.
    pub fn new(pool: PgPool, node: impl Into<String>, live: LiveNodes) -> Self {
        Self {
            repository: ActorCallKeyRepository::new(pool),
            window: DEFAULT_WINDOW,
            node: node.into(),
            start: Uuid::new_v4().to_string(),
            live,
            held: Mutex::new(HashSet::new()),
        }
    }

    /// Keep answers for `window` after their call ended.
    pub fn with_window(mut self, window: Duration) -> Self {
        self.window = window;
        self
    }

    fn window_secs(&self) -> f64 {
        self.window.as_secs_f64()
    }

    /// Claim `key` for the call `operation_id`, which asks for
    /// `request_hash`, before it is queued.
    ///
    /// Claimed on a task of its own, which only is waited for here: a
    /// caller that hangs up meanwhile leaves a claim nobody receives, which
    /// lets the key go as it is dropped.
    pub async fn claim(
        self: &Arc<Self>,
        key: CallKey,
        request_hash: &[u8],
        operation_id: &str,
        execution_id: &str,
    ) -> OrcherResult<Claim> {
        let keys = self.clone();
        let (hash, operation_id, execution_id) = (
            request_hash.to_vec(),
            operation_id.to_string(),
            execution_id.to_string(),
        );
        tokio::spawn(async move {
            keys.claim_here(key, &hash, &operation_id, &execution_id)
                .await
        })
        .await
        .unwrap_or_else(|e| {
            Err(orcher_common::error::OrcherError::internal(format!(
                "the claim of an actor call's idempotency key ended early: {e}"
            )))
        })
    }

    async fn claim_here(
        self: &Arc<Self>,
        key: CallKey,
        request_hash: &[u8],
        operation_id: &str,
        execution_id: &str,
    ) -> OrcherResult<Claim> {
        // Held before it is recorded, so that it is never taken for one
        // whose end could not be written.
        self.hold(operation_id);
        let claimed = self
            .repository
            .claim(
                &key,
                request_hash,
                operation_id,
                execution_id,
                &self.node,
                &self.start,
            )
            .await;
        let claimed = match claimed {
            Ok(Claimed::New) => {
                return Ok(Claim::New(KeyedCall {
                    keys: self.clone(),
                    key,
                    operation_id: operation_id.to_string(),
                    offered: false,
                    ended: false,
                }))
            }
            Ok(Claimed::Existing(row)) => *row,
            Err(e) => {
                // It may have been recorded all the same.
                release(self, &key, operation_id).await;
                self.let_go(operation_id);
                return Err(e);
            }
        };
        self.let_go(operation_id);
        Ok(if claimed.request_hash == request_hash {
            Claim::Same(claimed)
        } else {
            Claim::Different
        })
    }

    fn hold(&self, operation_id: &str) {
        self.held
            .lock()
            .expect("held keyed calls")
            .insert(operation_id.to_string());
    }

    fn let_go(&self, operation_id: &str) {
        self.held
            .lock()
            .expect("held keyed calls")
            .remove(operation_id);
    }

    /// Wait, for at most `wait`, for the call `row` describes, which has
    /// `key`, to end. A call whose engine is no longer alive has ended with
    /// an unknown outcome.
    pub async fn wait(&self, key: &CallKey, mut row: CallKeyRow, wait: Duration) -> Waited {
        let until = tokio::time::Instant::now() + wait;
        let mut pause = WAIT_FIRST;
        loop {
            match row.state {
                CallKeyState::Answered => {
                    return match row.answer {
                        Some(answer) => Waited::Answered(answer, row.execution_id),
                        None => Waited::Unknown,
                    }
                }
                CallKeyState::Unknown => return Waited::Unknown,
                CallKeyState::Running => {}
            }
            if !self.is_alive(&row) {
                // Nothing will answer it: the engine waiting for its answer
                // is gone, and so is what it knew.
                match self
                    .repository
                    .mark_unknown(key, &row.operation_id, self.window_secs())
                    .await
                {
                    Ok(_) => {}
                    Err(e) => warn!(error = %e, "Could not record a lost actor call as unknown"),
                }
                return Waited::Unknown;
            }
            let now = tokio::time::Instant::now();
            if now >= until {
                return Waited::TimedOut;
            }
            tokio::time::sleep(pause.min(until - now)).await;
            pause = (pause * 2).min(WAIT_MOST);
            row = match self.repository.read(key).await {
                Ok(Some(next)) if next.operation_id == row.operation_id => next,
                // Let go, or taken over by another call since.
                Ok(_) => return Waited::Released,
                Err(e) => {
                    warn!(error = %e, "Could not read an actor call's idempotency key");
                    row
                }
            };
        }
    }

    /// Whether the engine that admitted the call `row` describes still
    /// holds it, as far as this one can tell. One admitted by an earlier
    /// start of this engine is not; one admitted by another engine is, as
    /// long as that engine is a live member: it ends those of its earlier
    /// starts when it starts.
    fn is_alive(&self, row: &CallKeyRow) -> bool {
        if row.admitted_by == self.node {
            return row.admitted_start == self.start;
        }
        (self.live)().contains(&row.admitted_by)
    }

    /// End as unknown each running call this engine admitted and no longer
    /// holds: those of its earlier starts, and those whose end could not be
    /// written. Called at start, before calls are served, and then often.
    /// Returns how many.
    pub async fn settle(&self) -> OrcherResult<u64> {
        let held: Vec<String> = self
            .held
            .lock()
            .expect("held keyed calls")
            .iter()
            .cloned()
            .collect();
        self.repository
            .settle(&self.node, &self.start, &held, self.window_secs())
            .await
    }

    /// Delete every expired record, a batch at a time. Returns how many.
    pub async fn sweep(&self) -> OrcherResult<u64> {
        let mut deleted = 0;
        loop {
            let batch = self.repository.sweep(SWEEP_BATCH).await?;
            deleted += batch;
            if batch < SWEEP_BATCH as u64 {
                return Ok(deleted);
            }
        }
    }
}

/// A keyed call admitted here, whose record is to be ended with its
/// outcome. Dropped with none, it lets the key go if the call was never
/// offered to a worker, and is ended as unknown if it was.
pub struct KeyedCall {
    keys: Arc<CallKeys>,
    key: CallKey,
    operation_id: String,
    offered: bool,
    ended: bool,
}

impl std::fmt::Debug for KeyedCall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyedCall")
            .field("operation_id", &self.operation_id)
            .finish()
    }
}

impl KeyedCall {
    /// The operation the call is admitted as.
    pub fn operation_id(&self) -> &str {
        &self.operation_id
    }

    /// The call is about to be offered to workers: from now on it may run.
    pub fn offered(&mut self) {
        self.offered = true;
    }

    /// The call ended with `answer`: keep it for repeats.
    pub async fn answered(mut self, answer: StoredAnswer) {
        self.ended = true;
        let keys = self.keys.clone();
        let kept = keys
            .repository
            .answer(&self.key, &self.operation_id, &answer, keys.window_secs())
            .await;
        if let Err(e) = kept {
            warn!(
                operation_id = %self.operation_id,
                error = %e,
                "Could not keep a keyed actor call's answer; a repeat is refused as unknown"
            );
            self.record_unknown().await;
        }
        keys.let_go(&self.operation_id);
    }

    /// The call may have run, in part or whole, and its answer is lost.
    pub async fn unknown(mut self) {
        self.ended = true;
        self.record_unknown().await;
        self.keys.let_go(&self.operation_id);
    }

    /// The call never reached a worker: let the key go now, so that a
    /// repeat made at once runs.
    pub async fn not_run(mut self) {
        self.ended = true;
        release(&self.keys, &self.key, &self.operation_id).await;
        self.keys.let_go(&self.operation_id);
    }

    async fn record_unknown(&self) {
        let keys = &self.keys;
        if let Err(e) = keys
            .repository
            .mark_unknown(&self.key, &self.operation_id, keys.window_secs())
            .await
        {
            warn!(
                operation_id = %self.operation_id,
                error = %e,
                "Could not record a keyed actor call as unknown"
            );
        }
    }
}

impl Drop for KeyedCall {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        let keys = self.keys.clone();
        let key = self.key.clone();
        let operation_id = std::mem::take(&mut self.operation_id);
        let offered = self.offered;
        // With no runtime left, the engine is stopping: its next start ends
        // the record as unknown.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        runtime.spawn(async move {
            if offered {
                if let Err(e) = keys
                    .repository
                    .mark_unknown(&key, &operation_id, keys.window_secs())
                    .await
                {
                    warn!(
                        operation_id,
                        error = %e,
                        "Could not record a keyed actor call as unknown"
                    );
                }
            } else {
                release(&keys, &key, &operation_id).await;
            }
            keys.let_go(&operation_id);
        });
    }
}

async fn release(keys: &CallKeys, key: &CallKey, operation_id: &str) {
    if let Err(e) = keys.repository.release(key, operation_id).await {
        warn!(
            operation_id,
            error = %e,
            "Could not let go of a keyed actor call that never ran"
        );
    }
}
