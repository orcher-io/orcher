//! Run streams: the limits on what a task appends, and how a read that found
//! nothing new waits for a chunk.
//!
//! An append notifies [`RUN_STREAM_CHANNEL`] on commit, from whichever engine
//! took it, with the run and stream it grew. Each engine follows that channel
//! on every database it uses, and wakes the reads waiting on that stream. A
//! read also looks again on its own every [`LOOK_AGAIN_EVERY`], which is how
//! it learns that the run ended, and covers a notification lost while the
//! channel reconnected.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use orcher_storage::repositories::domains::workflow_execution::RUN_STREAM_CHANNEL;
use sqlx::PgPool;
use tokio::sync::Notify;
use tracing::warn;

use super::payload_limits::MIB;

/// The stream an empty name means.
pub const DEFAULT_STREAM: &str = "default";

/// The longest stream name, in bytes.
pub const MAX_STREAM_NAME_BYTES: usize = 256;

/// The largest chunk, encoded, in bytes. A stream is for output as it is
/// written, in many small pieces; a large value belongs in the run's result.
pub const MAX_CHUNK_BYTES: usize = MIB;

/// The most chunks one append may carry.
pub const MAX_APPENDS_PER_CALL: usize = 1000;

/// How many chunks a read returns when it does not say.
pub const DEFAULT_READ_CHUNKS: u32 = 100;

/// The most chunks one read returns.
pub const MAX_READ_CHUNKS: u32 = 1000;

/// How many bytes of chunks one read returns at most, beyond its first
/// chunk. Half the receive limit of a client that states none, so an answer
/// always reaches it.
pub const MAX_READ_BYTES: usize = 2 * MIB;

/// The longest a read waits for a chunk.
pub const MAX_READ_WAIT: Duration = Duration::from_secs(300);

/// How often a waiting read looks again without being woken.
pub const LOOK_AGAIN_EVERY: Duration = Duration::from_secs(2);

/// The stream `name` means: [`DEFAULT_STREAM`] for an empty one.
pub fn stream_name(name: &str) -> &str {
    if name.is_empty() {
        DEFAULT_STREAM
    } else {
        name
    }
}

/// One chunk of an append, checked against the limits.
#[derive(Debug, Clone)]
pub struct CheckedAppend {
    /// The stream it goes to, named: never empty.
    pub stream: String,
    /// The writer's sequence for it.
    pub sequence: i64,
    /// The encoded chunk.
    pub payload: Vec<u8>,
}

/// Check `appends` against the limits on a call, a stream name and a chunk,
/// and name each one's stream. Any chunk over a limit refuses the whole call.
#[allow(clippy::result_large_err)]
pub fn check_appends(
    appends: Vec<orcher_proto::orcher::v1::RunStreamAppend>,
) -> Result<Vec<CheckedAppend>, tonic::Status> {
    use orcher_proto::prost::Message;
    use tonic::Status;
    if appends.len() > MAX_APPENDS_PER_CALL {
        return Err(Status::invalid_argument(format!(
            "An append carries at most {MAX_APPENDS_PER_CALL} chunks; this one carried {}",
            appends.len()
        )));
    }
    let mut checked = Vec::with_capacity(appends.len());
    for (i, append) in appends.into_iter().enumerate() {
        if append.stream.len() > MAX_STREAM_NAME_BYTES {
            return Err(Status::invalid_argument(format!(
                "Chunk {i}: stream names are at most {MAX_STREAM_NAME_BYTES} bytes"
            )));
        }
        let sequence = i64::try_from(append.sequence)
            .map_err(|_| Status::invalid_argument(format!("Chunk {i}: sequence is too large")))?;
        let payload = append.data.unwrap_or_default().encode_to_vec();
        if payload.len() > MAX_CHUNK_BYTES {
            return Err(Status::invalid_argument(format!(
                "Chunk {i} is {} bytes; a stream chunk is at most {MAX_CHUNK_BYTES} bytes. \
                 Send large output as the result, or split it into smaller chunks",
                payload.len()
            )));
        }
        checked.push(CheckedAppend {
            stream: stream_name(&append.stream).to_string(),
            sequence,
            payload,
        });
    }
    Ok(checked)
}

type Key = (String, String);

/// The reads waiting on a stream, woken when it grows or is sealed.
///
/// Run streams notify [`RUN_STREAM_CHANNEL`] with `<execution_id>\n<stream>`;
/// actor streams notify their own channel with `<stream key>\n`, and their
/// reads wait on the stream key with an empty stream name.
#[derive(Clone)]
pub struct RunStreamWaiters {
    channel: &'static str,
    waiting: Arc<Mutex<HashMap<Key, Arc<Notify>>>>,
    following: Arc<OnceLock<()>>,
}

impl Default for RunStreamWaiters {
    fn default() -> Self {
        Self::on_channel(RUN_STREAM_CHANNEL)
    }
}

impl RunStreamWaiters {
    /// Waiters woken by notifications on `channel`.
    pub fn on_channel(channel: &'static str) -> Self {
        Self {
            channel,
            waiting: Arc::default(),
            following: Arc::default(),
        }
    }

    /// Start following this waiters' channel on `pools`, the first time
    /// only. Each pool's channel is followed until the process ends.
    pub fn follow(&self, pools: impl FnOnce() -> Vec<PgPool>) {
        self.following.get_or_init(|| {
            for pool in pools() {
                tokio::spawn(follow_channel(pool, self.clone()));
            }
        });
    }

    /// Wait on `stream` of `execution_id` until the returned guard is
    /// dropped.
    pub fn wait_on(&self, execution_id: &str, stream: &str) -> Waiting {
        let key = (execution_id.to_string(), stream.to_string());
        let notify = self
            .waiting
            .lock()
            .expect("run stream waiters lock")
            .entry(key.clone())
            .or_default()
            .clone();
        Waiting {
            waiters: self.clone(),
            key,
            notify,
        }
    }

    fn wake(&self, execution_id: &str, stream: &str) {
        let key = (execution_id.to_string(), stream.to_string());
        if let Some(notify) = self
            .waiting
            .lock()
            .expect("run stream waiters lock")
            .get(&key)
        {
            notify.notify_waiters();
        }
    }

    fn wake_all(&self) {
        for notify in self
            .waiting
            .lock()
            .expect("run stream waiters lock")
            .values()
        {
            notify.notify_waiters();
        }
    }
}

/// A read's place among the reads waiting on a stream.
pub struct Waiting {
    waiters: RunStreamWaiters,
    key: Key,
    notify: Arc<Notify>,
}

impl Waiting {
    /// The stream's wake-ups. Take it before looking at the stream, and
    /// enable it, so a chunk appended while the read looks still wakes it.
    pub fn notify(&self) -> &Notify {
        &self.notify
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let mut waiting = self
            .waiters
            .waiting
            .lock()
            .expect("run stream waiters lock");
        // The map's and this one's: no other read waits on the stream.
        if Arc::strong_count(&self.notify) <= 2 {
            waiting.remove(&self.key);
        }
    }
}

/// Wake `waiters` whenever an engine appends to or seals a stream in
/// `pool`'s database. Reconnects if the connection drops, and on
/// reconnecting wakes every waiting read, since a notification may have been
/// missed.
async fn follow_channel(pool: PgPool, waiters: RunStreamWaiters) {
    use sqlx::postgres::PgListener;
    loop {
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(listener) => listener,
            Err(e) => {
                warn!(error = %e, "Cannot follow run streams; retrying");
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
        };
        if let Err(e) = listener.listen(waiters.channel).await {
            warn!(error = %e, "Cannot follow run streams; retrying");
            tokio::time::sleep(Duration::from_secs(5)).await;
            continue;
        }
        waiters.wake_all();
        loop {
            match listener.recv().await {
                Ok(notification) => {
                    if let Some((execution_id, stream)) = notification.payload().split_once('\n') {
                        waiters.wake(execution_id, stream);
                    }
                }
                Err(e) => {
                    warn!(error = %e, "Lost the run streams feed; reconnecting");
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_stream_name_is_the_default_stream() {
        assert_eq!(stream_name(""), "default");
        assert_eq!(stream_name("tool-calls"), "tool-calls");
    }

    #[tokio::test]
    async fn a_wake_reaches_the_reads_waiting_on_that_stream_only() {
        let waiters = RunStreamWaiters::default();
        let first = waiters.wait_on("exec_1", "default");
        let other = waiters.wait_on("exec_1", "tools");

        let woken = first.notify().notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        let not_woken = other.notify().notified();
        tokio::pin!(not_woken);
        not_woken.as_mut().enable();

        waiters.wake("exec_1", "default");
        tokio::time::timeout(Duration::from_millis(100), woken)
            .await
            .expect("the read waiting on the stream is woken");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), not_woken)
                .await
                .is_err(),
            "a read on another stream is not woken"
        );
    }

    #[test]
    fn a_stream_is_forgotten_once_no_read_waits_on_it() {
        let waiters = RunStreamWaiters::default();
        let first = waiters.wait_on("exec_1", "default");
        let second = waiters.wait_on("exec_1", "default");
        drop(first);
        assert_eq!(waiters.waiting.lock().unwrap().len(), 1);
        drop(second);
        assert!(waiters.waiting.lock().unwrap().is_empty());
    }
}
