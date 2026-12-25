//! Actor streams: an actor operation appends chunks to its instance's
//! streams, and clients read them from an offset, across every operation that
//! ran on the instance.
//!
//! Only the operation that holds its instance alone may append, and only the
//! engine that admitted the operation knows whether it still does: an append
//! that reaches another engine is relayed there, as completions are. That
//! engine holds the operation's gate open while it stores the chunks, and
//! the operation's end waits for them, so a read that finds the operation
//! ended has seen every chunk it wrote. A read narrowed to one operation is
//! relayed to that engine too, which alone can say when the operation ended.
//!
//! An instance never ends, so its streams never close. Old chunks are trimmed
//! by age and count ([`ActorStreamSettings`]).

use std::sync::Arc;
use std::time::{Duration, Instant};

use orcher_proto::orcher::v1::{
    AppendRunStreamRequest, AppendRunStreamResponse, ReadActorStreamRequest,
    ReadActorStreamResponse, RunStreamChunk,
};
use orcher_storage::repositories::domains::actor::{
    ActorStreamAppend, ActorStreamChunk, ActorStreamName, ActorStreamRepository, ActorStreamWriter,
    ACTOR_STREAM_CHANNEL,
};
use tonic::metadata::MetadataMap;
use tonic::Status;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use super::ready_operations::{owner_of_operation, OPERATION_ATTEMPT};
use super::router::{ActorRouter, StreamWriterRefusal};
use crate::grpc::forward::{OwnerForwarder, Relayed, Route};
use crate::grpc::run_streams::{
    check_appends, stream_name, RunStreamWaiters, DEFAULT_READ_CHUNKS, LOOK_AGAIN_EVERY,
    MAX_READ_BYTES, MAX_READ_CHUNKS, MAX_READ_WAIT, MAX_STREAM_NAME_BYTES,
};

/// How long actor stream chunks are kept, and how many per stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorStreamSettings {
    /// Chunks older than this are trimmed.
    pub keep_for: Duration,
    /// A stream keeps at most this many of its latest chunks.
    pub keep_chunks: u64,
    /// How often old chunks are trimmed.
    pub trim_every: Duration,
}

impl Default for ActorStreamSettings {
    fn default() -> Self {
        Self {
            keep_for: Duration::from_secs(7 * 24 * 60 * 60),
            keep_chunks: 10_000,
            trim_every: Duration::from_secs(60),
        }
    }
}

/// Appends to and reads of actor streams.
pub struct ActorStreams {
    router: Arc<ActorRouter>,
    repository: ActorStreamRepository,
    waiters: RunStreamWaiters,
    forwarder: Option<Arc<OwnerForwarder>>,
    settings: ActorStreamSettings,
}

impl ActorStreams {
    /// Streams of the instances whose operations `router` admits, kept in
    /// `repository`.
    pub fn new(
        router: Arc<ActorRouter>,
        repository: ActorStreamRepository,
        settings: ActorStreamSettings,
    ) -> Self {
        Self {
            router,
            repository,
            waiters: RunStreamWaiters::on_channel(ACTOR_STREAM_CHANNEL),
            forwarder: None,
            settings,
        }
    }

    /// Relay appends and narrowed reads to the engine that admitted their
    /// operation.
    pub fn with_owner_forwarder(mut self, forwarder: Arc<OwnerForwarder>) -> Self {
        self.forwarder = Some(forwarder);
        self
    }

    /// The settings chunks are kept by.
    pub fn settings(&self) -> &ActorStreamSettings {
        &self.settings
    }

    /// The engine that admitted `operation_id`, when that is another engine a
    /// request can be relayed to.
    fn admitted_elsewhere(
        &self,
        operation_id: &str,
        metadata: &MetadataMap,
    ) -> Option<(&Arc<OwnerForwarder>, orcher_cluster::NodeId, String)> {
        let forwarder = self.forwarder.as_ref()?;
        let owner = owner_of_operation(operation_id)?;
        match forwarder.route_to_node(owner, metadata) {
            Route::Owner { node, address } => Some((forwarder, node, address)),
            Route::Local => None,
        }
    }

    /// Append `request`'s chunks to the streams of the instance its actor
    /// operation runs on, for a caller of organization `caller`.
    #[allow(clippy::result_large_err)]
    pub async fn append(
        &self,
        caller: Option<Uuid>,
        metadata: &MetadataMap,
        mut request: AppendRunStreamRequest,
        received_at: Instant,
    ) -> Result<AppendRunStreamResponse, Status> {
        let Some(writer) = request.actor.clone() else {
            return Err(Status::invalid_argument("actor is required"));
        };
        if writer.operation_id.is_empty() {
            return Err(Status::invalid_argument("actor.operation_id is required"));
        }
        let attempt = match writer.attempt {
            0 => OPERATION_ATTEMPT,
            n if n > 0 => n,
            _ => return Err(Status::invalid_argument("actor.attempt cannot be negative")),
        };

        if let Some((forwarder, node, address)) =
            self.admitted_elsewhere(&writer.operation_id, metadata)
        {
            debug!(
                operation_id = %writer.operation_id,
                owner = %node.as_str(),
                "Relaying an actor stream append to the node that admitted the operation"
            );
            match forwarder
                .append_actor_stream(&node, &address, metadata, request, received_at)
                .await
            {
                Relayed::Answered(answer) => return answer.map(tonic::Response::into_inner),
                Relayed::NotSent(body) | Relayed::Unsupported(body) => request = body,
            }
        }

        let appends = check_appends(request.appends)?;
        let grant = self
            .router
            .stream_writer(caller, &writer.operation_id)
            .map_err(|refusal| match refusal {
                StreamWriterRefusal::NotRunning => Status::failed_precondition(format!(
                    "Actor operation {} is not running: it has ended, or was never admitted",
                    writer.operation_id
                )),
                StreamWriterRefusal::Shared => Status::failed_precondition(format!(
                    "Actor operation {} is shared: only an operation that holds its \
                     instance alone may append to the instance's streams",
                    writer.operation_id
                )),
            })?;
        // Held while the chunks are stored: the operation cannot end before
        // they are committed.
        let Some(_open) = grant.gate.hold().await else {
            return Err(Status::failed_precondition(format!(
                "Actor operation {} has ended",
                writer.operation_id
            )));
        };
        let appends: Vec<ActorStreamAppend> = appends
            .into_iter()
            .map(|append| ActorStreamAppend {
                stream: append.stream,
                sequence: append.sequence,
                payload: append.payload,
            })
            .collect();
        let offsets = self
            .repository
            .append(
                ActorStreamWriter {
                    organization_id: grant.organization_id,
                    namespace: &grant.namespace,
                    actor_name: &grant.actor_name,
                    key: &grant.key,
                    operation_id: &writer.operation_id,
                    attempt,
                },
                &appends,
            )
            .await
            .map_err(|e| {
                error!(error = %e, operation_id = %writer.operation_id, "Failed to append to an actor stream");
                Status::unavailable(format!("Could not store the chunks: {e}"))
            })?;
        Ok(AppendRunStreamResponse {
            offsets: offsets
                .into_iter()
                .map(|offset| u64::try_from(offset).unwrap_or_default())
                .collect(),
            cancel_requested: false,
        })
    }

    /// Read `request`'s stream for a caller of organization `caller`, waiting
    /// for a chunk as long as it asks.
    #[allow(clippy::result_large_err)]
    pub async fn read(
        &self,
        caller: Option<Uuid>,
        metadata: &MetadataMap,
        mut request: ReadActorStreamRequest,
        received_at: Instant,
    ) -> Result<ReadActorStreamResponse, Status> {
        if request.actor_name.is_empty() || request.key.is_empty() {
            return Err(Status::invalid_argument("actor_name and key are required"));
        }
        if request.stream.len() > MAX_STREAM_NAME_BYTES {
            return Err(Status::invalid_argument(format!(
                "stream names are at most {MAX_STREAM_NAME_BYTES} bytes"
            )));
        }
        let offset = i64::try_from(request.offset)
            .map_err(|_| Status::invalid_argument("offset is past any stream's end"))?;
        let max_chunks = match request.max_chunks {
            0 => DEFAULT_READ_CHUNKS,
            n => n.min(MAX_READ_CHUNKS),
        };
        let wait = request
            .wait
            .as_ref()
            .and_then(|d| Duration::try_from(*d).ok())
            .unwrap_or_default()
            .min(MAX_READ_WAIT);
        let deadline = tokio::time::Instant::now() + wait;

        // Only the engine that admitted the operation knows when it ends.
        if !request.operation_id.is_empty() {
            if let Some((forwarder, node, address)) =
                self.admitted_elsewhere(&request.operation_id, metadata)
            {
                let relay_timeout = forwarder.default_timeout() + wait;
                match forwarder
                    .read_actor_stream(
                        &node,
                        &address,
                        metadata,
                        request,
                        received_at,
                        relay_timeout,
                    )
                    .await
                {
                    Relayed::Answered(answer) => return answer.map(tonic::Response::into_inner),
                    Relayed::NotSent(body) | Relayed::Unsupported(body) => request = body,
                }
            }
        }

        let name = ActorStreamName {
            organization_id: caller,
            namespace: super::namespace_of(&request.namespace),
            actor_name: &request.actor_name,
            key: &request.key,
            stream: stream_name(&request.stream),
        };
        let stream_key = name.stream_key();
        let operation = (!request.operation_id.is_empty()).then_some(request.operation_id.as_str());
        // None for an unnarrowed read; for a narrowed one, the operation's
        // gate while it runs here.
        let gate = operation.map(|id| self.router.operation_gate(caller, id));

        let repository = &self.repository;
        self.waiters.follow(|| vec![repository.pool().clone()]);
        let waiting = self.waiters.wait_on(&stream_key, "");

        loop {
            // Taken before looking, so a chunk appended or the operation
            // ending meanwhile still wakes this read.
            let woken = waiting.notify().notified();
            tokio::pin!(woken);
            woken.as_mut().enable();
            let ended_wait = gate.as_ref().and_then(|g| g.as_deref()).map(|g| g.ended());
            tokio::pin!(ended_wait);
            if let Some(ended) = ended_wait.as_mut().as_pin_mut() {
                ended.enable();
            }

            // Looked at before the chunks: an operation found ended here has
            // every chunk it wrote committed.
            let ended = match &gate {
                None => false,
                Some(None) => true,
                Some(Some(gate)) => gate.has_ended().await,
            };
            let read = repository
                .read(
                    name,
                    offset,
                    operation,
                    i64::from(max_chunks),
                    MAX_READ_BYTES,
                )
                .await
                .map_err(|e| {
                    error!(error = %e, "Failed to read an actor stream");
                    Status::unavailable(format!("Could not read the stream: {e}"))
                })?;
            let operation_closed = ended && read.reached_end;

            let now = tokio::time::Instant::now();
            if !read.chunks.is_empty() || operation_closed || now >= deadline {
                let chunks = read
                    .chunks
                    .into_iter()
                    .map(actor_stream_chunk)
                    .collect::<Result<Vec<_>, Status>>()?;
                return Ok(ReadActorStreamResponse {
                    chunks,
                    next_offset: u64::try_from(read.next_offset).unwrap_or_default(),
                    operation_closed,
                    first_available_offset: u64::try_from(read.first_offset).unwrap_or_default(),
                });
            }

            tokio::select! {
                _ = &mut woken => {}
                _ = async {
                    match ended_wait.as_mut().as_pin_mut() {
                        Some(ended) => ended.await,
                        None => std::future::pending().await,
                    }
                } => {}
                _ = tokio::time::sleep_until(deadline.min(now + LOOK_AGAIN_EVERY)) => {}
            }
        }
    }

    /// Trim old chunks every [`ActorStreamSettings::trim_every`] until
    /// `shutdown` resolves.
    pub async fn run_trimmer(self: Arc<Self>, shutdown: impl std::future::Future<Output = ()>) {
        let keep_chunks = i64::try_from(self.settings.keep_chunks).unwrap_or(i64::MAX);
        tokio::pin!(shutdown);
        loop {
            match self
                .repository
                .trim(self.settings.keep_for, keep_chunks)
                .await
            {
                Ok(0) => {}
                Ok(removed) => info!(removed, "Trimmed old actor stream chunks"),
                Err(e) => warn!(error = %e, "Failed to trim actor streams; trying again later"),
            }
            tokio::select! {
                _ = tokio::time::sleep(self.settings.trim_every) => {}
                _ = &mut shutdown => return,
            }
        }
    }
}

/// `chunk` as the API returns it.
#[allow(clippy::result_large_err)]
fn actor_stream_chunk(chunk: ActorStreamChunk) -> Result<RunStreamChunk, Status> {
    use orcher_proto::prost::Message;
    let data = orcher_proto::orcher::v1::Payload::decode(chunk.payload.as_slice()).map_err(|e| {
        error!(error = %e, offset = chunk.chunk_offset, "A stored actor stream chunk does not decode");
        Status::internal("A stored stream chunk could not be read")
    })?;
    Ok(RunStreamChunk {
        offset: u64::try_from(chunk.chunk_offset).unwrap_or_default(),
        data: Some(data),
        task_id: String::new(),
        attempt: chunk.attempt,
        appended_at: Some(orcher_proto::prost_types::Timestamp {
            seconds: chunk.appended_at.timestamp(),
            nanos: chunk.appended_at.timestamp_subsec_nanos() as i32,
        }),
        operation_id: chunk.operation_id,
    })
}
