//! External payload storage: payloads too large to travel inline, stored
//! outside the journal and fetched back (PayloadService).
//!
//! An SDK stores a payload whose encoded size passes the threshold the engine
//! advertises, and puts a reference in its place: a sealed envelope whose
//! encoding is `orcher/external`. The engine stores and returns the envelope
//! like any other payload; the journal's statements record which runs refer
//! to which payloads, and [`PayloadStorage::collect_unreferenced`] deletes
//! those nothing refers to once their grace period is over.
//!
//! Where the bytes go is one setting ([`PayloadStorageSettings::backend`]):
//! the primary database, or an object store named by URL (`s3://`, `gs://`,
//! `az://`, `file://`). Payloads are stored by content, per organization and
//! namespace: the key is the SHA-256 of the bytes, so the same bytes are
//! stored once, and a key from elsewhere reads as missing.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::Stream;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, WriteMultipart};
use orcher_common::types::time::Timestamptz;
use orcher_proto::orcher::v1::payload_service_server::{
    PayloadService as PayloadServiceTrait, PayloadServiceServer,
};
use orcher_proto::orcher::v1::{
    store_payload_request, DescribePayloadStorageRequest, DescribePayloadStorageResponse,
    ExternalPayloadReference, FetchPayloadRequest, FetchPayloadResponse, StorePayloadRequest,
    StorePayloadResponse,
};
use orcher_storage::repositories::domains::payload::{
    referenced_keys, PayloadBlob, PayloadBlobRepository, POSTGRES_LOCATION,
};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::grpc::payload_limits::MIB;
use crate::grpc::runs::namespace_or_default;

/// The largest chunk the engine accepts or sends.
pub const MAX_CHUNK_BYTES: usize = MIB;

/// How the engine stores large payloads.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct PayloadStorageSettings {
    /// `off` (the default), `postgres`, or an object store URL:
    /// `s3://bucket/prefix`, `gs://bucket/prefix`, `az://container/prefix`
    /// or `file:///path`. Object stores take their credentials from the
    /// provider's usual environment variables.
    pub backend: String,
    /// SDKs store a payload externally once its encoded size passes this.
    pub offload_above_bytes: u64,
    /// The largest payload the engine stores.
    pub max_payload_bytes: u64,
    /// How long a payload nothing refers to is kept, in seconds: an upload
    /// whose run has not started yet, or a payload that is never journaled,
    /// such as a query's arguments.
    pub unreferenced_grace_secs: u64,
    /// How often unreferenced payloads are collected, in seconds.
    pub collect_every_secs: u64,
}

impl Default for PayloadStorageSettings {
    fn default() -> Self {
        Self {
            backend: "off".to_string(),
            offload_above_bytes: 512 * 1024,
            max_payload_bytes: 2 * 1024 * MIB as u64,
            unreferenced_grace_secs: 24 * 60 * 60,
            collect_every_secs: 15 * 60,
        }
    }
}

/// Where the bytes are.
#[derive(Debug, Clone)]
enum Backend {
    Off,
    Postgres,
    Objects {
        store: Arc<dyn ObjectStore>,
        prefix: ObjectPath,
    },
}

impl Backend {
    fn from_setting(setting: &str) -> Result<Self, String> {
        match setting.trim() {
            "" | "off" => Ok(Backend::Off),
            "postgres" => Ok(Backend::Postgres),
            url => {
                let parsed = url::Url::parse(url).map_err(|e| {
                    format!("payload_storage.backend is neither off, postgres nor a URL ({e})")
                })?;
                // Cloud stores build an HTTPS client that uses the process's
                // TLS provider. The engine compiles in ring only; installing
                // it fails only when a provider is already installed, which
                // then serves as well.
                let _ = rustls::crypto::ring::default_provider().install_default();
                let options = std::env::vars().filter(|(k, _)| {
                    k.starts_with("AWS_") || k.starts_with("GOOGLE_") || k.starts_with("AZURE_")
                });
                let (store, prefix) = object_store::parse_url_opts(&parsed, options)
                    .map_err(|e| format!("payload_storage.backend {url}: {e}"))?;
                Ok(Backend::Objects {
                    store: Arc::from(store),
                    prefix,
                })
            }
        }
    }
}

/// The engine's external payload storage.
#[derive(Debug, Clone)]
pub struct PayloadStorage {
    settings: PayloadStorageSettings,
    backend: Backend,
    blobs: PayloadBlobRepository,
    /// Every database a run or actor state that refers to a payload can be
    /// in: the primary and each shard database.
    ref_pools: Vec<PgPool>,
}

impl PayloadStorage {
    /// Storage as `settings` say, with records in `primary` and references
    /// in `ref_pools`. Refused when the backend setting cannot be used.
    pub fn new(
        settings: PayloadStorageSettings,
        primary: PgPool,
        ref_pools: Vec<PgPool>,
    ) -> Result<Self, String> {
        let backend = Backend::from_setting(&settings.backend)?;
        Ok(Self {
            settings,
            backend,
            blobs: PayloadBlobRepository::new(primary),
            ref_pools,
        })
    }

    /// Whether payloads can be stored.
    pub fn enabled(&self) -> bool {
        !matches!(self.backend, Backend::Off)
    }

    /// The settings it runs with.
    pub fn settings(&self) -> &PayloadStorageSettings {
        &self.settings
    }

    fn object_path(&self, prefix: &ObjectPath, blob: &BlobName<'_>) -> ObjectPath {
        let organization = blob
            .organization_id
            .map_or_else(|| "_".to_string(), |id| id.to_string());
        prefix
            .clone()
            .join(blob.namespace)
            .join(organization.as_str())
            .join(blob.key.replace(':', "-").as_str())
    }

    /// Delete up to `batch` payloads that nothing refers to and that were
    /// stored longer than the grace period ago. Returns how many it deleted.
    pub async fn collect_unreferenced(&self, batch: i64) -> Result<usize, String> {
        if !self.enabled() {
            return Ok(0);
        }
        let cutoff = Timestamptz::now()
            - jiff::SignedDuration::from_secs(self.settings.unreferenced_grace_secs as i64);
        let candidates = self
            .blobs
            .stored_before(cutoff, batch)
            .await
            .map_err(|e| e.to_string())?;
        if candidates.is_empty() {
            return Ok(0);
        }
        let keys: Vec<String> = candidates.iter().map(|b| b.payload_key.clone()).collect();
        let mut referenced = std::collections::BTreeSet::new();
        for pool in &self.ref_pools {
            referenced.extend(
                referenced_keys(pool, &keys)
                    .await
                    .map_err(|e| e.to_string())?,
            );
        }
        let mut deleted = 0;
        for blob in candidates {
            // A key some run refers to keeps every copy of it: references do
            // not record the namespace, so this errs toward keeping.
            if referenced.contains(&blob.payload_key) {
                continue;
            }
            // The record goes first, and only if nobody stored the payload
            // again meanwhile; then the bytes.
            if !self
                .blobs
                .delete_if_stored_before(blob.id, cutoff)
                .await
                .map_err(|e| e.to_string())?
            {
                continue;
            }
            if let Backend::Objects { store, .. } = &self.backend {
                if blob.location != POSTGRES_LOCATION {
                    let path = ObjectPath::from(blob.location.as_str());
                    match store.delete(&path).await {
                        Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                        Err(e) => {
                            warn!(error = %e, key = %blob.payload_key, "Could not delete a collected payload's object")
                        }
                    }
                }
            }
            deleted += 1;
        }
        if deleted > 0 {
            info!(deleted, "Collected payloads nothing refers to");
        }
        Ok(deleted)
    }

    /// Collect unreferenced payloads every `collect_every_secs` until
    /// `shutdown` says to stop.
    pub async fn run_collector(self: Arc<Self>, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        if !self.enabled() {
            return;
        }
        let every = Duration::from_secs(self.settings.collect_every_secs.max(1));
        loop {
            tokio::select! {
                _ = tokio::time::sleep(every) => {}
                _ = shutdown.changed() => return,
            }
            // Batches until a pass finds nothing more to delete.
            loop {
                match self.collect_unreferenced(500).await {
                    Ok(500) => continue,
                    Ok(_) => break,
                    Err(e) => {
                        warn!(error = %e, "Collecting unreferenced payloads failed");
                        break;
                    }
                }
            }
        }
    }
}

/// A payload's name within the store.
struct BlobName<'a> {
    organization_id: Option<Uuid>,
    namespace: &'a str,
    key: &'a str,
}

/// The gRPC PayloadService.
#[derive(Debug, Clone)]
pub struct PayloadServiceImpl {
    storage: Arc<PayloadStorage>,
}

impl PayloadServiceImpl {
    /// The service over `storage`.
    pub fn new(storage: Arc<PayloadStorage>) -> Self {
        Self { storage }
    }

    /// The service, ready to serve.
    pub fn into_server(self) -> PayloadServiceServer<Self> {
        PayloadServiceServer::new(self)
    }
}

fn reference(key: &str, size: u64) -> ExternalPayloadReference {
    ExternalPayloadReference {
        key: key.to_string(),
        size,
    }
}

fn unavailable(what: &str, e: impl std::fmt::Display) -> Status {
    Status::unavailable(format!("Could not {what}: {e}"))
}

/// Read a StorePayload stream's chunks into `sink`, checking their sizes
/// and, at the end, their total size and hash.
async fn receive_chunks<F, Fut>(
    stream: &mut Streaming<StorePayloadRequest>,
    size: u64,
    sha256: &str,
    mut sink: F,
) -> Result<(), Status>
where
    F: FnMut(u64, Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = Result<(), Status>>,
{
    let mut hasher = Sha256::new();
    let mut received = 0u64;
    while let Some(message) = stream.message().await? {
        let chunk = match message.part {
            Some(store_payload_request::Part::Chunk(chunk)) => chunk,
            Some(store_payload_request::Part::Header(_)) => {
                return Err(Status::invalid_argument(
                    "Only the first message of a StorePayload stream is a header",
                ))
            }
            None => continue,
        };
        if chunk.len() > MAX_CHUNK_BYTES {
            return Err(Status::invalid_argument(format!(
                "A chunk is at most {MAX_CHUNK_BYTES} bytes; this one was {}",
                chunk.len()
            )));
        }
        let end = received + chunk.len() as u64;
        if end > size {
            return Err(Status::invalid_argument(format!(
                "The payload is longer than the {size} bytes its header declared"
            )));
        }
        hasher.update(&chunk);
        sink(received, chunk).await?;
        received = end;
    }
    if received != size {
        return Err(Status::invalid_argument(format!(
            "The payload is {received} bytes; its header declared {size}"
        )));
    }
    if hex::encode(hasher.finalize()) != sha256 {
        return Err(Status::invalid_argument(
            "The payload's bytes do not match the SHA-256 its header declared",
        ));
    }
    Ok(())
}

type FetchStream = Pin<Box<dyn Stream<Item = Result<FetchPayloadResponse, Status>> + Send>>;

#[tonic::async_trait]
impl PayloadServiceTrait for PayloadServiceImpl {
    async fn describe_payload_storage(
        &self,
        _request: Request<DescribePayloadStorageRequest>,
    ) -> Result<Response<DescribePayloadStorageResponse>, Status> {
        let settings = self.storage.settings();
        let enabled = self.storage.enabled();
        Ok(Response::new(DescribePayloadStorageResponse {
            enabled,
            offload_above_bytes: if enabled {
                settings.offload_above_bytes
            } else {
                0
            },
            max_payload_bytes: if enabled {
                settings.max_payload_bytes
            } else {
                0
            },
            max_chunk_bytes: MAX_CHUNK_BYTES as u32,
        }))
    }

    async fn store_payload(
        &self,
        request: Request<Streaming<StorePayloadRequest>>,
    ) -> Result<Response<StorePayloadResponse>, Status> {
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let mut stream = request.into_inner();
        let Some(StorePayloadRequest {
            part: Some(store_payload_request::Part::Header(header)),
        }) = stream.message().await?
        else {
            return Err(Status::invalid_argument(
                "The first message of a StorePayload stream must be its header",
            ));
        };
        if !self.storage.enabled() {
            return Err(Status::failed_precondition(
                "External payload storage is off on this engine (payload_storage.backend)",
            ));
        }
        let max = self.storage.settings.max_payload_bytes;
        if header.size > max {
            return Err(Status::invalid_argument(format!(
                "The payload is {} bytes; this engine stores payloads of at most {max} bytes",
                header.size
            )));
        }
        let sha256 = header.sha256.to_ascii_lowercase();
        if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Status::invalid_argument(
                "sha256 must be the payload's SHA-256 as 64 hex digits",
            ));
        }
        let namespace = namespace_or_default(&header.namespace).to_string();
        let key = format!("sha256:{sha256}");
        let size = header.size;
        let blobs = &self.storage.blobs;

        // Stored already: nothing to read. Its grace period starts again,
        // since the caller is about to refer to it.
        if let Some(existing) = blobs
            .find(caller, &namespace, &key)
            .await
            .map_err(|e| unavailable("look up the payload", e))?
        {
            blobs
                .touch(existing.id)
                .await
                .map_err(|e| unavailable("look up the payload", e))?;
            return Ok(Response::new(StorePayloadResponse {
                reference: Some(reference(&key, size)),
                already_stored: true,
            }));
        }

        let size_i64 =
            i64::try_from(size).map_err(|_| Status::invalid_argument("size is too large"))?;
        let stored_now = match &self.storage.backend {
            Backend::Off => unreachable!("checked above"),
            Backend::Postgres => {
                let id = blobs
                    .begin(caller, &namespace, &key, size_i64, POSTGRES_LOCATION)
                    .await
                    .map_err(|e| unavailable("store the payload", e))?;
                let received =
                    receive_chunks(&mut stream, size, &sha256, |offset, chunk| async move {
                        blobs
                            .put_chunk(id, offset as i64, &chunk)
                            .await
                            .map_err(|e| unavailable("store the payload", e))
                    })
                    .await;
                if let Err(status) = received {
                    if let Err(e) = blobs.delete(id).await {
                        warn!(error = %e, "Could not delete an incomplete payload; the collector will");
                    }
                    return Err(status);
                }
                blobs
                    .complete(id)
                    .await
                    .map_err(|e| unavailable("store the payload", e))?
            }
            Backend::Objects { store, prefix } => {
                let name = BlobName {
                    organization_id: caller,
                    namespace: &namespace,
                    key: &key,
                };
                let target = self.storage.object_path(prefix, &name);
                // Written aside, then copied into place once its hash is
                // checked, so a payload whose bytes do not match is never
                // under a key.
                let staging = prefix
                    .clone()
                    .join(".staging")
                    .join(Uuid::new_v4().to_string().as_str());
                let upload = store
                    .put_multipart(&staging)
                    .await
                    .map_err(|e| unavailable("store the payload", e))?;
                let writer =
                    std::sync::Arc::new(tokio::sync::Mutex::new(WriteMultipart::new(upload)));
                let received = receive_chunks(&mut stream, size, &sha256, |_, chunk| {
                    let writer = writer.clone();
                    async move {
                        let mut writer = writer.lock().await;
                        writer
                            .wait_for_capacity(8)
                            .await
                            .map_err(|e| unavailable("store the payload", e))?;
                        writer.write(&chunk);
                        Ok(())
                    }
                })
                .await;
                let writer = std::sync::Arc::try_unwrap(writer)
                    .expect("no chunk is being written")
                    .into_inner();
                if let Err(status) = received {
                    if let Err(e) = writer.abort().await {
                        warn!(error = %e, "Could not abort an incomplete payload upload");
                    }
                    return Err(status);
                }
                writer
                    .finish()
                    .await
                    .map_err(|e| unavailable("store the payload", e))?;
                let placed = store.copy(&staging, &target).await;
                if let Err(e) = store.delete(&staging).await {
                    warn!(error = %e, "Could not delete a payload's staging object");
                }
                placed.map_err(|e| unavailable("store the payload", e))?;
                let id = blobs
                    .begin(caller, &namespace, &key, size_i64, target.as_ref())
                    .await
                    .map_err(|e| unavailable("store the payload", e))?;
                blobs
                    .complete(id)
                    .await
                    .map_err(|e| unavailable("store the payload", e))?
            }
        };
        debug!(key = %key, size, namespace = %namespace, "Stored a payload");
        Ok(Response::new(StorePayloadResponse {
            reference: Some(reference(&key, size)),
            already_stored: !stored_now,
        }))
    }

    type FetchPayloadStream = FetchStream;

    async fn fetch_payload(
        &self,
        request: Request<FetchPayloadRequest>,
    ) -> Result<Response<Self::FetchPayloadStream>, Status> {
        let caller = crate::grpc::tenant::organization_from_metadata(request.metadata());
        let req = request.into_inner();
        if !self.storage.enabled() {
            return Err(Status::failed_precondition(
                "External payload storage is off on this engine (payload_storage.backend)",
            ));
        }
        let namespace = namespace_or_default(&req.namespace);
        let blob = self
            .storage
            .blobs
            .find(caller, namespace, &req.key)
            .await
            .map_err(|e| unavailable("look up the payload", e))?
            .ok_or_else(|| {
                Status::not_found(format!("No payload {} in namespace {namespace}", req.key))
            })?;
        let size = u64::try_from(blob.size_bytes).unwrap_or_default();
        if req.offset > size {
            return Err(Status::invalid_argument(format!(
                "offset {} is past the payload's end ({size} bytes)",
                req.offset
            )));
        }
        Ok(Response::new(fetch_stream(
            self.storage.clone(),
            blob,
            req.offset,
            size,
        )))
    }
}

/// The bytes of `blob` from `offset` on, as FetchPayload sends them: the
/// first message carries the size, even for nothing left to send.
fn fetch_stream(
    storage: Arc<PayloadStorage>,
    blob: PayloadBlob,
    offset: u64,
    size: u64,
) -> FetchStream {
    struct State {
        storage: Arc<PayloadStorage>,
        blob: PayloadBlob,
        offset: u64,
        size: u64,
        first: bool,
        buffered: std::collections::VecDeque<Vec<u8>>,
        done: bool,
    }
    let state = State {
        storage,
        blob,
        offset,
        size,
        first: true,
        buffered: Default::default(),
        done: false,
    };
    Box::pin(futures::stream::unfold(state, |mut state| async move {
        if state.done {
            return None;
        }
        if state.buffered.is_empty() && state.offset < state.size {
            if let Err(status) = refill(
                &mut state.buffered,
                &state.storage,
                &state.blob,
                state.offset,
                state.size,
            )
            .await
            {
                state.done = true;
                return Some((Err(status), state));
            }
        }
        let chunk = state.buffered.pop_front().unwrap_or_default();
        if chunk.is_empty() && !state.first {
            return None;
        }
        state.offset += chunk.len() as u64;
        let message = FetchPayloadResponse {
            chunk,
            size: if state.first { state.size } else { 0 },
        };
        state.first = false;
        if state.offset >= state.size && state.buffered.is_empty() {
            state.done = true;
        }
        Some((Ok(message), state))
    }))
}

/// Read the next bytes of `blob` from `offset` into `buffered`.
async fn refill(
    buffered: &mut std::collections::VecDeque<Vec<u8>>,
    storage: &PayloadStorage,
    blob: &PayloadBlob,
    offset: u64,
    size: u64,
) -> Result<(), Status> {
    if blob.location == POSTGRES_LOCATION {
        let rows = storage
            .blobs
            .chunks_from(blob.id, offset as i64, 8)
            .await
            .map_err(|e| unavailable("read the payload", e))?;
        if rows.is_empty() {
            return Err(Status::data_loss(
                "The payload's stored bytes are incomplete",
            ));
        }
        for (start, data) in rows {
            let skip = offset.saturating_sub(start as u64) as usize;
            if skip < data.len() {
                buffered.push_back(if skip == 0 {
                    data
                } else {
                    data[skip..].to_vec()
                });
            }
        }
        return Ok(());
    }
    let Backend::Objects { store, .. } = &storage.backend else {
        return Err(Status::failed_precondition(
            "The payload is in an object store this engine is not configured for",
        ));
    };
    let end = size.min(offset + MAX_CHUNK_BYTES as u64);
    let bytes = store
        .get_range(&ObjectPath::from(blob.location.as_str()), offset..end)
        .await
        .map_err(|e| match e {
            object_store::Error::NotFound { .. } => {
                Status::data_loss("The payload's stored bytes are missing")
            }
            e => unavailable("read the payload", e),
        })?;
    buffered.push_back(bytes.to_vec());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_backend_setting_names_off_postgres_or_a_url() {
        assert!(matches!(Backend::from_setting("off"), Ok(Backend::Off)));
        assert!(matches!(Backend::from_setting(""), Ok(Backend::Off)));
        assert!(matches!(
            Backend::from_setting("postgres"),
            Ok(Backend::Postgres)
        ));
        let dir = std::env::temp_dir();
        let url = format!("file://{}", dir.display());
        assert!(matches!(
            Backend::from_setting(&url),
            Ok(Backend::Objects { .. })
        ));
        assert!(Backend::from_setting("somewhere").is_err());
    }

    /// Each cloud store builds its HTTPS client when the backend is set up,
    /// which needs a TLS provider for the process.
    #[test]
    fn cloud_store_urls_build_a_backend() {
        for url in [
            "s3://bucket/payloads",
            "gs://bucket/payloads",
            "https://account.blob.core.windows.net/container/payloads",
        ] {
            let backend = Backend::from_setting(url);
            assert!(
                matches!(backend, Ok(Backend::Objects { .. })),
                "{url}: {:?}",
                backend.err()
            );
        }
    }
}
