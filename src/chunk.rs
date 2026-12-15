use crate::model::ChunkInventoryEntry;
use crate::net::ChannelCache;
use crate::pb;
use crate::util::digest_hex;
use anyhow::{Context, Result, bail};
use futures_util::{StreamExt, stream};
use rocksdb::{DB, Options};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{RwLock, mpsc, watch};
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Server};
use tonic::{Request, Response, Status};

const CHUNK_KEY_PREFIX: &str = "chunk/";
/// Size of individual data frames on streaming chunk transfers. Frames stay
/// under tonic's 4 MiB message limit while chunks can be any size.
pub const TRANSFER_FRAME_SIZE: usize = 256 * 1024;
/// Depth of the forwarding queue between an incoming chunk stream and the
/// downstream replica, in frames.
const FORWARD_QUEUE_FRAMES: usize = 8;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LocalChunkRecord {
    chunk_id: String,
    checksum: String,
    size: u64,
    file_name: String,
}

pub struct ChunkStore {
    data_dir: PathBuf,
    db: Arc<DB>,
    chunks: RwLock<BTreeMap<String, Arc<LocalChunkRecord>>>,
    capacity: u64,
    /// Bytes stored plus bytes reserved by in-flight writes. Kept as a
    /// counter so capacity checks and heartbeats do not scan every record.
    used_bytes: AtomicU64,
}

impl ChunkStore {
    pub async fn open(data_dir: impl AsRef<Path>, capacity: u64) -> Result<Arc<Self>> {
        let data_dir = data_dir.as_ref().to_path_buf();
        fs::create_dir_all(data_dir.join("chunks")).await?;
        let mut options = Options::default();
        options.create_if_missing(true);
        let db = Arc::new(DB::open(&options, data_dir.join("rocksdb"))?);
        let mut chunks = BTreeMap::new();
        for item in db.iterator(rocksdb::IteratorMode::Start) {
            let (key, value) = item?;
            let Ok(key) = std::str::from_utf8(&key) else {
                continue;
            };
            if !key.starts_with(CHUNK_KEY_PREFIX) {
                continue;
            }
            let chunk: LocalChunkRecord = serde_json::from_slice(&value)?;
            chunks.insert(chunk.chunk_id.clone(), Arc::new(chunk));
        }
        let used_bytes = chunks.values().map(|chunk| chunk.size).sum();
        Ok(Arc::new(Self {
            data_dir,
            db,
            chunks: RwLock::new(chunks),
            capacity,
            used_bytes: AtomicU64::new(used_bytes),
        }))
    }

    /// Starts writing a chunk with a declared size and checksum. Callers append
    /// data as it arrives while the writer hashes it. The chunk becomes visible
    /// atomically once [`ChunkWriter::finish`] verifies its size and checksum.
    pub async fn begin_write(
        self: &Arc<Self>,
        chunk_id: &str,
        checksum: &str,
        size: u64,
    ) -> Result<ChunkWriter> {
        self.reserve(size)?;
        let file_name = chunk_file_name(chunk_id);
        let path = self.data_dir.join("chunks").join(&file_name);
        let tmp_path = self
            .data_dir
            .join("chunks")
            .join(format!("{file_name}.tmp"));
        let file = match fs::File::create(&tmp_path).await {
            Ok(file) => file,
            Err(error) => {
                self.release(size);
                return Err(error.into());
            }
        };

        Ok(ChunkWriter {
            store: self.clone(),
            chunk_id: chunk_id.to_string(),
            expected_checksum: checksum.to_string(),
            expected_size: size,
            file: Some(file),
            tmp_path,
            path,
            file_name,
            hasher: Sha256::new(),
            written: 0,
            finished: false,
        })
    }

    /// Reserves `size` bytes against capacity and returns an error if the store
    /// is full.
    fn reserve(&self, size: u64) -> Result<()> {
        let mut current = self.used_bytes.load(Ordering::Relaxed);
        loop {
            let projected = current.saturating_add(size);
            if projected > self.capacity {
                bail!("capacity exceeded");
            }
            match self.used_bytes.compare_exchange_weak(
                current,
                projected,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => current = actual,
            }
        }
    }

    fn release(&self, size: u64) {
        self.used_bytes.fetch_sub(size, Ordering::Relaxed);
    }

    async fn record(&self, chunk_id: &str) -> Option<Arc<LocalChunkRecord>> {
        self.chunks.read().await.get(chunk_id).cloned()
    }

    fn chunk_path(&self, record: &LocalChunkRecord) -> PathBuf {
        self.data_dir.join("chunks").join(&record.file_name)
    }

    /// Deletes a chunk and any file that `discard` left behind. Succeeds if the
    /// chunk is already gone, because garbage collection retries until every
    /// server that held a copy confirms the delete.
    pub async fn delete_chunk(&self, chunk_id: &str) -> Result<()> {
        let file_name = chunk_file_name(chunk_id);
        let path = self.data_dir.join("chunks").join(file_name);
        let _ = fs::remove_file(path).await;
        self.db.delete(chunk_key(chunk_id))?;
        if let Some(record) = self.chunks.write().await.remove(chunk_id) {
            self.release(record.size);
        }
        Ok(())
    }

    /// Stops listing a copy that turned out to be corrupt or missing. If it
    /// stayed in the inventory, the next full heartbeat would vouch for it again
    /// and cancel its repair. A corrupt file stays on disk because it may be the
    /// last copy; a repair to this server replaces it.
    async fn discard(&self, record: &Arc<LocalChunkRecord>) -> Result<()> {
        let mut chunks = self.chunks.write().await;
        // A repair may have replaced the copy since `record` was looked up.
        let listed = chunks.get(&record.chunk_id);
        if listed.is_none_or(|listed| !Arc::ptr_eq(listed, record)) {
            return Ok(());
        }
        chunks.remove(&record.chunk_id);
        self.release(record.size);
        self.db.delete(chunk_key(&record.chunk_id))?;
        Ok(())
    }

    pub fn used(&self) -> u64 {
        self.used_bytes.load(Ordering::Relaxed)
    }

    pub async fn inventory(&self) -> Vec<ChunkInventoryEntry> {
        self.chunks
            .read()
            .await
            .values()
            .map(|chunk| ChunkInventoryEntry {
                chunk_id: chunk.chunk_id.clone(),
                checksum: chunk.checksum.clone(),
                size: chunk.size,
            })
            .collect()
    }
}

/// In-progress write of a single chunk to a temporary file. Dropping the
/// writer without finishing removes the temporary file.
pub struct ChunkWriter {
    store: Arc<ChunkStore>,
    chunk_id: String,
    expected_checksum: String,
    expected_size: u64,
    file: Option<fs::File>,
    tmp_path: PathBuf,
    path: PathBuf,
    file_name: String,
    hasher: Sha256,
    written: u64,
    finished: bool,
}

impl ChunkWriter {
    pub async fn append(&mut self, data: &[u8]) -> Result<()> {
        if self.written + data.len() as u64 > self.expected_size {
            bail!("chunk data exceeds declared size");
        }
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("chunk writer already finished"))?;
        file.write_all(data).await?;
        self.hasher.update(data);
        self.written += data.len() as u64;
        Ok(())
    }

    pub async fn finish(mut self) -> Result<()> {
        if self.written != self.expected_size {
            bail!(
                "chunk size mismatch: expected {} bytes, received {}",
                self.expected_size,
                self.written
            );
        }
        let calculated = digest_hex(std::mem::take(&mut self.hasher));
        if calculated != self.expected_checksum {
            bail!("checksum mismatch");
        }

        let file = self
            .file
            .take()
            .ok_or_else(|| anyhow::anyhow!("chunk writer already finished"))?;
        file.sync_data().await?;
        drop(file);

        let record = LocalChunkRecord {
            chunk_id: self.chunk_id.clone(),
            checksum: self.expected_checksum.clone(),
            size: self.expected_size,
            file_name: self.file_name.clone(),
        };
        // Hold the lock across all three steps so that `discard` cannot delete
        // the record of a copy that is being replaced.
        let mut chunks = self.store.chunks.write().await;
        fs::rename(&self.tmp_path, &self.path).await?;
        self.store
            .db
            .put(chunk_key(&self.chunk_id), serde_json::to_vec(&record)?)?;
        let previous = chunks.insert(self.chunk_id.clone(), Arc::new(record));
        drop(chunks);
        if let Some(previous) = previous {
            self.store.release(previous.size);
        }
        self.finished = true;
        Ok(())
    }
}

impl Drop for ChunkWriter {
    fn drop(&mut self) {
        if !self.finished {
            self.file.take();
            let _ = std::fs::remove_file(&self.tmp_path);
            self.store.release(self.expected_size);
        }
    }
}

#[derive(Debug, Clone)]
pub struct ChunkServerConfig {
    pub node_id: String,
    pub addr: String,
    pub data_dir: PathBuf,
    pub metadata_addrs: Vec<String>,
    pub capacity: u64,
}

#[derive(Clone)]
pub struct ChunkServer {
    inner: Arc<ChunkServerInner>,
}

struct ChunkServerInner {
    node_id: String,
    addr: String,
    incoming: std::sync::Mutex<Option<tonic::transport::server::TcpIncoming>>,
    metadata_addrs: Vec<String>,
    store: Arc<ChunkStore>,
    capacity: u64,
    channels: Arc<ChannelCache>,
    shutdown: watch::Sender<bool>,
}

impl ChunkServer {
    pub async fn open(config: ChunkServerConfig) -> Result<Self> {
        let (incoming, addr) = crate::net::bind_server(&config.addr)?;
        let store = ChunkStore::open(config.data_dir, config.capacity).await?;
        let (shutdown, _) = watch::channel(false);
        Ok(Self {
            inner: Arc::new(ChunkServerInner {
                node_id: config.node_id,
                addr,
                incoming: std::sync::Mutex::new(Some(incoming)),
                metadata_addrs: config.metadata_addrs,
                store,
                capacity: config.capacity,
                channels: Arc::new(ChannelCache::default()),
                shutdown,
            }),
        })
    }

    pub fn node_id(&self) -> &str {
        &self.inner.node_id
    }

    pub fn addr(&self) -> &str {
        &self.inner.addr
    }

    pub async fn serve(self) -> Result<()> {
        let incoming = self
            .inner
            .incoming
            .lock()
            .expect("listener lock poisoned")
            .take()
            .ok_or_else(|| anyhow::anyhow!("chunk server is already serving"))?;
        let mut shutdown = self.inner.shutdown.subscribe();
        tokio::spawn(heartbeat_loop(self.clone()));
        Server::builder()
            .add_service(pb::chunk_service_server::ChunkServiceServer::new(
                ChunkGrpc {
                    server: self.clone(),
                },
            ))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown.changed().await;
            })
            .await?;
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<()> {
        let _ = self.inner.shutdown.send(true);
        Ok(())
    }
}

/// Uploads one chunk over `channel` as a framed `PutChunk` stream. The
/// receiving server forwards the frames to `header.forward_targets` while it
/// writes.
pub async fn send_chunk(
    channel: Channel,
    header: pb::PutChunkHeader,
    data: Vec<u8>,
) -> Result<pb::PutChunkResponse> {
    let mut client = pb::chunk_service_client::ChunkServiceClient::new(channel);
    let header_message = pb::PutChunkRequest {
        item: Some(pb::put_chunk_request::Item::Header(header)),
    };
    let frames = stream::unfold((data, 0usize), |(data, start)| async move {
        if start >= data.len() {
            return None;
        }
        let end = data.len().min(start + TRANSFER_FRAME_SIZE);
        let frame = pb::PutChunkRequest {
            item: Some(pb::put_chunk_request::Item::Data(data[start..end].to_vec())),
        };
        Some((frame, (data, end)))
    });
    let request = stream::once(async move { header_message }).chain(frames);
    let response = client.put_chunk(request).await?;
    Ok(response.into_inner())
}

/// Streams incoming chunk frames to the next replica in the chain while the
/// local server writes them. This pipelines replication instead of using
/// store-and-forward.
struct ChunkForwarder {
    tx: mpsc::Sender<pb::PutChunkRequest>,
    task: JoinHandle<Result<()>>,
}

impl ChunkForwarder {
    async fn open(
        channel: Channel,
        target: &pb::ChunkReplica,
        header: &pb::PutChunkHeader,
        remaining_targets: &[pb::ChunkReplica],
    ) -> Result<Self> {
        let mut client = pb::chunk_service_client::ChunkServiceClient::new(channel);
        let (tx, rx) = mpsc::channel::<pb::PutChunkRequest>(FORWARD_QUEUE_FRAMES);
        let forwarded_header = pb::PutChunkHeader {
            chunk_id: header.chunk_id.clone(),
            checksum: header.checksum.clone(),
            size: header.size,
            forward_targets: remaining_targets.to_vec(),
        };
        tx.send(pb::PutChunkRequest {
            item: Some(pb::put_chunk_request::Item::Header(forwarded_header)),
        })
        .await
        .map_err(|_| anyhow::anyhow!("forward stream closed before header"))?;

        let addr = target.addr.clone();
        let task = tokio::spawn(async move {
            let request = stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            });
            client
                .put_chunk(request)
                .await
                .with_context(|| format!("replica {addr} rejected chunk"))?;
            Ok(())
        });
        Ok(Self { tx, task })
    }

    async fn send(&mut self, frame: Vec<u8>) -> Result<()> {
        self.tx
            .send(pb::PutChunkRequest {
                item: Some(pb::put_chunk_request::Item::Data(frame)),
            })
            .await
            .map_err(|_| anyhow::anyhow!("replica closed forward stream"))
    }

    /// Closes the forward stream and waits for the downstream replica chain
    /// to acknowledge the chunk. Dropping the forwarder without calling
    /// `finish` closes the stream early, so the downstream server rejects the
    /// truncated chunk.
    async fn finish(self) -> Result<()> {
        let Self { tx, task } = self;
        drop(tx);
        task.await??;
        Ok(())
    }
}

#[derive(Clone)]
struct ChunkGrpc {
    server: ChunkServer,
}

type ChunkStream = Pin<
    Box<dyn futures_util::Stream<Item = Result<pb::GetChunkResponse, Status>> + Send + 'static>,
>;

#[tonic::async_trait]
impl pb::chunk_service_server::ChunkService for ChunkGrpc {
    async fn put_chunk(
        &self,
        request: Request<tonic::Streaming<pb::PutChunkRequest>>,
    ) -> Result<Response<pb::PutChunkResponse>, Status> {
        let mut stream = request.into_inner();
        let header = match stream.message().await? {
            Some(pb::PutChunkRequest {
                item: Some(pb::put_chunk_request::Item::Header(header)),
            }) => header,
            _ => {
                return Err(Status::invalid_argument(
                    "first message must be the chunk header",
                ));
            }
        };

        let mut writer = self
            .server
            .inner
            .store
            .begin_write(&header.chunk_id, &header.checksum, header.size)
            .await
            .map_err(internal_status)?;
        let mut forwarder = match header.forward_targets.split_first() {
            Some((next, rest)) => {
                let channel = self
                    .server
                    .inner
                    .channels
                    .get(&next.addr)
                    .map_err(internal_status)?;
                Some(
                    ChunkForwarder::open(channel, next, &header, rest)
                        .await
                        .map_err(internal_status)?,
                )
            }
            None => None,
        };

        while let Some(message) = stream.message().await? {
            match message.item {
                Some(pb::put_chunk_request::Item::Data(frame)) => {
                    writer.append(&frame).await.map_err(internal_status)?;
                    if let Some(forwarder) = forwarder.as_mut() {
                        forwarder.send(frame).await.map_err(internal_status)?;
                    }
                }
                Some(pb::put_chunk_request::Item::Header(_)) => {
                    return Err(Status::invalid_argument("duplicate chunk header"));
                }
                None => {}
            }
        }

        if let Some(forwarder) = forwarder.take() {
            forwarder.finish().await.map_err(internal_status)?;
        }
        writer.finish().await.map_err(internal_status)?;

        Ok(Response::new(pb::PutChunkResponse {
            replica: Some(pb::ChunkReplica {
                node_id: self.server.inner.node_id.clone(),
                addr: self.server.inner.addr.clone(),
            }),
        }))
    }

    type GetChunkStream = ChunkStream;

    async fn get_chunk(
        &self,
        request: Request<pb::GetChunkRequest>,
    ) -> Result<Response<Self::GetChunkStream>, Status> {
        let request = request.into_inner();
        let store = &self.server.inner.store;
        let record = store
            .record(&request.chunk_id)
            .await
            .ok_or_else(|| Status::not_found("chunk not found"))?;
        let file = match fs::File::open(store.chunk_path(&record)).await {
            Ok(file) => file,
            Err(error) => {
                if error.kind() == ErrorKind::NotFound {
                    let _ = store.discard(&record).await;
                }
                return Err(internal_status(error));
            }
        };

        let metadata = pb::GetChunkResponse {
            item: Some(pb::get_chunk_response::Item::Metadata(pb::ChunkMetadata {
                chunk_id: record.chunk_id.clone(),
                checksum: record.checksum.clone(),
                size: record.size,
                node_id: self.server.inner.node_id.clone(),
            })),
        };

        let state = GetChunkState {
            store: store.clone(),
            record,
            file,
            hasher: Sha256::new(),
            done: false,
        };
        let data_stream = stream::unfold(state, |mut state| async move {
            if state.done {
                return None;
            }
            let mut buffer = vec![0u8; TRANSFER_FRAME_SIZE];
            match state.file.read(&mut buffer).await {
                Ok(0) => {
                    state.done = true;
                    let calculated = digest_hex(std::mem::take(&mut state.hasher));
                    if calculated == state.record.checksum {
                        None
                    } else {
                        let _ = state.store.discard(&state.record).await;
                        Some((Err(Status::data_loss("chunk checksum mismatch")), state))
                    }
                }
                Ok(read) => {
                    buffer.truncate(read);
                    state.hasher.update(&buffer);
                    let response = pb::GetChunkResponse {
                        item: Some(pb::get_chunk_response::Item::Data(buffer)),
                    };
                    Some((Ok(response), state))
                }
                Err(error) => {
                    state.done = true;
                    Some((Err(Status::data_loss(error.to_string())), state))
                }
            }
        });
        let stream = stream::once(async move { Ok::<_, Status>(metadata) }).chain(data_stream);
        Ok(Response::new(Box::pin(stream) as Self::GetChunkStream))
    }

    async fn delete_chunk(
        &self,
        request: Request<pb::DeleteChunkRequest>,
    ) -> Result<Response<pb::Empty>, Status> {
        let request = request.into_inner();
        self.server
            .inner
            .store
            .delete_chunk(&request.chunk_id)
            .await
            .map_err(internal_status)?;
        Ok(Response::new(pb::Empty {}))
    }
}

struct GetChunkState {
    store: Arc<ChunkStore>,
    record: Arc<LocalChunkRecord>,
    file: fs::File,
    hasher: Sha256,
    done: bool,
}

async fn heartbeat_loop(server: ChunkServer) {
    let mut leader_hint = None::<String>;
    let mut acked_leader_and_digest = None::<(String, String)>;
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    let mut shutdown = server.inner.shutdown.subscribe();

    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = interval.tick() => {}
        }
        let inventory = server.inner.store.inventory().await;
        let digest = inventory_digest(&inventory);

        let mut targets = Vec::new();
        if let Some(leader) = leader_hint.clone() {
            targets.push(leader);
        }
        for addr in &server.inner.metadata_addrs {
            if !targets.contains(addr) {
                targets.push(addr.clone());
            }
        }

        let mut delivered = false;
        for addr in targets {
            let include_inventory =
                acked_leader_and_digest.as_ref() != Some(&(addr.clone(), digest.clone()));
            let request = pb::HeartbeatRequest {
                node_id: server.inner.node_id.clone(),
                addr: server.inner.addr.clone(),
                capacity: server.inner.capacity,
                used: server.inner.store.used(),
                inventory: if include_inventory {
                    inventory
                        .iter()
                        .map(|chunk| pb::InventoryChunk {
                            chunk_id: chunk.chunk_id.clone(),
                            checksum: chunk.checksum.clone(),
                            size: chunk.size,
                        })
                        .collect()
                } else {
                    Vec::new()
                },
                inventory_digest: digest.clone(),
                has_inventory: include_inventory,
            };

            match send_heartbeat(&server, &addr, request).await {
                Ok(response) => {
                    leader_hint = Some(addr.clone());
                    acked_leader_and_digest = if response.resend_inventory {
                        None
                    } else {
                        Some((addr, digest.clone()))
                    };
                    delivered = true;
                    break;
                }
                Err(status) => {
                    if let Some(leader) = status_leader_hint(&status) {
                        leader_hint = Some(leader);
                    }
                }
            }
        }
        if !delivered {
            leader_hint = None;
        }
    }
}

/// Digest of a chunkserver's full inventory, stable across heartbeats as
/// long as the set of stored chunks is unchanged.
fn inventory_digest(inventory: &[ChunkInventoryEntry]) -> String {
    let mut hasher = Sha256::new();
    for chunk in inventory {
        hasher.update(chunk.chunk_id.as_bytes());
        hasher.update([0]);
        hasher.update(chunk.checksum.as_bytes());
        hasher.update([0]);
        hasher.update(chunk.size.to_le_bytes());
    }
    digest_hex(hasher)
}

async fn send_heartbeat(
    server: &ChunkServer,
    addr: &str,
    request: pb::HeartbeatRequest,
) -> Result<pb::HeartbeatResponse, Status> {
    let channel = server
        .inner
        .channels
        .get(addr)
        .map_err(|e| Status::unavailable(e.to_string()))?;
    let mut client = pb::metadata_service_client::MetadataServiceClient::new(channel);
    Ok(client.heartbeat(request).await?.into_inner())
}

fn status_leader_hint(status: &Status) -> Option<String> {
    status.message().strip_prefix("leader=").and_then(|msg| {
        let msg = msg.trim();
        if msg.is_empty() {
            None
        } else {
            Some(msg.to_string())
        }
    })
}

fn chunk_file_name(chunk_id: &str) -> String {
    format!("{chunk_id}.chunk")
}

fn chunk_key(chunk_id: &str) -> String {
    format!("{CHUNK_KEY_PREFIX}{chunk_id}")
}

fn internal_status(error: impl ToString) -> Status {
    Status::internal(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::chunk_service_server::ChunkService;
    use crate::util::{checksum_hex, unique_id};

    const CHUNK_ID: &str = "chunk";
    const DATA: &[u8] = b"healthy bytes";

    struct TestServer {
        grpc: ChunkGrpc,
        data_dir: PathBuf,
    }

    impl TestServer {
        /// Opens a chunkserver that stores one healthy copy of `DATA`.
        async fn with_chunk() -> Result<Self> {
            let data_dir = std::env::temp_dir().join(format!("rdfs-chunk-{}", unique_id("test")));
            let server = ChunkServer::open(ChunkServerConfig {
                node_id: "chunk-1".to_string(),
                addr: "127.0.0.1:0".to_string(),
                data_dir: data_dir.clone(),
                metadata_addrs: Vec::new(),
                capacity: 1 << 20,
            })
            .await?;
            let server = Self {
                grpc: ChunkGrpc { server },
                data_dir,
            };
            server.write().await?;
            assert!(server.lists_chunk().await?);
            Ok(server)
        }

        fn store(&self) -> &Arc<ChunkStore> {
            &self.grpc.server.inner.store
        }

        fn chunk_file(&self) -> PathBuf {
            let file_name = chunk_file_name(CHUNK_ID);
            self.data_dir.join("chunks").join(file_name)
        }

        async fn write(&self) -> Result<()> {
            let mut writer = self
                .store()
                .begin_write(CHUNK_ID, &checksum_hex(DATA), DATA.len() as u64)
                .await?;
            writer.append(DATA).await?;
            writer.finish().await
        }

        async fn open_read(&self) -> Result<ChunkStream> {
            let request = pb::GetChunkRequest {
                chunk_id: CHUNK_ID.to_string(),
            };
            let response = self.grpc.get_chunk(Request::new(request)).await?;
            Ok(response.into_inner())
        }

        /// Whether the chunk is in the inventory. The persisted record and the
        /// space accounting must agree, or a restart would bring the copy back.
        async fn lists_chunk(&self) -> Result<bool> {
            let listed = !self.store().inventory().await.is_empty();
            let persisted = self.store().db.get(chunk_key(CHUNK_ID))?.is_some();
            assert_eq!(persisted, listed);
            assert_eq!(self.store().used() > 0, listed);
            Ok(listed)
        }

        fn close(self) -> Result<()> {
            let Self { grpc, data_dir } = self;
            drop(grpc);
            std::fs::remove_dir_all(data_dir)?;
            Ok(())
        }
    }

    async fn read_to_end(mut stream: ChunkStream) -> Result<()> {
        while let Some(item) = stream.next().await {
            item?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn corrupt_copy_leaves_the_inventory_until_it_is_replaced() -> Result<()> {
        let server = TestServer::with_chunk().await?;

        fs::write(server.chunk_file(), b"corrupt bytes").await?;
        assert!(read_to_end(server.open_read().await?).await.is_err());
        assert!(!server.lists_chunk().await?);
        assert!(server.open_read().await.is_err());

        server.write().await?;
        assert!(server.lists_chunk().await?);
        read_to_end(server.open_read().await?).await?;
        server.close()
    }

    #[tokio::test]
    async fn missing_copy_leaves_the_inventory() -> Result<()> {
        let server = TestServer::with_chunk().await?;

        fs::remove_file(server.chunk_file()).await?;
        assert!(server.open_read().await.is_err());
        assert!(!server.lists_chunk().await?);
        server.close()
    }

    #[tokio::test]
    async fn deleting_a_discarded_copy_succeeds_and_removes_its_file() -> Result<()> {
        let server = TestServer::with_chunk().await?;

        fs::write(server.chunk_file(), b"corrupt bytes").await?;
        assert!(read_to_end(server.open_read().await?).await.is_err());
        assert!(server.chunk_file().exists());

        server.store().delete_chunk(CHUNK_ID).await?;
        assert!(!server.chunk_file().exists());
        server.store().delete_chunk(CHUNK_ID).await?;
        assert!(!server.lists_chunk().await?);
        server.close()
    }

    #[tokio::test]
    async fn copy_replaced_during_a_corrupt_read_stays_in_the_inventory() -> Result<()> {
        let server = TestServer::with_chunk().await?;

        fs::write(server.chunk_file(), b"corrupt bytes").await?;
        let corrupt_read = server.open_read().await?;
        server.write().await?;
        assert!(read_to_end(corrupt_read).await.is_err());

        assert!(server.lists_chunk().await?);
        read_to_end(server.open_read().await?).await?;
        server.close()
    }
}
