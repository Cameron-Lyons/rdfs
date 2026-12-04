use crate::model::{
    ChunkInventoryEntry, ChunkPlacementModel, ChunkRecord, ChunkReplicaAssignment,
    ChunkServerState, ChunkTombstone, CommitChunkModel, DirectoryRecord, ErasureGroupLink,
    FileInfoModel, FileManifestModel, FileRecord, MetadataCommand, MetadataResponse,
    MetadataStateMachine, NamespaceEntry, PendingChunk, PendingShard, RepairTask, ReplicaPointer,
    UploadModeModel, UploadSessionModel, UploadSessionState,
};
use crate::net::ChannelCache;
use crate::path::{is_child_of, normalize_path, parent_path};
use crate::pb;
use crate::raft::{MetaNodeId, MetaRaft, MetaTypeConfig};
use crate::util::{checksum_hex, now_millis, unique_id};
use anyhow::{Result, bail};
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use openraft::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::error::{ForwardToLeader, NetworkError, RPCError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::SnapshotResponse;
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
    RaftStateMachine, Snapshot,
};
use openraft::{
    BasicNode, ChangeMembers, Config, EntryPayload, ReadPolicy, SnapshotMeta, StoredMembership,
};
use rocksdb::{DB, Options};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::io::{self, Cursor};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{RwLock, watch};
use tonic::transport::{Channel, Server};
use tonic::{Request, Response, Status};

const LOG_PREFIX: &str = "log/";
const VOTE_KEY: &[u8] = b"vote";
const COMMITTED_KEY: &[u8] = b"committed";
const LAST_PURGED_KEY: &[u8] = b"last_purged";
const SNAPSHOT_META_KEY: &[u8] = b"snapshot_meta";
const SNAPSHOT_DATA_KEY: &[u8] = b"snapshot_data";
const ACTIVE_CHUNKSERVER_WINDOW_MS: u64 = 15_000;
const LEASE_TTL_MS: u64 = 30_000;
const GC_GRACE_MS: u64 = 30_000;
/// How many tombstoned chunks the GC loop deletes concurrently.
const GC_CONCURRENCY: usize = 8;
/// How many chunks the repair loop re-replicates concurrently.
const REPAIR_CONCURRENCY: usize = 4;

#[derive(Debug, Clone)]
struct MetaSnapshot {
    meta: SnapshotMetaOf<MetaTypeConfig>,
    data: Vec<u8>,
}

pub struct MetaStore {
    db: Arc<DB>,
    vote: RwLock<Option<VoteOf<MetaTypeConfig>>>,
    committed: RwLock<Option<LogIdOf<MetaTypeConfig>>>,
    last_purged: RwLock<Option<LogIdOf<MetaTypeConfig>>>,
    log: RwLock<BTreeMap<u64, EntryOf<MetaTypeConfig>>>,
    state_machine: RwLock<MetadataStateMachine>,
    current_snapshot: RwLock<Option<MetaSnapshot>>,
}

impl MetaStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Arc<Self>> {
        let mut options = Options::default();
        options.create_if_missing(true);
        let db = Arc::new(DB::open(&options, path)?);

        let vote = load_json(&db, VOTE_KEY)?;
        let committed = load_json(&db, COMMITTED_KEY)?;
        let last_purged = load_json(&db, LAST_PURGED_KEY)?;
        let snapshot_meta: Option<SnapshotMetaOf<MetaTypeConfig>> =
            load_json(&db, SNAPSHOT_META_KEY)?;
        let snapshot_data: Option<Vec<u8>> = load_json(&db, SNAPSHOT_DATA_KEY)?;

        // The state machine is kept in memory and made durable through
        // snapshots plus the persisted log: recovery starts from the latest
        // snapshot (or an empty namespace) and Raft re-applies the remaining
        // committed log entries. This keeps applies O(entry) instead of
        // re-serializing the whole state machine on every write.
        let state_machine = match &snapshot_data {
            Some(data) => serde_json::from_slice(data)?,
            None => MetadataStateMachine::default(),
        };

        let mut log = BTreeMap::new();
        for item in db.iterator(rocksdb::IteratorMode::Start) {
            let (key, value) = item?;
            let Ok(key) = std::str::from_utf8(&key) else {
                continue;
            };
            if !key.starts_with(LOG_PREFIX) {
                continue;
            }
            let entry: EntryOf<MetaTypeConfig> = serde_json::from_slice(&value)?;
            log.insert(entry.index(), entry);
        }

        let current_snapshot = match (snapshot_meta, snapshot_data) {
            (Some(meta), Some(data)) => Some(MetaSnapshot { meta, data }),
            _ => None,
        };

        Ok(Arc::new(Self {
            db,
            vote: RwLock::new(vote),
            committed: RwLock::new(committed),
            last_purged: RwLock::new(last_purged),
            log: RwLock::new(log),
            state_machine: RwLock::new(state_machine),
            current_snapshot: RwLock::new(current_snapshot),
        }))
    }

    async fn state_snapshot(&self) -> MetadataStateMachine {
        self.state_machine.read().await.clone()
    }

    /// Runs `f` against the current state machine under a read lock, without
    /// cloning the state.
    async fn with_state<R>(&self, f: impl FnOnce(&MetadataStateMachine) -> R) -> R {
        let state = self.state_machine.read().await;
        f(&state)
    }
}

impl RaftLogReader<MetaTypeConfig> for Arc<MetaStore> {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + openraft::OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<EntryOf<MetaTypeConfig>>> {
        let log = self.log.read().await;
        Ok(log.range(range).map(|(_, entry)| entry.clone()).collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<MetaTypeConfig>>> {
        Ok(*self.vote.read().await)
    }
}

impl RaftSnapshotBuilder<MetaTypeConfig> for Arc<MetaStore> {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(
        &mut self,
    ) -> io::Result<SnapshotOf<MetaTypeConfig, Self::SnapshotData>> {
        let state = self.state_machine.read().await.clone();
        let data = serde_json::to_vec(&state)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        let meta = SnapshotMeta {
            last_log_id: state.last_applied_log,
            last_membership: state.last_membership.clone(),
        };

        put_json(&self.db, SNAPSHOT_META_KEY, &meta)?;
        put_json(&self.db, SNAPSHOT_DATA_KEY, &data)?;

        *self.current_snapshot.write().await = Some(MetaSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        });

        Ok(Snapshot {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftLogStorage<MetaTypeConfig> for Arc<MetaStore> {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<MetaTypeConfig>> {
        let last_purged_log_id = *self.last_purged.read().await;
        let last_log_id = self
            .log
            .read()
            .await
            .values()
            .next_back()
            .map(|entry| entry.log_id())
            .or(last_purged_log_id);
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<MetaTypeConfig>) -> io::Result<()> {
        *self.vote.write().await = Some(*vote);
        put_json(&self.db, VOTE_KEY, vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<MetaTypeConfig>>,
    ) -> io::Result<()> {
        *self.committed.write().await = committed;
        put_json(&self.db, COMMITTED_KEY, &committed)
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogIdOf<MetaTypeConfig>>> {
        Ok(*self.committed.read().await)
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<MetaTypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<MetaTypeConfig>> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        let mut log_guard = self.log.write().await;
        let mut batch = rocksdb::WriteBatch::default();
        for entry in entries {
            let bytes = serde_json::to_vec(&entry)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
            batch.put(log_key(entry.index()), bytes);
            log_guard.insert(entry.index(), entry);
        }
        self.db.write(batch).map_err(rocksdb_err_to_io)?;
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<MetaTypeConfig>>,
    ) -> io::Result<()> {
        let start_index = last_log_id.map(|log_id| log_id.index() + 1).unwrap_or(0);
        let mut log_guard = self.log.write().await;
        let keys: Vec<u64> = log_guard
            .range(start_index..)
            .map(|(idx, _)| *idx)
            .collect();
        let mut batch = rocksdb::WriteBatch::default();
        for key in keys {
            log_guard.remove(&key);
            batch.delete(log_key(key));
        }
        self.db.write(batch).map_err(rocksdb_err_to_io)?;
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<MetaTypeConfig>) -> io::Result<()> {
        *self.last_purged.write().await = Some(log_id);
        put_json(&self.db, LAST_PURGED_KEY, &Some(log_id))?;

        let mut log_guard = self.log.write().await;
        let keys: Vec<u64> = log_guard
            .range(..=log_id.index())
            .map(|(idx, _)| *idx)
            .collect();
        let mut batch = rocksdb::WriteBatch::default();
        for key in keys {
            log_guard.remove(&key);
            batch.delete(log_key(key));
        }
        self.db.write(batch).map_err(rocksdb_err_to_io)?;
        Ok(())
    }
}

impl RaftStateMachine<MetaTypeConfig> for Arc<MetaStore> {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(
        Option<LogIdOf<MetaTypeConfig>>,
        StoredMembershipOf<MetaTypeConfig>,
    )> {
        let state = self.state_machine.read().await;
        Ok((state.last_applied_log, state.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: Stream<Item = Result<EntryResponder<MetaTypeConfig>, io::Error>>
            + Unpin
            + openraft::OptionalSend,
    {
        let mut state = self.state_machine.write().await;
        while let Some((entry, responder)) = entries.try_next().await? {
            state.last_applied_log = Some(entry.log_id);
            let response = match entry.payload {
                EntryPayload::Blank => MetadataResponse::Ack,
                EntryPayload::Membership(ref membership) => {
                    state.last_membership =
                        StoredMembership::new(Some(entry.log_id), membership.clone());
                    MetadataResponse::Ack
                }
                EntryPayload::Normal(ref command) => {
                    match apply_command(&mut state, command.clone()) {
                        Ok(response) => response,
                        Err(error) => MetadataResponse::Error(error.to_string()),
                    }
                }
            };

            if let Some(responder) = responder {
                responder.send(response);
            }
        }

        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<MetaTypeConfig>,
        snapshot: Self::SnapshotData,
    ) -> io::Result<()> {
        let data = snapshot.into_inner();
        let state: MetadataStateMachine = serde_json::from_slice(&data)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

        put_json(&self.db, SNAPSHOT_META_KEY, meta)?;
        put_json(&self.db, SNAPSHOT_DATA_KEY, &data)?;

        *self.state_machine.write().await = state;
        *self.current_snapshot.write().await = Some(MetaSnapshot {
            meta: meta.clone(),
            data,
        });
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<SnapshotOf<MetaTypeConfig, Self::SnapshotData>>> {
        Ok(self
            .current_snapshot
            .read()
            .await
            .clone()
            .map(|snapshot| Snapshot {
                meta: snapshot.meta,
                snapshot: Cursor::new(snapshot.data),
            }))
    }
}

#[derive(Clone)]
pub struct MetadataNode {
    inner: Arc<MetadataNodeInner>,
}

struct MetadataNodeInner {
    id: MetaNodeId,
    addr: String,
    incoming: std::sync::Mutex<Option<tonic::transport::server::TcpIncoming>>,
    raft: MetaRaft,
    store: Arc<MetaStore>,
    peers: BTreeMap<MetaNodeId, String>,
    channels: Arc<ChannelCache>,
    shutdown: watch::Sender<bool>,
}

#[derive(Debug, Clone)]
pub struct MetadataNodeConfig {
    pub id: MetaNodeId,
    pub addr: String,
    pub data_dir: PathBuf,
    pub peers: BTreeMap<MetaNodeId, String>,
}

impl MetadataNode {
    pub async fn open(config: MetadataNodeConfig) -> Result<Self> {
        tokio::fs::create_dir_all(&config.data_dir).await?;

        // Binding up front means `addr()` reports the real port even when
        // the config asked for an ephemeral one, and the node's own entry in
        // the peer map always carries the bound address.
        let (incoming, addr) = crate::net::bind_server(&config.addr)?;
        let mut peers = config.peers;
        peers.insert(config.id, addr.clone());

        let store = MetaStore::open(config.data_dir.join("rocksdb"))?;
        let election_bias_ms = config.id.saturating_sub(1) * 400;
        let raft_config = Arc::new(
            Config {
                cluster_name: "rdfs-meta".to_string(),
                heartbeat_interval: 150,
                election_timeout_min: 500 + election_bias_ms,
                election_timeout_max: 700 + election_bias_ms,
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(256),
                enable_leader_restore: Some(false),
                ..Default::default()
            }
            .validate()?,
        );
        let channels = Arc::new(ChannelCache::default());
        let network = MetaNetworkFactory {
            channels: channels.clone(),
        };
        let raft = MetaRaft::new(
            config.id,
            raft_config,
            network,
            store.clone(),
            store.clone(),
        )
        .await?;
        let (shutdown, _) = watch::channel(false);

        Ok(Self {
            inner: Arc::new(MetadataNodeInner {
                id: config.id,
                addr,
                incoming: std::sync::Mutex::new(Some(incoming)),
                raft,
                store,
                peers,
                channels,
                shutdown,
            }),
        })
    }

    pub fn addr(&self) -> &str {
        &self.inner.addr
    }

    pub fn id(&self) -> MetaNodeId {
        self.inner.id
    }

    pub async fn bootstrap_cluster(&self) -> Result<()> {
        let nodes = self
            .inner
            .peers
            .iter()
            .map(|(id, addr)| (*id, BasicNode::new(addr)))
            .collect::<BTreeMap<_, _>>();
        let _ = self.inner.raft.initialize(nodes).await;
        Ok(())
    }

    pub async fn serve(self, bootstrap: bool) -> Result<()> {
        let incoming = self
            .inner
            .incoming
            .lock()
            .expect("listener lock poisoned")
            .take()
            .ok_or_else(|| anyhow::anyhow!("metadata node is already serving"))?;
        let meta_service = MetadataGrpc { node: self.clone() };
        let raft_service = InternalRaftGrpc { node: self.clone() };
        let mut shutdown = self.inner.shutdown.subscribe();

        tokio::spawn(gc_loop(self.clone()));
        tokio::spawn(repair_loop(self.clone()));

        if bootstrap {
            let node = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let _ = node.bootstrap_cluster().await;
            });
        }

        Server::builder()
            .add_service(pb::metadata_service_server::MetadataServiceServer::new(
                meta_service,
            ))
            .add_service(pb::raft_service_server::RaftServiceServer::new(
                raft_service,
            ))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown.changed().await;
            })
            .await?;
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<()> {
        let _ = self.inner.shutdown.send(true);
        self.inner.raft.shutdown().await?;
        Ok(())
    }

    /// Runs `f` against the state machine after establishing a leader lease,
    /// so reads are linearizable without cloning the state per request.
    async fn with_linearized_state<R>(
        &self,
        f: impl FnOnce(&MetadataStateMachine) -> R,
    ) -> Result<R, Status> {
        self.inner
            .raft
            .ensure_linearizable(ReadPolicy::LeaseRead)
            .await
            .map_err(|e| self.status_from_raft_error(e))?;
        Ok(self.inner.store.with_state(f).await)
    }

    fn forward_status(&self) -> Status {
        match self.inner.raft.as_leader() {
            Ok(_) => Status::internal("node became leader unexpectedly"),
            Err(ForwardToLeader {
                leader_node: Some(node),
                ..
            }) => Status::unavailable(format!("leader={}", node.addr)),
            Err(_) => Status::unavailable("leader="),
        }
    }

    fn status_from_raft_error<E: std::error::Error>(
        &self,
        error: RaftError<MetaTypeConfig, E>,
    ) -> Status {
        match error {
            RaftError::APIError(_) => self.forward_status(),
            RaftError::Fatal(err) => Status::internal(err.to_string()),
        }
    }

    async fn write_command(&self, command: MetadataCommand) -> Result<MetadataResponse, Status> {
        let result = self
            .inner
            .raft
            .client_write(command)
            .await
            .map_err(|e| self.status_from_raft_error(e))?;

        Ok(result.data)
    }

    fn response_as_ack(response: MetadataResponse) -> Result<(), Status> {
        match response {
            MetadataResponse::Ack => Ok(()),
            MetadataResponse::Error(error) => Err(Status::failed_precondition(error)),
            other => Err(Status::internal(format!("unexpected response: {other:?}"))),
        }
    }

    fn response_as_file_info(response: MetadataResponse) -> Result<pb::FileInfo, Status> {
        match response {
            MetadataResponse::FileInfo(info) => Ok(info.to_proto()),
            MetadataResponse::Error(error) => Err(Status::failed_precondition(error)),
            other => Err(Status::internal(format!("unexpected response: {other:?}"))),
        }
    }

    fn response_as_upload(response: MetadataResponse) -> Result<pb::UploadSession, Status> {
        match response {
            MetadataResponse::UploadSession(upload) => Ok(upload.to_proto()),
            MetadataResponse::Error(error) => Err(Status::failed_precondition(error)),
            other => Err(Status::internal(format!("unexpected response: {other:?}"))),
        }
    }

    fn response_as_chunk_placement(
        response: MetadataResponse,
    ) -> Result<pb::ChunkPlacement, Status> {
        match response {
            MetadataResponse::ChunkPlacement(placement) => Ok(placement.to_proto()),
            MetadataResponse::Error(error) => Err(Status::failed_precondition(error)),
            other => Err(Status::internal(format!("unexpected response: {other:?}"))),
        }
    }

    async fn cluster_membership(&self) -> Result<pb::ClusterMembership, Status> {
        self.with_linearized_state(cluster_membership_to_proto)
            .await
    }

    /// Returns the stored membership plus the current voter set under a
    /// leader lease.
    async fn membership_view(
        &self,
    ) -> Result<(StoredMembershipOf<MetaTypeConfig>, BTreeSet<MetaNodeId>), Status> {
        self.with_linearized_state(|state| {
            (
                state.last_membership.clone(),
                state.last_membership.voter_ids().collect::<BTreeSet<_>>(),
            )
        })
        .await
    }

    async fn add_metadata_node(
        &self,
        node_id: MetaNodeId,
        addr: String,
        promote_to_voter: bool,
    ) -> Result<pb::ClusterMembership, Status> {
        let (stored_membership, current_voters) = self.membership_view().await?;
        let membership = stored_membership.membership();

        if let Some(existing) = membership.get_node(&node_id) {
            if existing.addr != addr {
                return Err(Status::already_exists(format!(
                    "metadata node {node_id} already exists at {}",
                    existing.addr
                )));
            }
            if promote_to_voter && !current_voters.contains(&node_id) {
                let mut next_voters = current_voters;
                next_voters.insert(node_id);
                self.inner
                    .raft
                    .change_membership(next_voters, false)
                    .await
                    .map_err(|e| self.status_from_raft_error(e))?;
            }
            return self.cluster_membership().await;
        }

        self.inner
            .raft
            .add_learner(node_id, BasicNode::new(addr), true)
            .await
            .map_err(|e| self.status_from_raft_error(e))?;

        if promote_to_voter {
            let mut next_voters = current_voters;
            next_voters.insert(node_id);
            self.inner
                .raft
                .change_membership(next_voters, false)
                .await
                .map_err(|e| self.status_from_raft_error(e))?;
        }

        self.cluster_membership().await
    }

    async fn remove_metadata_node(
        &self,
        node_id: MetaNodeId,
        retain_as_learner: bool,
    ) -> Result<pb::ClusterMembership, Status> {
        let (stored_membership, current_voters) = self.membership_view().await?;
        let membership = stored_membership.membership();

        if membership.get_node(&node_id).is_none() {
            return Err(Status::not_found(format!("metadata node {node_id}")));
        }

        if node_id == self.inner.id && current_voters.contains(&node_id) {
            return Err(Status::failed_precondition(
                "leader cannot remove itself from the voter set",
            ));
        }

        if current_voters.contains(&node_id) {
            let mut next_voters = current_voters;
            next_voters.remove(&node_id);
            if next_voters.is_empty() {
                return Err(Status::failed_precondition("cannot remove the last voter"));
            }
            self.inner
                .raft
                .change_membership(next_voters, retain_as_learner)
                .await
                .map_err(|e| self.status_from_raft_error(e))?;
        } else {
            self.inner
                .raft
                .change_membership(ChangeMembers::RemoveNodes(BTreeSet::from([node_id])), false)
                .await
                .map_err(|e| self.status_from_raft_error(e))?;
        }

        self.cluster_membership().await
    }

    async fn replace_metadata_node(
        &self,
        old_node_id: MetaNodeId,
        new_node_id: MetaNodeId,
        new_addr: String,
    ) -> Result<pb::ClusterMembership, Status> {
        if old_node_id == new_node_id {
            return Err(Status::invalid_argument(
                "replacement node id must differ from the old node id",
            ));
        }

        let (stored_membership, current_voters) = self.membership_view().await?;
        let membership = stored_membership.membership();

        if membership.get_node(&old_node_id).is_none() {
            return Err(Status::not_found(format!("metadata node {old_node_id}")));
        }
        if membership.get_node(&new_node_id).is_some() {
            return Err(Status::already_exists(format!(
                "metadata node {new_node_id}"
            )));
        }
        if old_node_id == self.inner.id && current_voters.contains(&old_node_id) {
            return Err(Status::failed_precondition(
                "leader cannot replace itself as a voter",
            ));
        }

        self.inner
            .raft
            .add_learner(new_node_id, BasicNode::new(new_addr), true)
            .await
            .map_err(|e| self.status_from_raft_error(e))?;

        if current_voters.contains(&old_node_id) {
            let mut next_voters = current_voters;
            next_voters.remove(&old_node_id);
            next_voters.insert(new_node_id);
            self.inner
                .raft
                .change_membership(next_voters, false)
                .await
                .map_err(|e| self.status_from_raft_error(e))?;
        } else {
            self.inner
                .raft
                .change_membership(
                    ChangeMembers::RemoveNodes(BTreeSet::from([old_node_id])),
                    false,
                )
                .await
                .map_err(|e| self.status_from_raft_error(e))?;
        }

        self.cluster_membership().await
    }
}

#[derive(Clone)]
struct MetadataGrpc {
    node: MetadataNode,
}

#[tonic::async_trait]
impl pb::metadata_service_server::MetadataService for MetadataGrpc {
    async fn stat(
        &self,
        request: Request<pb::StatRequest>,
    ) -> Result<Response<pb::FileInfo>, Status> {
        let path = normalize_path(&request.into_inner().path).map_err(invalid_argument)?;
        let info = self
            .node
            .with_linearized_state(|state| state.entries.get(&path).map(|entry| entry.info()))
            .await?
            .ok_or_else(|| Status::not_found(path))?;
        Ok(Response::new(info.to_proto()))
    }

    async fn list(
        &self,
        request: Request<pb::ListRequest>,
    ) -> Result<Response<pb::ListResponse>, Status> {
        let path = request.into_inner().path;
        let entries = self
            .node
            .with_linearized_state(|state| state.list_directory(&path))
            .await?
            .map_err(invalid_argument)?;
        Ok(Response::new(pb::ListResponse {
            entries: entries.into_iter().map(|entry| entry.to_proto()).collect(),
        }))
    }

    async fn mkdir(
        &self,
        request: Request<pb::MkdirRequest>,
    ) -> Result<Response<pb::FileInfo>, Status> {
        let response = self
            .node
            .write_command(MetadataCommand::Mkdir {
                path: request.into_inner().path,
            })
            .await?;
        Ok(Response::new(MetadataNode::response_as_file_info(
            response,
        )?))
    }

    async fn delete(
        &self,
        request: Request<pb::DeleteRequest>,
    ) -> Result<Response<pb::Empty>, Status> {
        let response = self
            .node
            .write_command(MetadataCommand::Delete {
                path: request.into_inner().path,
                now_ms: now_millis(),
                gc_grace_ms: GC_GRACE_MS,
            })
            .await?;
        MetadataNode::response_as_ack(response)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn open_file(
        &self,
        request: Request<pb::OpenFileRequest>,
    ) -> Result<Response<pb::FileManifest>, Status> {
        let path = normalize_path(&request.into_inner().path).map_err(invalid_argument)?;
        let manifest = self
            .node
            .with_linearized_state(|state| match state.entries.get(&path) {
                Some(NamespaceEntry::File(file)) => Some(file_manifest_to_proto(state, file)),
                _ => None,
            })
            .await?
            .ok_or_else(|| Status::not_found(path))?;
        Ok(Response::new(manifest))
    }

    async fn begin_upload(
        &self,
        request: Request<pb::BeginUploadRequest>,
    ) -> Result<Response<pb::UploadSession>, Status> {
        let request = request.into_inner();
        let response = self
            .node
            .write_command(MetadataCommand::BeginUpload {
                upload_id: unique_id(&self.node.inner.id.to_string()),
                path: request.path,
                mode: UploadModeModel::try_from(request.mode).map_err(invalid_argument)?,
                replication_factor: request.replication_factor.max(1),
                chunk_size: request.chunk_size.max(1),
                data_shards: request.data_shards,
                parity_shards: request.parity_shards,
                now_ms: now_millis(),
                lease_ttl_ms: LEASE_TTL_MS,
            })
            .await?;
        Ok(Response::new(MetadataNode::response_as_upload(response)?))
    }

    async fn allocate_chunk(
        &self,
        request: Request<pb::AllocateChunkRequest>,
    ) -> Result<Response<pb::ChunkPlacement>, Status> {
        let request = request.into_inner();
        let response = self
            .node
            .write_command(MetadataCommand::AllocateChunk {
                upload_id: request.upload_id,
                chunk_id: unique_id(&self.node.inner.id.to_string()),
                size: request.size,
                checksum: request.checksum,
                shard_chunk_ids: request
                    .shard_checksums
                    .iter()
                    .map(|_| unique_id(&self.node.inner.id.to_string()))
                    .collect(),
                shard_checksums: request.shard_checksums,
                shard_size: request.shard_size,
                now_ms: now_millis(),
            })
            .await?;
        Ok(Response::new(MetadataNode::response_as_chunk_placement(
            response,
        )?))
    }

    async fn commit_upload(
        &self,
        request: Request<pb::CommitUploadRequest>,
    ) -> Result<Response<pb::FileManifest>, Status> {
        let request = request.into_inner();
        let chunks = request
            .chunks
            .into_iter()
            .map(CommitChunkModel::try_from)
            .collect::<Result<Vec<_>>>()
            .map_err(invalid_argument)?;
        let response = self
            .node
            .write_command(MetadataCommand::CommitUpload {
                upload_id: request.upload_id,
                chunks,
                replace_from: request.replace_from,
                replace_len: request.replace_len,
                now_ms: now_millis(),
                gc_grace_ms: GC_GRACE_MS,
            })
            .await?;
        Ok(Response::new(match response {
            MetadataResponse::FileManifest(manifest) => {
                self.node
                    .inner
                    .store
                    .with_state(|state| match state.entries.get(&manifest.info.path) {
                        Some(NamespaceEntry::File(file)) => file_manifest_to_proto(state, file),
                        _ => manifest.to_proto(|node_id| state.chunk_server_addr(node_id)),
                    })
                    .await
            }
            MetadataResponse::Error(error) => return Err(Status::failed_precondition(error)),
            other => return Err(Status::internal(format!("unexpected response: {other:?}"))),
        }))
    }

    async fn report_replica_failure(
        &self,
        request: Request<pb::ReportReplicaFailureRequest>,
    ) -> Result<Response<pb::Empty>, Status> {
        let request = request.into_inner();
        let response = self
            .node
            .write_command(MetadataCommand::ReportReplicaFailure {
                chunk_id: request.chunk_id,
                node_id: request.node_id,
                reason: request.reason,
            })
            .await?;
        MetadataNode::response_as_ack(response)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn heartbeat(
        &self,
        request: Request<pb::HeartbeatRequest>,
    ) -> Result<Response<pb::HeartbeatResponse>, Status> {
        let request = request.into_inner();
        let inventory = request.has_inventory.then(|| {
            request
                .inventory
                .into_iter()
                .map(|chunk| ChunkInventoryEntry {
                    chunk_id: chunk.chunk_id,
                    checksum: chunk.checksum,
                    size: chunk.size,
                })
                .collect()
        });

        let response = self
            .node
            .write_command(MetadataCommand::Heartbeat {
                node_id: request.node_id,
                addr: request.addr,
                capacity: request.capacity,
                used: request.used,
                inventory,
                inventory_digest: request.inventory_digest,
                now_ms: now_millis(),
            })
            .await?;
        match response {
            MetadataResponse::HeartbeatAck { resend_inventory } => {
                Ok(Response::new(pb::HeartbeatResponse { resend_inventory }))
            }
            MetadataResponse::Error(error) => Err(Status::failed_precondition(error)),
            other => Err(Status::internal(format!("unexpected response: {other:?}"))),
        }
    }

    async fn get_cluster_membership(
        &self,
        _request: Request<pb::Empty>,
    ) -> Result<Response<pb::ClusterMembership>, Status> {
        Ok(Response::new(self.node.cluster_membership().await?))
    }

    async fn add_metadata_node(
        &self,
        request: Request<pb::AddMetadataNodeRequest>,
    ) -> Result<Response<pb::ClusterMembership>, Status> {
        let request = request.into_inner();
        Ok(Response::new(
            self.node
                .add_metadata_node(request.node_id, request.addr, request.promote_to_voter)
                .await?,
        ))
    }

    async fn remove_metadata_node(
        &self,
        request: Request<pb::RemoveMetadataNodeRequest>,
    ) -> Result<Response<pb::ClusterMembership>, Status> {
        let request = request.into_inner();
        Ok(Response::new(
            self.node
                .remove_metadata_node(request.node_id, request.retain_as_learner)
                .await?,
        ))
    }

    async fn replace_metadata_node(
        &self,
        request: Request<pb::ReplaceMetadataNodeRequest>,
    ) -> Result<Response<pb::ClusterMembership>, Status> {
        let request = request.into_inner();
        Ok(Response::new(
            self.node
                .replace_metadata_node(request.old_node_id, request.new_node_id, request.new_addr)
                .await?,
        ))
    }
}

#[derive(Clone)]
struct InternalRaftGrpc {
    node: MetadataNode,
}

#[tonic::async_trait]
impl pb::raft_service_server::RaftService for InternalRaftGrpc {
    async fn append_entries(
        &self,
        request: Request<pb::JsonEnvelope>,
    ) -> Result<Response<pb::JsonEnvelope>, Status> {
        let rpc = decode_json(request.into_inner().json)?;
        let result = self
            .node
            .inner
            .raft
            .append_entries(rpc)
            .await
            .map_err(|e| Status::internal(format!("Raft error: {}", e)))?;
        let response = openraft::raft::AppendEntriesResponse::from(result);
        Ok(Response::new(pb::JsonEnvelope {
            json: encode_json(&response)?,
        }))
    }

    async fn vote(
        &self,
        request: Request<pb::JsonEnvelope>,
    ) -> Result<Response<pb::JsonEnvelope>, Status> {
        let rpc = decode_json(request.into_inner().json)?;
        let result = self.node.inner.raft.vote(rpc).await;
        Ok(Response::new(pb::JsonEnvelope {
            json: encode_json(&result)?,
        }))
    }

    async fn install_snapshot(
        &self,
        request: Request<pb::InstallSnapshotRequest>,
    ) -> Result<Response<pb::JsonEnvelope>, Status> {
        let request = request.into_inner();
        let vote = decode_json(request.vote_json)?;
        let meta = decode_json(request.meta_json)?;
        let snapshot = Snapshot {
            meta,
            snapshot: Cursor::new(request.snapshot),
        };
        let result = self
            .node
            .inner
            .raft
            .install_full_snapshot(vote, snapshot)
            .await;
        Ok(Response::new(pb::JsonEnvelope {
            json: encode_json(&result)?,
        }))
    }
}

#[derive(Clone)]
struct MetaNetworkFactory {
    channels: Arc<ChannelCache>,
}

#[derive(Clone)]
struct MetaNetworkClient {
    target_node: BasicNode,
    channels: Arc<ChannelCache>,
}

impl RaftNetworkFactory<MetaTypeConfig> for MetaNetworkFactory {
    type Network = MetaNetworkClient;

    async fn new_client(&mut self, _target: MetaNodeId, node: &BasicNode) -> Self::Network {
        MetaNetworkClient {
            target_node: node.clone(),
            channels: self.channels.clone(),
        }
    }
}

impl MetaNetworkClient {
    fn client(
        &self,
    ) -> Result<pb::raft_service_client::RaftServiceClient<Channel>, RPCError<MetaTypeConfig>> {
        let channel = self
            .channels
            .get(&self.target_node.addr)
            .map_err(|e| RPCError::Network(NetworkError::from_string(e.to_string())))?;
        Ok(pb::raft_service_client::RaftServiceClient::new(channel))
    }
}

impl RaftNetworkV2<MetaTypeConfig> for MetaNetworkClient {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: openraft::raft::AppendEntriesRequest<MetaTypeConfig>,
        _option: RPCOption,
    ) -> Result<openraft::raft::AppendResult<MetaTypeConfig>, RPCError<MetaTypeConfig>> {
        let prev_log_id = rpc.prev_log_id;
        let last_log_id = rpc.entries.last().map(|e| e.log_id).or(prev_log_id);

        let mut client = self.client()?;
        let response = client
            .append_entries(pb::JsonEnvelope {
                json: encode_json(&rpc).map_err(network_error)?,
            })
            .await
            .map_err(map_transport_error::<MetaTypeConfig>)?;

        let append_resp: openraft::raft::AppendEntriesResponse<MetaTypeConfig> =
            decode_json(response.into_inner().json).map_err(network_error)?;
        Ok(append_resp.into_append_result(prev_log_id, last_log_id))
    }

    async fn vote(
        &mut self,
        rpc: openraft::raft::VoteRequest<MetaTypeConfig>,
        _option: RPCOption,
    ) -> Result<openraft::raft::VoteResponse<MetaTypeConfig>, RPCError<MetaTypeConfig>> {
        let mut client = self.client()?;
        let response = client
            .vote(pb::JsonEnvelope {
                json: encode_json(&rpc).map_err(network_error)?,
            })
            .await
            .map_err(map_transport_error::<MetaTypeConfig>)?;
        decode_json(response.into_inner().json).map_err(network_error)?
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<MetaTypeConfig>,
        snapshot: SnapshotOf<MetaTypeConfig, Self::SnapshotData>,
        _cancel: impl std::future::Future<Output = openraft::error::ReplicationClosed>
        + openraft::OptionalSend
        + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<MetaTypeConfig>, openraft::error::StreamingError<MetaTypeConfig>>
    {
        let mut client = self.client().map_err(|error| match error {
            RPCError::Unreachable(unreachable) => {
                openraft::error::StreamingError::Unreachable(unreachable)
            }
            RPCError::Network(network) => openraft::error::StreamingError::Network(network),
            RPCError::Timeout(timeout) => openraft::error::StreamingError::Network(
                NetworkError::from_string(timeout.to_string()),
            ),
            RPCError::RemoteError(remote) => openraft::error::StreamingError::Network(
                NetworkError::from_string(remote.to_string()),
            ),
        })?;
        let response = client
            .install_snapshot(pb::InstallSnapshotRequest {
                vote_json: encode_json(&vote)
                    .map_err(|e| openraft::error::StreamingError::Network(NetworkError::new(&e)))?,
                meta_json: encode_json(&snapshot.meta)
                    .map_err(|e| openraft::error::StreamingError::Network(NetworkError::new(&e)))?,
                snapshot: snapshot.snapshot.into_inner(),
            })
            .await
            .map_err(|e| openraft::error::StreamingError::Network(NetworkError::new(&e)))?;
        decode_json(response.into_inner().json)
            .map_err(|e| openraft::error::StreamingError::Network(NetworkError::new(&e)))?
    }

    fn backoff(&self) -> Option<openraft::network::Backoff> {
        Some(openraft::network::Backoff::new(std::iter::repeat(
            Duration::from_millis(250),
        )))
    }
}

async fn gc_loop(node: MetadataNode) {
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    let mut shutdown = node.inner.shutdown.subscribe();
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = interval.tick() => {}
        }
        if !node.inner.raft.is_leader() {
            continue;
        }

        // Cheap idle check before cloning any state.
        let has_due = node
            .inner
            .store
            .with_state(|state| {
                state
                    .tombstones
                    .values()
                    .any(|tombstone| tombstone.delete_after_unix_ms <= now_millis())
            })
            .await;
        if !has_due {
            continue;
        }

        let state = node.inner.store.state_snapshot().await;
        let due = state
            .tombstones
            .values()
            .filter(|tombstone| tombstone.delete_after_unix_ms <= now_millis())
            .cloned()
            .collect::<Vec<_>>();
        if due.is_empty() {
            continue;
        }

        let state = &state;
        let node_ref = &node;
        let completed = stream::iter(due)
            .map(|tombstone| async move {
                let mut ok = true;
                for replica in &tombstone.replicas {
                    let Some(addr) = state.chunk_server_addr(&replica.node_id) else {
                        ok = false;
                        continue;
                    };
                    if delete_chunk(&node_ref.inner.channels, &addr, &tombstone.chunk_id)
                        .await
                        .is_err()
                    {
                        ok = false;
                    }
                }
                ok.then_some(tombstone.chunk_id)
            })
            .buffer_unordered(GC_CONCURRENCY)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();

        if !completed.is_empty() {
            let _ = node
                .write_command(MetadataCommand::AckGarbage {
                    chunk_ids: completed,
                })
                .await;
        }
    }
}

async fn repair_loop(node: MetadataNode) {
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    let mut shutdown = node.inner.shutdown.subscribe();
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = interval.tick() => {}
        }
        if !node.inner.raft.is_leader() {
            continue;
        }

        // Cheap idle check before cloning any state.
        if node
            .inner
            .store
            .with_state(|state| state.repairs.is_empty())
            .await
        {
            continue;
        }

        let state = node.inner.store.state_snapshot().await;
        let repairs = state.repairs.values().cloned().collect::<Vec<_>>();
        let state = &state;
        let node_ref = &node;
        stream::iter(repairs)
            .map(|repair| async move { run_repair(node_ref, state, repair).await })
            .buffer_unordered(REPAIR_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
    }
}

/// Restores replication for one under-replicated chunk: reads a verified
/// copy from a surviving replica and pushes it to active chunkservers that
/// do not hold the chunk yet. A lost erasure shard has no other replica to
/// copy from, so it is rebuilt from its peer shards instead.
async fn run_repair(node: &MetadataNode, state: &MetadataStateMachine, repair: RepairTask) {
    let Some(record) = state.chunk_records.get(&repair.chunk_id) else {
        return;
    };
    let bytes = match fetch_repair_source(&node.inner.channels, state, record).await {
        Some(bytes) => bytes,
        None => match &record.erasure {
            Some(erasure) => {
                let Some(bytes) = reconstruct_shard(node, state, erasure).await else {
                    return;
                };
                bytes
            }
            None => return,
        },
    };

    let active_targets = repair_targets(state, record, now_millis());

    let mut replica_count = record.replicas.len();
    for target in active_targets {
        if replica_count >= repair.expected_replicas as usize {
            break;
        }
        if replicate_chunk(
            &node.inner.channels,
            &target.addr,
            &record.chunk_id,
            &record.checksum,
            bytes.clone(),
        )
        .await
        .is_ok()
        {
            replica_count += 1;
            let _ = node
                .write_command(MetadataCommand::RecordReplicaRepair {
                    chunk_id: record.chunk_id.clone(),
                    node_id: target.node_id.clone(),
                })
                .await;
        }
    }
}

/// Active chunkservers that do not hold `record` yet, in the order repair
/// should try them.
fn repair_targets(
    state: &MetadataStateMachine,
    record: &ChunkRecord,
    now_ms: u64,
) -> Vec<ChunkServerState> {
    // Prefer servers that hold neither this chunk nor (for erasure shards)
    // any peer shard, so one server loss keeps costing at most one shard;
    // fall back to peer-hosting servers rather than staying under-replicated.
    let peer_hosts = record
        .erasure
        .as_ref()
        .map(|erasure| {
            erasure
                .peers
                .iter()
                .filter(|peer| peer.as_str() != record.chunk_id)
                .filter_map(|peer| state.chunk_records.get(peer))
                .flat_map(|peer| peer.replicas.iter().map(|replica| replica.node_id.clone()))
                .collect::<BTreeSet<_>>()
        })
        .unwrap_or_default();
    let mut targets = active_chunk_servers(state, now_ms)
        .into_iter()
        .filter(|server| {
            !record
                .replicas
                .iter()
                .any(|replica| replica.node_id == server.node_id)
        })
        .collect::<Vec<_>>();
    targets.sort_by_key(|server| peer_hosts.contains(&server.node_id));
    targets
}

/// Rebuilds one lost erasure shard from any `data_shards` of its peers.
async fn reconstruct_shard(
    node: &MetadataNode,
    state: &MetadataStateMachine,
    link: &ErasureGroupLink,
) -> Option<Vec<u8>> {
    let coder =
        crate::erasure::ErasureCoder::new(link.data_shards as usize, link.parity_shards as usize)
            .ok()?;
    if link.peers.len() != coder.total_shards() {
        return None;
    }
    let mut shards: Vec<Option<Vec<u8>>> = vec![None; coder.total_shards()];
    let mut available = 0usize;
    for (index, peer_id) in link.peers.iter().enumerate() {
        if available >= coder.data_shards() {
            break;
        }
        if index as u32 == link.shard_index {
            continue;
        }
        let Some(peer) = state.chunk_records.get(peer_id) else {
            continue;
        };
        if let Some(bytes) = fetch_repair_source(&node.inner.channels, state, peer).await {
            shards[index] = Some(bytes);
            available += 1;
        }
    }
    if available < coder.data_shards() {
        return None;
    }
    coder.reconstruct(&mut shards).ok()?;
    shards[link.shard_index as usize].take()
}

async fn fetch_repair_source(
    channels: &ChannelCache,
    state: &MetadataStateMachine,
    record: &ChunkRecord,
) -> Option<Vec<u8>> {
    for replica in &record.replicas {
        let Some(source_addr) = state.chunk_server_addr(&replica.node_id) else {
            continue;
        };
        let Ok(bytes) = fetch_chunk(channels, &source_addr, &record.chunk_id).await else {
            continue;
        };
        if bytes.len() as u64 == record.size && checksum_hex(&bytes) == record.checksum {
            return Some(bytes);
        }
    }
    None
}

fn apply_command(
    state: &mut MetadataStateMachine,
    command: MetadataCommand,
) -> Result<MetadataResponse> {
    match command {
        MetadataCommand::Mkdir { path } => apply_mkdir(state, &path),
        MetadataCommand::Delete {
            path,
            now_ms,
            gc_grace_ms,
        } => apply_delete(state, &path, now_ms, gc_grace_ms),
        MetadataCommand::BeginUpload {
            upload_id,
            path,
            mode,
            replication_factor,
            chunk_size,
            data_shards,
            parity_shards,
            now_ms,
            lease_ttl_ms,
        } => apply_begin_upload(
            state,
            BeginUploadArgs {
                upload_id,
                path,
                mode,
                replication_factor,
                chunk_size,
                data_shards,
                parity_shards,
                now_ms,
                lease_ttl_ms,
            },
        ),
        MetadataCommand::AllocateChunk {
            upload_id,
            chunk_id,
            size,
            checksum,
            shard_chunk_ids,
            shard_checksums,
            shard_size,
            now_ms,
        } => apply_allocate_chunk(
            state,
            AllocateChunkArgs {
                upload_id,
                chunk_id,
                size,
                checksum,
                shard_chunk_ids,
                shard_checksums,
                shard_size,
                now_ms,
            },
        ),
        MetadataCommand::CommitUpload {
            upload_id,
            chunks,
            replace_from,
            replace_len,
            now_ms,
            gc_grace_ms,
        } => apply_commit_upload(
            state,
            &upload_id,
            CommitUploadArgs {
                chunks,
                replace_from,
                replace_len,
                now_ms,
                gc_grace_ms,
            },
        ),
        MetadataCommand::Heartbeat {
            node_id,
            addr,
            capacity,
            used,
            inventory,
            inventory_digest,
            now_ms,
        } => apply_heartbeat(
            state,
            HeartbeatArgs {
                node_id,
                addr,
                capacity,
                used,
                inventory,
                inventory_digest,
                now_ms,
            },
        ),
        MetadataCommand::ReportReplicaFailure {
            chunk_id,
            node_id,
            reason,
        } => apply_report_replica_failure(state, &chunk_id, &node_id, &reason),
        MetadataCommand::RecordReplicaRepair { chunk_id, node_id } => {
            apply_record_replica_repair(state, &chunk_id, &node_id)
        }
        MetadataCommand::AckGarbage { chunk_ids } => {
            for chunk_id in chunk_ids {
                state.tombstones.remove(&chunk_id);
                state.chunk_records.remove(&chunk_id);
                state.repairs.remove(&chunk_id);
            }
            Ok(MetadataResponse::Ack)
        }
    }
}

struct BeginUploadArgs {
    upload_id: String,
    path: String,
    mode: UploadModeModel,
    replication_factor: u32,
    chunk_size: u32,
    data_shards: u32,
    parity_shards: u32,
    now_ms: u64,
    lease_ttl_ms: u64,
}

struct AllocateChunkArgs {
    upload_id: String,
    chunk_id: String,
    size: u64,
    checksum: String,
    shard_chunk_ids: Vec<String>,
    shard_checksums: Vec<String>,
    shard_size: u64,
    now_ms: u64,
}

fn apply_mkdir(state: &mut MetadataStateMachine, path: &str) -> Result<MetadataResponse> {
    let path = normalize_path(path)?;
    if path == "/" {
        bail!("root already exists");
    }
    if state.entries.contains_key(&path) {
        bail!("path already exists: {path}");
    }
    let parent = parent_path(&path).ok_or_else(|| anyhow::anyhow!("missing parent"))?;
    ensure_directory_exists(state, &parent)?;
    let inode = next_inode(state);
    let info = FileInfoModel {
        inode,
        path: path.clone(),
        size: 0,
        chunk_size: 0,
        is_dir: true,
    };
    state.entries.insert(
        path.clone(),
        NamespaceEntry::Directory(DirectoryRecord { inode, path }),
    );
    Ok(MetadataResponse::FileInfo(info))
}

fn apply_delete(
    state: &mut MetadataStateMachine,
    path: &str,
    now_ms: u64,
    gc_grace_ms: u64,
) -> Result<MetadataResponse> {
    let path = normalize_path(path)?;
    if path == "/" {
        bail!("cannot delete root");
    }
    if has_upload_on_path(state, &path, now_ms) {
        bail!("path has active upload");
    }
    let Some(entry) = state.entries.get(&path).cloned() else {
        bail!("not found: {path}");
    };
    match entry {
        NamespaceEntry::Directory(_) => {
            let has_children = state.entries.keys().any(|entry_path| {
                entry_path != &path && parent_path(entry_path).as_deref() == Some(path.as_str())
            });
            if has_children {
                bail!("directory is not empty");
            }
            state.entries.remove(&path);
        }
        NamespaceEntry::File(file) => {
            release_manifest_chunks(state, &file.chunks, now_ms, gc_grace_ms);
            state.entries.remove(&path);
        }
    }
    Ok(MetadataResponse::Ack)
}

fn apply_begin_upload(
    state: &mut MetadataStateMachine,
    args: BeginUploadArgs,
) -> Result<MetadataResponse> {
    let BeginUploadArgs {
        upload_id,
        path,
        mode,
        replication_factor,
        chunk_size,
        data_shards,
        parity_shards,
        now_ms,
        lease_ttl_ms,
    } = args;
    let path = normalize_path(&path)?;
    if replication_factor == 0 {
        bail!("replication_factor must be >= 1");
    }
    if chunk_size == 0 {
        bail!("chunk_size must be >= 1");
    }
    if (data_shards == 0) != (parity_shards == 0) {
        bail!("data and parity shard counts must be set together");
    }
    if data_shards as usize + parity_shards as usize > 255 {
        bail!("at most 255 total shards are supported");
    }

    reap_expired_uploads(state, now_ms);
    if has_upload_on_path(state, &path, now_ms) {
        bail!("path already has an active upload");
    }

    let existing_file = match state.entries.get(&path) {
        Some(NamespaceEntry::File(file)) => Some(file),
        Some(_) => None,
        None => None,
    };
    match (mode, state.entries.get(&path)) {
        (UploadModeModel::Create, None) => {}
        (UploadModeModel::Create, Some(_)) => bail!("path already exists"),
        (
            UploadModeModel::Overwrite | UploadModeModel::Append | UploadModeModel::ReplaceRange,
            Some(NamespaceEntry::File(_)),
        ) => {}
        (_, Some(_)) => bail!("path is not a file"),
        (_, None) => bail!("file does not exist"),
    }

    // Appends and range replacements extend an existing manifest, so their
    // chunks keep the file's original chunk size rather than the caller's.
    let chunk_size = match (mode, existing_file) {
        (UploadModeModel::Append | UploadModeModel::ReplaceRange, Some(file)) => {
            file.info.chunk_size
        }
        _ => chunk_size,
    };

    let session = UploadSessionState {
        upload_id,
        path: path.clone(),
        mode,
        lease_expiry_unix_ms: now_ms + lease_ttl_ms,
        chunk_size,
        replication_factor,
        data_shards,
        parity_shards,
        allocations: BTreeMap::new(),
    };
    let response = UploadSessionModel {
        upload_id: session.upload_id.clone(),
        lease_expiry_unix_ms: session.lease_expiry_unix_ms,
        chunk_size: session.chunk_size,
        replication_factor: session.replication_factor,
        data_shards: session.data_shards,
        parity_shards: session.parity_shards,
    };
    state
        .upload_sessions
        .insert(session.upload_id.clone(), session);
    Ok(MetadataResponse::UploadSession(response))
}

fn apply_allocate_chunk(
    state: &mut MetadataStateMachine,
    args: AllocateChunkArgs,
) -> Result<MetadataResponse> {
    let AllocateChunkArgs {
        upload_id,
        chunk_id,
        size,
        checksum,
        shard_chunk_ids,
        shard_checksums,
        shard_size,
        now_ms,
    } = args;
    let active = active_chunk_servers(state, now_ms);
    let session = state
        .upload_sessions
        .get_mut(&upload_id)
        .ok_or_else(|| anyhow::anyhow!("upload session not found"))?;
    if session.lease_expiry_unix_ms <= now_ms {
        state.upload_sessions.remove(&upload_id);
        bail!("upload session expired");
    }

    if session.data_shards > 0 {
        // Erasure-coded session: place one shard per chunkserver, least
        // used first, so any single server loss costs at most one shard.
        let total = session.data_shards as usize + session.parity_shards as usize;
        if shard_checksums.len() != total || shard_chunk_ids.len() != total {
            bail!(
                "expected {total} shard checksums, got {}",
                shard_checksums.len()
            );
        }
        if shard_size == 0 {
            bail!("shard_size must be >= 1");
        }
        if active.len() < total {
            bail!("not enough active chunkservers for {total} shards");
        }
        let shards = shard_chunk_ids
            .iter()
            .zip(&shard_checksums)
            .zip(&active)
            .map(|((shard_chunk_id, shard_checksum), server)| PendingShard {
                chunk_id: shard_chunk_id.clone(),
                checksum: shard_checksum.clone(),
                node: ChunkReplicaAssignment {
                    node_id: server.node_id.clone(),
                    addr: server.addr.clone(),
                },
            })
            .collect::<Vec<_>>();

        let pending = PendingChunk {
            chunk_id: chunk_id.clone(),
            size,
            checksum,
            replicas: Vec::new(),
            shards: shards.clone(),
            shard_size,
        };
        session.allocations.insert(chunk_id.clone(), pending);
        return Ok(MetadataResponse::ChunkPlacement(ChunkPlacementModel {
            chunk_id,
            replicas: Vec::new(),
            shards,
        }));
    }

    if active.len() < session.replication_factor as usize {
        bail!("not enough active chunkservers");
    }

    let replicas = active
        .into_iter()
        .take(session.replication_factor as usize)
        .map(|server| ChunkReplicaAssignment {
            node_id: server.node_id,
            addr: server.addr,
        })
        .collect::<Vec<_>>();

    let pending = PendingChunk {
        chunk_id: chunk_id.clone(),
        size,
        checksum,
        replicas: replicas.clone(),
        shards: Vec::new(),
        shard_size: 0,
    };
    session.allocations.insert(chunk_id.clone(), pending);
    Ok(MetadataResponse::ChunkPlacement(ChunkPlacementModel {
        chunk_id,
        replicas,
        shards: Vec::new(),
    }))
}

struct CommitUploadArgs {
    chunks: Vec<CommitChunkModel>,
    replace_from: u64,
    replace_len: u64,
    now_ms: u64,
    gc_grace_ms: u64,
}

fn apply_commit_upload(
    state: &mut MetadataStateMachine,
    upload_id: &str,
    args: CommitUploadArgs,
) -> Result<MetadataResponse> {
    let CommitUploadArgs {
        chunks,
        replace_from,
        replace_len,
        now_ms,
        gc_grace_ms,
    } = args;
    let session = state
        .upload_sessions
        .get(upload_id)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("upload session not found"))?;
    if session.lease_expiry_unix_ms <= now_ms {
        state.upload_sessions.remove(upload_id);
        bail!("upload session expired");
    }

    let mut chunks = chunks;
    chunks.sort_by_key(|chunk| chunk.offset);

    // Committed offsets are session-relative: contiguous from zero. Where
    // they land in the file depends on the session mode.
    let mut next_offset = 0u64;
    let mut new_chunks = Vec::with_capacity(chunks.len());
    for chunk in &chunks {
        if chunk.offset != next_offset {
            bail!("chunks must be contiguous from offset 0");
        }
        let Some(allocation) = session.allocations.get(&chunk.chunk_id) else {
            bail!("chunk {} was not allocated for this upload", chunk.chunk_id);
        };
        if allocation.size != chunk.size || allocation.checksum != chunk.checksum {
            bail!("chunk {} does not match its allocation", chunk.chunk_id);
        }
        let allocated_nodes = allocation
            .replicas
            .iter()
            .map(|replica| replica.node_id.clone())
            .collect::<Vec<_>>();
        let committed_nodes = chunk
            .replicas
            .iter()
            .map(|replica| replica.node_id.clone())
            .collect::<Vec<_>>();
        if allocated_nodes != committed_nodes {
            bail!(
                "chunk {} replica set does not match allocation",
                chunk.chunk_id
            );
        }
        match &chunk.erasure {
            None if allocation.shards.is_empty() => {}
            Some(erasure)
                if erasure.data_shards == session.data_shards
                    && erasure.parity_shards == session.parity_shards
                    && erasure.shard_size == allocation.shard_size
                    && erasure.shards.len() == allocation.shards.len()
                    && erasure.shards.iter().zip(&allocation.shards).all(
                        |(committed, allocated)| {
                            committed.chunk_id == allocated.chunk_id
                                && committed.checksum == allocated.checksum
                                && committed.node_id == allocated.node.node_id
                        },
                    ) => {}
            _ => bail!(
                "chunk {} erasure layout does not match allocation",
                chunk.chunk_id
            ),
        }

        new_chunks.push(crate::model::ChunkRefModel {
            chunk_id: chunk.chunk_id.clone(),
            offset: chunk.offset,
            size: chunk.size,
            checksum: chunk.checksum.clone(),
            replicas: chunk
                .replicas
                .iter()
                .map(|replica| ReplicaPointer {
                    node_id: replica.node_id.clone(),
                })
                .collect(),
            erasure: chunk.erasure.clone(),
        });
        next_offset += chunk.size;
    }
    let new_len = next_offset;

    let old_file = state
        .entries
        .get(&session.path)
        .and_then(|entry| match entry {
            NamespaceEntry::File(file) => Some(file.clone()),
            _ => None,
        });
    if !matches!(session.mode, UploadModeModel::Create) && old_file.is_none() {
        bail!("file does not exist");
    }
    let old_size = old_file.as_ref().map(|file| file.info.size).unwrap_or(0);

    // Splice the new chunks into the manifest: the byte range
    // [splice_from, splice_from + spliced_len) of the old file is replaced.
    let (splice_from, spliced_len) = match session.mode {
        UploadModeModel::Create | UploadModeModel::Overwrite => (0, old_size),
        UploadModeModel::Append => (old_size, 0),
        UploadModeModel::ReplaceRange => {
            if replace_from.saturating_add(replace_len) > old_size {
                bail!("replaced range extends past end of file");
            }
            (replace_from, replace_len)
        }
    };
    let splice_to = splice_from + spliced_len;
    // Anything after the replaced range keeps its offset, so a replacement
    // that is not at the tail must preserve the range's length exactly.
    if splice_to < old_size && new_len != spliced_len {
        bail!("range replacement must preserve length except at end of file");
    }

    let old_chunks = old_file.map(|file| file.chunks).unwrap_or_default();
    let prefix_end = old_chunks
        .iter()
        .position(|chunk| chunk.offset >= splice_from)
        .unwrap_or(old_chunks.len());
    if old_chunks
        .get(prefix_end)
        .is_some_and(|chunk| chunk.offset != splice_from)
        || old_chunks
            .get(prefix_end.saturating_sub(1))
            .is_some_and(|chunk| prefix_end > 0 && chunk.offset + chunk.size > splice_from)
    {
        bail!("replaced range must start on a chunk boundary");
    }
    let mut suffix_start = prefix_end;
    let mut covered = 0u64;
    while covered < spliced_len {
        let Some(chunk) = old_chunks.get(suffix_start) else {
            bail!("replaced range must cover whole chunks");
        };
        covered += chunk.size;
        suffix_start += 1;
    }
    if covered != spliced_len {
        bail!("replaced range must end on a chunk boundary");
    }

    let mut manifest_chunks = Vec::with_capacity(old_chunks.len() + new_chunks.len());
    manifest_chunks.extend_from_slice(&old_chunks[..prefix_end]);
    for chunk in &new_chunks {
        let mut chunk = chunk.clone();
        chunk.offset += splice_from;
        manifest_chunks.push(chunk);
    }
    manifest_chunks.extend_from_slice(&old_chunks[suffix_start..]);
    let replaced_chunks = old_chunks[prefix_end..suffix_start].to_vec();

    let inode = state
        .entries
        .get(&session.path)
        .map(|entry| entry.info().inode)
        .unwrap_or_else(|| next_inode(state));

    let info = FileInfoModel {
        inode,
        path: session.path.clone(),
        size: old_size - spliced_len + new_len,
        chunk_size: session.chunk_size,
        is_dir: false,
    };
    let manifest = FileManifestModel {
        info: info.clone(),
        chunks: manifest_chunks.clone(),
    };

    for chunk in &new_chunks {
        match &chunk.erasure {
            None => reference_chunk(
                state,
                &chunk.chunk_id,
                chunk.size,
                &chunk.checksum,
                session.replication_factor,
                chunk.replicas.clone(),
                None,
            ),
            Some(erasure) => {
                // Shards are the physical chunks; the manifest's chunk id is
                // purely logical and has no record of its own.
                let peers = erasure
                    .shards
                    .iter()
                    .map(|shard| shard.chunk_id.clone())
                    .collect::<Vec<_>>();
                for (index, shard) in erasure.shards.iter().enumerate() {
                    reference_chunk(
                        state,
                        &shard.chunk_id,
                        erasure.shard_size,
                        &shard.checksum,
                        1,
                        vec![ReplicaPointer {
                            node_id: shard.node_id.clone(),
                        }],
                        Some(ErasureGroupLink {
                            shard_index: index as u32,
                            data_shards: erasure.data_shards,
                            parity_shards: erasure.parity_shards,
                            peers: peers.clone(),
                        }),
                    );
                }
            }
        }
    }

    release_manifest_chunks(state, &replaced_chunks, now_ms, gc_grace_ms);

    state.entries.insert(
        session.path.clone(),
        NamespaceEntry::File(FileRecord {
            info: info.clone(),
            chunks: manifest_chunks,
        }),
    );
    state.upload_sessions.remove(upload_id);
    Ok(MetadataResponse::FileManifest(manifest))
}

struct HeartbeatArgs {
    node_id: String,
    addr: String,
    capacity: u64,
    used: u64,
    inventory: Option<Vec<ChunkInventoryEntry>>,
    inventory_digest: String,
    now_ms: u64,
}

fn apply_heartbeat(
    state: &mut MetadataStateMachine,
    args: HeartbeatArgs,
) -> Result<MetadataResponse> {
    let HeartbeatArgs {
        node_id,
        addr,
        capacity,
        used,
        inventory,
        inventory_digest,
        now_ms,
    } = args;

    let Some(inventory) = inventory else {
        // Liveness-only heartbeat: refresh the server record and ask for a
        // full inventory if the reported digest diverged from ours (or the
        // server is unknown, e.g. after a leader restart from snapshot).
        return match state.chunk_servers.get_mut(&node_id) {
            Some(existing) => {
                existing.addr = addr;
                existing.capacity = capacity;
                existing.used = used;
                existing.last_heartbeat_unix_ms = now_ms;
                Ok(MetadataResponse::HeartbeatAck {
                    resend_inventory: existing.inventory_digest != inventory_digest,
                })
            }
            None => {
                state.chunk_servers.insert(
                    node_id.clone(),
                    ChunkServerState {
                        node_id,
                        addr,
                        capacity,
                        used,
                        last_heartbeat_unix_ms: now_ms,
                        inventory: BTreeMap::new(),
                        inventory_digest: String::new(),
                    },
                );
                Ok(MetadataResponse::HeartbeatAck {
                    resend_inventory: true,
                })
            }
        };
    };

    let inventory_map = inventory
        .into_iter()
        .map(|chunk| (chunk.chunk_id.clone(), chunk))
        .collect::<BTreeMap<_, _>>();
    state.chunk_servers.insert(
        node_id.clone(),
        ChunkServerState {
            node_id: node_id.clone(),
            addr,
            capacity,
            used,
            last_heartbeat_unix_ms: now_ms,
            inventory: inventory_map.clone(),
            inventory_digest,
        },
    );

    let known_chunks = state.chunk_records.keys().cloned().collect::<Vec<_>>();

    for chunk_id in known_chunks {
        let Some(record) = state.chunk_records.get_mut(&chunk_id) else {
            continue;
        };
        let previous_had_replica = record
            .replicas
            .iter()
            .any(|replica| replica.node_id == node_id);
        match inventory_map.get(&chunk_id) {
            Some(local) if local.checksum == record.checksum && local.size == record.size => {
                if !previous_had_replica {
                    record.replicas.push(ReplicaPointer {
                        node_id: node_id.clone(),
                    });
                }
                prune_repair(record, &mut state.repairs);
            }
            Some(_) | None if previous_had_replica => {
                record.replicas.retain(|replica| replica.node_id != node_id);
                schedule_repair(state, &chunk_id, "inventory mismatch".to_string());
            }
            _ => {}
        }
    }

    Ok(MetadataResponse::HeartbeatAck {
        resend_inventory: false,
    })
}

fn apply_report_replica_failure(
    state: &mut MetadataStateMachine,
    chunk_id: &str,
    node_id: &str,
    reason: &str,
) -> Result<MetadataResponse> {
    let Some(record) = state.chunk_records.get_mut(chunk_id) else {
        bail!("chunk not found: {chunk_id}");
    };
    record.replicas.retain(|replica| replica.node_id != node_id);
    schedule_repair(state, chunk_id, reason.to_string());
    Ok(MetadataResponse::Ack)
}

fn apply_record_replica_repair(
    state: &mut MetadataStateMachine,
    chunk_id: &str,
    node_id: &str,
) -> Result<MetadataResponse> {
    let Some(record) = state.chunk_records.get_mut(chunk_id) else {
        bail!("chunk not found: {chunk_id}");
    };
    if !record
        .replicas
        .iter()
        .any(|replica| replica.node_id == node_id)
    {
        record.replicas.push(ReplicaPointer {
            node_id: node_id.to_string(),
        });
    }
    prune_repair(record, &mut state.repairs);
    Ok(MetadataResponse::Ack)
}

fn ensure_directory_exists(state: &MetadataStateMachine, path: &str) -> Result<()> {
    let Some(entry) = state.entries.get(path) else {
        bail!("directory not found: {path}");
    };
    if !matches!(entry, NamespaceEntry::Directory(_)) {
        bail!("not a directory: {path}");
    }
    Ok(())
}

fn next_inode(state: &mut MetadataStateMachine) -> u64 {
    let inode = state.next_inode;
    state.next_inode += 1;
    inode
}

fn has_upload_on_path(state: &MetadataStateMachine, path: &str, now_ms: u64) -> bool {
    state.upload_sessions.values().any(|upload| {
        upload.lease_expiry_unix_ms > now_ms
            && (upload.path == path
                || is_child_of(&upload.path, path)
                || is_child_of(path, &upload.path))
    })
}

fn reap_expired_uploads(state: &mut MetadataStateMachine, now_ms: u64) {
    state
        .upload_sessions
        .retain(|_, session| session.lease_expiry_unix_ms > now_ms);
}

/// Adds one manifest reference to a physical chunk, creating its record on
/// first use.
fn reference_chunk(
    state: &mut MetadataStateMachine,
    chunk_id: &str,
    size: u64,
    checksum: &str,
    desired_replication: u32,
    replicas: Vec<ReplicaPointer>,
    erasure: Option<ErasureGroupLink>,
) {
    match state.chunk_records.get_mut(chunk_id) {
        Some(record) => {
            record.ref_count += 1;
        }
        None => {
            state.chunk_records.insert(
                chunk_id.to_string(),
                ChunkRecord {
                    chunk_id: chunk_id.to_string(),
                    size,
                    checksum: checksum.to_string(),
                    desired_replication,
                    replicas,
                    ref_count: 1,
                    erasure,
                },
            );
        }
    }
}

fn release_manifest_chunks(
    state: &mut MetadataStateMachine,
    chunks: &[crate::model::ChunkRefModel],
    now_ms: u64,
    gc_grace_ms: u64,
) {
    for chunk in chunks {
        match &chunk.erasure {
            None => release_chunk(state, &chunk.chunk_id, now_ms, gc_grace_ms),
            Some(erasure) => {
                for shard in &erasure.shards {
                    release_chunk(state, &shard.chunk_id, now_ms, gc_grace_ms);
                }
            }
        }
    }
}

fn release_chunk(state: &mut MetadataStateMachine, chunk_id: &str, now_ms: u64, gc_grace_ms: u64) {
    let mut remove = false;
    if let Some(record) = state.chunk_records.get_mut(chunk_id) {
        if record.ref_count > 1 {
            record.ref_count -= 1;
        } else {
            record.ref_count = 0;
            state.tombstones.insert(
                chunk_id.to_string(),
                ChunkTombstone {
                    chunk_id: chunk_id.to_string(),
                    replicas: record.replicas.clone(),
                    delete_after_unix_ms: now_ms + gc_grace_ms,
                },
            );
            remove = true;
        }
    }
    if remove {
        state.repairs.remove(chunk_id);
    }
}

fn schedule_repair(state: &mut MetadataStateMachine, chunk_id: &str, reason: String) {
    let Some(record) = state.chunk_records.get(chunk_id) else {
        return;
    };
    if record.ref_count == 0 || record.replicas.len() >= record.desired_replication as usize {
        state.repairs.remove(chunk_id);
        return;
    }
    state.repairs.insert(
        chunk_id.to_string(),
        RepairTask {
            chunk_id: chunk_id.to_string(),
            expected_replicas: record.desired_replication,
            last_error: Some(reason),
        },
    );
}

fn prune_repair(record: &ChunkRecord, repairs: &mut BTreeMap<String, RepairTask>) {
    if record.replicas.len() >= record.desired_replication as usize {
        repairs.remove(&record.chunk_id);
    }
}

/// Chunkservers whose last heartbeat is within the liveness window of
/// `now_ms`, least used first. State-machine applies must pass the command's
/// timestamp, never the wall clock, so every replica picks the same servers.
fn active_chunk_servers(state: &MetadataStateMachine, now_ms: u64) -> Vec<ChunkServerState> {
    let mut servers = state
        .chunk_servers
        .values()
        .filter(|server| {
            now_ms.saturating_sub(server.last_heartbeat_unix_ms) <= ACTIVE_CHUNKSERVER_WINDOW_MS
        })
        .cloned()
        .collect::<Vec<_>>();
    servers.sort_by(|a, b| a.used.cmp(&b.used).then(a.node_id.cmp(&b.node_id)));
    servers
}

fn file_manifest_to_proto(state: &MetadataStateMachine, file: &FileRecord) -> pb::FileManifest {
    pb::FileManifest {
        info: Some(file.info.to_proto()),
        chunks: file
            .chunks
            .iter()
            .map(|chunk| {
                let replicas = state
                    .chunk_records
                    .get(&chunk.chunk_id)
                    .map(|record| &record.replicas)
                    .unwrap_or(&chunk.replicas);
                // Shard locations come from the shard's live chunk record,
                // so repairs that moved a shard are reflected in reads.
                let erasure = chunk.erasure.as_ref().map(|erasure| pb::ErasureInfo {
                    data_shards: erasure.data_shards,
                    parity_shards: erasure.parity_shards,
                    shard_size: erasure.shard_size,
                    shards: erasure
                        .shards
                        .iter()
                        .map(|shard| {
                            let node_id = state
                                .chunk_records
                                .get(&shard.chunk_id)
                                .and_then(|record| record.replicas.first())
                                .map(|replica| replica.node_id.clone())
                                .unwrap_or_else(|| shard.node_id.clone());
                            pb::ErasureShard {
                                chunk_id: shard.chunk_id.clone(),
                                checksum: shard.checksum.clone(),
                                replica: state
                                    .chunk_server_addr(&node_id)
                                    .map(|addr| pb::ChunkReplica { node_id, addr }),
                            }
                        })
                        .collect(),
                });
                pb::ChunkRef {
                    chunk_id: chunk.chunk_id.clone(),
                    offset: chunk.offset,
                    size: chunk.size,
                    checksum: chunk.checksum.clone(),
                    replicas: replicas
                        .iter()
                        .filter_map(|replica| {
                            state
                                .chunk_server_addr(&replica.node_id)
                                .map(|addr| pb::ChunkReplica {
                                    node_id: replica.node_id.clone(),
                                    addr,
                                })
                        })
                        .collect(),
                    erasure,
                }
            })
            .collect(),
    }
}

fn cluster_membership_to_proto(state: &MetadataStateMachine) -> pb::ClusterMembership {
    let membership = state.last_membership.membership();
    let voters = state.last_membership.voter_ids().collect::<BTreeSet<_>>();
    let mut nodes = membership
        .nodes()
        .map(|(id, node)| pb::MetadataNodeInfo {
            id: *id,
            addr: node.addr.clone(),
            voter: voters.contains(id),
        })
        .collect::<Vec<_>>();
    nodes.sort_by_key(|node| node.id);
    pb::ClusterMembership {
        nodes,
        joint: membership.get_joint_config().len() > 1,
    }
}

fn invalid_argument(error: impl ToString) -> Status {
    Status::invalid_argument(error.to_string())
}

fn load_json<T: for<'de> serde::Deserialize<'de>>(db: &DB, key: &[u8]) -> Result<Option<T>> {
    let Some(value) = db.get(key)? else {
        return Ok(None);
    };
    Ok(Some(serde_json::from_slice(&value)?))
}

fn put_json<T: serde::Serialize>(db: &DB, key: impl AsRef<[u8]>, value: &T) -> io::Result<()> {
    let data = serde_json::to_vec(value)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    db.put(key.as_ref(), data).map_err(rocksdb_err_to_io)
}

fn log_key(index: u64) -> String {
    format!("{LOG_PREFIX}{index:020}")
}

fn rocksdb_err_to_io(error: rocksdb::Error) -> io::Error {
    io::Error::other(error.to_string())
}

fn encode_json<T: serde::Serialize>(value: &T) -> Result<Vec<u8>, Status> {
    serde_json::to_vec(value).map_err(|e| Status::internal(e.to_string()))
}

fn decode_json<T: for<'de> serde::Deserialize<'de>>(bytes: Vec<u8>) -> Result<T, Status> {
    serde_json::from_slice(&bytes).map_err(|e| Status::internal(e.to_string()))
}

fn network_error(error: Status) -> RPCError<MetaTypeConfig> {
    RPCError::Network(NetworkError::new(&error))
}

fn map_transport_error<C: openraft::RaftTypeConfig>(error: tonic::Status) -> RPCError<C> {
    RPCError::Unreachable(Unreachable::new(&error))
}

fn chunk_client(
    channels: &ChannelCache,
    addr: &str,
) -> Result<pb::chunk_service_client::ChunkServiceClient<Channel>> {
    Ok(pb::chunk_service_client::ChunkServiceClient::new(
        channels.get(addr)?,
    ))
}

async fn fetch_chunk(channels: &ChannelCache, addr: &str, chunk_id: &str) -> Result<Vec<u8>> {
    let mut client = chunk_client(channels, addr)?;
    let mut stream = client
        .get_chunk(pb::GetChunkRequest {
            chunk_id: chunk_id.to_string(),
        })
        .await?
        .into_inner();
    let mut bytes = Vec::new();
    while let Some(item) = stream.message().await? {
        if let Some(pb::get_chunk_response::Item::Data(data)) = item.item {
            bytes.extend_from_slice(&data);
        }
    }
    Ok(bytes)
}

async fn replicate_chunk(
    channels: &ChannelCache,
    addr: &str,
    chunk_id: &str,
    checksum: &str,
    data: Vec<u8>,
) -> Result<()> {
    let header = pb::PutChunkHeader {
        chunk_id: chunk_id.to_string(),
        checksum: checksum.to_string(),
        size: data.len() as u64,
        forward_targets: Vec::new(),
    };
    crate::chunk::send_chunk(channels.get(addr)?, header, data).await?;
    Ok(())
}

async fn delete_chunk(channels: &ChannelCache, addr: &str, chunk_id: &str) -> Result<()> {
    let mut client = chunk_client(channels, addr)?;
    client
        .delete_chunk(pb::DeleteChunkRequest {
            chunk_id: chunk_id.to_string(),
        })
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A timestamp decades in the past: replaying commands stamped with it
    /// stands in for a replica applying the log long after the leader did.
    const LOGGED_AT_MS: u64 = 1_000_000_000;
    const STALE_HEARTBEAT_MS: u64 = LOGGED_AT_MS - ACTIVE_CHUNKSERVER_WINDOW_MS - 1;

    fn heartbeat(node_id: &str, used: u64, now_ms: u64) -> MetadataCommand {
        MetadataCommand::Heartbeat {
            node_id: node_id.to_string(),
            addr: format!("{node_id}.test:1"),
            capacity: 1 << 30,
            used,
            inventory: None,
            inventory_digest: String::new(),
            now_ms,
        }
    }

    fn begin_upload(
        upload_id: &str,
        replication_factor: u32,
        erasure: (u32, u32),
    ) -> MetadataCommand {
        MetadataCommand::BeginUpload {
            upload_id: upload_id.to_string(),
            path: format!("/{upload_id}"),
            mode: UploadModeModel::Create,
            replication_factor,
            chunk_size: 1024,
            data_shards: erasure.0,
            parity_shards: erasure.1,
            now_ms: LOGGED_AT_MS,
            lease_ttl_ms: LEASE_TTL_MS,
        }
    }

    fn allocate_chunk(upload_id: &str, shards: usize) -> MetadataCommand {
        MetadataCommand::AllocateChunk {
            upload_id: upload_id.to_string(),
            chunk_id: format!("{upload_id}-chunk"),
            size: 10,
            checksum: "checksum".to_string(),
            shard_chunk_ids: (0..shards)
                .map(|i| format!("{upload_id}-shard-{i}"))
                .collect(),
            shard_checksums: (0..shards).map(|i| format!("checksum-{i}")).collect(),
            shard_size: if shards > 0 { 5 } else { 0 },
            now_ms: LOGGED_AT_MS + 1,
        }
    }

    fn placement_nodes(response: MetadataResponse) -> Vec<String> {
        match response {
            MetadataResponse::ChunkPlacement(placement) if placement.shards.is_empty() => placement
                .replicas
                .into_iter()
                .map(|replica| replica.node_id)
                .collect(),
            MetadataResponse::ChunkPlacement(placement) => placement
                .shards
                .into_iter()
                .map(|shard| shard.node.node_id)
                .collect(),
            other => panic!("expected a chunk placement, got {other:?}"),
        }
    }

    #[test]
    fn chunk_placement_is_decided_by_the_log_not_the_wall_clock() {
        let log = [
            heartbeat("chunk-a", 30, LOGGED_AT_MS),
            heartbeat("chunk-b", 10, LOGGED_AT_MS),
            heartbeat("chunk-c", 20, LOGGED_AT_MS),
            // Least used, but already outside the liveness window when the
            // allocations below were logged.
            heartbeat("chunk-stale", 0, STALE_HEARTBEAT_MS),
            begin_upload("replicated", 2, (0, 0)),
            allocate_chunk("replicated", 0),
            begin_upload("erasure", 1, (2, 1)),
            allocate_chunk("erasure", 3),
        ];
        let replay = || {
            let mut state = MetadataStateMachine::default();
            let mut placements = Vec::new();
            for command in log.iter().cloned() {
                let is_allocation = matches!(command, MetadataCommand::AllocateChunk { .. });
                let response = apply_command(&mut state, command).expect("command applies");
                if is_allocation {
                    placements.push(placement_nodes(response));
                }
            }
            (state, placements)
        };

        // Every replica must reach the placement the leader computed when
        // the commands were logged, however long after that it applies them.
        let (state, placements) = replay();
        assert_eq!(
            placements,
            [
                vec!["chunk-b", "chunk-c"],
                vec!["chunk-b", "chunk-c", "chunk-a"]
            ]
        );
        let (replayed_state, replayed_placements) = replay();
        assert_eq!(replayed_placements, placements);
        assert_eq!(
            serde_json::to_value(&replayed_state).unwrap(),
            serde_json::to_value(&state).unwrap()
        );
    }

    fn chunk_server(node_id: &str, used: u64, last_heartbeat_unix_ms: u64) -> ChunkServerState {
        ChunkServerState {
            node_id: node_id.to_string(),
            addr: format!("{node_id}.test:1"),
            capacity: 1 << 30,
            used,
            last_heartbeat_unix_ms,
            inventory: BTreeMap::new(),
            inventory_digest: String::new(),
        }
    }

    fn chunk_record(
        chunk_id: &str,
        replicas: &[&str],
        erasure: Option<ErasureGroupLink>,
    ) -> ChunkRecord {
        ChunkRecord {
            chunk_id: chunk_id.to_string(),
            size: 5,
            checksum: format!("{chunk_id}-checksum"),
            desired_replication: if erasure.is_some() { 1 } else { 3 },
            replicas: replicas
                .iter()
                .map(|node_id| ReplicaPointer {
                    node_id: node_id.to_string(),
                })
                .collect(),
            ref_count: 1,
            erasure,
        }
    }

    fn repair_target_ids(state: &MetadataStateMachine, chunk_id: &str) -> Vec<String> {
        repair_targets(state, &state.chunk_records[chunk_id], LOGGED_AT_MS)
            .into_iter()
            .map(|server| server.node_id)
            .collect()
    }

    #[test]
    fn repair_prefers_servers_without_a_peer_shard() {
        let mut state = MetadataStateMachine::default();
        // The peer hosts are the least used servers, so only the peer-shard
        // rule keeps them behind the others.
        for (node_id, used) in [("peer-1", 0), ("peer-2", 1), ("free-1", 50), ("free-2", 40)] {
            state.chunk_servers.insert(
                node_id.to_string(),
                chunk_server(node_id, used, LOGGED_AT_MS),
            );
        }
        let peers = ["shard-0", "shard-1", "shard-2"].map(String::from).to_vec();
        // shard-0 lost its only copy; its peer shards live on peer-1 and peer-2.
        for (index, replicas) in [&[][..], &["peer-1"], &["peer-2"]].into_iter().enumerate() {
            let link = ErasureGroupLink {
                shard_index: index as u32,
                data_shards: 2,
                parity_shards: 1,
                peers: peers.clone(),
            };
            state.chunk_records.insert(
                peers[index].clone(),
                chunk_record(&peers[index], replicas, Some(link)),
            );
        }

        assert_eq!(
            repair_target_ids(&state, "shard-0"),
            ["free-2", "free-1", "peer-1", "peer-2"]
        );

        // With only peer hosts alive, repair still falls back to them rather
        // than leaving the shard lost.
        for node_id in ["free-1", "free-2"] {
            state
                .chunk_servers
                .get_mut(node_id)
                .unwrap()
                .last_heartbeat_unix_ms = STALE_HEARTBEAT_MS;
        }
        assert_eq!(repair_target_ids(&state, "shard-0"), ["peer-1", "peer-2"]);
    }

    #[test]
    fn repair_never_targets_servers_already_holding_the_chunk() {
        let mut state = MetadataStateMachine::default();
        for (node_id, used) in [("holder", 0), ("other-1", 20), ("other-2", 10)] {
            state.chunk_servers.insert(
                node_id.to_string(),
                chunk_server(node_id, used, LOGGED_AT_MS),
            );
        }
        state.chunk_records.insert(
            "chunk".to_string(),
            chunk_record("chunk", &["holder"], None),
        );

        assert_eq!(repair_target_ids(&state, "chunk"), ["other-2", "other-1"]);
    }

    fn mkdir_entry(index: u64, path: &str) -> EntryOf<MetaTypeConfig> {
        EntryOf::<MetaTypeConfig>::new_normal(
            LogIdOf::<MetaTypeConfig>::new_term_index(1, index),
            MetadataCommand::Mkdir {
                path: path.to_string(),
            },
        )
    }

    async fn apply_entries(
        store: &mut Arc<MetaStore>,
        entries: Vec<EntryOf<MetaTypeConfig>>,
    ) -> io::Result<()> {
        store
            .apply(stream::iter(
                entries.into_iter().map(|entry| Ok((entry, None))),
            ))
            .await
    }

    /// Applies only touch the in-memory state machine, so a restarted store
    /// must rebuild it from the latest snapshot (or an empty namespace) plus
    /// the committed entries still in the persisted log.
    #[tokio::test]
    async fn restart_recovers_state_from_snapshot_plus_log_replay() -> Result<()> {
        let paths = ["/a", "/b", "/c", "/d"];
        let entries = paths
            .iter()
            .zip(1..)
            .map(|(path, index)| mkdir_entry(index, path))
            .collect::<Vec<_>>();

        for snapshot_after in [None, Some(2)] {
            let split = snapshot_after.unwrap_or(0);
            let dir = std::env::temp_dir().join(format!("rdfs-meta-store-{}", unique_id("test")));

            let expected = {
                let mut store = MetaStore::open(&dir)?;
                store.append(entries.clone(), IOFlushed::noop()).await?;
                apply_entries(&mut store, entries[..split].to_vec()).await?;
                if snapshot_after.is_some() {
                    store.get_snapshot_builder().await.build_snapshot().await?;
                }
                apply_entries(&mut store, entries[split..].to_vec()).await?;
                serde_json::to_value(store.state_snapshot().await)?
            };

            let mut store = MetaStore::open(&dir)?;

            // Recovery starts from the snapshot, not from the state the
            // store had in memory before it was closed...
            let (applied, _) = store.applied_state().await?;
            assert_eq!(applied, snapshot_after.map(|n| entries[n - 1].log_id));
            let recovered_paths = store
                .with_state(|state| state.entries.keys().cloned().collect::<Vec<_>>())
                .await;
            let snapshot_paths = std::iter::once("/")
                .chain(paths[..split].iter().copied())
                .collect::<Vec<_>>();
            assert_eq!(recovered_paths, snapshot_paths);

            // ...and every entry after the snapshot is still in the log, so
            // replaying it rebuilds exactly the pre-restart state.
            let replay_from = applied.map_or(0, |log_id| log_id.index() + 1);
            let tail = store
                .get_log_reader()
                .await
                .try_get_log_entries(replay_from..)
                .await?;
            assert_eq!(tail.len(), entries.len() - split);
            apply_entries(&mut store, tail).await?;
            assert_eq!(
                serde_json::to_value(store.state_snapshot().await)?,
                expected
            );

            drop(store);
            std::fs::remove_dir_all(&dir)?;
        }
        Ok(())
    }
}
