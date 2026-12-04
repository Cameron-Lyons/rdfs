use futures_util::TryStreamExt;
use rdfs::chunk::{ChunkServer, ChunkServerConfig};
use rdfs::client::{Client, WriteOptions};
use rdfs::meta::{MetadataNode, MetadataNodeConfig};
use rdfs::util::unique_id;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;
use tokio::task::JoinHandle;

/// Every server binds an ephemeral port and each cluster lives in its own
/// temp directory, so tests are independent of each other and of any other
/// test process running on the machine.
const EPHEMERAL: &str = "127.0.0.1:0";

struct TestCluster {
    meta_nodes: Vec<MetadataNode>,
    chunk_servers: Vec<ChunkServer>,
    meta_handles: Vec<JoinHandle<()>>,
    chunk_handles: Vec<JoinHandle<()>>,
    meta_addrs: Vec<String>,
    root_dir: PathBuf,
}

impl TestCluster {
    async fn stop(self) {
        for node in &self.meta_nodes {
            let _ = node.shutdown().await;
        }
        for server in &self.chunk_servers {
            let _ = server.shutdown().await;
        }
        for handle in self.meta_handles {
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }
        for handle in self.chunk_handles {
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }
        let _ = tokio::fs::remove_dir_all(self.root_dir).await;
    }

    /// Stops the node and returns the address it was serving on, so a
    /// restart can rebind the exact same address.
    async fn stop_meta(&mut self, id: u64) -> anyhow::Result<String> {
        let Some(index) = self.meta_nodes.iter().position(|node| node.id() == id) else {
            anyhow::bail!("metadata node {id} not found");
        };
        let node = self.meta_nodes.remove(index);
        let addr = node.addr().to_string();
        node.shutdown().await?;
        let handle = self.meta_handles.remove(index);
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        Ok(addr)
    }

    /// Starts a metadata node and returns its bound address. Pass
    /// [`EPHEMERAL`] for a fresh node or a previous node's address for a
    /// restart.
    async fn add_meta(&mut self, id: u64, addr: &str) -> anyhow::Result<String> {
        let peers = self
            .meta_nodes
            .iter()
            .map(|node| (node.id(), node.addr().to_string()))
            .collect::<BTreeMap<_, _>>();

        let node = MetadataNode::open(MetadataNodeConfig {
            id,
            addr: addr.to_string(),
            data_dir: self.root_dir.join(format!("meta-{id}")),
            peers,
        })
        .await?;
        let addr = node.addr().to_string();
        self.meta_nodes.push(node.clone());
        self.meta_handles.push(tokio::spawn(async move {
            let _ = node.serve(false).await;
        }));
        self.meta_addrs.push(addr.clone());
        tokio::time::sleep(Duration::from_secs(2)).await;
        Ok(addr)
    }

    async fn add_chunk(&mut self, node_id: &str) -> anyhow::Result<()> {
        if self
            .chunk_servers
            .iter()
            .any(|server| server.node_id() == node_id)
        {
            anyhow::bail!("chunk server {node_id} already exists");
        }

        let server = ChunkServer::open(ChunkServerConfig {
            node_id: node_id.to_string(),
            addr: EPHEMERAL.to_string(),
            data_dir: self.root_dir.join(node_id),
            metadata_addrs: self.meta_addrs.clone(),
            capacity: 10 * 1024 * 1024 * 1024,
        })
        .await?;
        self.chunk_servers.push(server.clone());
        self.chunk_handles.push(tokio::spawn(async move {
            let _ = server.serve().await;
        }));
        tokio::time::sleep(Duration::from_secs(3)).await;
        Ok(())
    }

    async fn stop_chunk(&mut self, node_id: &str) -> anyhow::Result<()> {
        let Some(index) = self
            .chunk_servers
            .iter()
            .position(|server| server.node_id() == node_id)
        else {
            anyhow::bail!("chunk server {node_id} not found");
        };
        let server = self.chunk_servers.remove(index);
        server.shutdown().await?;
        let handle = self.chunk_handles.remove(index);
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        Ok(())
    }
}

async fn start_cluster() -> anyhow::Result<TestCluster> {
    let root_dir = std::env::temp_dir().join(format!("rdfs-test-{}", unique_id("cluster")));
    tokio::fs::create_dir_all(&root_dir).await?;

    // Nodes 2 and 3 open (and bind) first so the bootstrap node can be
    // given their real addresses; each node adds its own bound address to
    // its peer map when it opens.
    let mut meta_nodes = Vec::new();
    for id in [2u64, 3] {
        let peers = meta_nodes
            .iter()
            .map(|node: &MetadataNode| (node.id(), node.addr().to_string()))
            .collect::<BTreeMap<_, _>>();
        let node = MetadataNode::open(MetadataNodeConfig {
            id,
            addr: EPHEMERAL.to_string(),
            data_dir: root_dir.join(format!("meta-{id}")),
            peers,
        })
        .await?;
        meta_nodes.push(node);
    }
    let peers = meta_nodes
        .iter()
        .map(|node| (node.id(), node.addr().to_string()))
        .collect::<BTreeMap<_, _>>();
    let bootstrap_node = MetadataNode::open(MetadataNodeConfig {
        id: 1,
        addr: EPHEMERAL.to_string(),
        data_dir: root_dir.join("meta-1"),
        peers,
    })
    .await?;
    meta_nodes.insert(0, bootstrap_node);

    let meta_addrs = meta_nodes
        .iter()
        .map(|node| node.addr().to_string())
        .collect::<Vec<_>>();
    let mut meta_handles = Vec::new();
    for node in &meta_nodes {
        let node = node.clone();
        let bootstrap = node.id() == 1;
        meta_handles.push(tokio::spawn(async move {
            let _ = node.serve(bootstrap).await;
        }));
    }

    tokio::time::sleep(Duration::from_secs(2)).await;

    let mut chunk_handles = Vec::new();
    let mut chunk_servers = Vec::new();
    for idx in 0..3u16 {
        let server = ChunkServer::open(ChunkServerConfig {
            node_id: format!("chunk-{}", idx + 1),
            addr: EPHEMERAL.to_string(),
            data_dir: root_dir.join(format!("chunk-{}", idx + 1)),
            metadata_addrs: meta_addrs.clone(),
            capacity: 10 * 1024 * 1024 * 1024,
        })
        .await?;
        chunk_servers.push(server.clone());
        chunk_handles.push(tokio::spawn(async move {
            let _ = server.serve().await;
        }));
    }

    tokio::time::sleep(Duration::from_secs(5)).await;

    Ok(TestCluster {
        meta_nodes,
        chunk_servers,
        meta_handles,
        chunk_handles,
        meta_addrs,
        root_dir,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn create_overwrite_read_and_delete() -> anyhow::Result<()> {
    let cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;

    let _ = client.mkdir("/docs").await?;
    let mut writer = client
        .create_writer("/docs/file.txt", WriteOptions::default())
        .await?;
    writer.write(b"hello").await?;
    writer.commit().await?;

    let reader = client.open_reader("/docs/file.txt").await?;
    assert_eq!(reader.read_all().await?, b"hello");

    let mut writer = client
        .overwrite_writer("/docs/file.txt", WriteOptions::default())
        .await?;
    writer.write(b"world").await?;
    writer.commit().await?;

    let reader = client.open_reader("/docs/file.txt").await?;
    assert_eq!(reader.read_all().await?, b"world");

    client.delete("/docs/file.txt").await?;
    assert!(client.open_reader("/docs/file.txt").await.is_err());

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn large_multi_chunk_files_round_trip() -> anyhow::Result<()> {
    let cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/big").await?;

    // 10 MiB with the default 8 MiB chunk size: the first chunk alone is
    // larger than tonic's 4 MiB message limit, so this exercises both frame
    // splitting and multi-chunk manifests.
    let expected = patterned_bytes(10 * 1024 * 1024);
    let mut writer = client
        .create_writer("/big/blob.bin", WriteOptions::default())
        .await?;
    for part in expected.chunks(1024 * 1024) {
        writer.write(part).await?;
    }
    let manifest = writer.commit().await?;
    assert_eq!(manifest.chunks.len(), 2);

    let reader = client.open_reader("/big/blob.bin").await?;
    assert_eq!(reader.read_all().await?, expected);

    // Streaming yields the same bytes chunk by chunk.
    let mut streamed = Vec::new();
    let mut chunks = std::pin::pin!(reader.stream());
    while let Some(chunk) = chunks.try_next().await? {
        streamed.extend_from_slice(&chunk);
    }
    assert_eq!(streamed, expected);

    // Range reads: within one chunk, across the chunk boundary, and past
    // the end of the file.
    let chunk_size = 8 * 1024 * 1024u64;
    assert_eq!(reader.read_range(5, 100).await?, expected[5..105]);
    assert_eq!(
        reader.read_range(chunk_size - 10, 20).await?,
        expected[(chunk_size - 10) as usize..(chunk_size + 10) as usize]
    );
    let tail_offset = expected.len() as u64 - 7;
    assert_eq!(
        reader.read_range(tail_offset, 1000).await?,
        expected[tail_offset as usize..]
    );
    assert_eq!(reader.read_range(expected.len() as u64 + 1, 10).await?, b"");

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn appends_extend_committed_files() -> anyhow::Result<()> {
    let cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/logs").await?;

    // Small chunks so appends span chunk boundaries.
    let options = WriteOptions {
        chunk_size: 1024,
        ..WriteOptions::default()
    };
    let mut expected = patterned_bytes(1500);
    let mut writer = client
        .create_writer("/logs/app.log", options.clone())
        .await?;
    writer.write(&expected).await?;
    writer.commit().await?;

    // Two appends: one small, one crossing several chunk boundaries.
    for extra_len in [10usize, 5000] {
        let extra = patterned_bytes(extra_len);
        let mut writer = client
            .append_writer("/logs/app.log", options.clone())
            .await?;
        writer.write(&extra).await?;
        let manifest = writer.commit().await?;
        expected.extend_from_slice(&extra);
        let info = manifest.info.expect("manifest info");
        assert_eq!(info.size, expected.len() as u64);
    }

    let reader = client.open_reader("/logs/app.log").await?;
    assert_eq!(reader.read_all().await?, expected);

    // Appending to a missing file fails.
    assert!(
        client
            .append_writer("/logs/missing.log", options)
            .await
            .is_err()
    );

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn write_at_overwrites_arbitrary_ranges() -> anyhow::Result<()> {
    let cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/rw").await?;

    let options = WriteOptions {
        chunk_size: 1024,
        ..WriteOptions::default()
    };
    let mut expected = patterned_bytes(4096);
    let mut writer = client.create_writer("/rw/data.bin", options).await?;
    writer.write(&expected).await?;
    writer.commit().await?;

    let splice = |offset: usize, data: &[u8], expected: &mut Vec<u8>| {
        let end = offset + data.len();
        if end > expected.len() {
            expected.resize(end, 0);
        }
        expected[offset..end].copy_from_slice(data);
    };

    // Within one chunk, across a chunk boundary, at the very start, growing
    // past EOF (4000 + 500 leaves the file 4500 bytes long), and a pure
    // append at the resulting EOF.
    for (offset, len) in [
        (100usize, 50usize),
        (1000, 100),
        (0, 7),
        (4000, 500),
        (4500, 40),
    ] {
        let data = vec![offset as u8 ^ 0x5a; len];
        client
            .write_at("/rw/data.bin", offset as u64, &data)
            .await?;
        splice(offset, &data, &mut expected);
        let reader = client.open_reader("/rw/data.bin").await?;
        assert_eq!(
            reader.read_all().await?,
            expected,
            "offset {offset} len {len}"
        );
    }

    // Writing past EOF (leaving a hole) is rejected.
    assert!(
        client
            .write_at("/rw/data.bin", expected.len() as u64 + 1, b"x")
            .await
            .is_err()
    );

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_write_at_calls_do_not_lose_updates() -> anyhow::Result<()> {
    let cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/race").await?;

    // A single chunk, so every write below rewrites that chunk and carries
    // the other writes' bytes over from the manifest it read.
    let options = WriteOptions {
        chunk_size: 1024,
        ..WriteOptions::default()
    };
    let mut expected = patterned_bytes(1024);
    let mut writer = client.create_writer("/race/data.bin", options).await?;
    writer.write(&expected).await?;
    writer.commit().await?;

    // The writes contend for the path's upload lease and so run one at a
    // time. Each must read the manifest only after taking the lease: a
    // manifest read before it can predate another write's commit, and
    // splicing that stale chunk back in silently undoes the other write.
    let writes = (0..4u8)
        .map(|i| (usize::from(i) * 200 + 10, vec![0xa0 | i; 50]))
        .collect::<Vec<_>>();
    let tasks = writes
        .iter()
        .cloned()
        .map(|(offset, data)| {
            let client = client.clone();
            tokio::spawn(async move {
                client
                    .write_at("/race/data.bin", offset as u64, &data)
                    .await
            })
        })
        .collect::<Vec<_>>();
    for task in tasks {
        task.await??;
    }

    for (offset, data) in &writes {
        expected[*offset..*offset + data.len()].copy_from_slice(data);
    }
    let reader = client.open_reader("/race/data.bin").await?;
    assert_eq!(reader.read_all().await?, expected);

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn erasure_coded_files_round_trip_and_survive_corruption() -> anyhow::Result<()> {
    let cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/ec").await?;

    // RS(2,1) across the three chunkservers: one shard per server, 1.5x
    // storage instead of 3x.
    let options = WriteOptions {
        chunk_size: 1024,
        erasure: Some((2, 1)),
        ..WriteOptions::default()
    };
    let expected = patterned_bytes(3000);
    let mut writer = client.create_writer("/ec/data.bin", options).await?;
    writer.write(&expected).await?;
    let manifest = writer.commit().await?;
    for chunk in &manifest.chunks {
        let erasure = chunk.erasure.as_ref().expect("chunk is erasure-coded");
        assert_eq!(erasure.data_shards, 2);
        assert_eq!(erasure.parity_shards, 1);
        assert_eq!(erasure.shards.len(), 3);
        assert!(chunk.replicas.is_empty());
    }

    let reader = client.open_reader("/ec/data.bin").await?;
    assert_eq!(reader.read_all().await?, expected);

    // Corrupting one shard on disk forces a parity reconstruction on read.
    let shard_path = first_chunk_path(cluster.root_dir.join("chunk-1").join("chunks")).await?;
    tokio::fs::write(&shard_path, b"corrupt shard bytes").await?;
    let reader = client.open_reader("/ec/data.bin").await?;
    assert_eq!(reader.read_all().await?, expected);

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn lost_erasure_shards_are_rebuilt_from_parity() -> anyhow::Result<()> {
    let mut cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/ec-repair").await?;

    let options = WriteOptions {
        chunk_size: 1024,
        erasure: Some((2, 1)),
        ..WriteOptions::default()
    };
    let expected = patterned_bytes(2500);
    let mut writer = client.create_writer("/ec-repair/data.bin", options).await?;
    writer.write(&expected).await?;
    writer.commit().await?;

    // Losing one chunkserver loses one shard per chunk. Reads keep working
    // degraded, and the repair loop rebuilds the lost shards from parity
    // onto the surviving servers.
    cluster.stop_chunk("chunk-1").await?;
    tokio::time::sleep(Duration::from_secs(1)).await;

    let reader = client.open_reader("/ec-repair/data.bin").await?;
    assert_eq!(reader.read_all().await?, expected);

    wait_for_erasure_shards_off_node(
        &client,
        "/ec-repair/data.bin",
        "chunk-1",
        Duration::from_secs(15),
    )
    .await?;

    let reader = client.open_reader("/ec-repair/data.bin").await?;
    assert_eq!(reader.read_all().await?, expected);

    cluster.stop().await;
    Ok(())
}

/// Waits until no erasure shard of any chunk of `path` resolves to
/// `node_id`, i.e. repair has rebuilt the lost shards elsewhere.
async fn wait_for_erasure_shards_off_node(
    client: &Client,
    path: &str,
    node_id: &str,
    timeout: Duration,
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let manifest = client.open_reader(path).await?.manifest().clone();
        let all_healthy = manifest.chunks.iter().all(|chunk| {
            chunk.erasure.as_ref().is_some_and(|erasure| {
                erasure.shards.iter().all(|shard| {
                    shard
                        .replica
                        .as_ref()
                        .is_some_and(|replica| replica.node_id != node_id)
                })
            })
        });
        if all_healthy {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for shards of {path} to move off {node_id}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn patterned_bytes(len: usize) -> Vec<u8> {
    let mut state = 0x9e3779b97f4a7c15u64;
    (0..len)
        .map(|_| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 33) as u8
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn uncommitted_writes_are_hidden_and_leases_are_exclusive() -> anyhow::Result<()> {
    let cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/tmp").await?;

    let mut writer = client
        .create_writer("/tmp/inflight.txt", WriteOptions::default())
        .await?;
    writer.write(b"invisible").await?;

    assert!(client.open_reader("/tmp/inflight.txt").await.is_err());
    assert!(
        client
            .create_writer("/tmp/inflight.txt", WriteOptions::default())
            .await
            .is_err()
    );

    writer.commit().await?;
    let reader = client.open_reader("/tmp/inflight.txt").await?;
    assert_eq!(reader.read_all().await?, b"invisible");

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn corrupted_replica_is_repaired_after_read_failure() -> anyhow::Result<()> {
    let cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/repair").await?;

    let expected = b"healed by repair".to_vec();
    let mut writer = client
        .create_writer("/repair/file.txt", WriteOptions::default())
        .await?;
    writer.write(&expected).await?;
    writer.commit().await?;

    let chunk_path = first_chunk_path(cluster.root_dir.join("chunk-1").join("chunks")).await?;
    tokio::fs::write(&chunk_path, b"corrupt replica bytes").await?;

    let reader = client.open_reader("/repair/file.txt").await?;
    assert_eq!(reader.read_all().await?, expected);

    wait_for_chunk_contents(&chunk_path, &expected, Duration::from_secs(12)).await?;

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn upload_fails_when_a_replica_dies_before_chunk_replication() -> anyhow::Result<()> {
    let mut cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/degraded").await?;

    cluster.stop_chunk("chunk-3").await?;

    let mut writer = client
        .create_writer("/degraded/file.txt", WriteOptions::default())
        .await?;
    writer.write(b"should not commit").await?;
    assert!(writer.commit().await.is_err());
    assert!(client.open_reader("/degraded/file.txt").await.is_err());

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn committed_file_survives_single_chunkserver_loss() -> anyhow::Result<()> {
    let mut cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/reads").await?;

    let expected = b"read survives chunk loss".to_vec();
    let mut writer = client
        .create_writer("/reads/file.txt", WriteOptions::default())
        .await?;
    writer.write(&expected).await?;
    writer.commit().await?;

    cluster.stop_chunk("chunk-1").await?;
    tokio::time::sleep(Duration::from_secs(1)).await;

    let reader = client.open_reader("/reads/file.txt").await?;
    assert_eq!(reader.read_all().await?, expected);

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn restarted_chunkserver_rejoins_manifest_inventory() -> anyhow::Result<()> {
    let mut cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/restarts").await?;

    let expected = b"replica returns after restart".to_vec();
    let mut writer = client
        .create_writer("/restarts/file.txt", WriteOptions::default())
        .await?;
    writer.write(&expected).await?;
    writer.commit().await?;

    cluster.stop_chunk("chunk-1").await?;
    tokio::time::sleep(Duration::from_secs(1)).await;

    let degraded_reader = client.open_reader("/restarts/file.txt").await?;
    assert_eq!(degraded_reader.read_all().await?, expected);

    wait_for_chunk_replica_state(
        &client,
        "/restarts/file.txt",
        &["chunk-2", "chunk-3"],
        &["chunk-1"],
        Duration::from_secs(12),
    )
    .await?;

    cluster.add_chunk("chunk-1").await?;

    wait_for_chunk_replica_state(
        &client,
        "/restarts/file.txt",
        &["chunk-1", "chunk-2", "chunk-3"],
        &[],
        Duration::from_secs(12),
    )
    .await?;

    let reader = client.open_reader("/restarts/file.txt").await?;
    assert_eq!(reader.read_all().await?, expected);

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn metadata_failover_preserves_committed_reads() -> anyhow::Result<()> {
    let mut cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/ha").await?;

    let mut writer = client
        .create_writer("/ha/file.txt", WriteOptions::default())
        .await?;
    writer.write(b"survives").await?;
    writer.commit().await?;

    cluster.stop_meta(1).await?;
    tokio::time::sleep(Duration::from_secs(3)).await;

    let reader = client.open_reader("/ha/file.txt").await?;
    assert_eq!(reader.read_all().await?, b"survives");

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn restarted_metadata_node_recovers_from_disk() -> anyhow::Result<()> {
    let mut cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/meta-restart").await?;

    let mut writer = client
        .create_writer("/meta-restart/file.txt", WriteOptions::default())
        .await?;
    writer.write(b"persisted across meta restart").await?;
    writer.commit().await?;

    // Restart node 3 from its on-disk state (same data dir, same address),
    // then stop node 1 so the restarted node is required for quorum.
    let restarted_addr = cluster.stop_meta(3).await?;
    cluster.add_meta(3, &restarted_addr).await?;
    cluster.stop_meta(1).await?;
    tokio::time::sleep(Duration::from_secs(3)).await;

    let reader = client.open_reader("/meta-restart/file.txt").await?;
    assert_eq!(reader.read_all().await?, b"persisted across meta restart");

    let mut writer = client
        .create_writer("/meta-restart/after.txt", WriteOptions::default())
        .await?;
    writer.write(b"quorum still writable").await?;
    writer.commit().await?;

    cluster.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn metadata_replacement_restores_quorum() -> anyhow::Result<()> {
    let mut cluster = start_cluster().await?;
    let client = Client::new(cluster.meta_addrs.clone())?;
    let _ = client.mkdir("/replace").await?;

    let mut writer = client
        .create_writer("/replace/file.txt", WriteOptions::default())
        .await?;
    writer.write(b"survives replacement").await?;
    writer.commit().await?;

    cluster.stop_meta(1).await?;
    let new_addr = cluster.add_meta(4, EPHEMERAL).await?;

    let membership = client.replace_metadata_node(1, 4, new_addr).await?;
    assert_eq!(voter_ids(&membership), vec![2, 3, 4]);

    let refreshed = Client::new(membership.nodes.iter().map(|node| node.addr.clone()))?;
    cluster.stop_meta(2).await?;
    tokio::time::sleep(Duration::from_secs(3)).await;

    let reader = refreshed.open_reader("/replace/file.txt").await?;
    assert_eq!(reader.read_all().await?, b"survives replacement");

    let mut writer = refreshed
        .create_writer("/replace/after.txt", WriteOptions::default())
        .await?;
    writer.write(b"still writable").await?;
    writer.commit().await?;

    let reader = refreshed.open_reader("/replace/after.txt").await?;
    assert_eq!(reader.read_all().await?, b"still writable");

    cluster.stop().await;
    Ok(())
}

fn voter_ids(membership: &rdfs::pb::ClusterMembership) -> Vec<u64> {
    let mut voters = membership
        .nodes
        .iter()
        .filter(|node| node.voter)
        .map(|node| node.id)
        .collect::<Vec<_>>();
    voters.sort();
    voters
}

async fn first_chunk_path(dir: PathBuf) -> anyhow::Result<PathBuf> {
    let mut entries = tokio::fs::read_dir(dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        if path.extension().and_then(|value| value.to_str()) == Some("chunk") {
            return Ok(path);
        }
    }
    anyhow::bail!("chunk file not found")
}

async fn wait_for_chunk_contents(
    path: &PathBuf,
    expected: &[u8],
    timeout: Duration,
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(bytes) = tokio::fs::read(path).await
            && bytes == expected
        {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            let bytes = tokio::fs::read(path).await.unwrap_or_default();
            anyhow::bail!(
                "chunk repair timed out, found {} bytes instead of {}",
                bytes.len(),
                expected.len()
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn wait_for_chunk_replica_state(
    client: &Client,
    path: &str,
    expected_present: &[&str],
    expected_absent: &[&str],
    timeout: Duration,
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let manifest = client.open_reader(path).await?.manifest().clone();
        let Some(chunk) = manifest.chunks.first() else {
            anyhow::bail!("manifest for {path} did not contain any chunks");
        };
        let replicas = chunk
            .replicas
            .iter()
            .map(|replica| replica.node_id.as_str())
            .collect::<Vec<_>>();
        let has_expected = expected_present
            .iter()
            .all(|node_id| replicas.iter().any(|replica| replica == node_id));
        let missing_absent = expected_absent
            .iter()
            .all(|node_id| replicas.iter().all(|replica| replica != node_id));
        if has_expected && missing_absent {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!(
                "timed out waiting for replica state on {path}: {:?}",
                replicas
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
