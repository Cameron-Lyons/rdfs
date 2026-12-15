# RDFS

RDFS is a gRPC-based distributed file store with Raft-backed metadata, immutable chunk replicas, and manifest-based atomic commits.

## Components

- `rdfs-meta`: metadata node with the public `MetadataService` and internal `RaftService`
- `rdfs-chunk`: chunkserver with streamed chunk uploads, downloads, and replica forwarding
- `rdfs-client`: CLI for `mkdir`, `ls`, `put`, `cat`, `rm`, `stat`, and `demo`
- `rdfs-local`: local cluster runner with 3 metadata nodes and 3 chunkservers

## Design

- Metadata uses `openraft` with a RocksDB-backed log. The state machine stays in memory and recovers from the latest snapshot and committed log replay. Applies stay O(entry) instead of re-serializing the namespace.
- The state machine stores the namespace, file manifests, upload leases, chunk reference counts, tombstones, repair intents, and chunkserver heartbeats.
- Chunkservers store immutable chunk files on disk with a RocksDB index.
- Chunk transfers use framed 256 KiB streams. Chunks can exceed the gRPC message limit, and servers do not buffer whole chunks in memory while serving them.
- Writers upload chunks to a primary replica. Replicas form a forwarding chain that writes and relays frames downstream. The primary acknowledges the write only after every replica in the chain verifies the chunk.
- `CommitUpload` atomically swaps the visible file manifest, so uncommitted uploads remain invisible.
- Metadata nodes check a leader lease before serving reads. Readers fetch multiple chunks concurrently and verify each chunk against its manifest checksum.
- Readers report corrupt or unreadable chunk replicas to metadata so the repair loop can restore replication. A chunkserver that finds its copy corrupt or missing drops it from its inventory, so a later heartbeat cannot cancel the repair.
- Chunkserver heartbeats carry an inventory digest and send the full inventory only when it changes, so steady-state heartbeats stay constant in size. Inventory reconciliation adds restarted replicas back to fresh manifests.
- Peers reuse cached, lazily connected gRPC channels instead of dialing a new connection per RPC.
- The metadata cluster supports online membership changes: adding learners, promoting voters, removing dead nodes, and replacing failed voters.

## Client API

The Rust client exposes a high-level API:

- `Client::create_writer(path, options)`
- `Client::overwrite_writer(path, options)`
- `Client::append_writer(path, options)`
- `Client::write_at(path, offset, data)` for chunk-aligned range replacement
- `Client::open_reader(path)`
- `Client::stat/list/mkdir/delete`

## Quick start

Launch a local cluster:

```bash
cargo run --bin rdfs-local
```

Run the demo client:

```bash
cargo run --bin rdfs-client -- 127.0.0.1:9500,127.0.0.1:9501,127.0.0.1:9502 demo
```

Manual metadata startup:

```bash
cargo run --bin rdfs-meta -- 1 127.0.0.1:9500 /tmp/rdfs/meta-1 1=127.0.0.1:9500,2=127.0.0.1:9501,3=127.0.0.1:9502 --bootstrap
cargo run --bin rdfs-meta -- 2 127.0.0.1:9501 /tmp/rdfs/meta-2 1=127.0.0.1:9500,2=127.0.0.1:9501,3=127.0.0.1:9502
cargo run --bin rdfs-meta -- 3 127.0.0.1:9502 /tmp/rdfs/meta-3 1=127.0.0.1:9500,2=127.0.0.1:9501,3=127.0.0.1:9502
```

Manual chunkserver startup:

```bash
cargo run --bin rdfs-chunk -- chunk-1 127.0.0.1:9510 /tmp/rdfs/chunk-1 127.0.0.1:9500,127.0.0.1:9501,127.0.0.1:9502
cargo run --bin rdfs-chunk -- chunk-2 127.0.0.1:9511 /tmp/rdfs/chunk-2 127.0.0.1:9500,127.0.0.1:9501,127.0.0.1:9502
cargo run --bin rdfs-chunk -- chunk-3 127.0.0.1:9512 /tmp/rdfs/chunk-3 127.0.0.1:9500,127.0.0.1:9501,127.0.0.1:9502
```

CLI examples:

```bash
cargo run --bin rdfs-client -- 127.0.0.1:9500,127.0.0.1:9501,127.0.0.1:9502 mkdir /docs
cargo run --bin rdfs-client -- 127.0.0.1:9500,127.0.0.1:9501,127.0.0.1:9502 put /docs/file.txt hello
cargo run --bin rdfs-client -- 127.0.0.1:9500,127.0.0.1:9501,127.0.0.1:9502 cat /docs/file.txt
cargo run --bin rdfs-client -- 127.0.0.1:9500,127.0.0.1:9501,127.0.0.1:9502 meta-membership
cargo run --bin rdfs-client -- 127.0.0.1:9500,127.0.0.1:9501,127.0.0.1:9502 meta-add 4 127.0.0.1:9503 --voter
cargo run --bin rdfs-client -- 127.0.0.1:9500,127.0.0.1:9501,127.0.0.1:9502 meta-replace 1 4 127.0.0.1:9503
```

## Testing

```bash
cargo test
```

The test suite covers:

- path normalization
- atomic create, write, read, overwrite, and delete operations on a cluster with 3 metadata nodes and 3 chunkservers
- multi-chunk round trips with chunks larger than the gRPC message limit
- invisibility of uncommitted uploads
- single-writer lease enforcement
- committed reads surviving the loss of one chunkserver
- detecting corrupt chunk replicas on read and repairing them in the background
- dropping dead replicas from fresh manifests after failure reports and restoring them after chunkserver restart heartbeats
- failing uploads without committing when a required chunk replica disappears before replication completes
- metadata leader failover after a committed write
- metadata node restart recovering state from snapshot and log replay
- metadata voter replacement restoring quorum after losing a node

## Not in scope

- POSIX/FUSE
- follower-served linearizable reads
- metadata sharding
