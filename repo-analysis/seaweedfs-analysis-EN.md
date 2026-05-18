# SeaweedFS Architecture Deep Dive (English Edition)

> Target: [seaweedfs/seaweedfs](https://github.com/seaweedfs/seaweedfs) — Apache 2.0 distributed file/object store
> Code size: ~353 K lines of Go (non-test, non-generated), 1,408 source files across 30+ top-level modules
> Lineage: Implements Facebook Haystack (2010) + f4 (2014) + Tectonic ideas; lead author Chris Lu (chrislusf)
> Date: 2026-05-18 · Mode: Standard (≥60% coverage on core modules)

> A Traditional Chinese version of this report (`seaweedfs-analysis-TW.md`) contains the full deep treatment. This English edition is a tighter executive-style companion focused on the core insights.

---

## 1. The Question SeaweedFS Answers

Take a hard look at the brief: **store billions of small files (photos, avatars, chat attachments), with ≤40 bytes metadata overhead per file, and read latency of one disk seek**. Each established alternative breaks somewhere:

- **HDFS NameNode** keeps every inode in RAM (~150 B), so 1 B files = GB-sized heap, plus every read costs NameNode + DataNode hops.
- **Ceph CRUSH** algorithmically avoids a central index, but every topology change triggers PG re-balancing — expensive to operate.
- **MinIO** writes one `xl.meta` per object: small files invert the data/metadata ratio.
- **GlusterFS / MooseFS** each carry their own master-too-heavy or small-file-unfriendly limits.

SeaweedFS's bet: **don't track files in the central directory — track volumes only.** Granularity drops from billions to thousands; the central node fits in RAM and can rebuild its state from volume-server heartbeats. Every other design choice flows from this.

## 2. Where SeaweedFS Sits in the Field

| Dimension | SeaweedFS | Ceph | HDFS | MinIO | JuiceFS |
|-----------|-----------|------|------|-------|---------|
| Directory granularity | **volume** | object (CRUSH) | file (NameNode) | file (per-file meta) | file (external KV) |
| Cost of topology change | **zero data movement** | PG re-balance | smooth | mid | low |
| Per-small-file overhead | **16–40 B** | high | 150 B+ | high | mid |
| Builds own metadata engine? | ✗ (outsourced) | ✓ | ✓ | ✗ | ✗ |
| Multi-protocol entry | S3 + POSIX + HDFS + WebDAV + MQ + lakehouse | S3 + POSIX | HDFS | S3 | POSIX + S3 |
| Deployment | one binary | many daemons | many roles | one binary | two components |

Three differentiators to remember: (1) central directory tracks volumes, not files; (2) volume IDs are statically assigned — no auto-rebalance; (3) metadata store is pluggable to 25+ already-validated KV/SQL backends.

## 3. The Layered Architecture

```mermaid
flowchart TB
    subgraph Entry
        S3[S3 API]
        Mount[FUSE Mount]
        WebDAV[WebDAV]
        MQ[SeaweedMQ Broker]
        Kafka[Kafka Gateway]
        Iceberg[Iceberg REST Catalog]
    end

    subgraph Namespace
        Filer[Filer<br/>path, attr, chunks, event stream]
        FilerStores[(25+ pluggable backends:<br/>LevelDB / Postgres / Cassandra /<br/>TiKV / Redis / Etcd / YDB ...)]
    end

    subgraph ControlPlane
        Master[Master<br/>volume placement, vid allocation]
        Topology[Topology Tree<br/>DC/Rack/Node/Disk/Volume]
        Raft[(Raft: syncs ONLY<br/>MaxVolumeId + TopologyId)]
    end

    subgraph DataPlane
        VolumeServer[Volume Server]
        Needles[Needles in 32GB volumes]
        EC[EC shards 10+4]
        CloudTier[(S3 / GCS / rclone tier)]
    end

    subgraph Ops
        Admin[Admin Server]
        Worker[Worker Pool]
        Shell[Shell REPL]
    end

    S3 --> Filer; Mount --> Filer; WebDAV --> Filer
    MQ --> Filer; Iceberg --> Filer; Kafka --> MQ
    Filer --> FilerStores
    Filer -->|AssignVolume / Lookup| Master
    Master --> Topology
    Master <--> Raft
    Master <--->|Heartbeat stream| VolumeServer
    Filer -.chunks.-> VolumeServer
    Mount -.chunks.-> VolumeServer
    S3 -.chunks.-> VolumeServer
    VolumeServer --> Needles
    Needles -.cool down.-> EC
    Needles -.cool down.-> CloudTier
    Admin <-->|gRPC| Worker
    Admin -.scan.-> Master
    Worker -.vacuum/balance/EC.-> VolumeServer
    Shell -.direct.-> Master
```

## 4. Five Design Philosophies

1. **Centralisation is fine — at the right granularity.** Tracking volumes (thousands) not files (billions) lets the central directory live entirely in RAM and be rebuilt from heartbeats.
2. **Borrow, don't build.** Filer metadata, Raft, FUSE, cloud SDKs — all outsourced to mature components. Better fractured interfaces (each backend has slightly different list semantics) than rolling your own distributed metadata engine.
3. **Append-only + vacuum is the system's heartbeat.** Needle writes only append; deletes leave tombstones; vacuum re-writes entire volumes. The same cadence shows up in EC encoding, cloud tier, and MQ segments — write fast, reclaim later.
4. **One `weed` binary, many roles via subcommands.** Easy deployment; internal coupling is the cost.
5. **Many protocols, one chunk-and-entry path.** S3 / POSIX / WebDAV / MQ are all translators on top of the same blob+metadata core. Adding a new protocol is mostly a `facade`.

## 5. M1 — Storage Engine (Why Haystack works)

A volume is one `*.dat` file + one `*.idx` file. The `.dat` starts with an 8-byte super block (version, replication strategy, TTL, compaction revision); then needles append to end-of-file forever.

**Needle layout (v3):** 16-byte header (Cookie 4, Id 8, Size 4) + body (Flags, Name, Mime, LastModified, TTL, Pairs) + tail (Checksum 4, AppendAtNs 8, padding to 8-byte boundary). Several choices repay study:

- **Cookie = capability**: clients hold `fid = volumeId,needleId+cookie`. Wrong cookie → 404. Authorisation is baked into the file ID, no separate ACL service needed.
- **Size < 0 = tombstone**: deletes append a tombstone idx entry; the `.dat` bytes stay until vacuum reclaims them.
- **8-byte padding ⇒ 32 GB max volume**: index offset is `uint32` (`uint32 max × 8 byte padding = 32 GiB`). This is Haystack's math, applied verbatim.
- **Three needle versions coexist**: v1/v2/v3 all serve from the same volume server; super block byte 0 dispatches. The constraint that you can only add fields at the tail forces a Protobuf-tag-like schema evolution discipline. Volumes are too expensive to migrate.

### Needle map — the 16-byte trick

Each entry on disk: `NeedleId 8 + Offset 4 + Size 4 = 16 bytes`. A 32 GB volume averaging 100 KB files → ~320 K needles → ~5 MB idx → ~8 MB RAM in `CompactMap`. One server with 100 volumes = 3.2 TB on disk = ~800 MB RAM. **The assumption that "disk fills first, RAM last" holds for any workload averaging ≥100 KB.** When it doesn't (1 KB IoT frames), there's a LevelDB-backed escape hatch.

### Read path = O(1)

In-memory map lookup → `pread(offset, size)`. One NAND read on SSD, one seek+read on HDD. That's the Haystack promise, kept literally.

### Vacuum — the cost of append-only

```mermaid
flowchart LR
  A[garbage ratio >= 0.3] --> B[ensure ≥1× free space]
  B --> C[CompactByIndex → .cpd / .cpx]
  C --> D[writes during compact land in old .dat]
  D --> E[CommitCompact under data lock]
  E --> F[makeupDiff: replay new writes from old idx]
  F --> G[rename .cpd → .dat, .cpx → .idx]
```

Online, crash-safe (rename-or-cleanup), bounded by `CompactionRevision` to detect concurrent vacuums. **Costs ≥1× free disk space** — practically, you cap utilisation at 70%.

### Erasure coding (10, 4)

Cold data drops from 3× to 1.4× space at the cost of write amplification and rebuild cost. Encoding is offline, manual (`ec.encode`). Reed-Solomon via klauspost/reedsolomon. `.ecx` is a sorted index (volume is frozen, so sortable), `.ecj` is a deletion journal so individual needle deletes don't trigger 14-shard rewrites. Shard placement aware of disk type and DC/rack.

### Backend abstraction — 4 methods cover everything

```go
type BackendStorageFile interface {
    io.ReaderAt; io.WriterAt; io.Closer
    Truncate(off int64) error
    GetStat() (datSize int64, modTime time.Time, err error)
    Name() string; Sync() error
}
```

This minimal interface makes "tier the whole volume to S3" trivial: ReadAt becomes a Range GET. The volume read path doesn't know whether it's reading disk or S3. **Liskov substitution as a textbook example.**

## 6. M2 — Master & Topology (Why centralisation isn't a bottleneck)

> The master tracks volume-level placement, picks volumes on write, and replicates via Raft. **It has no concept of "files".**

Topology is a 5-level tree (DataCenter → Rack → DataNode → Disk → Volume). The triplet replication code `xyz` (e.g. `010` = one replica on a different rack same DC) maps directly to the tree levels — the tree is a hard prerequisite for placement, not visualisation sugar.

### Raft syncs almost nothing

```go
type MaxVolumeIdCommand struct {
    MaxVolumeId needle.VolumeId
    TopologyId  string
}
```

That's the entire FSM. Volume → DataNode mapping is **rebuilt from heartbeats**. The master gets a ~15-second warmup after leader change while volume servers re-announce; in steady state, master state lives in memory and never hits disk. Raft writes happen only when a new volume ID is needed.

| | Typical (etcd/HDFS) | SeaweedFS |
|-|---------------------|-----------|
| Volume → server mapping | persistent | not persisted, heartbeat-rebuilt |
| Master restart time | replay edit log | one heartbeat round |
| Raft log size | possibly GB | < 1 KB |

### Volume layout, growth, and assign

A `VolumeLayout` keyed by `(collection, replication, ttl, disk_type)` holds the writable pool. `PickForWrite` samples 3 candidates then does weighted random by remaining capacity — avoiding stampede on the emptiest volume. `RecordAssign` optimistically pre-decrements capacity to handle the 5-second window before the next heartbeat reflects the real volume size.

When the pool runs dry, `VolumeGrowth` picks N empty slots respecting the replication code, reserves capacity per node (`TryReserveCapacity`, rolls back atomically on partial failure), calls Raft for a fresh `vid`, then RPCs each chosen volume server to allocate. **The master pushes** — unlike Ceph OSDs that decide their own PG placement.

### vid_map — clients almost never hit the master

Every client (filer, S3, mount) embeds a `MasterClient` that maintains a `vidMap`. The master broadcasts initial and delta updates; the client snapshot chain (5 generations) lets in-flight rebalances be transparent. **In steady state, reads never touch the master.** This dissolves the standard "central directory is a read bottleneck" worry.

### Why adding nodes triggers zero data movement

Ceph: `placement(object_id, cluster_map) → OSDs` — a pure function. Change the cluster, change the placement, move the data. SeaweedFS: placement is a **static mapping** decided at volume creation. New nodes only attract new writes (highest free space); old data stays put. **Coarse granularity + static assignment + in-memory directory** — those three together carry the whole philosophy.

## 7. M3 — Filer (Outsourcing metadata)

The bold call: **don't build a metadata engine — outsource it.** 25+ backends including LevelDB, Postgres, Cassandra, TiKV, Redis, Etcd, MongoDB, Elastic, YDB, FoundationDB. Filer's own code is ~80% backend-agnostic.

### Entry & FilerStore interface

```go
type Entry struct {
    util.FullPath; Attr                    // POSIX-ish
    Extended map[string][]byte             // xattrs / S3 user metadata
    Chunks   []*filer_pb.FileChunk         // payload as fid list
    Content  []byte                        // small files inlined
    HardLinkId; HardLinkCounter
    Remote *filer_pb.RemoteEntry; Quota int64
}

type FilerStore interface {
    GetName() string; Initialize(...) error
    InsertEntry / UpdateEntry / FindEntry / DeleteEntry / DeleteFolderChildren
    ListDirectoryEntries (callback-based, streaming)
    ListDirectoryPrefixedEntries
    BeginTransaction / CommitTransaction / RollbackTransaction
    KvPut / KvGet / KvDelete           // for non-entry data (hardlinks, store id, conf)
    Shutdown()
}
```

Granularity choices: single-entry only (no batch — too many backends differ), streaming list via callback, KV mixed in (filer has internal state that's not an entry), optional transactions (many backends just `return nil`).

### Chunks, manifests, sections

- Files are decomposed into chunks (each a `fid`). Chunks may overlap; `ModifiedTsNs` versions them; `readResolvedChunks` runs sweep-line to compute the **VisibleInterval** — this is how SeaweedFS supports partial writes and overwrites without modifying existing chunks.
- Chunk lists can be **trees**: ≥10000 chunks → manifest chunk (itself stored as a needle, holding 10000 sub-chunks). Recursive. Supports arbitrary file size while keeping the entry row small.
- On read, the Section abstraction (64 MiB buckets) parallelises fetches via errgroup. Sections are runtime-only.

### Metadata event stream — the secret weapon

```
notifyUpdateEvent (CreateEntry/UpdateEntry/DeleteEntry) →
  LocalMetaLogBuffer (ring buffer) →
  flush as filer entries under /etc/seaweedfs/log/YYYY-MM-DD/HH-MM.<filerId> →
  subscribers via streaming gRPC SubscribeMetadata
```

The log files **are themselves filer entries**, whose chunks live on volume servers. Filer's event stream is recursively stored on filer. The same stream is consumed by:

- FUSE mount (to invalidate meta cache)
- S3 server (zero-downtime IAM/bucket policy reload)
- S3 lifecycle (replaces O(bucket size) scan with O(change rate))
- Replication / sync
- MQ broker (topic conf cache invalidation)

This single design choice generates compound returns across M4/M5/M6/M7.

### Backends compared (four representatives)

| Backend | Entry layout | List | Tx | Bucket support |
|---------|--------------|------|----|----------------|
| **LevelDB3** | `key = md5(dir) ‖ name` | range scan | no-op | yes, per-folder DB |
| **Cassandra** | `(directory pk, name ck, meta blob)` | clustering scan | no | no (shared keyspace) |
| **PostgreSQL** (via abstract_sql) | `filemeta(dirhash, name, directory, meta)` | indexed SQL | real | optional `CREATE TABLE per bucket` |
| **TiKV** | `key = sha1(dir) ‖ name` | prefix iter | real (1PC opt) | n/a |

All SQL backends share `AbstractSqlStore` and only differ in 9 `SqlGenerator` methods (placeholder syntax, quoting, UPSERT).

### Verdict on the 25+ backends

**Pro:** deployment flexibility, no reinvention, 200–400 LoC per backend.
**Con:** list semantics fragmented, transactions inconsistent, migration is manual ("spin a new filer and replay the event stream"). Backend latency dictates filer ceiling.

For its target audience (mid-scale S3 replacement, small ops team, no dedicated DBA) — the right bet.

## 8. M4 — S3 API + IAM + Iceberg

**One-line positioning**: a protocol translator. Bucket = `/buckets/<name>/` directory. Object = entry in that directory. Body = entry's chunk list. Same metadata path the rest of the system uses.

### The translation

| S3 concept | Maps to |
|------------|---------|
| Bucket | filer directory under `/buckets/` |
| Object | filer entry |
| Object body | entry.Chunks (fid list) |
| List with `Delimiter='/'` | filer ListDirectoryEntries + simulated CommonPrefixes |
| `NextContinuationToken` | filer StartFromFileName + Inclusive=false |
| Multipart parts | real filer entries under `/buckets/<b>/.uploads/<uploadId>/<n>.part`; complete = concatenate chunk lists |
| ETag (multipart) | computed per AWS spec: MD5-of-per-part-MD5s + part count |

Several quirks:

- **Directory marker hack**: `PUT key/` then `PUT key/child` requires demoting the marker so it isn't deleted with the parent.
- **Table buckets** enforce Iceberg layout via regex (`validateTableBucketObjectPath`) — schema-on-write gate.
- **Multipart needs no staging** because filer chunks are already immutable; complete is metadata-only.

### SigV4 — borrowed from MinIO, hardened

Canonical request → string-to-sign → derive signing key → compare. Three path variants are tried (forwarded-prefix, original, URL-unescaped) to handle reverse-proxy quirks. STS session tokens are **stateless JWTs** signed with the master's SigningKey — any S3 server can verify, so no shared session store needed. This is the single feature that makes multi-S3-server deployments simple.

### IAM — in-tree mini implementation

In-tree because OPA/Casbin would add an RPC hop to every S3 request. AWS-flavoured policy engine with variable expansion (`${aws:username}`, `${aws:PrincipalTag/team}`). STS supports `AssumeRoleWithWebIdentity` and `AssumeRoleWithCredentials`. OIDC integration with JWKS caching and thumbprint pinning. Configuration changes propagate via filer event stream — no restart.

### Iceberg REST Catalog

Mounted on the same S3 process at `/v1/...`. Catalog metadata lives on filer too (under directory xattrs). For small teams: a one-stop lakehouse (no Hive Metastore / Glue). For large teams already on Glue: redundant. The sweet spot is "mid-size teams who want lakehouse without AWS bills".

### Lifecycle redesign as proof-of-concept

Old code synchronously walked entire buckets on `PutBucketLifecycleConfiguration`, timing out on large buckets. New design subscribes to the M3 event log; each lifecycle action is a compiled task with cursor + bootstrap scan + safety scan. **O(bucket size) → O(change rate).** Possible only because M3 already persists every change as a stream.

## 9. M5 — Mount (FUSE/POSIX)

**Positioning**: FUSE client that translates POSIX syscalls into filer RPC + volume HTTP. Three buffering layers tame the impedance mismatch between random small writes and immutable chunks.

### inode ↔ path

FUSE is inode-centric, filer is path-centric. `InodeToPath` carries `(inode2path, path2inode)` plus per-inode `nlookup` (kernel borrow counter) and `isChildrenCached`. Renames reuse inodes (kernel already has them), hardlinks attach multiple paths to one inode, unlink-while-open relies on `Forget` ordering.

### Page writer — random becomes chunk

`PageWriter` chunks writes by `ChunkSize` (8 MB / 16 MB). `WriterPattern` (saturating counter [-3, +3]) classifies as sequential vs random. **The classification picks mem-chunk vs swap-chunk, not the strategy itself.** Sequential writes fill quickly so they justify RAM; random writes might idle for seconds so they go to mmap-backed swap files.

```mermaid
sequenceDiagram
    App->>Kernel: write(fd, buf, off)
    Kernel->>WFS: Write
    WFS->>PageWriter: SaveDataAt
    PageWriter->>UploadPipeline: writableChunks[idx]
    UploadPipeline-->>Volume: PUT chunk
    Volume-->>UploadPipeline: FileChunk{fid}
    UploadPipeline->>fh: AddChunks
    Note over fh: entry lives only in-process until fsync
    App->>Kernel: fsync(fd)
    Kernel->>WFS: Fsync
    WFS->>WFS: CompactFileChunks + MaybeManifestize
    WFS->>Filer: streamCreateEntry
```

### Meta cache (local LevelDB)

Why LevelDB not in-memory map? Single-directory lists with hundreds of thousands of entries blow up Go maps; LevelDB's LSM handles them. **Mount startup `RemoveAll` clears it** — it's a cache for size, not persistence. Filled lazily via `EnsureVisited`; invalidated by subscribing to filer metadata events.

### Peer cache — HRW for mount-to-mount sharing

Multiple mounts in one DC reading the same data shouldn't all hit volume servers. HRW (Rendezvous Hashing) elects one mount as cache owner for each `fid` — no consensus, minimal disruption on membership change. On miss, peers are tried in same-rack → same-DC → elsewhere order. Fetched chunks are MD5-verified (peers are untrusted).

### Lock model

Per-mount POSIX advisory byte-range locks + optional whole-file distributed lock via filer's lock manager (off in writeback mode, which assumes single-writer). **No cross-mount byte-range lock** — by design.

### RDMA via sidecar

cgo + verbs would pollute the main Go binary, so RDMA lives in a separate process. The mount asks the sidecar over HTTP; the sidecar DMAs bytes into `/tmp/rdma-cache/<id>`; mount reads via `os.Open` (zero-copy through page cache).

### vs JuiceFS

JuiceFS makes all mounts hit a shared KV directly. SeaweedFS routes everything through filer. **Trade-off:** filer-as-truth lets it own quotas, ACLs, schema evolution — but filer becomes the critical path; KV-as-truth allows independent scaling but ties mounts to KV latency.

## 10. M6 — SeaweedMQ

A message queue built on top of the storage layer. **Brokers carry zero state.** Topic config, offset checkpoints, even messages themselves live on filer + volume. Leader election borrows filer's `lock_manager`.

Why exist? Because SeaweedFS already has a cheap warehouse (volume) and a cheap directory (filer) — bolting "append-only stream + partition" on top is mostly translation, not storage engineering.

### Architecture

```
Producer → Broker (leader) → LogBuffer (in-mem) → flush every 1s
                                  ↓
                          assignVolume → HTTP PUT to Volume Server
                                  ↓
                          filer.CreateEntry (chunks + Extended{buffer_start, offset_min, offset_max})
                                  ↓
                          ack with assigned offset
```

- Topic = filer directory; partition = sub-directory keyed by hash range + `UnixTimeNs` (epoch).
- Segments = time-named log files within partition dir.
- Offset manager: in-memory counter, 2 s checkpoint to filer; on broker restart, recover from `max(checkpoint, scanHighestOffset)`.
- Replication: broker-level follower (1+1) + volume-level replication (e.g. `001` = 2 copies) = messages persisted ≥4× total. Tunable.

### Auto split/merge (Pravega-inspired)

Brokers report stats every 5 s to the leader. Leader runs `BalancePublishers()`: split hot partitions, merge cold neighbours, move imbalanced ones. Old generation (`UnixTimeNs`) stays on disk; consumers see both old and new while catching up. Kafka requires manual partition reassignment; SeaweedMQ rebalances live.

### Comparison

| Axis | Kafka | Pulsar | Pravega | SeaweedMQ |
|------|-------|--------|---------|-----------|
| Broker state | stateful (local log) | stateless (BookKeeper) | stateless (BK + Tier-2) | stateless (filer + volume) |
| Partition dynamics | static | bundle-level | segment split/merge | segment split/merge |
| Storage decoupling | no | yes | yes | yes |
| Consumer offset | internal topic | broker + ZK | controller | filer file |
| Group rebalance | JoinGroup STW | per-subscription | controller | Market continuous |

**Honest positioning**: SeaweedMQ won't match Kafka's tail latency, but it gives 80% of Kafka's features + Pravega's elasticity, running on the SeaweedFS infrastructure you already operate. Marked WIP in README — production-Kafka-replacement it is not.

### Kafka wire gateway

Independent binary translating Kafka wire protocol → SeaweedMQ RPC. Covers Produce/Fetch/Metadata/Consumer-Group/Admin. **Misses:** transactional API, fully idempotent producer, ZK metadata mode. The fact that `FetchMessage` had to be added separately to serve Kafka's stateless poll confirms that the stream-subscribe design isn't a natural fit for Kafka — facades have limits.

### Schema → Parquet → Iceberg

`logstore/log_to_parquet.go` compacts log segments into Parquet files in the background; reads union log + Parquet with dedup. Combined with the in-process Iceberg REST Catalog (M4), MQ topics become directly queryable from Spark / Trino / DuckDB.

## 11. M7 — Operations Plane (Admin + Worker + Shell)

The thesis: **model every cross-cutting maintenance action as a task.** Admin server detects + schedules; workers execute; shell remains as an escape hatch.

### Three processes

| Process | Started by | Role |
|---------|------------|------|
| **Admin** | `weed admin` | HTTP dashboard + maintenance scanner + task queue + worker gRPC server |
| **Worker** | `weed worker -admin=<host:port>` | actor; bidirectional gRPC to admin; runs tasks |
| **Shell** | `weed shell` | REPL of 124 commands; talks straight to master/volume, **bypassing admin** |

### Task model

```go
type MaintenanceTask struct {
    ID string
    Type MaintenanceTaskType   // vacuum / ec / balance / replication / lifecycle / ...
    Priority MaintenanceTaskPriority
    Status MaintenanceTaskStatus  // pending → assigned → in_progress → completed/failed/cancelled
    VolumeID uint32; Server string
    TypedParams *worker_pb.TaskParams  // protobuf oneof per task type
    Progress float64
    AssignmentHistory []*TaskAssignmentRecord  // audit log
    RetryCount, MaxRetries int
}
```

Three design points: fixed six-state machine (also serves as audit log), strongly-typed protobuf params (forces task authors to declare schema upfront), built-in dedup (one active task per volume).

### Task lifecycle

```mermaid
sequenceDiagram
    Admin->>Admin: Scanner asks master for VolumeList
    Admin->>Queue: produce TaskDetectionResults (dedup)
    Worker->>Queue: RequestTask
    Queue-->>Worker: MaintenanceTask
    Worker->>VolumeServer: execute (VacuumCheck/Compact/Commit, VolumeCopy, EC encode...)
    VolumeServer-->>Worker: stream progress
    Worker->>Queue: UpdateTaskProgress (p)
    Worker->>Queue: CompleteTask (success/fail)
```

Balance tasks include `defer rollback` to undo readonly flags on partial failure — exactly the kind of thing shell scripts can't promise.

### Shell vs Admin — complementary, not redundant

Shell remains essential for: ad-hoc debugging (`fs.meta.cat`, `cluster.check`), one-shot forced actions, cron-style scripts (`cluster/maintenance/maintenance_config.go` has scripts the master embeds), and operating when admin is itself down. The cost: some logic is duplicated between `command_volume_balance.go` and `worker/tasks/balance/balance_task.go`. Open tech debt.

### Plugin system

A parallel gRPC-based task system that unblocks "non-Go worker, declared schema". Currently used for Iceberg maintenance and S3 lifecycle. Designed for future extension.

## 12. Cross-Cutting: Protocols and Single-Binary

### HTTP + gRPC + protobuf

- **HTTP** for client ↔ server (S3, needle PUT/GET via fid, filer HTTP, WebDAV, Admin UI, metrics). Lets curl/nginx/CDN proxy directly.
- **gRPC** for server ↔ server, often bidirectional streaming (heartbeat, meta events, task assignment).
- **protobuf** as the wire schema source of truth; on-disk schemas (needles) use bespoke binary because they can't be easily migrated.

### The `weed` binary

Top-level `weed.go` is <100 LoC, dispatching to 40+ subcommands. Trade-offs:

- **Pro:** one-line install, single artifact to manage.
- **Con:** binary is hundreds of MB; one module's CVE affects all roles; cross-language rewrite is hard; build/test heavy.

The `weed mini` command runs master + volume + filer + s3 + webdav + admin in one process — perfect for dev and learning, not for production. The active `VOLUME_SERVER_RUST_PLAN.md` is concrete evidence that the monobinary is starting to hurt — they're prepping to break it apart.

### Interface taxonomy

| Layer | Interface | Methods | Implementations |
|-------|-----------|---------|-----------------|
| Storage backend | `BackendStorageFile` | 4 | disk / s3 / rclone / mmap |
| Filer metadata | `FilerStore` | ~15 | 25+ |
| Worker task | `Detection() + Execute()` | 2 | 6+ |
| Shell command | `Name/Help/Do/HasTag` | 4 | 124 |
| Identity provider | `Authenticate/GetUserInfo/ValidateToken` | 3 | OIDC / LDAP / static |

**The aesthetic**: interfaces are minimal; capabilities negotiate via optional interfaces (`BucketAware`, `Debuggable`). Echoes `io.Reader` philosophy — don't add what you don't need.

## 13. Verdict

### Real strengths

1. **Volume-level static placement** — topology changes cost zero data movement.
2. **Filer event stream is a compound multiplier** — feeds FUSE meta cache, S3 IAM hot reload, S3 lifecycle rewrite, MQ topic conf cache, replication. One mechanism, five payoffs.
3. **Stateless MQ broker** + **stateless STS JWT** + **borrowing filer's lock manager** — the "outsource state" pattern runs end-to-end.
4. **Versioned-needle schema evolution** — no migrations needed across decades.
5. **Backend abstraction at 4 methods** — cloud tier transparent to read path.
6. **Maintenance tasks with audit + retry + rollback** — `defer` patterns that shell scripts can't promise.

### Real weaknesses

1. **Filer latency = chosen backend's latency** — Postgres p99 is your p99.
2. **Backend semantics fragmented** — list, transactions, prefix scan all vary; no migration tool between backends.
3. **MQ is WIP** — market state recovery, transactional Kafka, full idempotent producer all missing.
4. **No strong read-after-write across clients** — meta events are async, ~100 ms tail.
5. **Vacuum requires ≥1× free space** — operational cap at ~70% utilisation.
6. **Single binary CVE blast radius** — affects all roles.
7. **Maintenance + shell + plugin** — three task systems coexisting is visible tech debt.

### If I were redesigning

- Emit filer events as **Debezium-compatible CDC** so other systems integrate trivially.
- **Hybrid needle map** (hot RAM + cold disk via ARC) instead of all-or-nothing in-memory vs LevelDB.
- **Split the binary** — master/volume/filer as core, S3/mount/MQ as separate binaries with their own release cycles.
- **MQ fast path** that bypasses filer for writes; Pulsar/BookKeeper proves this pattern works.
- **Placement policy interface** so operators can plug cost-aware, carbon-aware, or workload-aware strategies.
- **Auto-EC** based on access frequency + LastModified, like S3's tiering.
- **Unify shell + admin** — shell forwards to admin queue when admin is up, falls back when not.
- **Backend capability negotiation** — each backend declares what list modes it supports, filer optimises at startup not at request time.

## 14. What to Take Away

Five lessons that generalise beyond storage:

1. **Centralisation at the right granularity is a feature, not a debt.** SeaweedFS shows you can have a central directory if you pick the right unit (volumes not files).
2. **Façade protocols are cheap; protocol semantics aren't.** New protocols glue easily onto a unified storage core — until they need exactly-once or other deep guarantees. Know where the façade breaks.
3. **Outsource what others have done well.** Building a metadata engine in 2025 is reinventing the wheel. Use Postgres / Cassandra / TiKV.
4. **Append-only + background compaction is a unified rhythm.** LSM-Tree, Kafka, Haystack, Datomic — same pattern. Adopt where conditions hold: cheap disk, idle background, tolerant readers.
5. **Single-binary deployment is a honeymoon.** Sweet for users, slowly sour for maintainers. Plan to split when boundaries clarify (SeaweedFS is now at this point).

The best lesson you can carry from SeaweedFS isn't a data structure or RPC pattern — it's the **trade-off discipline**. Every choice in this codebase has a "why" you can articulate: why 32 GB volumes (math of uint32 × 8B padding), why Raft only syncs vid (cheaper than persisting topology), why filer outsources metadata (one-person maintenance budget), why brokers are stateless (filer already does quorum). When you write your own systems, ask the same question at every fork — and you won't end up with a "does everything badly" pile.

---

*See `seaweedfs-analysis-TW.md` for the full Traditional Chinese deep dive with file-line citations and complete Mermaid diagrams (~14,000 words). Analysis based on master branch snapshot, 2026-05-18.*
