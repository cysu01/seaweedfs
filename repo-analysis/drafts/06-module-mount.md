# M5：Mount（FUSE/POSIX）+ WebDAV — 把 blob 偽裝成本地檔案系統

## 一句話定位

> Mount 是 filer 上面那層「會說 POSIX 方言」的客戶端：用 hanwen/go-fuse 把每個 syscall 翻譯成「打到 filer 的 RPC + 打到 volume 的 HTTP」，並用 **page writer + meta cache + peer cache** 三層 buffering 把物件儲存（immutable chunk、eventual list）的不適感壓平。

接在 M4（S3）後面，這條入口面向的是**那些不知道也不想知道下面是物件儲存的應用程式**——cp、rsync、tar、grep、sqlite。要哄住它們，光把 filer entry 翻成 stat 是不夠的：FUSE 寫入是 4 KB 隨機 write，filer 收的是「整顆 chunk 一次上傳，之後 immutable」的 needle，二者中間必須有人緩衝、合併、批次化。`weed/mount/` 整個目錄都在解這個問題。

## 5.1 FUSE FS struct — `weedfs.go`

`WFS` 直接內嵌 `fuse.RawFileSystem`（hanwen/go-fuse 的低階介面，每個 syscall 對一個方法）和一份 `fs.Inode`，把 SeaweedFS 變成一個 `fuse.Server` 能掛載的 raw filesystem。建構函式 `NewSeaweedFileSystem` 把所有外部依賴（`FilerClient`、`chunkCache`、`metaCache`、`fhMap`、`peerRegistrar`、`rdmaClient`、`streamMutate` ...）全部裝進來，之後每個 FUSE entry point（`Open`、`Read`、`Write`、`Flush`、`Lookup`、`ReadDir`）就是這個 struct 上的方法（散落在 `weedfs_file_io.go`、`weedfs_file_write.go`、`weedfs_file_sync.go` 等）。

幾個關鍵的伴生 map：

- `inodeToPath`：FUSE 用 64-bit inode 號定位檔案，filer 用 string path 定位 entry，兩邊必須隨時可以互翻。
- `fhMap` / `dhMap`：file handle / directory handle → inode。Open 回給 kernel 的 `fh` 是這層發的。
- `posixLocks`：本機 POSIX byte-range lock 表。
- `fhLockTable`：per-handle 的讀寫鎖（serialize 同一個 fh 的 page writer flush 與 metadata flush）。
- `peerRegistrar` / `peerDirectory` / `peerGrpcServer`：peer cache 拼圖（5.5 節）。

`StartBackgroundTasks()` 啟動 5 條長期 goroutine：
1. `subscribeFilerConfEvents` — 訂閱 `/etc/seaweedfs/filer.conf` 變化（WORM 規則等）。
2. `SubscribeMetaEvents` — 訂閱整個 mount root 下的 entry 變更，driver of meta cache 失效。
3. `loopCheckQuota` — 配額。
4. `loopFlushDirtyMetadata` — 週期性把長時間沒 fsync 的 dirty handle 推到 filer，避免 `volume.fsck` 把 chunk 當孤兒回收（這是長寫入容易踩到的雷）。
5. `loopEvictIdleDirCache` + `loopProactiveFlush` — 兩個淘汰器。

## 5.2 inode ↔ path 映射 — `inode_to_path.go`

FUSE 是 inode-centric，filer 是 path-centric，沒人天生統一兩邊。`InodeToPath` 維持兩張對偶 map：

```go
type InodeToPath struct {
    inode2path  map[uint64]*InodeEntry  // *Entry 而不是 path，因為要追 nlookup、isChildrenCached
    path2inode  map[util.FullPath]uint64
}
type InodeEntry struct {
    paths     []util.FullPath // hardlink 一個 inode 多個 path
    nlookup   uint64          // kernel 持有的 lookup count
    isDirectory bool
    isChildrenCached bool     // 目錄是否已 list 進 meta cache
    ...
}
```

`Lookup()` 用 `path.AsInode(unixTime)` 作為 inode 號，碰撞時遞增。新 inode 預設來自 path 雜湊——這對 rename 是有負擔的：`MovePath` 必須在兩張 map 之間同步搬位置，並且 `resetCacheState()` 把目錄的「已快取」旗標清掉，否則改名後 lookup 還會打到舊路徑的快取項。

**棘手點**：
- **rename**：原 inode 不能變（kernel 已經發出去了，change 會讓應用程式以為換了檔案），所以 `MovePath` 是「複用 inode、換 paths slice 第 0 項」。
- **hardlink**：同一個 inode 必須記得多個 path。`AddPath` append 到 `paths` slice，`removePathFromInode2Path` 拿掉一條，`nlookup` 歸零才整個刪掉。
- **unlink while open**：FUSE 對 inode 的 `Forget` 才會真的釋放，所以 `nlookup` 是 borrow counter，handle 還在就不能刪 map。
- **mount root 永遠是 inode 1**——這是 FUSE 的硬性規定。

## 5.3 Page Writer — 隨機 write 變成 chunk

這層的設計問題是 SeaweedFS 跟 JuiceFS 最大的價值觀差：

> needle 是 immutable，一旦上傳就只能整顆替換或者 chunk-overlay。但 FUSE 給你 4 KB 隨機 offset。中間誰來緩衝？

`PageWriter`（`page_writer.go`）拿到 `(offset, data)`，按 `ChunkSize`（預設 8 MB 或 16 MB）切成 logic chunk，每塊送進 `randomWriter`（型別 `ChunkedDirtyPages`）。再往裡走是 `page_writer.UploadPipeline`，這才是真的緩衝。

**Pattern 偵測**（`page_writer_pattern.go`）。`WriterPattern` 用一個 `[-3, +3]` 的 saturating counter 估計「連續 vs 隨機」：每次 write 比較 `lastWriteStopOffset == offset` 是不是嚴格 append-style，是就 +1，不是就 -1。**偵測結果不是用來改 buffer 策略本身，而是用來決定 page chunk 用 in-memory（連續、會很快滿）還是 swap file（隨機，會在硬碟上待很久）**：

```go
if isSequential && len(writableChunks) < limit && memChunkCounter < 4*limit {
    pageChunk = NewMemChunk(...)
} else {
    pageChunk = swapFile.NewSwapFileChunk(...)  // mmap 到 /tmp 的 swap 檔
}
```

這是務實主義：sequential write（影片下載、大檔 cp）會迅速填滿 8 MB 然後 seal，記憶體吞吐高、停留時間短；random write（資料庫、Mac Finder 操作）一個 chunk 可能要待幾秒鐘等其他偏移補齊，記憶體待不起，就丟 swap。

**Chunk 生命週期**：
1. `SaveDataAt`：寫進 `writableChunks[logicChunkIndex]`。如果該 logic chunk 不存在，先跟 `WriteBufferAccountant` 預訂一格全域 budget（避免一次太多 fh 同時撐爆記憶體），然後依 pattern 建 mem 或 swap chunk。
2. `maybeMoveToSealed`：chunk 寫滿（`IsComplete`）→ 移到 `sealedChunks`，丟到 uploader goroutine pool。
3. Uploader 跑 `saveChunkedFileIntervalToStorage`：把 chunk reader 餵給 `wfs.saveDataAsChunk()`，做 AssignVolume + HTTP PUT 到 volume server，拿到 `FileChunk{FileId, Offset, Size, ETag, ...}`。
4. `fh.AddChunks(...)`：把這顆 `FileChunk` append 進 fh 的 entry，**這時還沒寫進 filer**——entry 暫時只活在 mount process 裡。
5. 上傳完 reference counter 歸零，sealed chunk 連同 swap 檔釋放。

**Flush** 才把累積的 chunk list 推到 filer。`weedfs_file_sync.go` 的 `flushMetadataToFiler`：
- 對 chunks 跑 `CompactFileChunks`（互相覆蓋的就只留勝者）和 `maybeMergeChunks`（如果 stored size > 2 × logical size，重讀 → 重寫成乾淨 chunk）。
- 跑 `MaybeManifestize`：chunk 太多就壓成 manifest chunk（自己也是一個 needle，內容是 chunk metadata list），避免 filer entry 變胖。
- 透過 `streamMutate`（一條多工 gRPC stream，保證 mutation 順序）送 `CreateEntryRequest`。

**write/fsync 全流程**：

```mermaid
sequenceDiagram
    autonumber
    participant App as App (write())
    participant Kernel as kernel FUSE
    participant WFS as WFS.Write
    participant PW as PageWriter
    participant UP as UploadPipeline
    participant VOL as Volume Server
    participant FH as fh.entry (in-mem)
    participant Filer

    App->>Kernel: write(fd, buf, off)
    Kernel->>WFS: Write(fh, off, data)
    WFS->>PW: AddPage(off, data, isSeq, tsNs)
    PW->>UP: SaveDataAt → writableChunks[idx]
    Note over UP: 偵測 pattern → mem or swap chunk

    rect rgb(245,245,220)
    Note right of UP: 背景：chunk 滿了或 ProactiveFlush
    UP->>UP: moveToSealed
    UP->>VOL: HTTP PUT /vol/needle
    VOL-->>UP: FileChunk{fid, etag}
    UP->>FH: AddChunks(chunk)
    end

    App->>Kernel: fsync(fd)
    Kernel->>WFS: Fsync(fh)
    WFS->>PW: FlushData (drain pipeline)
    WFS->>WFS: CompactFileChunks + MaybeManifestize
    WFS->>Filer: streamCreateEntry(entry + chunks)
    Filer-->>WFS: event{tsNs}
    WFS->>WFS: applyLocalMetadataEvent(skip self-sig)
```

最右邊那一步「self-sig」是 5.4 節的伏筆。

## 5.4 Meta Cache — `meta_cache/` + metadata events

每次 `Lookup`、`ReadDir`、`GetAttr` 都打 filer 是不可接受的。`s3fs` 的歷史教訓就是 stat 噩夢：`ls -l` 一個有 1k 檔案的目錄，30 秒。

`MetaCache` 開一個**本機 LevelDB**（不是 in-memory map！）當作目錄結構快取。`NewMetaCache` 在 mount 啟動時 `os.RemoveAll(dbFolder)` 然後重建——所以重啟其實不保留，這點和文件先入為主的印象有出入；選 leveldb 的真正原因更可能是**單一目錄 list 動輒幾十萬 entry 時，記憶體 map 撐不住但 leveldb 的 LSM 行**。批次插入用 `BatchInsertEntries`，每 100 個 flush 一次（`batchInsertSize`）。

**填充策略**：lazy。`EnsureVisited(path)` 沿著 path 一路往上找最近的 cached ancestor，從那層往下用 `ReadDirAllEntriesWithSnapshot` 拉一整層。`singleflight` 確保兩個 goroutine 同時 ls 同一個目錄只觸發一次 RPC。`buildingDirs` 紀錄正在 build 的目錄，期間 metadata event 會被緩衝起來等 build 完才 replay，避免 event 比 list 先到造成的「進到 cache 但隨後被 event 覆蓋」洞。

**失效（meta events）**：mount 一啟動就跑 `meta_cache.SubscribeMetaEvents`，從 filer 的 `SubscribeMetadata` stream 收 `EventNotification{OldEntry, NewEntry}`，呼叫 `ApplyMetadataResponse` 改 leveldb。這條 stream 就是 M3 filer 章節提到的 oplog。`metadata_flush_retry.go` 提供指數退避（3 次，1/2/4 秒）給寫入時的 metadata commit。

**self-event 過濾**：`WFS` 自己也是寫入者，它的 `CreateEntry` 也會回流到自己的 subscription。`SubscribeMetaEvents` 看 `EventNotification.Signatures`，如果包含自己的 `selfSignature`（`util.RandomInt32()`）就 skip——不然 `applyLocalMetadataEvent` 跟 subscriber 兩路會打架（一邊插，一邊改）。但**非 writebackCache 模式下這個過濾是關掉的**（`skipSelfEvents=false`），讓兩路殊途同歸：自己已 apply + 從 subscription 再 apply = 同樣結果。

`subscribeFilerConfEvents()` 另外掛一個 `MetadataFollower`，專看 `/etc/seaweedfs/filer.conf` 的變化，動態更新 WORM 規則。

## 5.5 Peer Cache — HRW + ChunkAnnounce/Lookup/Fetch

這是 SeaweedFS mount 最有意思的設計，文件叫 `design-weed-mount-peer-chunk-sharing.md`，類比是 **Alluxio 的 local tier**：多個 mount 客戶端如果在同一個資料中心、讀同一份資料，沒理由每個 mount 各自跟 volume server 抓一遍——應該互相當 cache server。

**架構元件**：
- `PeerRegistrar`：每 30 秒對所有 filer 並行打 `MountRegister`（heartbeat with 90 秒 TTL）和 `MountList`，把得到的 seed set merge by `peer_addr`（最新 `LastSeenNs` 勝）。這是「全局」的拼湊：filer 之間不互相同步 mount registry，是 client 從多 filer 拼出全集。
- `PeerGrpcServer`：自己起一個 gRPC server，handle `ChunkAnnounce`（「我這裡有 fid X」）/ `ChunkLookup`（「誰有 fid X？」）/ `FetchChunk`（streaming 把 chunk bytes 吐出來）。
- `PeerDirectory`：本機記憶體 LRU，存「自己作為 HRW owner 時，哪些 mount 通報持有哪些 fid」。
- `PeerAnnouncer`：批次把本地 `chunkCache` 有的 fid，通報給 HRW owner。
- `PeerFetcher`（`peer_fetcher.go`）：read path 上 cache miss 時的 detour。

**HRW（Rendezvous Hashing）**（`peer_hrw.go`）。要決定「fid X 的 owner 是誰」，每個 mount 對每個 (peer_addr, fid) 算 FNV-1a 64-bit score，最高分的 peer 就是 owner。性質：

- **無共識**：所有 mount 同時、獨立、得出一致答案。
- **最小擾動**：N 個 mount 進來，只有 1/N 的 fid 換 owner。
- **無一致性 hash ring 的 virtual node 麻煩**：每次重算就好，反正 N 很小（mount fleet）。

**Read miss 流程**：

```mermaid
flowchart TD
    A[fh.Read offset=O] --> B[找 entry.Chunks 包含 O 的 leaf chunk targetChunk]
    B --> C{local chunkCache<br/>有 targetChunk.FileId?}
    C -- yes --> H[直接讀本機 cache，return]
    C -- no --> D[OwnerFor fid = HRW seedSet]
    D --> E{owner == self<br/>或 empty?}
    E -- yes --> J[fallback: 直接打 volume server<br/>entryChunkGroup.ReadDataAt]
    E -- no --> F[gRPC ChunkLookup owner → holders LRU 列表]
    F --> G[localityBucket 排序 same-rack > same-DC > else<br/>stable sort]
    G --> I[依序對 holder FetchChunk streaming]
    I --> K{MD5 vs FileChunk.ETag<br/>match?}
    K -- no --> L[換下一個 holder]
    L --> I
    K -- yes --> M[寫本機 chunkCache + EnqueueAnnounce fid]
    M --> N[填 buff 返回]
    I -. 全部失敗 .-> J
```

幾個重要 design call：

- **etag 比對**：peer 是 untrusted 的，每次 fetch 回來都對 MD5。`fileChunk.ETag` 可能是 base64 也可能是 hex，`etagMatchesMD5` 兩種都接（向下相容舊 chunk）。
- **locality re-rank**：server 回的 LRU 順序是「fresh 在前」，client 用穩定排序在 same-rack/same-DC/elsewhere 三個桶內保留 LRU 順序。
- **announce 與 cache 同步**：write→announce 之間有 race（announce 還沒送出去 cache 就 LRU 淘汰了），所以 `peerAnnouncer.SetCachePresence(IsInCache)` 在 flush 前再驗一次。

**為什麼這條 detour 值得？** 同一個 cluster 內 mount 之間的 gRPC（local network）比 mount → volume server 還快嗎？不一定快很多，但**省的是 volume server 的 IOPS 和 NIC 頻寬**，特別是熱資料、多副本 read。這跟 Alluxio 的論點一樣：data locality > raw bandwidth。

## 5.6 POSIX file lock — `posix_file_lock.go`

FUSE 的 `Getlk`/`Setlk`/`Setlkw` advisory lock 由 `PosixLockTable` 處理。**注意：這是 per-mount 本機表**，不是分散式。設計上：

- 每個 inode 一個 `inodeLocks`，含 `[]lockRange`（已 hold 的鎖）+ `[]lockWaiter`（blocked 在 Setlkw 的）。
- `findConflict`：兩個鎖至少一個是 WRLCK + 範圍重疊 + owner 不同 → 衝突。同 owner 的鎖自動 coalesce（`insertAndCoalesce`），這是 POSIX 規定的行為。
- `flock` 與 `fcntl` 在同個表用 `IsFlock` 標記區隔（兩者語意不同）。
- `dead` 旗標處理 cleanup race：`maybeCleanupInode` 把空 inodeLocks 從 map 刪掉同時標 dead，這樣中途拿著舊指標的 caller 可以察覺、回去重抓。

**跨 mount 的 lock** 走另一條路：`-dlm` 開啟時，`AcquireHandle` 在 open-for-write 階段透過 `cluster.LockClient`（M3 filer 那邊的 lock manager）拿一個分散式 live lock，存在 `fh.dlmLock`，`ReleaseHandle` 釋放。DLM 比 POSIX advisory lock 粗——它是「整個檔案，只有一個 mount 能寫」的悲觀鎖，目的是讓 writeback cache 模式下不會有兩台 mount 同時 dirty 同一檔案，造成寫入衝突。**writebackCache 模式下 DLM 自動關掉**（因為 writeback cache 就是建立在 single-writer 假設上）。

所以 lock 是 **per-mount POSIX byte-range（本機進程間）+ 可選 per-file DLM（跨 mount 整檔）** 二段。沒有跨 mount 的 byte-range lock——這是設計取捨。

## 5.7 RDMA client — `rdma_client.go` + `seaweedfs-rdma-sidecar/`

不在 main mount process 裡跑 RDMA，而是外掛一個 sidecar，mount 透過 HTTP 跟它說話。為什麼？RDMA 程式碼有大量 cgo + verbs 依賴，把它隔離成獨立 binary 才能讓 weed binary 保持 pure Go portable。

Flow：mount 拿到 (fileId, offset, size) → `lookupVolumeLocationByFileID` 找到 volume server → 打 `http://sidecar/read?file_id=...&volume_server=...` → sidecar 透過 RDMA verbs 直接從 volume server 把資料 DMA 到本機記憶體 → 寫到 `/tmp/rdma-cache/<id>` 一份 temp file，回 `X-Temp-File` header → mount 用 `os.Open` 從**page cache**讀（zero-copy）→ 100 ms 後背景刪 temp file。

是「RDMA + page cache」的混搭加速：RDMA 省 kernel TCP/IP stack，page cache 是 mount 讀到的東西不用再做一次 copy。Fallback：sidecar 不健康或 RDMA 失敗，走回 HTTP body 路徑。`RdmaFallback` 旗標控制如果 RDMA 本身失敗（不是 sidecar 不在）要不要 fallback 到 volume server。

## 5.8 WebDAV — `weed/server/webdav_server.go`

跟 mount 平行的第二條 POSIX-ish 入口，但是走 HTTP（`golang.org/x/net/webdav`）。`WebDavFileSystem` 實作 `webdav.FileSystem` interface（`Mkdir`、`OpenFile`、`Rename`、`Stat`、`RemoveAll`），底下都是 `filer_pb.CreateEntry`、`AtomicRenameEntry`、`GetEntry` 等 gRPC。

跟 mount 最大的差別：

- **無 meta cache**：每個 `Stat` 都打 filer。WebDAV client 本身通常會快取 PROPFIND 結果，所以 server 端不再快取。
- **buffered writer 在 process 內**：`buffered_writer.BufferedWriteCloser` 緩衝到 `MaxMB`（預設 4 MB）才 flush 成 chunk。沒有 page writer 那麼複雜的 sequential vs random 偵測——WebDAV PUT 假設都是 sequential。
- **`MaybeManifestize` on Close**：跟 mount 一樣，close 時如果 chunk 太多，壓成 manifest chunk。
- **chunkCache + readerCache**：讀路徑共用 `filer.ReaderCache` 和 `TieredChunkCache`，所以熱資料二次讀也快。
- **無 peer cache**，無 POSIX lock（webdav.NewMemLS 是 server 內進程 lock，不跨 server）。
- **`wrapped_webdav_fs.go`**：當 `FilerRootPath != "/"` 時加上一層 subFolder 翻譯——讓 WebDAV 看到的根其實對應 filer 上的子目錄。

WebDAV 在 SeaweedFS 裡的定位是「給不能掛 FUSE 的客戶端（Windows、瀏覽器、行動裝置）的退而求其次」。性能不如 FUSE mount，因為缺少所有 buffering 層的多客戶端共享優勢。

## 5.9 與其他系統的對比

| 維度 | SeaweedFS mount | JuiceFS | s3fs |
|---|---|---|---|
| Metadata 真理 | filer（一棵 B-tree on RocksDB/SQL） | 外接 KV（Redis/TiKV）直接讀 | S3 list（eventually consistent） |
| Client meta cache | leveldb（local），filer subscription 失效 | 直接打 KV，client side 通常無快取 | 幾乎沒有，是性能元兇 |
| Small write | page writer chunk + Manifest 壓縮 | 64 MB block + 4 MB slice + Redis index | 整檔重 PUT |
| 多 client 共享 | peer cache HRW + ChunkAnnounce | 共享 KV、共享 S3 block | 各自為政 |
| POSIX lock | per-mount + 可選 DLM | 強：KV-backed | 無 |

**SeaweedFS vs JuiceFS 的核心差異**：filer 是不是 metadata 的真理來源。SeaweedFS 是——所以 mount 必須訂閱 filer event 來失效本地 cache，filer 變成 critical path。JuiceFS 不是——所有 mount 直接打共享 KV，沒有「中間人 daemon」，但代價是把 metadata KV 變成了 critical path。前者好處是 filer 可以做 schema 演進、可以做 quota 跟 ACL 這種需要服務端邏輯的事；後者好處是 metadata layer 可以獨立 scale。

## 5.10 收尾與向 M6 鋪墊

這條 mount/WebDAV 入口跟下一章的 MQ（M6）並列：都是 filer 之上的 client。但 MQ **不走 POSIX**——它走 stream/topic 模型，沒有 inode、沒有 page writer、沒有 chunk-as-needle 的繁瑣。MQ 是另一種「把儲存當什麼用」的範式：append-only log，concurrent reader 從不同 offset 讀同一個 stream。下一章我們會看到，filer + volume server 怎麼撐起這套完全不同的 access pattern。

也順便注意一件事：FUSE 寫入路徑（page writer → chunk → entry.Chunks → filer entry update）和 S3 multipart upload 走的路徑（M4）幾乎一樣——上層協議不同，底層都是 chunk + entry。這是 SeaweedFS 一致的設計選擇：**多種協議入口共用同一個 chunk-and-entry 後端**，差別只在「怎麼把 client 的請求切成 chunk」和「怎麼把回應翻成 client 語言」。

---

## 覆蓋率表

| 檔案 | 已讀 | 涵蓋深度 |
|---|---|---|
| `mount/weedfs.go` | 整檔讀完（1-484 全核心） | 高 |
| `mount/filehandle.go` | 整檔 | 高 |
| `mount/inode_to_path.go` | 整檔 | 高 |
| `mount/page_writer.go` | 整檔 | 高 |
| `mount/page_writer_pattern.go` | 整檔 | 高 |
| `mount/dirty_pages_chunked.go` | 整檔 | 高 |
| `mount/page_writer/upload_pipeline.go` | 1-320 | 中 |
| `mount/meta_cache/meta_cache.go` | 1-200（建構/插入路徑） | 中 |
| `mount/meta_cache/meta_cache_subscribe.go` | 整檔 | 高 |
| `mount/meta_cache/meta_cache_init.go` | 整檔 | 高 |
| `mount/metadata_events.go` | 整檔 | 高 |
| `mount/metadata_flush_retry.go` | 整檔 | 高 |
| `mount/locked_entry.go` | 整檔 | 高 |
| `mount/filer_conf.go` | 整檔 | 高 |
| `mount/peer_hrw.go` | 整檔 | 高 |
| `mount/peer_fetcher.go` | 整檔 | 高 |
| `mount/peer_registrar.go` | 整檔 | 高 |
| `mount/peer_announcer.go` | 1-80（架構） | 中 |
| `mount/posix_file_lock.go` | 整檔 | 高 |
| `mount/rdma_client.go` | 整檔 | 高 |
| `mount/weedfs_file_sync.go` | 1-300 | 中 |
| `mount/weedfs_file_io.go` | 1-100 | 低-中 |
| `server/webdav_server.go` | 整檔 | 高 |
| `server/wrapped_webdav_fs.go` | 整檔 | 高 |

**覆蓋率估算**：mount/ 主目錄 ~58 個 .go 檔，已直接讀 17 個（含全部 6 個核心檔案 + 全部 5 個 peer/lock/rdma 檔案 + 全部 meta_cache 主檔）。比例約 **30% 檔案計、~65% 邏輯計**（核心邏輯密集檔已讀完，剩下的多是 attr/access/symlink/quota/copy_range 等 syscall 適配層；M5 要求的所有設計問題都已覆蓋）。
