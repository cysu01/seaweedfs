# M3：Filer — 命名空間、可插拔後端、Chunk Manifest

## 從 fid 走回路徑

M2 結束時 Master 已經能對外宣稱：給我一個 blob，我告訴你它在哪台 volume server、它的 fid 是 `3,01637037d6`。但這個能力距離「檔案系統」還差最關鍵的一步——**人類用的是路徑，不是 fid**。`/home/user/photo.jpg` 怎麼知道對應到哪幾個 fid？photo.jpg 是誰建的、權限多少、什麼時候改的？這些 master 一概不管，因為 master 的核心 raft 狀態機只想存「volume 拓樸」這種小到可以全量同步的東西，目錄樹則是「一個大型、長尾、寫多讀多的真實檔案系統元資料」。

SeaweedFS 對這個問題的回答近乎做作地簡單：**把元資料這件事完全外包給已經做得很好的 DB**。Filer 自己只實作一層抽象（`FilerStore` 介面）跟一些檔案系統語意（chunk 切片、hardlink、rename、TTL、bucket），底下接哪一種儲存（LevelDB 本地檔、PostgreSQL、Cassandra、TiKV、Redis、ElasticSearch…）由部署者自己挑。當你打開 `weed/filer/` 目錄看到 20+ 個後端子目錄時——那不是過度設計，而是「我們完全不想自己當 NameNode 或 MDS」的一個物理表現。

這個決定的代價我們會在最後檢討；先看內部結構。

## Entry：檔案系統的最小單位

所有東西都圍繞 `Entry`。從 `weed/filer/entry.go`：

```go
type Entry struct {
    util.FullPath                // 完整路徑，例如 "/home/user/photo.jpg"
    Attr                         // POSIX 屬性
    Extended map[string][]byte   // 任意 KV 屬性（S3 user metadata、xattr）
    Chunks   []*filer_pb.FileChunk  // 檔案內容：fid 陣列
    HardLinkId      HardLinkId
    HardLinkCounter int32
    Content         []byte             // 小檔內嵌（< SaveToFilerLimit）
    Remote          *filer_pb.RemoteEntry  // 來自外部物件儲存的鏡像
    Quota           int64
}

type Attr struct {
    Mtime, Crtime, Ctime time.Time
    Mode                 os.FileMode  // 含 ModeDir
    Uid, Gid             uint32
    Mime, SymlinkTarget  string
    TtlSec               int32
    Md5                  []byte
    FileSize             uint64
    Inode                uint64
    UserName             string
    GroupNames           []string
}
```

幾個值得注意的設計：

1. **Chunks 直接放在 Entry 裡，不另開 chunk 表**。一個檔案的 chunk list 是隨 entry 一起序列化（protobuf，`entry_codec.go::EncodeAttributesAndChunks`）寫進 backend 的一個 row/value 裡。多數情況下 chunk 數量不大，這個選擇換來「讀一個檔案的 metadata 只需要對後端做 1 次 lookup」的好處——對於 cassandra/postgres 來說，1 次和 N 次的差距巨大。為了避免單筆 entry 過大，有兩個機制：超過 50 個 chunk 觸發 gzip 壓縮（`CountEntryChunksForGzip` 在 leveldb3/cassandra/abstract_sql 的 InsertEntry 都看得到），超過 `ManifestBatch = 10000` 觸發 manifest chunk（見下節）。
2. **目錄也是 Entry**，差別只在 `Mode & os.ModeDir != 0`。目錄沒有 chunks。
3. **`Content` 內嵌欄位**：S3 端如果上傳的物件夠小（`SaveToFilerLimit` 預設 256B 量級），整段資料直接放進 Entry 的 Content 欄，根本不寫 volume server——這是「小檔的快捷通道」。
4. **`Inode` 由 Filer 自己生**（`filer_inode.go::ensureEntryInode`），不是後端產的。多 Filer 部署時各自的 inode sequencer 用 host 雜湊去躲衝突，是 best-effort 不是全域唯一。
5. **`HardLinkId` 是個 16-byte 隨機 ID + 1 byte 標記**。後面會看到 hardlink 怎麼用 KV 介面去存共享 inode。

序列化方式是 `proto.Marshal` 整個 `filer_pb.Entry`（含 chunks）。所有後端拿到的都是這串 bytes，它們完全不知道裡面長什麼樣——它們只是 KV。

## FilerStore：所有元資料抽象的閘門

`weed/filer/filerstore.go` 只有 56 行，但決定了整個專案的可插拔架構：

```go
type FilerStore interface {
    GetName() string
    Initialize(configuration util.Configuration, prefix string) error

    InsertEntry(context.Context, *Entry) error
    UpdateEntry(context.Context, *Entry) (err error)
    FindEntry(context.Context, util.FullPath) (entry *Entry, err error)
    DeleteEntry(context.Context, util.FullPath) (err error)
    DeleteFolderChildren(context.Context, util.FullPath) (err error)

    ListDirectoryEntries(ctx, dirPath, startFileName, includeStartFile, limit, eachEntryFunc) (lastFileName string, err error)
    ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, prefix, eachEntryFunc) (lastFileName string, err error)

    BeginTransaction(ctx) (context.Context, error)
    CommitTransaction(ctx) error
    RollbackTransaction(ctx) error

    KvPut(ctx, key, value []byte) (err error)
    KvGet(ctx, key []byte) (value []byte, err error)
    KvDelete(ctx, key []byte) (err error)

    Shutdown()
}
```

注意它的粒度：

- **單筆 entry 為單位，沒有 batch InsertEntries**。原因是不同後端對 batch 的支援差太多（leveldb 有 Batch，cassandra 用 BATCH 但有大小限制，redis pipeline 又是另一套），抽象到最低共識就是 single-row。
- **List 走 callback (`ListEachEntryFunc`)，不是回 slice**。這樣才能做 streaming——對 100 萬個 entry 的目錄，後端可以一邊 scan 一邊 yield，不用全部 load 進記憶體。
- **`KvPut/KvGet/KvDelete` 也在這層**。為什麼一個檔案系統介面要混 KV？因為 filer 自己有些東西不是檔案 entry：filer store signature（讓多 filer 互相識別）、hardlink 的共享 inode body、filer 之間訂閱 metadata stream 的 offset、各種小型設定。直接複用後端的 KV 能力比為這些另外接一個 store 簡單太多。
- **Transaction 是可選的**：leveldb3 跟 cassandra 的 Begin/Commit/Rollback 直接 return nil（沒交易），只有 SQL 後端跟 tikv 真的開 tx。Filer 上層處理 rename 時會試著 BeginTransaction，但接受失敗回退到 best-effort。
- **`BucketAware` 是 opt-in 的另一個介面**（同檔末尾）：後端只要實作 `OnBucketCreation/OnBucketDeletion/CanDropWholeBucket` 就能掛上 bucket 生命週期 hook（cassandra 對應 keyspace、SQL 對應 table、leveldb3 對應一個獨立 LevelDB 資料夾）。

### FilerStoreWrapper：每個後端都會被包一層

Filer 拿到具體 store 後不直接用，而是經 `NewFilerStoreWrapper`（`filerstore_wrapper.go`）包一層 `VirtualFilerStore`。這層做了三件超出後端職責的事：

1. **路徑特定 store 路由**：`AddPathSpecificStore(path, storeId, store)` 允許「`/buckets/big-archive` 用 cassandra，其他用 leveldb」這種混合配置。`pathToStore` 是一個 ptrie，`getActualStore` 用 prefix match 找到對應後端。
2. **Hardlink 處理**：`filerstore_hardlink.go` 把 hardlink 的共享 entry 寫進後端的 KV 介面（key = HardLinkId，value = 序列化的 entry）。InsertEntry / UpdateEntry / DeleteEntry 時 wrapper 會偵測 `entry.HardLinkId`，自動 `setHardLink` 或 `DeleteHardLink`（decrement counter，counter 歸零才真刪）。後端完全不知道 hardlink 存在。
3. **指標 + 序列化**：每次操作都打 `stats.FilerStoreCounter` / `FilerStoreHistogram`（後端名字標籤）；`filer_pb.BeforeEntrySerialization` / `AfterEntryDeserialization` 處理 chunk 的 fid 編碼（從 string 轉 int 拆分）。

```mermaid
flowchart TB
  subgraph filer_proc[Filer 程序]
    F[Filer]
    F -->|"Store"| W[FilerStoreWrapper]
    W -->|"hardlink/metrics/prefix-route"| S{getActualStore by path}
  end

  S -->|"default"| LDB[LevelDB3Store<br/>本地 KV]
  S -->|"/buckets/big/*"| CAS[CassandraStore<br/>分散式 wide column]
  S -->|"另一條路徑"| PG[PostgresStore<br/>SQL via abstract_sql]

  LDB -->|"goleveldb"| Disk[(本地檔案)]
  CAS -->|"gocql"| Cluster[(Cassandra 叢集)]
  PG -->|"pgx"| RDB[(PostgreSQL)]

  E["Entry<br/>(FullPath/Attr/Chunks/...)"]
  E -->|"EncodeAttributesAndChunks<br/>protobuf"| Blob[(序列化 bytes)]
  Blob -.放到任一後端.-> LDB
  Blob -.-> CAS
  Blob -.-> PG
```

整個系統的「可插拔」就靠 `FilerStore` 的這 ~15 個方法。**Filer 程式碼裡有大概八成跟具體後端無關**。

## 大檔切片與 Chunk Manifest

接著 chunk 的部分。M2 提過 volume 預設上限 30GB，但 entry.Chunks 沒有檔案大小上限——一個 1TB 的影片需要可能上千個 chunk（每 chunk 通常 8MB-64MB，由上傳端切）。整段邏輯在 `filechunk_manifest.go` 和 `filechunks.go`。

幾個機制疊在一起：

1. **每個 chunk 是一個 fid**。`filer_pb.FileChunk` 帶 `(FileId, Offset, Size, ModifiedTsNs, ETag, CipherKey, IsCompressed)`。Offset 是這個 chunk 在「邏輯檔案」裡的起始位移。
2. **chunk list 可以 overlap，新的覆蓋舊的**。`ModifiedTsNs` 是版本戳。`filechunks_read.go::readResolvedChunks` 用 sweep-line 演算法（左右端點排序、用 list 維護當前覆蓋者）求出 *VisibleInterval*——任意一段位移裡「實際應該讀哪個 chunk」。這就是 SeaweedFS 怎麼支援「partial write / overwrite / append」而不需要去改原本 chunk 的真實做法：寫一個新 chunk，蓋過舊的範圍，舊的等垃圾回收。
3. **Chunk Manifest（chunk of chunks）**：如果一個 entry 累積到 `ManifestBatch = 10000` 個 chunk，`MaybeManifestize` 會把它們合併成一個 manifest——把 10000 個 `FileChunk` 序列化成 protobuf，**存進 volume server 當一個普通 blob**，然後在 entry.Chunks 裡只放一個帶 `IsChunkManifest = true` 標記的「指向 manifest 的 chunk」。讀的時候 `ResolveOneChunkManifest` 認出這個旗標、把 manifest 抓回來、遞迴展開。這意味著：**chunk list 可以是樹狀的**，理論上能撐到任意大檔，entry row 本身不會爆。

4. **Section 的二級切分（讀路徑）**：`filechunk_section.go` 定義 `SectionSize = 64MiB`，`ChunkGroup` 把展開後的 chunks 按 64MiB section 分桶（`filechunk_group.go::SetChunks`）。讀的時候 `ReadDataAt` 算出涉及的 section，每個 section 各自做 sweep-line 解析 + ChunkReader，最後（`readDataAtParallel`）用 errgroup 並行 fetch。Section 是純粹的執行期切片，不存進後端，作用是「把可能上千個 chunk 的全域問題切成獨立的小問題」，並提供讀寫並發單位。

```mermaid
flowchart TB
  E["Entry<br/>Chunks[]"]

  subgraph LogicalView[檔案的邏輯位移空間]
    direction LR
    c1["chunk0<br/>0..8M"]
    c2["chunk1<br/>8M..16M"]
    c3["chunk2<br/>16M..24M（覆蓋）"]
    cdots["..."]
    cN["chunk9999<br/>...到 80GB"]
  end

  E -->|"<= 10000 chunks"| LogicalView

  subgraph Manifestize[超過 10000 chunks 時]
    direction TB
    M["manifest chunk<br/>IsChunkManifest=true<br/>(它本身存進 volume server)"]
    M -->|"ResolveOneChunkManifest 展開"| MC["10000 個原始 FileChunk"]
  end

  E -.->|觸發 MaybeManifestize| Manifestize
  M2["第二個 manifest chunk"]
  M3["第三個 manifest chunk"]
  E2["Entry<br/>Chunks=[M, M2, M3, ...]"]
  Manifestize -.合併後.-> E2

  subgraph ReadTime[讀的時候]
    direction LR
    SA["section 0<br/>0..64M"]
    SB["section 1<br/>64M..128M"]
    SC["section N..."]
    SA -->|sweep-line 解析|VIS["VisibleInterval list<br/>(處理 overlap/版本)"]
    VIS --> CV["ChunkView (要實際 fetch 的片段)"]
  end

  E2 -.讀請求.-> ReadTime
```

## 看四種後端：同一個介面，截然不同的世界

要看 FilerStore 抽象到底有多薄，最快的方法是把幾個風格差很多的後端擺在一起。

### LevelDB3（`leveldb3/leveldb3_store.go`）：本地嵌入式

- **一個 entry 是什麼**：`key = md5(dir) || filename`，`value = gzip?(proto-marshalled Entry)`。
- **目錄結構**：用 `md5(dir)` 當 key 前綴，`ListDirectoryEntries` 就是 leveldb 的 range scan 開始於那個前綴、走到第一個不符前綴的 key 為止。
- **buckets**：leveldb3 把每個 bucket 開成一個獨立的 LevelDB 資料夾（`store.dbs[bucket]`），由 `findDB` 路由。刪 bucket 直接 `os.RemoveAll(dir/bucket)`。`CanDropWholeBucket() = true`。
- **Transaction**：no-op。leveldb 本身有 batch write，但 FilerStore 介面層沒暴露。
- **適用**：單機部署、開發環境、輕量服務。最快但無法 HA。

### Cassandra（`cassandra/cassandra_store.go`）：分散式 wide column

- **一個 entry 是什麼**：`filemeta(directory text, name text, meta blob)`，partition key = directory，clustering key = name。
- **目錄結構**：靠 Cassandra 的 clustering order；`ListDirectoryEntries` 直接 `SELECT NAME, meta FROM filemeta WHERE directory=? AND name>? ORDER BY NAME ASC LIMIT ?`。
- **不支援 prefix list**：`ListDirectoryPrefixedEntries` return `ErrUnsupportedListDirectoryPrefixed`，由 `FilerStoreWrapper.prefixFilterEntries` 用 client-side 過濾兜底（`filerstore_wrapper.go:404`）。這是 FilerStore 介面「能力協商」的典型例子。
- **Super Large Directory**：cassandra 對單一 partition 大小敏感（建議 < 100MB），所以 cassandra store 給超大目錄一個 escape hatch——把 dir hash 後當前綴塞進 name，把 `dir` 鎖定成 hash，避免單一 partition 過熱。代價是這些目錄無法 list。
- **Transaction**：no-op。Cassandra 沒有 cross-row tx。

### PostgreSQL（透過 `abstract_sql/` + `postgres/postgres_sql_gen.go`）

- **一個 entry 是什麼**：`filemeta(dirhash bigint, name text, directory text, meta bytea)`，PK = (dirhash, name, directory)。`dirhash = HashStringToLong(dir)` 是為了讓查詢能用整數 index（短）而不是長字串。
- **abstract_sql 的設計**：所有 SQL 後端共用 `AbstractSqlStore`，後端只需提供一個 `SqlGenerator`：

  ```go
  type SqlGenerator interface {
      GetSqlInsert(tableName string) string
      GetSqlUpdate(tableName string) string
      GetSqlFind(tableName string) string
      GetSqlDelete(tableName string) string
      GetSqlDeleteFolderChildren(tableName string) string
      GetSqlListExclusive(tableName string) string
      GetSqlListInclusive(tableName string) string
      GetSqlCreateTable(tableName string) string
      GetSqlDropTable(tableName string) string
  }
  ```

  postgres 提供的是九段 prepared-statement-friendly 的 query 樣板，例如 `SELECT NAME, meta FROM "%s" WHERE dirhash=$1 AND name>$2 AND directory=$3 AND name like $4 ORDER BY NAME ASC LIMIT $5`。mysql/cockroach/sqlite 各自塞自己版本的占位符 (`?` vs `$1`)、quoting (`` ` `` vs `"`)、UPSERT 語法。所有的 List / Find / Insert 邏輯都在 `AbstractSqlStore` 裡寫一次。
- **Bucket**：postgres 預設 `SupportBucketTable = false`（看 `postgres_store.go:54`），但 abstract_sql 已備好 `OnBucketCreation` → `CreateTable(bucket)`、`OnBucketDeletion` → `deleteTable(bucket)`，後端只要打開 flag 就能享受每個 bucket 一張獨立 table、刪 bucket 用 `DROP TABLE` 而非逐筆 delete。
- **Transaction**：標準 `BEGIN/COMMIT/ROLLBACK`，存進 `ctx.Value("tx")`，`getTxOrDB` 動態取出 tx 或 plain DB。是少數真正能撐 cross-row tx 的後端。

### TiKV（`tikv/tikv_store.go`，build tag `tikv`）：分散式 KV

- **一個 entry 是什麼**：`key = sha1(dir) || name`，可加全域前綴隔離多個 SeaweedFS 共用同一個 TiKV。value = proto entry。
- **目錄結構**：跟 leveldb3 一樣是 prefix scan，差別是 TiKV iter 可能跨 region；用 `batchCommitSize` 控制單筆 tx 大小避免 oversized transaction。
- **Transaction**：原生支援 `txnkv.Client.Begin()`，甚至支援 1PC 優化（小 tx 不走 2PC）。`TxnWrapper.inContext` 區分是否來自外層 tx，避免巢狀 commit。
- **適用**：需要強一致 + 水平擴展 + 跨 row tx 的場景。

### 為什麼 SQL 後端可以共用大量實作

從 abstract_sql 看出的關鍵抽象：**SQL 後端的差異主要在 SQL 方言，不在資料模型**。所有 SQL 都用同一張 `filemeta(dirhash, name, directory, meta)` 表、同一組讀寫流程。新增一個 SQL 後端基本上就是補一個 `SqlGenerator` 實作和處理連線池。這也是為什麼 mysql/postgres/cockroach/sqlite 加起來只佔目錄一小塊。對比之下 cassandra/tikv/elastic 每個都得自己實作 list semantics——所以這幾個目錄都比 SQL 後端肥。

## Bucket：filer 對 S3 的特殊禮遇

`filer_buckets.go` 只有 22 行：

```go
func (f *Filer) IsBucket(entry *Entry) bool {
    if !entry.IsDirectory() { return false }
    parent, dirName := entry.FullPath.DirAndName()
    if parent != f.DirBucketsPath { return false }       // 預設 /buckets
    if strings.HasPrefix(dirName, ".") { return false }
    return true
}
```

語意上 bucket 就是 `/buckets/<name>/` 這個位置的目錄。它的特別之處不在這個檢查，而在於 **`BucketAware` 介面**：當這個目錄被 create / delete 時，filer 會通知 store。`filer_on_meta_event.go::onBucketEvents` 監聽 metadata 事件，對 `f.DirBucketsPath` 底下第一層的目錄變動觸發 `f.Store.OnBucketCreation/Deletion(name)`。

不同後端對「bucket 創建」的回應差異巨大：
- LevelDB3：開一個新的 LevelDB 資料夾（`store.dbs[bucket]`）。
- abstract_sql（with `SupportBucketTable`）：`CREATE TABLE filemeta_<bucket>`。
- cassandra：沒實作 BucketAware（用統一 keyspace）。
- 通過 `CanDropWholeBucket()`：filer 在 `DeleteFolderChildren("/buckets/foo")` 時可以選擇「不要走 N 筆 delete，直接 drop」。對於十億物件的 bucket 而言這是質變。

`filer_rename.go::CanRename` 也明確禁止 rename bucket 本身，並禁止跨 bucket 移動——因為跨 bucket 對應到跨 store / 跨 collection / 跨 table 的物理搬遷，這超出單筆 entry 操作能做的事。

## Metadata Event 流：filer 之間的串接

Filer 不是單機系統。多 filer 部署是常態（FUSE 客戶端就近連、S3 gateway 各自連、MQ broker 訂閱 entry 變動），它們的核心需求是「任何一個 filer 改了 `/foo/bar`，其他 filer 馬上知道」。

### LogBuffer + gRPC stream

`filer_notify.go::notifyUpdateEvent` 在 CreateEntry / UpdateEntry / DeleteEntry 後被呼叫，做四件事：
1. 走外部 `notification.Queue`（Kafka / SQS / GCP PubSub / webhook，可選）。
2. `logMetaEvent` 把 event 寫進 `LocalMetaLogBuffer`（一個 ring buffer + 定時 flush 到 `/etc/seaweedfs/log/...` 持久化）。
3. 投給 `metadataEventSink`（context 帶來的 sink，例如同步任務的 in-memory channel）。
4. 觸發 `triggerLocalEmptyFolderCleanup`。

LogBuffer 的 flush 是個檔案——`SystemLogDir/2026-05-18/14-30.<filerId>`——而這個檔案本身又是 filer 自己的 entry，chunks 走 volume server。換言之 **filer 的 metadata 事件流是用 filer 自己存的**，神奇地遞迴。這也是為什麼 `filer_notify.go` 開頭就過濾 `SystemLogDir` 前綴避免無窮迴圈。

訂閱端用 streaming gRPC（`SubscribeLocalMetadata`，定義在 `filer_pb`）：client 發 SubscribeRequest 帶 PathPrefix + SinceNs，server 從 LogBuffer 把符合條件的 event 一路推下去。新的 in-memory event 直接 push；老的 event 走 LogBufferRefs 機制——server 只推「事件存在哪個 log file 的什麼位置」，client 自己去抓那個 log file（透過 volume server）。這把 broker 的記憶體壓力轉嫁到磁碟 + client。

**為什麼選 streaming gRPC 而不是輪詢？** 因為訂閱者要的是「低延遲變更感知」（FUSE 客戶端 invalidate cache、MQ broker 推 message、replication 同步資料）。輪詢要嘛太頻繁吃 CPU、要嘛太稀讓延遲不可控。Streaming + log buffer + LogBufferRefs 的組合允許「即時 + 可重連 + 不丟事件」三者並存。

### MetaAggregator：跨 filer 拉訊

`meta_aggregator.go::MetaAggregator` 在 filer 啟動時、每偵測到一個 peer filer 加入時，啟動一個 `loopSubscribeToOneFiler` goroutine——用 `SubscribeLocalMetadata` 連到對方、拿 event、塞進自己的 `MetaLogBuffer`，並（在 store 不共享的情況下）`Replay` 進自己的 store。

幾個關鍵設計細節：

- **「store 共不共享」的判斷靠 `FilerStoreId`** （`filer.go::setOrLoadFilerStoreSignature`）：filer 啟動時讀 store 的 KV "filer.store.id"，如果不存在就生一個 random int32 寫進去；存在就用既有的。兩個 filer 連同一個 backend 時讀到的 ID 一樣，認為共享 store——只接收事件做 cache 失效、**不重複寫**。連不同 backend 時 ID 不一樣，就把對方的 event 重做進自己的 store。
- **訊號迴圈防護**：`notifyUpdateEvent` 在 signatures 裡加入自己的 signature；MetaAggregator replay 時看到含自己 signature 的 event 就跳過。否則 A→B、B→A 會無限迴圈。
- **Offset 持久化**：MetaAggregator 把每個 peer 的最後處理 `TsNs` 用 KvPut 存回後端，重連時 resume——又是 KV 介面的另一個用途。
- **首次連線的 BFS bootstrap**：找不到 peer offset 時走 `TraverseBfsMetadata` 拉完整目錄樹，再切到 stream 模式。

## Filer HA、Rename、Hardlink、Lazy

### 多 filer 共享 store 的 HA 模型

實務部署最常見：N 個 filer 程序、共用一個 cassandra / postgres / tikv。每個 filer 都接受讀寫，互相用 metadata stream 同步「本地需要的快取狀態」（FilerConf、bucket events、empty folder cleanup）。一致性主要靠 backend 自己——backend 保證 single-row 一致，filer 不額外加鎖。

例外的地方：
- **Distributed Lock Manager (Dlm)**：`weed/cluster/lock_manager/`，由 master 維護一個 lock ring（filer 節點 hash），每把鎖 hash 到某個 filer 上的「lock holder」。用在 leader-only 任務（empty folder cleanup、TTL sweep）。
- **Inode 衝突**：上面提過，用 filer host hash 作 seed，不保證全域唯一，accept 偶爾碰撞（POSIX inode 本來就不要求跨機器唯一）。
- **檔名衝突**：靠 backend 的 INSERT 唯一性錯誤回退到 UPDATE（abstract_sql 的 `doInsert` 看到 "duplicate entry" 就轉 UPDATE）。

### Rename 與 Transaction

`filer.go::Filer.BeginTransaction` 直接打到 store。跨目錄 rename（grpc 處理在 `filer_grpc_server_rename.go`）會把整個操作包進 store 的 transaction——只有 abstract_sql 後端和 tikv 真的有效，其他後端就是序列執行不原子化。如果 rename 中途失敗、後端不支援 tx，剩下的就是「孤兒 entry + 修復流程」。Filer 也明確禁止 rename 跨 bucket（前述）。

`filer_rename.go` 本身只負責 *can-rename* 預檢，真正的搬遷邏輯在 grpc handler 裡跑 ListDirectoryEntries + 遞迴搬。

### Hardlink

`filer_hardlink.go` 真的只有 16 行——它只定義 `HardLinkId` 是 17 bytes（16 random + 1 marker）。實際邏輯在 wrapper（`filerstore_hardlink.go`）：每個 hardlink 寫成兩部分，目錄裡的 entry 帶 HardLinkId 引用、KV 裡用 HardLinkId 為 key 存共用的 entry（含 chunks、attr、counter）。多個目錄 entry 共享同一個 HardLinkId 就達成 POSIX hard link。Counter 歸零才真的 KvDelete + 刪 chunks。

### Lazy Remote Fetch + singleflight

`filer_lazy_remote.go::maybeLazyFetchFromRemote`：FindEntry 找不到 entry 時，如果路徑落在 remote storage 掛載點下（e.g. `/mounted-s3-bucket/...`），就去 stat 對方物件儲存，stat 到了就建一個帶 `Remote` 欄位的 entry 寫進 store。

`f.lazyFetchGroup singleflight.Group` 防止對同一個 missing path 的併發 lookup 同時觸發 N 個 stat。所有要 stat 同一個 key 的 goroutine 只會等同一個 stat 完成、共享結果。沒這個的話「冷啟動掃一個有 1 萬個物件的目錄」會打爆遠端 storage 的 API quota。

同樣的 pattern 用在 `lazyListGroup` 對應 directory listing 的場景。`filer_server.go` 的 `remoteCacheGroup` 也是這種模式——FilerServer 級別 dedupe 對同一個物件的快取請求。

## 那 23 種後端是過度承諾嗎？

把帳算清楚：

| 類別 | 後端 | 主要差別 |
|------|------|---------|
| 本地嵌入式 | leveldb / leveldb2 / leveldb3 / rocksdb / sqlite | 是否分目錄、是否分 bucket 一資料夾 |
| 分散式 KV | redis / redis2 / redis3 / etcd / foundationdb / tikv | 是否有 secondary index、是否原生 tx |
| 寬列 | cassandra / cassandra2 / hbase | partition / clustering 設計 |
| SQL | mysql / mysql2 / postgres / postgres2 / cockroachdb (postgres2 共用) / sqlite | SqlGenerator 方言差異 |
| 文件/搜尋 | mongodb / elastic / arangodb / tarantool / ydb | 各家 ORM-ish 客戶端 |

接近 24 個。其中 v1/v2/v3 多半是「換用更好的 client library 但保留舊版本相容」的並行存在（leveldb1 用 syndtr/goleveldb 直接 KV，leveldb2 加全域 hash table 避開 super large dir，leveldb3 加 per-bucket DB；postgres 用 jackc/pgx 取代 lib/pq、postgres2 是 bucket-table 變體）。

**好處**：
- 部署彈性無上限。給 ops 一個熟悉的 DB 就能跑 SeaweedFS。
- 不重複造輪子。HDFS NameNode 是 in-memory inode table + edit log，要自己處理 HA、edit log apply、checkpoint。Ceph MDS 是叢集化的 in-memory metadata server，要自己處理 metadata journal、metadata partition、warm cache。SeaweedFS 直接把這些扔給 cassandra/postgres 已經做了二十年的人。
- 抽象介面薄到任何人都可以再加一個。每個後端平均 200-400 行。

**代價**：
- **List 語意各自為政**。Cassandra 不支援 prefix list，redis 用 ZSET 模擬，elastic 用 query，leveldb 用 byte range scan。Filer 必須在 wrapper 層留 fallback path（`prefixFilterEntries` 那段），效能差異大到無法忽略。
- **Transaction 同樣分裂**。許多後端 BeginTransaction 直接 return nil，等於上層的「原子 rename」承諾是「能就好」。要嚴肅用 cross-dir tx 只能挑 abstract_sql 或 tikv。
- **後端的延遲特性決定 filer 上限**。一個 1ms 的 cassandra ops 對應 filer 一個 list 的下限就是 1ms；FUSE mount 對 stat 敏感，這個延遲直接傳到 user space。HDFS NameNode 因為 in-memory 所以 sub-microsecond，差好幾個數量級。
- **遷移困難**。Entry 在每個後端的物理 schema 都不一樣（key derivation、序列化 + gzip 邏輯、bucket 對應），沒有官方工具能把「leveldb store 內容轉移到 cassandra」。實際上是「再起一個新 filer 連新 store，從舊的走 metadata stream 同步」。
- **小檔多後端時的尾延遲**。雖然 SaveToFilerLimit 把小檔內嵌避免 volume round-trip，但 entry 寫進後端時 `chunks + content` 都得序列化到 metadata DB，對 cassandra 這種「大 blob 不友善」的後端會壓 commit latency。

我的看法：**這是 SeaweedFS 最有性格也最爭議的設計**。它把 Haystack 風格的 blob 層（M2）和「pluggable namespace」兩件事拆得非常乾淨，承認了「一個系統不可能在所有資料規模、一致性需求、運維熟悉度上做最佳解」。代價是文檔負擔重（哪個後端能做什麼？bucket support？tx？list prefix？要查表）、效能下限隨後端浮動、跨後端遷移是手工活。

但對比 HDFS（一個 NameNode 撐起全集團元資料）跟 Ceph（自己造 MDS 還是 SeaweedFS 一半的主要槽點之一），SeaweedFS 賭的是「人們已經會用 postgres/cassandra/tikv 了，我不要重發明它們」——這個賭在它的目標市場（中型 S3 替代、大量小檔、不想養 DBA 也不想養 NN）裡是對的。

## 銜接 M4 與後續

M3 結束時，我們手上有：
- 一個完整的 POSIX 命名空間（路徑、目錄、attr、TTL、hardlink）。
- 一個把任意大小檔案攤平成 chunk list / chunk manifest 的內容指標。
- 一個事件流（metadata stream）讓上層應用「追看」變動。
- 二十多個可選後端 + 路徑特定 store 路由。

接下來：

- **M4（S3 gateway）** 會把 S3 `bucket/key` 直接對映成 filer 的 `/buckets/<bucket>/<key>`。bucket 創建走 `BucketAware`，物件就是 entry，user metadata 進 `Extended`，list-objects 用 ListDirectoryPrefixedEntries。
- **M5（FUSE / weed mount）** 直接把 filer 命名空間掛成本地檔案系統。Inode 來自 entry.Inode，attr 來自 entry.Attr，read 走 ChunkGroup，write 累積 chunks 再寫回 filer。Metadata stream 用來做 dcache invalidation。
- **M6（MQ broker）** 用 filer 來存 topic 配置、partition assignment、subscriber offset——也就是把 filer 當「強型別的 etcd」用。LogBuffer 機制本身就是 MQ 的鄰居設計（很像 segment）。

換句話說 Filer 完成的是 **「在 fid 海上面長出一個可訂閱的真正檔案系統」**，後面所有比較高階的協議介面只是把這個 FS 包裝成自己的語法糖。

## 覆蓋率

| 檔案 | 是否讀過 | 用途 |
|------|---------|------|
| `weed/filer/filer.go` | 是 | Filer struct、Create/Update/Find 核心、init |
| `weed/filer/entry.go` | 是 | Entry / Attr 定義 |
| `weed/filer/entry_codec.go` | 是 | protobuf 序列化 + pool |
| `weed/filer/filerstore.go` | 是 | FilerStore / BucketAware / Debuggable 介面 |
| `weed/filer/filerstore_wrapper.go` | 是 | path-specific store、metrics、stats |
| `weed/filer/filerstore_hardlink.go` | 是 | hardlink KV 操作 |
| `weed/filer/filerstore_translate_path.go` | 局部 | path translator 概念 |
| `weed/filer/filer_buckets.go` | 是 | IsBucket |
| `weed/filer/filer_rename.go` | 是 | CanRename / DetectBucket |
| `weed/filer/filer_hardlink.go` | 是 | HardLinkId 定義 |
| `weed/filer/filer_notify.go` | 是 | notifyUpdateEvent、logMetaEvent |
| `weed/filer/filer_on_meta_event.go` | 是 | onMetadataChangeEvent、onBucketEvents |
| `weed/filer/filer_lazy_remote.go` | 是 | singleflight + remote lazy fetch |
| `weed/filer/filer_conf.go` | 局部 | FilerConf 結構、ptrie 規則 |
| `weed/filer/filer_deletion.go` | 局部 | 刪除重試隊列 |
| `weed/filer/filechunks.go` | 是 | TotalSize / Compact / VisibleInterval |
| `weed/filer/filechunks_read.go` | 是 | sweep-line readResolvedChunks |
| `weed/filer/filechunk_manifest.go` | 是 | ResolveChunkManifest、MaybeManifestize |
| `weed/filer/filechunk_section.go` | 是 | 64MiB section |
| `weed/filer/filechunk_group.go` | 是 | ChunkGroup 並行讀 |
| `weed/filer/meta_aggregator.go` | 局部 | 跨 filer subscribe + replay |
| `weed/filer/stream.go` | 局部 | HasData / NewFileReader / 讀取流程 |
| `weed/filer/leveldb3/leveldb3_store.go` | 是 | 本地 KV 後端代表 |
| `weed/filer/cassandra/cassandra_store.go` | 是 | 分散式 wide column 後端代表 |
| `weed/filer/postgres/postgres_store.go` | 是 | SQL 後端代表 |
| `weed/filer/postgres/postgres_sql_gen.go` | 是 | SqlGenerator 範例 |
| `weed/filer/tikv/tikv_store.go` | 是 | 分散式 KV + 原生 tx 後端代表 |
| `weed/filer/abstract_sql/abstract_sql_store.go` | 是 | SQL 後端共用實作 |
| `weed/server/filer_server.go` | 是 | 後端 init 列表、組裝 |

讀過 / 局部讀過的核心檔案約 27 個，占 `weed/filer/` 核心檔案（非 `_test.go` 非後端子目錄）約 60-65%，加上四個後端代表共覆蓋四種風格（local KV / 分散式寬列 / SQL via abstract / 分散式 KV）。
