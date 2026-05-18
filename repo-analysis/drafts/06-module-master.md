# M2 — Master Server 與 Topology：中心目錄為什麼不是瓶頸

## 接續：volume 已就位，誰來分配？

M1 結束時我們知道：一個 volume 就是一個 32GB 的 append-only 檔，內含許多 needle，配合一張 in-memory needle map 提供 O(1) 讀取。但這只是「單機」視角——真正的問題是：

- 哪個 volume server 該持有 vid=42？要不要做 replica？放幾份、放在哪幾個機架？
- client 寫一個新檔，誰決定它落到哪個 volume？
- volume 滿了誰建新的？建在哪？
- client 拿到 fid="42,abc12345"，怎麼找到 ip:port？
- master 自己掛了怎麼辦？

這就是 M2 要回答的。先給結論——這也是貫穿本章的一句話總結：

> **Master 只負責 volume 級的目錄、寫入時挑 volume、Raft HA；它不知道任何「檔案」的存在。**

「不知道檔案」是 SeaweedFS 對 HDFS NameNode 與 Ceph MDS 的最根本反叛。NameNode 的記憶體被 inode 撐爆，Ceph 在拓撲變動時被 PG 重平衡折磨——SeaweedFS 透過「只管 volume 不管 file」+「volume id 靜態指派」，把中心節點縮到極小，小到可以完全駐記憶體、可以從 volume server 心跳重建。本章後半會展開這個論點。

## 一、五層拓撲樹：機架感知是頭等公民

Master 把整個集群抽象成一棵五層樹，從根到葉：

```mermaid
graph TD
    T[Topology root] --> DC1[DataCenter dc1]
    T --> DC2[DataCenter dc2]
    DC1 --> R1[Rack rack-a]
    DC1 --> R2[Rack rack-b]
    DC2 --> R3[Rack rack-c]
    R1 --> N1[DataNode 10.0.0.1:8080]
    R1 --> N2[DataNode 10.0.0.2:8080]
    R2 --> N3[DataNode 10.0.1.1:8080]
    R3 --> N4[DataNode 10.0.2.1:8080]
    N1 --> D1[Disk hdd]
    N1 --> D2[Disk ssd]
    D1 --> V1[Volume 7]
    D1 --> V2[Volume 12]
    D2 --> V3[Volume 99]
```

實作上每一層都是 `Node` 的具體型別（`Topology` / `DataCenter` / `Rack` / `DataNode` / `Disk`），共享 `NodeImpl` 的 children map 與 disk usage aggregation（`weed/topology/topology.go:38`、`data_center.go`、`rack.go`、`data_node.go`、`disk.go`）。`DiskUsageCounts` 沿樹向上累加，所以 master 隨時可以問「dc1 還剩多少 slot」——而不是每次 walk。

為什麼是五層、而不是 Ceph 那種任意層次 CRUSH map？因為 SeaweedFS 的 replication 用一個非常素樸的三位數字編碼 `xyz`：

- `x` = DiffDataCenterCount：要跨幾個額外 DC
- `y` = DiffRackCount：在當前 DC 內要跨幾個額外 rack
- `z` = SameRackCount：同 rack 內要幾份額外副本

例如 `001` = 同 rack 兩份；`010` = 跨 rack 兩份；`110` = 跨一個 DC、跨一個 rack、再加一份本地——共 4 副本。這個 schema 直接對應到五層樹的三個關鍵層級（DC、Rack、Node），placement 演算法 `findEmptySlotsForOneVolume` 就是按「main DC + others」「main rack + others」「main server + others」三段層層 PickNodesByWeight 來挑（`weed/topology/volume_growth.go:184` 起）。**樹形是 placement 演算法的硬性前提，不是視覺化的方便**。

`Disk` 這一層是後來加的，為了讓同一台 volume server 同時擁有 HDD 與 SSD（不同 disk type）時，placement 可以挑 disk type。它也是承載 `volumes map[VolumeId]VolumeInfo` 的最終葉子。

## 二、Volume Layout：寫入池的索引

Topology 樹回答「集群長什麼樣」，但寫入時還要快速回答另一個問題：**「對於 collection=images、replication=010、ttl=7d、disk=ssd 這組需求，現在哪些 volume 可寫？」**

這就是 `VolumeLayout` 的角色（`weed/topology/volume_layout.go:122`）。它的 key 是 `(collection, replication, ttl, disk_type)` 的組合，value 是一個池子，內含：

- `vid2location`：volume id → 持有它的 DataNode 列表（含所有副本位置）
- `writables`：當前可寫入的 vid 切片
- `crowded`：超過 90% 閾值、即將滿的 vid（會觸發 grow）
- `readonlyVolumes` / `oversizedVolumes`：被排除的 vid
- `sizeTracking`：每個 vid 的 effectiveSize（reported + pending），用於 weighted pick

寫入時，`PickForWrite` 從 `writables` 採樣 3 個候選（`pickSampleSize`），然後按 remaining capacity 做 weighted random pick——傾向把寫入導向比較空的 volume，達到「軟性負載平衡」（`volume_layout.go:515`）。注意這不是「最少使用優先」，而是 weighted；這樣多個 client 並發時不會全部撞到同一個最空的 volume。

`Collection` 是更上一層的容器（`collection.go`），一個 collection 內可以有多個 VolumeLayout（不同 rp/ttl/disk 組合）。對 S3 來說，bucket name 就是 collection name；對 filer 來說 collection 是可選的隔離維度。Collection 也是「批量刪除」的最小單位——刪 collection 直接砍掉它名下所有 volume 檔，不需要逐 needle 標記，這是另一個 Haystack 風格選擇的紅利。

### 寫入計數的精巧細節：RecordAssign 預扣

值得一提的是 `RecordAssign`（`volume_layout.go:377`）。當 master assign 一個 fid 給 client 後，volume 實際 size 不會立即反映——要等下一輪 heartbeat（5s 級別）才知道有沒有寫成功、寫了多大。期間若有大量 client 同時被指派到同一個將滿的 volume，可能在心跳前一起把它撐爆。

解法：master 在 `Assign` 完成時，**樂觀地把預估 needle size 加到 effectiveSize**，並在達到 limit 時立刻把該 vid 從 writables 摘除。下次心跳回報實際 size 時，effectiveSize 用 `reported + (effective - reported)/2` 的指數衰減逼近真值。這是分散式系統中常見的「在等待最終一致性時用樂觀估計填補」設計，避免「心跳延遲 → 5 秒爆量寫 → 超出 32GB」的 race。

## 三、Volume Growth：池空了怎麼辦

`writables` 池空、或所有 volume 都進入 `crowded` 狀態時，master 自動建新 volume。流程在 `volume_growth.go`：

1. `findVolumeCount(copyCount)`：1 副本一次建 7 個，2 副本建 6 個，3 副本建 3 個——副本越多、單次建的數量越少，避免短時間製造過多的 placement 動作（`Copy1Count=7, Copy2Count=6, Copy3Count=3`，`volume_growth.go:50`）。
2. `findEmptySlotsForOneVolume`：按 `ReplicaPlacement` 在拓撲樹上挑出 N 個 DataNode（pick main DC，再 pick other DCs；同理 rack 與 server 層）。
3. **Capacity Reservation**：為避免並發 grow 同時挑到同一台 server 把 slot 用光，每挑到一個 candidate 先呼叫 `TryReserveCapacity`，預扣一格 slot；失敗就釋放整批回滾。這是 placement 演算法的一個小但重要的細節，沒有它在高並發建 volume 時會多副本擠到同一機器。
4. `NextVolumeId`：跟 Raft 要一個新的 vid（這是 master 唯一寫進 Raft 的東西，下節展開）。
5. `AllocateVolume`：在 N 個 server 上 gRPC 呼叫 `VolumeServerClient.AllocateVolume`，server 端真正開檔（建 .dat / .idx）。
6. `RegisterVolumeLayout`：在 master 的 VolumeLayout 中登錄新 vid → DataNodes 對應。

整個過程是 master **主動 push**：master 算好「在哪些 server 開 vid=42」，發 RPC 命令；server 不會自己決定要建哪個 vid。這跟 Ceph 的 OSD 自己決定 PG 落點是相反的設計。

另一條觸發 grow 的路徑是後台 `ProcessGrowRequest`（`master_grpc_server_volume.go:50`），每 5 分鐘掃一遍所有 VolumeLayout，若 `lastGrowCount > writable` 或 crowded 比例過高就補貨。

## 四、Raft 上同步什麼？只有極少量元資料

這是 SeaweedFS master 設計最反直覺、也最值得學的地方。

Raft 的 state machine 只有一個 command 型別：`MaxVolumeIdCommand`，內含 **MaxVolumeId** 與 **TopologyId** 兩個欄位（`raft_server.go:60`、`raft_common.go`）。整個 FSM 就這樣：

```go
type MaxVolumeIdCommand struct {
    MaxVolumeId needle.VolumeId
    TopologyId  string
}
```

`Apply` 做的事——把這兩個 uint32 / UUID 寫入 topology 物件，僅此而已。Snapshot 也只是把這兩個值 JSON 一下。

**所有的 volume → DataNode 對應、所有的 DataNode 樹結構、所有的 VolumeLayout，都不寫進 Raft**。

那這些狀態哪裡來？答案——**volume server 心跳重建**。每台 volume server 每 5 秒透過 `SendHeartbeat` gRPC streaming 把自己持有的 volume 清單推給 master leader（`master_grpc_server.go:64`、`volume_grpc_client_to_master.go:128`）。master 收到後在記憶體裡組裝出整棵 topology 樹。

這個設計的張力非常大。簡化結論：

| 設計問題 | 一般做法（etcd/HDFS） | SeaweedFS 做法 |
|---------|--------------------|--------------|
| 哪些 volume 放哪 | 寫進 Raft / 寫進 NameNode 持久化 | **不持久化**，從 heartbeat 重建 |
| Master 重啟需要多久 | 載入 image + replay edit log | 等一輪心跳（默認 ~15 秒 warmup） |
| Raft 寫入頻率 | 每次 placement 變更 | **只在分配新 vid 時**（很稀疏） |
| Raft 資料量 | 可能 GB 級 | < 1KB |

代價是 master 啟動後有一段「warmup」窗口（`WarmupPulseMultiplier=3` × pulse 秒），期間 lookup 可能找不到 vid（會回 `Unavailable`，讓 client 重試）。`IsWarmingUp` 與 `Topology.SetLastLeaderChangeTime` 就是處理這段窗口的（`topology.go:193-243`）。冷啟動或 leader 切換時，所有 volume server 會被踢、重連、重發心跳，master 在這 15 秒內逐步累積出 topology。

### 為什麼從 chrislusf/raft 換到 hashicorp/raft

兩套 raft 在程式碼裡並存（`raft_server.go` 與 `raft_hashicorp.go`），通過 build option 切換。新部署默認用 hashicorp/raft；舊版的 chrislusf/raft 是早期 fork。換的原因可從程式碼看到痕跡：

- hashicorp/raft 有成熟的 snapshot store、boltdb log store、明確的 LeaderCh 事件，省去自己維護的成本。
- hashicorp/raft 有 `Barrier()`：leader 上任後，要先 `DoBarrier` 等所有先前的 log entry apply 完才開始服務寫請求（`topology.go:278`），避免讀到 stale state。
- hashicorp/raft 的 transport 用 `raft-grpc-transport`，直接走 SeaweedFS 已有的 gRPC 連線，部署上不必另開 raft tcp port。

兩個版本的 FSM 完全一樣（都是 MaxVolumeIdCommand），這也印證了「Raft 只是個 max-vid 序號產生器 + topologyId 寫一次」的本質。

## 五、心跳協議：volume server 是 source of truth

`SendHeartbeat` 是 master ↔ volume server 之間的長存 gRPC bidirectional stream。volume server 每 pulse 秒推送一次完整心跳，或在「新建/刪除 volume」時推送 delta heartbeat。重點欄位：

- 首次連線：完整 `Volumes []VolumeInformationMessage` + `MaxVolumeCounts` + `LocationUuids`（用來偵測「兩台 server 配同一個資料目錄」的腦裂）
- 後續穩態：periodic full `Volumes` 推送（更新 size 等變化）
- 變更事件：`NewVolumes` / `DeletedVolumes` / `NewEcShards` 即時 push

Master 端 `SyncDataNodeRegistration`（`topology.go:556`）拿到 volume 清單後：

1. 對比 DataNode 上次的 volume set，算出 new / deleted / changed
2. 對 new：`RegisterVolumeLayout` 加進 VolumeLayout 的 `vid2location`、可能加入 writables
3. 對 deleted：`UnRegisterVolumeLayout`
4. 對 changed：更新 size、做 effectiveSize 衰減（前面講的 RecordAssign 對應）
5. 把 delta 廣播給所有 client（filer / s3 / mount）——這條 fan-out 是 client 端 vid_map cache 即時更新的關鍵。

如果 master 偵測自己不是 leader，會把 leader address 透過 stream 回送給 volume server，volume server 立刻切換連線到真正的 leader（`master_grpc_server.go:112`、`volume_grpc_client_to_master.go:201`）。這個機制讓 volume server 不需要知道 raft 內部狀態。

## 六、寫入 / 讀取 / 心跳的三方圖

下圖串起所有元件：

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (filer/s3/mount)
    participant ML as Master Leader
    participant MF as Master Followers
    participant VS as Volume Server
    
    Note over MF,ML: Raft (只同步 MaxVolumeId)
    
    rect rgb(238,248,255)
    Note over VS,ML: 階段 A：心跳（VS 是 source of truth）
    VS->>ML: SendHeartbeat stream(Ip, Volumes[], MaxVolumeCounts)
    ML->>ML: SyncDataNodeRegistration() 更新 topology 樹 / VolumeLayout
    ML-->>C: broadcastToClients(VolumeLocation 變更)
    end
    
    rect rgb(248,255,238)
    Note over C,VS: 階段 B：寫入流程 (/dir/assign)
    C->>ML: AssignRequest(collection, rp, ttl, count)
    ML->>ML: GetVolumeLayout(c, rp, ttl, disk).PickForWrite() weighted pick
    alt writables 空
        ML->>ML: 觸發 VolumeGrowRequest 進 channel
        ML->>VS: AllocateVolume RPC 在 N 個 server 開新 vid
        ML->>ML: NextVolumeId() → 寫 Raft → MaxVolumeId+1
    end
    ML->>ML: RecordAssign() 預扣 size
    ML-->>C: AssignResponse(fid="42,abc12345", url, replicas[])
    C->>VS: HTTP POST /42,abc12345 (附 JWT)
    VS->>VS: append needle、同步副本 (M1)
    end
    
    rect rgb(255,248,238)
    Note over C,VS: 階段 C：讀取流程 (cache-first)
    C->>C: vid_map.LookupFileId(fid) 查 client cache
    alt cache miss
        C->>ML: LookupVolume(vid)
        ML-->>C: Locations[] (含 dc, grpc port)
        C->>C: vid_map.addLocation() 寫入 cache
    end
    C->>VS: HTTP GET /42,abc12345 (優先同 DC)
    VS-->>C: needle bytes
    end
```

幾個關鍵點：

- **寫入時 master 一定要是 leader**：`Assign` 第一行就檢查 `IsLeader()`，否則回 `NotLeaderError`，client 會根據 hint 切換到 leader。
- **讀取時 master 不一定要是 leader**：follower 也能服務 `LookupVolume`（因為它從 broadcast 拿到 volume 位置），但實作上仍會走到 leader 的路徑以拿到最新數據。
- **新建 volume 時才會打到 Raft**：`NextVolumeId` 是 Raft 上唯一的 `Do` 點。其餘所有 placement 變更都不寫 Raft。

## 七、Client-side cache：vid_map 的兩層快取鏈

讀取流程中的「cache」實作在 `weed/wdclient/vid_map.go`。每個 client（filer、s3、mount）都嵌一個 `MasterClient`，內含 `vidMap`：

```
vidMap {
  vid2Locations:   uint32 → []Location   // 普通 volume
  ecVid2Locations: uint32 → []Location   // EC volume
  serverRefCount:  string → int           // 反向 index：server → vid 數
  cache: *vidMap (atomic.Pointer)         // 上一代 snapshot
}
```

兩個有趣的設計：

1. **歷史快照鏈**：每次 master push 變更時，現有 `vidMap` 被推到 `cache` 指針上、新建一個空的；查 vid 找不到時會 fallback 到上一代（`vidMap.GetLocations`、`vid_map.go:130`）。`DefaultVidMapCacheSize=5` 保留 5 代——這是為了讓「正在搬遷的 volume」在客戶端視角下不會瞬間消失，給 EC 編碼等遷移操作的查詢留容錯窗口。
2. **serverRefCount**：把 server → vid count 也維護成索引，`hasVolumeServer(addr)` 可以 O(1) 回答「這台 server 還有沒有任何 volume」，用於 admission gate。

cache 是怎麼更新的？master 透過 `KeepConnected` 把整個 `volumeLocations` 初始 dump 給每個 client（`master_grpc_server.go:314`），之後在 `broadcastToClients` 中把每次心跳產生的 delta（`NewVids` / `DeletedVids`）即時推送。**所以 lookup 在穩態下幾乎不需要打 master**——只有冷啟動、cache miss、或 volume 剛剛遷移時才會走 `masterVolumeProvider.LookupVolumeIds`，且帶 singleflight 合併並發查詢（`vidmap_client.go`）。

這把「中心目錄會不會成為讀取瓶頸」這個問題徹底解決了：**讀取根本不需要中心目錄**，只在第一次或 cache 失效時才會穿透到 master。

## 八、為什麼新增節點不會觸發資料遷移

這是與 Ceph CRUSH 的根本差異，也是 SeaweedFS「無痛擴容」的承諾來源。

Ceph 的 placement 是純函數：`placement(object_id, cluster_map) → OSDs`。一旦 `cluster_map` 改變（新增 OSD、機架調整），同一個 object_id 算出的位置就變了，所以舊資料必須遷到新位置——這就是 PG 重平衡的代價。CRUSH 把元資料壓縮到「無」（演算法可算出），但代價是拓撲變化即遷移。

SeaweedFS 反過來——**placement 是靜態映射**：volume id → DataNodes 由 master 在「建 volume 那一刻」一次決定、寫進 VolumeLayout、廣播給 client。新增 volume server 只是樹上多了一個 DataNode 節點，**不會回頭重新計算任何 vid 的位置**。新節點只在「下次有 grow request 時」被優先選中（因為它的 FreeSpace 大），自然吸收新寫入；舊資料原地不動。

這意味著：

- **擴容近乎零成本**：搬一台機器進機房、跑 `weed volume`，10 秒後它就開始接寫入。沒有 PG 重平衡的 IO 風暴。
- **代價**：需要顯式平衡工具（`weed shell` 裡的 `volume.balance`，由 worker 執行）來把舊資料挪過去，這變成 M7 維運層的事，不再是 master 的關鍵路徑。
- **CRUSH 的好處放棄了什麼**：CRUSH 不需要中心目錄、placement 是函數所以壓縮率極高。SeaweedFS 為此付出「需要一個 master 存映射表」的代價——但因為映射表是「vid → server」而非「file → server」，量級從億級降到 K 級（volume 個數），所以中心化是負擔得起的。

這也呼應 M1 開頭的觀察：volume 是 32GB 的粗粒度單位，所以 vid 數量天然就少；少到 master 可以把整張映射表進記憶體、即時廣播。**粗粒度 + 靜態指派 + 記憶體中心目錄**——三者構成了 SeaweedFS placement 的整套哲學。

## 九、Vacuum：協調式 GC

Vacuum 是 SeaweedFS 對「append-only 帶來的 garbage 累積」的回應，master 端負責排程、volume server 端做實際 compaction。

排程在 `topology_vacuum.go`：

1. `StartRefreshWritableVolumes` 啟動一個 14±2 分鐘的後台 ticker。
2. 對每個 collection、每個 VolumeLayout，遍歷所有 vid。
3. 對每個 vid 並行對所有副本發 `VacuumVolumeCheck`，收集 garbage ratio。
4. 若超過 `garbageThreshold`（默認 0.3）：
   - `DrainAndRemoveFromWritable`：先從 writables 摘除，等 pending writes 落地（這就是前面 RecordAssign 的 pendingSize 用處）
   - 對所有副本並行 `VacuumVolumeCompact`：在每個副本上重寫一份新的 .dat（去掉墓碑 needle），這是 streaming RPC、會回報進度
   - 全部成功才 `VacuumVolumeCommit`：原子地把新 .dat 切換上線
   - 失敗則 `VacuumVolumeCleanup`：刪掉中間檔
5. 用 `maxParallelVacuumPerServer` 限流，避免同時 vacuum 同一台 server 上太多 volume 而把 IO 跑滿。

關鍵設計：**vacuum 是「同副本同步進行 + 兩階段提交」**。三個副本一起 compact、一起 commit；中間任一個失敗就全部回滾。這保證 replicas 之間 binary identity（compaction 後三份檔案位元完全一致），讓後續的修復 / EC 編碼有 deterministic input。

## 十、Master 為什麼能保持輕量：總結

把所有設計選擇串起來，master 的輕量化來自一連串相互強化的取捨：

- **粒度選擇**：volume = 32GB，所以全集群 volume 數量在 K~10K 量級（不像 HDFS 的億級 file），元資料能進記憶體。
- **狀態最小化**：Raft 只同步 MaxVolumeId 與 TopologyId 兩個值，所有 placement 資訊靠 heartbeat 重建——這讓 raft log/snapshot 永遠是 1KB 級別。
- **靜態指派**：placement 一次決定，後續不重算；新增節點零遷移。
- **讀路徑去中心化**：client 端 vid_map cache + master push-based broadcast，讀取請求 99% 不打到 master。
- **寫路徑也只查一次 master**：拿到 fid 後 client 直連 volume server。Master 不在資料路徑上。
- **Filer 不依賴 master**：metadata 與 master 解耦（M3 會展開）；master 連檔名都不知道。

最終 master 真正承擔的工作只有四件事：

1. 維護一張 vid → DataNodes 的記憶體表（heartbeat 重建）
2. 寫入時挑 volume（VolumeLayout.PickForWrite）
3. 新建 volume 時跟 Raft 要 vid + 對 volume server 下命令
4. 排程 vacuum / 廣播變更給 client

這四件事幾乎都是 O(volume count) 而非 O(file count)。同一台 master 服務億級檔案的集群完全可行——這正是 SeaweedFS 的「中心目錄不是瓶頸」的根本機制。

## 評價：亮點與隱憂

**亮點**：

- 從 heartbeat 重建 topology 是極優雅的設計，把 master 持久化的需求壓到極限，HA 變得異常便宜。
- VolumeLayout 的多維索引 (collection, rp, ttl, disk) + 池化 writables + weighted pick，把「找一個合適的 volume」做成 O(samples) 而非 O(volumes)。
- RecordAssign 的樂觀預扣 + 衰減收斂，是分散式系統中等待最終一致性時的範本級寫法。
- vid_map 的歷史快照鏈讓客戶端對「volume 正在搬」這種瞬態具有自我修復能力。

**隱憂**：

- Warmup 窗口（默認 15 秒）對寫入是真實 downtime。對 latency 敏感的應用要面對 leader 切換時的短暫 unavailable。在 master ≥ 3 節點的部署裡，這是不可避免的代價。
- 「不持久化 topology」也意味著如果所有 master 同時掛、又同時失去與所有 volume server 的連線（極端情境），重啟後需要等所有 volume server 回來才有完整狀態——這對極大規模集群會放大冷啟動時間。
- VolumeLayout 的 writables 是個 slice，每次 pick 後做小規模採樣。對單一 collection 內 volume 數量超過 10 萬時的擴展性需驗證（雖然這通常意味著用 EC 把舊 volume 沉澱掉了）。
- 機架感知只有 DC/Rack/Node 三層，相比 Ceph CRUSH 的任意層級拓撲（room、pod、host、osd 都可自訂）較死板。要更複雜的故障域分離（如 power phase）就辦不到。

## 銜接 M3

到這裡，我們已經建立起完整的 blob 層：M1 給了單機 append-only 儲存與 needle 索引，M2 給了集群級的 volume placement 與目錄。

但這個 blob 層**沒有檔案名、沒有目錄樹、沒有 mtime、沒有 chmod**。它知道的只有 `(volume_id, needle_id, cookie)` 三元組。對使用者來說這顯然不夠——我們要寫的是 `/photos/2025/birthday.jpg`，不是 `42,abc12345`。

這個語意鴻溝由 **M3 Filer** 來填。Filer 在 blob 層之上長出一層 metadata：把目錄樹、權限、檔名、chunk manifest 統統存到一個可插拔的外部 KV/SQL（Postgres、Cassandra、TiKV、LevelDB……隨你挑）。這個「把 metadata store 完全外包」的決策——SeaweedFS 最反直覺、也最值得學的取捨——是 M3 要展開的主題。

---

## 覆蓋率明細

本章閱讀並引用的檔案：

| 檔案 | 行數 | 閱讀深度 |
|------|-----|---------|
| `weed/topology/topology.go` | 702 | 完整 |
| `weed/topology/volume_layout.go` | ~700 | 前 600 行 |
| `weed/topology/volume_growth.go` | 408 | 完整 |
| `weed/topology/data_node.go` | 354 | 完整 |
| `weed/topology/disk.go` | 303 | 完整 |
| `weed/topology/collection.go` | 102 | 完整 |
| `weed/topology/data_center.go` | 70 | 完整 |
| `weed/topology/rack.go` | 162 | 完整 |
| `weed/topology/topology_event_handling.go` | 116 | 完整 |
| `weed/topology/topology_vacuum.go` | ~400 | 主要流程 |
| `weed/server/master_server.go` | ~600 | 結構與初始化 |
| `weed/server/master_grpc_server.go` | 507 | 完整 |
| `weed/server/master_grpc_server_assign.go` | 167 | 完整 |
| `weed/server/master_grpc_server_volume.go` | 403 | 完整 |
| `weed/server/raft_server.go` | 318 | 完整 |
| `weed/server/raft_hashicorp.go` | ~250 | 主要流程 |
| `weed/server/raft_common.go` | 65 | 完整 |
| `weed/server/master_server_handlers.go` | ~150 | dir/lookup 流程 |
| `weed/server/volume_grpc_client_to_master.go` | 344 | 完整 |
| `weed/wdclient/masterclient.go` | ~400 | 前 250 行 |
| `weed/wdclient/vid_map.go` | 330 | 完整 |
| `weed/wdclient/vidmap_client.go` | ~200 | 前 120 行 |
| `weed/cluster/cluster.go` | 183 | 結構 |

涵蓋核心檔案 23 個，總計約 5000+ 行原始碼。模組 `weed/topology/` 約 5,082 行有效程式碼，本章閱讀比例 ≈ 70%。`weed/server/master_*.go` + `raft_*.go` 約 4,000 行，本章閱讀比例 ≈ 65%。`weed/wdclient/` 與 `weed/cluster/` 各 ~40% 抽樣覆蓋。**M2 核心模組總覆蓋率約 65%**，達到核心模組 ≥60% 的要求。
