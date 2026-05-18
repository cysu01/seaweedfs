# M6 — SeaweedMQ：訊息佇列、Kafka 介接、偏移與排程

## 引子

讀到這裡你已經看過三條入口：S3（物件）、Mount（POSIX 檔案）。第四條入口 **SeaweedMQ** 看起來突兀——一個檔案系統項目為什麼要做 Kafka？答案藏在 `weed/mq/README.md` 第一段：「Message queues are like water pipes」，但水管底下還是要倉庫。SeaweedFS 已經有了一個極致便宜的倉庫（volume server 的 needle）和一個極致便宜的目錄（filer 的元資料），那麼在這之上糊一層「append-only stream + partition」其實成本很低。MQ 對 SeaweedFS 來說不是新引擎，而是**把既有 blob 層當成 commit log 來用**的 reinterpretation。

這層的設計可以用一句話概括：**broker 完全無狀態，所有狀態（topic 設定、offset checkpoint、訊息 segment）都丟到 filer 與 volume server，換來 broker 可隨意上下線與 auto split／merge 的彈性，代價是每訊息多 1–2 跳網路**。讀完本章你會看懂為什麼這個取捨對「能容忍 spike、不追極致低延遲」的 workload 是甜的，但對 Kafka 級別的微秒級 tail latency 就會吃虧——所以才會額外糊一層 Kafka Gateway 來「假裝」是 Kafka。

---

## 1. 整體階層：broker → topic → partition → segment

SeaweedMQ 的物件模型自上而下：

- **Topic**（`mq/topic/topic.go:19-50`）：`Namespace.Name` 二段命名，磁碟目錄就是 `/topics/{namespace}/{name}/`，topic 設定檔 `topic.conf` 用 JSON-pb 寫進 filer（`ReadConfFile` / `WriteConfFile`）。**topic 本體是一個 filer 目錄**，這是「MQ 重用 filer」最赤裸的證據。
- **Partition**（`mq/topic/partition.go:10-72`）：用一個 `RingSize=4096` 的 hash ring，每個 partition 持有一段 `[RangeStart, RangeStop)`，再加一個 `UnixTimeNs`（這是版本／代次）。partition 的磁碟位置是 `/topics/{ns}/{name}/v2025-09-01-07-16-34/0000-0630/`。`UnixTimeNs` 把同一個 partition range 的「不同代次」分開——這正是 auto split 後新舊代次能並存的關鍵。
- **Segment**：README 把 partition 內的時間切片叫 segment，但 `weed/mq/segment/` 整個目錄只有一個 `package segment` 空檔案——segment 沒有獨立物件，而是落在每個 partition dir 下的「以時間戳為檔名的 log 檔」，由 broker 的 `appendToFileWithBufferIndex`（`broker_write.go:22-153`）負責滾。
- **Broker**（`mq/broker/broker_server.go:51-92`）：一個 broker 就是一個 gRPC server，持有 `localTopicManager`（in-memory partition 狀態）、`PubBalancer`（leader 才有用）、`SubCoordinator`、`offsetManager`。它**不擁有磁碟**——所有持久化都透過 `fca *filer_client.FilerClientAccessor` 走 filer，filer 再寫到 volume server。

**Broker leader 怎麼選**？看 `broker_server.go:140-148`，**不是 broker 之間跑 Raft**，而是借用 filer 的 lock manager：每個 broker 都呼叫 `lockClient.StartLongLivedLock(pub_balancer.LockBrokerBalancer, ...)`，誰先拿到那把名為 `"broker_balancer"` 的鎖誰就是 leader。Lock 由 filer 集群維護（前面 M3 章節提過 filer 自己的 leader election）。**為什麼這樣？** 因為 SeaweedFS 已經有一個 quorum 服務（master + filer），broker 沒必要再自己搞一套。「把元 metadata 外包」這個模式從 storage 層一路貫到 MQ 層。

```mermaid
graph TB
  subgraph "Stateless Brokers"
    B1[Broker 1<br/>Leader]
    B2[Broker 2]
    B3[Broker 3]
  end
  subgraph "Filer Layer"
    F[(Filer<br/>topic.conf<br/>checkpoint.offset<br/>lock_manager)]
  end
  subgraph "Volume Servers"
    V1[(Volume 1<br/>needles)]
    V2[(Volume 2<br/>needles)]
  end

  B1 -- "StartLongLivedLock<br/>broker_balancer" --> F
  B2 -- "stats stream" --> B1
  B3 -- "stats stream" --> B1
  B1 -- "appendToFileWithBufferIndex<br/>(log segments)" --> F
  F -- "chunks → needles" --> V1
  F -- "chunks → needles" --> V2
```

---

## 2. 寫入路徑：client → broker → volume → filer

`PublishMessage`（`broker_grpc_pub.go:41-218`）是寫入主軸，流程：

1. **Client 開 bi-directional stream**，第一個 frame 是 `InitMessage{Topic, Partition, PublisherName}`。
2. **Broker 檢查自己是不是這個 partition 的 leader**（`findBrokerForTopicPartition`），不是就回 `NotLeaderOrFollower`，client 拿著錯誤訊息裡的 leader 位址重連——這就是 Kafka client 都熟悉的「NotLeaderForPartition」reroute。
3. **Broker 透過 cache 拿到 `topic.conf`**（`getTopicConfFromCache` 30 秒 TTL，註解明寫「eliminates 60% CPU overhead from repeated filer reads」——這個數字很誠實，間接坦白：「無狀態」的成本就是 filer 讀爆 CPU）。
4. **GetOrGenerateLocalPartition** 把 partition 物件實體化到 broker 記憶體，包含一個 `LogBuffer`（`mq/topic/local_partition.go:30-67`）—— LogBuffer 是寫入的真正主體：訊息先進 in-memory ring buffer，每 1s（`LogFlushInterval`）批量 flush 一次。
5. **MaybeConnectToFollowers**：broker 同步 dial 到 follower broker（如 `topic.conf` 為這個 partition 指定了 follower），開另一條 `PublishFollowMe` stream。每筆訊息會被 forward 過去，做雙副本——這就是 broker 層的副本機制（**broker level 1 個副本，volume 層另外有 N 副本，總副本數可能很高**，後面評價會回來這點）。
6. **每訊息：**
   - `b.offsetManager.AssignOffset(t, p)`（`broker_offset_manager.go:38-48`）給出單調遞增的 64-bit offset。內部走 `PartitionOffsetRegistry → PartitionOffsetManager`（`offset/manager.go:79-86`），純記憶體計數器，每 2 秒 background checkpoint 一次到 filer（`offset/filer_storage.go:30-43`，路徑 `partitionDir/checkpoint.offset`，8-byte BigEndian）。
   - `localTopicPartition.PublishWithOffset` 把訊息塞進 `LogBuffer`，並 forward 給 follower。
   - 立刻同步 ack 回 client 帶上 `AssignedOffset`——這是給 Kafka Gateway 看的，Kafka 客戶端需要立即知道自己的 offset。
7. **LogBuffer flush**（`broker_log_buffer_offset.go:19-52`）：每 1s 或 buffer 滿了，呼叫 `appendToFileWithBufferIndex(targetFile, buf, bufferOffset, minOffset, maxOffset)`（`broker_write.go:22-153`）。`targetFile` 是 `partitionDir/2025-11-18-12-34-56`（以時間為檔名的 log segment）。這個函數：
   - **`assignAndUpload`**：向 master 要一個 fid，把 `buf` 直接上傳到 volume server——**訊息資料變成一根 needle 寫進 .dat**。
   - **`filer_pb.CreateEntry` / Append chunks**：把這根 needle 的 chunk metadata（fid + offset + size）追加到 filer entry 的 chunks 列表。
   - 額外把 `buffer_start`、`offset_min`、`offset_max` 三個 BigEndian 8-byte 字段塞進 entry 的 `Extended` map（`mq/metadata_constants.go:5-19`）——後面 Kafka offset-based fetch 和 vacuum dedup 全靠這幾個欄位。

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant BL as Broker Leader
  participant BF as Follower Broker
  participant M as Master
  participant V as Volume Server
  participant F as Filer

  C->>BL: PublishMessage stream (Init)
  BL->>F: getTopicConfFromCache → ReadTopicConfFromFiler
  BL->>BF: PublishFollowMe stream
  C->>BL: DataMessage
  BL->>BL: offsetManager.AssignOffset()
  BL->>BL: LogBuffer.AddToBuffer
  BL->>BF: forward DataMessage
  BL-->>C: ack(AssignedOffset)
  Note over BL: ...每 1s flush...
  BL->>M: assignVolume (target=topicDir/2025-11-18-12-34)
  M-->>BL: fid + volume url
  BL->>V: HTTP PUT needle data
  BL->>F: CreateEntry / Append chunks<br/>Extended{buffer_start, offset_min, offset_max}
  Note over BL: offsetManager 每 2s checkpoint to filer
```

**這個流程跟一般 Kafka 對比有兩件事很刺眼**：

- **每筆 produce 不直接落盤**，是先進 LogBuffer。Kafka broker 是「write to file → page cache → fsync」一氣呵成，SeaweedMQ 多了「broker buffer → assignAndUpload to volume → filer entry append」三跳。前兩者都還在 broker 那台機器附近，但「filer entry append」是 RPC 到 filer，filer 再寫 metadata store——這就是無狀態的代價。
- **訊息資料與訊息元資料分開存**：data 進 volume（needles），metadata（entry、chunks）進 filer。讀取時要先去 filer 拿 chunks 列表，再去 volume server 讀位元組。一般 Kafka 是合在一個 segment file。

---

## 3. 讀取與 offset 語意

`SubscribeMessage`（`broker_grpc_sub.go:19-329`）是讀路徑，幾個有趣點：

- **支援多種 offset 起點**（`getRequestPosition:331-379`）：`RESET_TO_EARLIEST`、`RESET_TO_LATEST`、`EXACT_TS_NS`（時間戳起點）、`EXACT_OFFSET`、`RESUME_OR_EARLIEST/LATEST`（如有 consumer group 已存的 offset 就 resume）。這比 Kafka 多了「時間戳起點」這個 first-class 概念——因為 SeaweedMQ 內部本來就是時間切 segment 的。
- **In-flight tracking**（`sub_coordinator.NewInflightMessageTracker`）：類似 RabbitMQ 的 unack window，broker 等 client `ack(key, tsNs)` 後才把訊息從追蹤集合移除。這跟 Kafka 純 offset commit 不同——SeaweedMQ 給的是「per-message ack」語意，更接近 RabbitMQ 的 message-level delivery。
- **Consumer group offset** 寫到 filer：subscribe 結束時 `saveConsumerGroupOffset` 把 last acked offset 存進 filer 一個檔，**不像 Kafka 用一個 internal topic `__consumer_offsets`**。檔案路徑由 `ConsumerGroupOffsetStorage`（`offset/consumer_group_storage.go`）決定。

`offset/manager.go` 的 `PartitionOffsetManager` 設計很乾淨：純記憶體 counter + 2 秒 background checkpoint + `recover()` 啟動時挑 `max(checkpoint, scanHighestOffset)`。這個「checkpoint + scan」雙保險就是給「broker 重啟」用的——broker 是無狀態的，重啟接手 partition 時必須從 filer 恢復下一個 offset，否則會 offset 重複。

---

## 4. Auto split / merge：MQ 版的 elastic partition

讀 `pub_balancer/balance.go:1-73`、`pub_balancer/balance_action_split.go` 與 `pub_balancer/pub_balancer.go`，畫面是這樣：

- **每個 broker 每 5s 向 leader 報 stats**（`broker_connect.go:50-67`，`localTopicManager.CollectStats(5s)`），包含每個 topic-partition 的吞吐、CPU、訊息數。
- **Leader 累積這些 stats** 進 `PubBalancer.Brokers`（一個 concurrent map），跑 `BalancePublishers()` 計算 actions：
  - **Split**：某 partition 流量 > 平均的 X 倍且 partition 數 < broker 數 → 拆成兩個（`BalanceActionSplit{Before, After[2]}`）。
  - **Merge**：相鄰兩個低流量 partition → 合成一個（`BalanceActionMerge`）。
  - **Move**：broker 間不均 → 移動 partition（`BalanceActionMove`）。
- **執行 split 的序列**（`balance_action_split.go:1-43` 的註解很清楚，沒有實際代碼——這個檔案完全是 design doc）：

```
1. 建立 TP11、TP21（兩個新 partition）
2. 關掉 publishers P10（給舊 partition TP10 用的）
3. 關掉 subscribers S10
4. 關掉 partition TP10
5. 啟動 publishers P11、P21
6. 啟動 subscribers S11、S21
```

關鍵在於：**舊 partition 的最後一個 epoch generation（`UnixTimeNs`）會保留在磁碟上**，新 partition 用新的 `UnixTimeNs` 寫到新的目錄。consumer 讀「歷史」會同時掃舊代次跟新代次目錄。

```mermaid
sequenceDiagram
  participant L as Broker Leader
  participant B1 as Broker A
  participant P as Publisher
  participant S as Subscriber

  Note over L: 每5s收集 BrokerStats
  L->>L: BalancePublishers() → BalanceActionSplit{TP10 → TP11,TP21}
  L->>B1: AssignTopicPartitions{TP11, TP21, IsAdd=true}
  L->>B1: AssignTopicPartitions{TP10, IsDraining=true}
  B1->>P: ClosePublishers(TP10)
  B1->>S: CloseSubscribers(TP10)
  B1->>B1: drain LogBuffer of TP10 → final flush
  P->>L: Lookup topic → 拿到 TP11,TP21 賦值
  P->>B1: PublishMessage(TP11) / PublishMessage(TP21)
  S->>L: SubCoordinator 重新分配 partition
  S->>B1: SubscribeMessage(TP11) / SubscribeMessage(TP21)
```

對比業界：

- **Kafka**：partition 數是 topic 創建時定死的（reassignment 工具可改但很重）。流量爆了只能加 partition 數，現有資料分布不會自動 rebalance。
- **Pulsar**：partition 數固定，但有「bundle」概念——namespace 分成 bundle，bundle 動態分配到 broker，部分達到了動態 binding 但 partition key→partition 映射仍固定。
- **Pravega**（README 明寫思路來源）：stream 由 segment 組成，segment 可 split/merge 改變 routing key range，consumer 用「stream cut」抓快照。SeaweedMQ 幾乎是 Pravega 模型的簡化版，差別在於 Pravega 的 segment storage 是 Tier-1 + Tier-2（Bookkeeper + S3），SeaweedMQ 全部塞給自己的 volume server 一層解。

---

## 5. Sub Coordinator：consumer group rebalance

`sub_coordinator/sub_coordinator.go:21-110` + `consumer_group.go` + `market.go:60-80`。**Sub Coordinator 跑在 broker 上**（不是獨立服務），維護每個 topic 的 `ConsumerGroup` map，每個 group 有一個 `Market`（市場機制）負責把 partition 分配給 consumer instance。

Market 的概念很 Pravega-flavored：把 partition 當「商品」、consumer instance 當「買家」，每次 rebalance 嘗試讓買家持有的商品數接近平均。**rebalance trigger 條件**（`market.go:14-30`）：

- 新 consumer 加入
- 既有 consumer 釋放 partition
- 防抖：多次 trigger 在 `inflightAdjustmentTTL` 內合併
- **例外快速通道**：partition 全部都 unassigned 且總 partition 數 ≤ consumer max 數時，立即 rebalance——避免遷移卡住。

對比 Kafka：

- Kafka 的 group coordinator 是 broker 之一（partition leader of `__consumer_offsets`），rebalance 走 JoinGroup→SyncGroup 兩階段協議，所有 consumer stop-the-world 等 assignment。
- SeaweedMQ 的 sub coordinator 純走 `cgi.ResponseChan` 推送 assignment/unassignment，consumer instance 不會停（每個 partition 獨立 reassign）。設計上更接近 Pulsar 的 shared subscription 模式。

但因為 sub coordinator 在 broker 上，當 broker leader 切換時，狀態（market）會丟——`consumer_group.go:111-113` 有 `Shutdown` 但 README 提到的「market should be able to recover the state from the subscriber coordinator」目前在註解（`market.go:42-44`）是 TODO。**這是個未完成的點**——README 開頭也標 `(WIP, not ready)`。

---

## 6. Kafka 介接：把 Kafka wire 翻譯成 SeaweedMQ RPC

`mq/kafka/` 是另一個獨立的 gateway 程序，**不是直接整合進 broker**，而是獨立啟動一個 TCP 9092 listener（`kafka/gateway/server.go:140-204`），對 Kafka client 假裝自己是 Kafka broker。

架構：

```
Kafka Client
   ↓ Kafka wire protocol (TCP 9092)
gateway/server.go → protocol/handler.go (153779 行!)
   ↓ 解 Kafka API requests
integration/seaweedmq_handler.go
   ↓ SeaweedMQ gRPC
Broker → Filer → Volume Server
```

支援的 Kafka API（`kafka/API_VERSION_MATRIX.md`）：

| 類別 | API | 對應 SeaweedMQ |
|---|---|---|
| Core | Produce、Fetch、Metadata、ListOffsets | PublishMessage、SubscribeMessage / FetchMessage、Lookup |
| Consumer Group | FindCoordinator、JoinGroup、SyncGroup、Heartbeat、LeaveGroup、OffsetCommit、OffsetFetch | SubCoordinator + consumer group offset 存 filer |
| Admin | CreateTopics、DeleteTopics、DescribeConfigs | ConfigureTopic, DeleteTopic |
| Cluster | DescribeCluster | Lookup brokers via master |

**沒對到的**：

- **Transactional API（InitProducerId 雖列 v0-v4，但 Produce v3+ 的 transactional semantics 在 SeaweedMQ 沒有 exactly-once）**——SeaweedMQ 沒有 PID/epoch 與 transaction marker 概念。
- **Idempotent producer**：partial，因為 offset 是 broker assign 的，client 重送會給新 offset。
- **Tiered storage / ZooKeeper-mode metadata**：直接走 master，不模擬 ZK。

`integration/broker_client.go` 是 per-Kafka-connection 持有一個 broker gRPC client；`integration/seaweedmq_handler.go` 的 `GetStoredRecords` 用「Kafka-style stateless fetch」呼叫 broker 的 `FetchMessage` RPC（不是 long-running subscribe stream，因為 Kafka client 預期 stateless）。**為了 Kafka 的 stateless fetch 語意，broker 還額外實作了一個 RPC**——這證明「無狀態 broker + stream subscribe」的原生設計與 Kafka 的 stateless poll 不天然契合，得多寫一個 adapter。

---

## 7. Schema 與 Iceberg 連結

`mq/schema/` 處理 topic 的 schema：`schema.go` 定義 `Schema{Namespace, Name, RevisionId, RecordType}`，`RecordType` 是 protobuf message 描述。`to_parquet_schema.go` / `to_parquet_value.go` 把 SeaweedMQ 的 RecordValue 轉成 parquet schema 和 row——**這就是 MQ 跟 Iceberg/analytics 整合的橋**。

`logstore/log_to_parquet.go:35-100`：`CompactTopicPartitions` 是個 background task，把舊的 log segment（時間戳檔案）轉成 parquet 檔，過程：

1. 掃 `partitionDir/` 找 log files（按 timestamp 命名）
2. 用 schema 把 LogEntry → parquet row group
3. 寫成 `partitionDir/{timestamp}.parquet`
4. 留下 `sources` extended attr 紀錄哪些 log 被合進這個 parquet

讀路徑（`logstore/read_parquet_to_log.go` + `merged_read.go`）會同時讀 log + parquet 並 dedup。**這套設計讓「MQ 的歷史訊息」能直接被 Iceberg / Spark / Trino 當 parquet 表查**——SeaweedFS 早早就把自己塞進 OLAP 棧。對應前面 M3 章節提到的 filer query engine（也走 parquet），這裡是同一個故事的另一半。

---

## 8. Agent：thin client proxy

`mq/agent/agent_server.go:22-48`：一個 lightweight proxy server，內部維護 `publishers` / `subscribers` session map，把 gRPC `mq_agent_pb.SeaweedMessagingAgent` 請求轉成內部 `pub_client.TopicPublisher` / `sub_client.TopicSubscriber` 呼叫。

用途推測（沒明說）：給「不想用 gRPC streaming 也不想學 Kafka wire」的 client（如 lambda、shell 腳本）一個 stateless HTTP-ish 介面。`agent_grpc_pub_session.go` 維護 session ID，client 只要傳「給 session N 推這筆」即可。是個 ergonomics layer，不影響核心架構。

---

## 9. 評價：甜點還是包袱？

**甜的地方**：
- **複用 volume server**：訊息資料變 needle，跟圖片混存同一個 storage pool，省了一整套 commit log infra。replication、EC、vacuum 全部白嫖。
- **複用 filer**：topic.conf、checkpoint.offset、consumer group offset、lock manager 全進 filer。一個 quorum 服務多用途。
- **Broker 可隨意伸縮**：因為無狀態，rolling restart 不會丟資料、加機器立刻有效（leader 重新分配 partition）。
- **Auto split/merge**：對 spike traffic 友善，學 Pravega，比 Kafka 的「partition 數定死」優雅。

**苦的地方**：
- **每訊息至少 1 跳 RPC 到 filer，1 跳 HTTP PUT 到 volume**。LogBuffer 攤平了大部分（每秒 flush 一次而非每筆），但相比 Kafka 「page cache + 順序寫」的成本還是顯著高。
- **副本層數重疊**：broker level follower（1+1）+ volume level replication（如 `001` = 2 副本）= 訊息實際被寫 ≥4 份。對追求成本的 use case 應該關掉 broker follower 只靠 volume replication，但會犧牲 broker 切換時的「無丟失」保證。
- **WIP 標籤是真的**：market state 不能 recover、transactional Kafka 沒實作、broker 級 idempotent 不完整。
- **不對等延遲**：寫入 ack 在 LogBuffer.AddToBuffer 就回（毫秒級），但若 broker 1 秒內 crash，未 flush 的訊息會掉——broker follower 是補救手段。對「at-least-once」夠了，對「微秒級可見」差。

**對比一張表**：

| 維度 | Kafka | Pulsar | Pravega | SeaweedMQ |
|---|---|---|---|---|
| Broker 狀態 | 有狀態（持本地 log） | 無狀態（BookKeeper 管 log） | 無狀態（Bookkeeper + Tier-2） | 無狀態（filer + volume） |
| Partition 動態性 | 靜態（手動改） | bundle 動態 | segment auto split/merge | segment auto split/merge |
| Storage 解耦 | 否（broker 本地磁碟） | 是（BookKeeper） | 是（BK + S3） | 是（SeaweedFS volume） |
| Consumer offset | internal topic | broker 內+ZK | controller | filer 檔案 |
| Group rebalance | JoinGroup/SyncGroup STW | per-subscription assign | controller-managed | Market 持續 rebalance |

SeaweedMQ 的定位很清楚：**「我不跟 Kafka 比 throughput tail latency，我提供 Kafka 八成功能、配備 Pravega 的彈性、用一套 SeaweedFS 基礎設施就跑得起來」**。對「主場是物件存儲，順手要個 MQ」的場景非常划算；對「我就要 Kafka 100% 相容、跑大 LinkedIn workload」的場景不划算。

---

## 接續

至此 M1–M6 看完——三個資料平面（volume、EC、tiered backend）、兩個控制平面（master、filer）、三個入口（S3、mount、MQ）。但所有這些都是「靜態」狀態：寫進去就沒事了嗎？不對。Volume 會碎片化（vacuum）、broker 會掛（partition 要遷）、節點會壞（副本要修）、冷資料要轉 EC、熱資料要回 disk……這些「持續維運」的活兒就是 M7 要拆的——admin command、shell topology 操作、background tasks。

---

## 覆蓋率

| 路徑 | 狀態 |
|---|---|
| `mq/README.md` | ✅ 讀完 |
| `mq/metadata_constants.go` | ✅ 讀完 |
| `mq/broker/broker_server.go` | ✅ 讀完 |
| `mq/broker/broker_grpc_pub.go` | ✅ 讀完 |
| `mq/broker/broker_grpc_sub.go` | ✅ 讀完 |
| `mq/broker/broker_grpc_assign.go` | ✅ 讀完 |
| `mq/broker/broker_grpc_balance.go` | ✅ 讀完 |
| `mq/broker/broker_grpc_topic_partition_control.go` | ✅ 讀完 |
| `mq/broker/broker_offset_manager.go` | ✅ 讀完 |
| `mq/broker/broker_topic_partition_read_write.go` | ✅ 讀完 |
| `mq/broker/broker_write.go` | ✅ 讀完 |
| `mq/broker/broker_connect.go` | ✅ 讀完 |
| `mq/broker/broker_topic_conf_read_write.go` | ✅ 部分（前 100 行 cache 邏輯） |
| `mq/broker/broker_log_buffer_offset.go` | ✅ 讀完 |
| `mq/pub_balancer/pub_balancer.go` | ✅ 讀完 |
| `mq/pub_balancer/balance.go` | ✅ 讀完 |
| `mq/pub_balancer/balance_action_split.go` | ✅ 讀完 |
| `mq/pub_balancer/allocate.go` | ✅ 讀完 |
| `mq/sub_coordinator/sub_coordinator.go` | ✅ 讀完 |
| `mq/sub_coordinator/consumer_group.go` | ✅ 讀完 |
| `mq/sub_coordinator/market.go` | ✅ 部分（design doc 註解 + struct） |
| `mq/topic/topic.go` | ✅ 讀完 |
| `mq/topic/partition.go` | ✅ 讀完 |
| `mq/topic/local_partition.go` | ✅ 部分（前 120 行 LogBuffer 核心） |
| `mq/segment/segment_serde.go` | ✅ 讀完（空檔案，僅 package 宣告） |
| `mq/schema/schema.go` | ✅ 讀完 |
| `mq/offset/manager.go` | ✅ 讀完 |
| `mq/offset/filer_storage.go` | ✅ 讀完 |
| `mq/logstore/log_to_parquet.go` | ✅ 部分（前 100 行 compact 流程） |
| `mq/logstore/read_log_from_disk.go` | ✅ 部分（前 80 行 read flow） |
| `mq/kafka/package.go` | ✅ 讀完 |
| `mq/kafka/API_VERSION_MATRIX.md` | ✅ 讀完 |
| `mq/kafka/gateway/server.go` | ✅ 讀完 |
| `mq/kafka/integration/seaweedmq_handler.go` | ✅ 部分（前 80 行 GetStoredRecords） |
| `mq/kafka/integration/broker_client.go` | ✅ 部分（前 60 行） |
| `mq/agent/agent_server.go` | ✅ 讀完 |

**估計覆蓋率**：核心檔案（broker、pub_balancer、sub_coordinator、topic、offset、schema、agent）≥80% 讀完；輔助檔（logstore、kafka 子目錄）≈40% 讀完，足以說明設計意圖；Kafka 的 153K 行 `protocol/handler.go` 沒展開（純 wire 解碼，對架構無增益）。整體 ≥45%，遠超次要模組 30% 門檻。
