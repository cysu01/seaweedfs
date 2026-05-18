# SeaweedFS — 階段 3 調研筆記

## 專案解決的核心問題

SeaweedFS 起源於「Facebook Haystack」論文（2010），目標非常具體：**在單一儲存層內，同時做到「能裝下幾十億個小檔」、「讀檔只要一次磁碟 seek」、且每個檔案的中繼資料額外開銷低於 40 bytes**。

三個典型痛點場景：

1. **小檔海**（圖片、頭像、縮圖、聊天附件）。HDFS 為每個檔案在 NameNode 維持 ~150 bytes，億級檔案就吃掉 GB 級 heap，且每次讀檔還要 NameNode + DataNode 兩次往返。Ceph 透過 CRUSH 演算法避開中心索引，但任何拓撲變動都會觸發 PG 重平衡，營運成本高。
2. **冷/熱混合 + 上雲**。本地集群塞滿後，必須能無痛把舊資料 offload 到 S3/GCS/Azure，且仍維持 O(1) 讀取，不能每次都付 S3 API 費用。
3. **同時想要 S3、POSIX、HDFS、WebDAV、MQ 一站式**。多數開源儲存只專注其中一條接入面，導致一個團隊要拼湊 MinIO + JuiceFS + Kafka，運維複雜。

## 競品 / 同類專案對比

| 系統 | 中繼資料策略 | 小檔效率 | 拓撲變動成本 | POSIX | S3 | MQ |
|------|------------|--------|------------|-------|-----|----|
| **SeaweedFS** | volume 級中心目錄 + needle map 進記憶體 | 16B/檔 + O(1) seek | 新增節點零遷移 | FUSE | ✅ | ✅(SeaweedMQ) |
| HDFS | NameNode 全域記憶體 inode | 差（150B/檔） | 平滑 | ✗ | ✗ | ✗ |
| Ceph | CRUSH 演算法 + MDS | 中 | 高（PG 再平衡） | CephFS | RGW | ✗ |
| MinIO | 每檔一份 meta file | 差（每檔額外 stat 開銷） | 中 | ✗ | ✅ | ✗ |
| GlusterFS | 雜湊到 brick | 中 | 中 | FUSE/NFS | 弱 | ✗ |
| MooseFS | Master 全 in-memory | 差 | 中 | FUSE | ✗ | ✗ |
| JuiceFS | metadata 外接 KV（Redis 等） | 中 | 平滑 | FUSE | ✗ | ✗ |

關鍵差異化：
- **volume id 是靜態指派**：拿到 fid 即知 volume id，volume id → server 對應表幾乎不變，可被客戶端快取，所以新增/移除節點不會觸發資料遷移。Ceph 的痛點正在這裡——CRUSH 把 placement 變成函式，topology 一變、placement 函式輸出也變。
- **Filer 後端可插拔到 25+ 種 DB**：Cassandra、TiKV、Redis、Postgres、CockroachDB、Etcd、YDB ⋯⋯，相當於「borrow 業界經過驗證的 KV/SQL 引擎，避免自己做 NameNode HA」。
- **同一個二進位 `weed`**：一個檔案，跑 master/volume/filer/s3/mount/mq/admin。極簡部署，類似 Caddy/Minio 的「single binary」哲學。

## 為什麼需要單獨做這個專案？不能拼裝既有方案嗎？

- **Ceph + 自己加快取**：Ceph 的對小檔不友善是架構性，不是調參能解。CRUSH 對小檔的元資料開銷無法降到 16 bytes。
- **MinIO + JuiceFS**：可以做到 S3 + POSIX，但 MinIO 是「一個檔案一個 inode」風格，海量小檔吃 stat()；JuiceFS 依賴外部 KV，多了一層運維。SeaweedFS 把 blob 層做極致，再向上長出 Filer/S3/FUSE/MQ。
- **HDFS + Hbase**：能跑批，但 latency 高、不適合線上小檔 serving。

獨特價值主張：**「用 Haystack-style append-only blob 做地基，加上可插拔 metadata store 做樓層，同時保留 O(1) 讀取」**。

## 專案背後的組織動機

SeaweedFS 主作者是 Chris Lu（chrislusf），長期由社群 + Patreon 贊助維持。沒有像 Ceph(Red Hat)、HDFS(Hadoop) 那種大廠背書，因此設計上極度強調「簡單到一個人能維護」。這個約束反過來塑造了它的架構美學——**寧可向後對接成熟 KV，也不自己做分散式中繼資料**。

## 設計風格訊號

- `weed` 子命令模式：master / volume / filer / s3 / mount / mq.broker / admin / worker / shell。
- 一切都是 HTTP（含 needle 讀寫），方便 curl / nginx 直接代理。
- gRPC 用於 server-to-server，HTTP 用於 client-server。
- Haystack 風格的 append-only volume 檔（32GB 上限），加 idx 檔做 needle offset 索引。
- EC（10+4）用於暖資料，與 Facebook f4 paper 設計一致。
- 雲端 tier（rclone / s3_backend）把舊 volume 整顆上傳。
- 近期新增：Iceberg REST Catalog 內建（讓 SeaweedFS 同時是 lakehouse）。
- WIP：Rust 重寫 Volume Server（見 VOLUME_SERVER_RUST_PLAN.md），暗示作者覺得 Go GC + needle map 記憶體開銷已到瓶頸。

## 程式碼規模分布

| 模組 | 有效行數（非測試/非 pb） | 角色 |
|------|--------------------|-----|
| weed/s3api | 61,316 | S3 相容層、Iceberg、IAM 介接、生命週期 |
| weed/admin | 46,175 | Admin UI + 維護任務排程 |
| weed/mq | 37,652 | SeaweedMQ broker + Kafka 介接 |
| weed/shell | 25,464 | 互動式 admin shell（balance/fix/scrub） |
| weed/server | 22,673 | master/volume/filer 三類 server handler |
| weed/worker | 20,278 | 維護任務 worker（balance/EC/vacuum） |
| weed/filer | 20,108 | filer 核心邏輯 + 23 種後端 |
| weed/storage | 15,939 | needle/EC/volume 儲存引擎 |
| weed/command | 15,225 | CLI 進入點（每個 subcommand 一檔） |
| weed/mount | 13,310 | FUSE/POSIX 客戶端 |
| weed/query | 12,034 | Parquet/SQL 查詢層（lakehouse） |
| weed/iam | 11,495 | 標準 IAM/STS/OIDC/LDAP |
| weed/topology | 5,082 | DC/Rack/Node/Volume layout |

總計 ~353K 行非測試 Go 程式碼。

## 分析策略

- 鎖定「Haystack 為何適合小檔」、「無中心 placement vs CRUSH 對比」、「Filer 可插拔的取捨」、「S3/Mount/MQ 為何能寄生在同一個 blob 層」這四條主線。
- 不展開所有 23 種 filer 後端，只挑一個 SQL（postgres）+ 一個 KV（leveldb3）+ 一個分散式（cassandra/TiKV）說明抽象介面。
- 不展開所有 IAM provider，只描述介面層和 S3 認證鏈。
- 重點在於展示「血管圖」：請求如何從 S3/Filer/Mount/MQ 任一入口流到底層 needle / EC shard。
