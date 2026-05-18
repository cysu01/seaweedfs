# 階段 8 — 跨模組洞察（融合前草稿）

## 五條貫穿全域的設計哲學

1. **「中心目錄級別決定可擴展性」**——SeaweedFS 把中心化降到 volume 級而非 file 級，從而既享有中心目錄的簡單性，又避開了 NameNode 式的記憶體爆炸。這是與 HDFS 的根本分野。

2. **「能借就借，不重新造輪子」**——Filer 元資料外包到 25+ 種已驗證的 KV/SQL；Raft 用 hashicorp/raft；FUSE 用 hanwen/go-fuse；rclone 做雲端 backend。寧可介面碎裂（每後端 list 語意微差），不自己做分散式 metadata 引擎。這個哲學與作者單人維護專案的約束強耦合。

3. **「Append-only + Vacuum 是核心節奏」**——needle 寫只追加（拿到 32GB 上限的 volume 滿了就停）、刪除靠 vacuum 重寫整顆 volume。同樣的節奏也出現在 EC（暖資料一次性編碼）、cloud tier（整顆 volume 上傳）、MQ（segment 滿了就切）。整個專案的時間軸是「先寫，再回收」。

4. **「同一個 weed 二進位，子命令式多角色」**——一檔多用法（master/volume/filer/s3/mount/mq/admin/worker/shell）。部署簡單，但內部模組之間靠匯入耦合，編譯時間長、單元測試很重。

5. **「協議多層共存，但底層只有一條 needle 路徑」**——S3/POSIX/HDFS/WebDAV/MQ 是橫向擴展的「協議轉接器」，最終都走 filer chunk → volume server needle。新增協議的邊際成本低。

## 與業界對比的橫切視角

| 維度 | SeaweedFS | Ceph | HDFS | MinIO | JuiceFS |
|------|-----------|------|------|--------|---------|
| 中繼資料定位粒度 | volume | object（CRUSH） | file（NameNode） | file（per-file meta） | file（外接 KV） |
| 拓撲變動代價 | 零遷移 | PG 再平衡 | 平滑 | 中 | 低 |
| 小檔 overhead | 16-40B | 較高 | 150B+ | 較高 | 中 |
| 自寫 metadata 引擎? | ✗（外包） | ✓ | ✓ | ✗ | ✗ |
| 多協議? | S3+POSIX+HDFS+WebDAV+MQ | S3+POSIX | HDFS | S3 | POSIX+S3 |
| 部署複雜度 | 一個二進位 | 多 daemon | 多角色 | 一個二進位 | 兩個元件 |
| 維護人數規模 | 1 主要 + 社群 | 大公司 | Apache | 中型公司 | 中型公司 |

## 真實亮點

- **volume id 靜態指派**：這是降低中心目錄壓力的工程巧計。寫入時 master 才介入挑 volume，讀取時 client 直接走 cache → volume server。
- **filer event stream**：用 streaming gRPC + log buffer 把 metadata 變動廣播給所有 mount/sync client。FUSE 的 meta cache 一致性靠它撐起。
- **無狀態 broker**：MQ broker 不持久化，狀態全外送到 filer/volume。崩潰即重啟，無需 Raft。
- **shell + admin 雙軌**：admin 是 UI/HTTP/排程，shell 是 CLI/REPL escape hatch。對營運場景很實用。
- **同時做 lakehouse**：Iceberg REST Catalog 內建是近期亮點，小團隊不用再養 Hive Metastore / Glue。

## 真實缺陷

- **Filer 後端的延遲就是 filer 的延遲**：選 Postgres 你拿到 Postgres 的 p99，選 Redis 你拿到 Redis 的耐久性。沒有銀彈。
- **後端 list 語意微差**：cassandra 對 prefix list 不友善、redis 沒有真目錄結構、SQL 需要 index 設計。生產上每換一種後端都要重做壓測。
- **單二進位的代價**：編譯出來幾百 MB，每個角色其實只用了 10-30% 的依賴。Rust 重寫 volume server 的計畫（VOLUME_SERVER_RUST_PLAN.md）就是想拆細。
- **MQ 還是 WIP**：README 自己標 `(WIP, not ready)`，生產上不建議當 Kafka 替代品。
- **S3 行為的對齊**：跟 AWS S3 不是 100% 等效，特別是 bucket policy 與 ACL 上有缺口（policy_engine 自己實作的）。
- **缺乏多租戶硬隔離**：collection 提供軟隔離，但 volume server 內共用，IO 干擾無防護。
- **沒有強一致 read-after-write 跨 client**：metadata event 是非同步廣播，剛寫的東西在另一個 client 可能要 100ms 後才看到。

## 「如果讓你重新設計」

1. **把 filer event stream 換成 CDC 標準格式**（如 Debezium）：現在 SubscribeMetadata 是專有 gRPC，介接其他系統（Flink/CDC pipeline）要寫 adapter。如果 filer 直接 emit Debezium-compatible 事件，整合面立刻變廣。

2. **needle map 換成 hybrid（hot in-memory + cold on-disk）**：目前 in-memory map 隨需要切到 leveldb，但切換是粒度問題。如果做 ARC/LRU 風格的 hybrid，記憶體壓力會更平滑。

3. **拆 weed 二進位**：master/volume 是核心；filer/s3/mq/mount 應該是獨立 binary。一方面利於 supply chain（一個 CVE 只影響一個元件），另一方面利於 Rust/其他語言重寫某些角色（Rust volume 計畫已暗示）。

4. **broker 的訊息持久化路徑做專屬 fast path**：MQ 寫入經 filer 一跳已知是包袱；可以為 MQ 增加「直接到 volume server」的旁路。Pulsar BookKeeper 就是這條設計。

5. **抽象出 placement policy 為策略**：目前 placement 寫死在 volume_layout 與 volume_growth。如果做成 policy interface，能允許「平台級」客製化（如 cost-aware placement）。

## 讀者能學到的東西

- **何時選「靜態指派」vs「演算法指派」**：流量穩定、要簡單，選靜態；要無中心，選演算法。SeaweedFS 是前者的工程教科書。
- **如何把「協議轉接器」變成新功能的最低成本入口**：核心就一條 needle 路徑，所有協議都是上層 facade。
- **何時把核心元件外包**：當你不是大廠、人手有限、又有成熟方案時，外包永遠是對的。
- **append-only + 後台 compaction 的時間軸感**：理解為什麼 LSM-Tree、Kafka、Haystack 都是同個範式。
- **單二進位的甜蜜陷阱**：對使用者甜，對開發者慢慢變苦。
