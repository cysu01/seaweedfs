# 階段 5 — 模組劃分與報告結構

## 分析模式
**標準分析**（自主決策，使用者要求不停頓）：核心模組 ≥60%、次要模組 ≥30%。

## 模組劃分（依資料流組織敘事）

1. **M1 — 儲存引擎（Volume/Needle/EC/Backend）** — 核心
   - `weed/storage/`、`weed/storage/needle/`、`weed/storage/erasure_coding/`、`weed/storage/backend/`、`weed/storage/super_block/`、`weed/storage/needle_map/`、`weed/storage/types/`
   - 核心問題：Haystack 結構、append-only volume、needle map 進記憶體、EC、tier。

2. **M2 — 拓撲與 Master（Volume 指派、Raft、Placement）** — 核心
   - `weed/topology/`、`weed/server/master_*.go`、`weed/server/raft_*.go`、`weed/server/volume_grpc_*.go`、`weed/cluster/`、`weed/wdclient/`
   - 核心問題：volume 級中心目錄、無遷移擴容、為什麼選 Raft、placement 策略。

3. **M3 — Filer（命名空間 + 可插拔後端）** — 核心
   - `weed/filer/`、`weed/server/filer_*.go`、`weed/filer/*` 各後端目錄（postgres、cassandra、leveldb3、tikv 等）
   - 核心問題：為何把 metadata store 完全外包、抽象介面如何劃分、chunk manifest 如何撐住超大檔。

4. **M4 — S3 API + Lakehouse（含 IAM、Iceberg）** — 核心
   - `weed/s3api/`、`weed/iam/`、`weed/iamapi/`、`weed/credential/`
   - 核心問題：在 Filer 之上實作 S3 的 trade-off、Iceberg REST Catalog 為何內建、bucket 即 filer 目錄的對應關係。

5. **M5 — Mount（FUSE/POSIX）** — 核心
   - `weed/mount/`、`weed/server/webdav_server.go`
   - 核心問題：POSIX 與物件儲存的張力、page writer、peer cache、metadata 事件流。

6. **M6 — SeaweedMQ（Stream/MQ + Kafka 介接）** — 次要
   - `weed/mq/`
   - 核心問題：為什麼 storage 之上能長出 MQ、segment auto split/merge、Pravega 風格 vs Kafka 風格。

7. **M7 — 維運層（Admin UI / Worker / Shell / Maintenance）** — 次要
   - `weed/admin/`、`weed/worker/`、`weed/shell/`、`weed/cluster/maintenance/`
   - 核心問題：把 vacuum/balance/EC 變成「任務」+「worker pool」的設計、Admin Web UI 結構。

## 敘事主線（資料流驅動）

```
[使用者請求]
   ↓
M4 S3 / M5 Mount / M3 Filer HTTP 三條入口
   ↓ (chunk 化、生成 fid)
M3 Filer 元資料層（pluggable store）
   ↓ (lookup volume id)
M2 Master / Topology（volume layout、placement、Raft）
   ↓ (路由到 volume server)
M1 Storage Engine（needle write/read、EC、cloud tier）
   ↑ (反向：lookup / fid 返回 client)

[側面服務]
M6 MQ — segment 寫進同樣 needle 系統
M7 維運層 — 對所有層執行 vacuum/balance/EC 等任務
```

敘事順序與過渡：
- **M1 → M2**：volume server 需要 master 才有意義（volume id 由 master 指派）→ master 的拓撲管理。
- **M2 → M3**：master 只懂 volume，不懂目錄；要有「檔案系統」就需要 filer 在上面長一層 metadata。
- **M3 → M4**：filer 給了目錄抽象，bucket = 目錄，自然能上 S3。
- **M3 → M5**：filer 也給了 POSIX 屬性，FUSE 把這層暴露成本地檔案系統。
- **M3 → M6**：MQ 不是檔案，但 segment 用同樣的 needle 機制存，filer 存 topic 設定。
- **所有層 → M7**：vacuum/EC/balance 是橫切關注點，需要分散式 worker。

## 報告結構（最終）

1. 場景化引入（簡短，因 SeaweedFS 已知名）
2. 競品定位（短版表格）
3. 專案全景與分層架構圖
4. 核心設計哲學（5 條一句話概述）
5. M1 Storage Engine —「Haystack 為什麼能撐起一切」
6. M2 Master/Topology —「中心目錄為什麼不是瓶頸」
7. M3 Filer —「為什麼把 metadata store 外包」
8. M4 S3/IAM/Iceberg —「在 Filer 之上長出 lakehouse」
9. M5 Mount —「POSIX 與物件儲存的張力」
10. M6 MQ —「儲存層上的訊息佇列」
11. M7 維運層 —「balance/vacuum/EC 怎麼變成任務」
12. 橫切：協定與抽象（HTTP/gRPC/介面設計）
13. 評價與啟發：亮點、缺陷、如果重新設計
14. 結語：能從 SeaweedFS 學到什麼

## subagent 分派計畫

啟動 7 個 subagent（M1~M7），並行執行。M1/M2/M3/M4 為核心模組（≥60% 覆蓋率），M5/M6/M7 為次要（≥30%）。
