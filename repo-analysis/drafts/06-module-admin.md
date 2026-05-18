# M7 — 維運層：Admin Server / Worker Pool / Shell / Maintenance Tasks

## 引子

走完 M1–M6，你已經看清 SeaweedFS 從 needle 到 Master、Filer、S3/POSIX/MQ 的所有入口。但檔案系統不是「寫完讀完就沒事了」的生意。Append-only 帶來的死位元組要 vacuum；磁碟越用越偏要 balance；冷資料該轉 EC 換更高的儲存效率；副本掉了一份要補回來；機架退役要 evacuate。這些動作的共同特徵是：**橫切多個 volume server、跑得久、會失敗、要可重試、有時得協調鎖**。它們是檔案系統的「家政」，傳統做法是搞一個 mgr daemon（Ceph）或 controller（GFS）一手包辦——但這些任務跟線上請求路徑是兩個完全不同的擾動模型，混在一起會互相拖後腿。

SeaweedFS 的選擇是 **把家政動作建模成「任務」，由獨立的 admin server 負責偵測與排程、由可橫向擴展的 worker pool 負責執行，並再保留一條 shell CLI 作為人類直接干預的逃生口**。這一章把這層拆給你看，最後收束整個專案的維運觀念。

---

## 1. 三個 process、三條路徑

維運層由三個獨立 binary 構成，職責分得很開：

| 元件 | 啟動方式 | 角色 |
|------|---------|------|
| **Admin server** | `weed admin` | HTTP dashboard（gorilla/mux）+ maintenance scanner + task queue + worker gRPC server |
| **Worker** | `weed worker -admin=<host:port>` | 連到 admin 註冊能力、領任務、執行、回報進度 |
| **Shell** | `weed shell` | 互動式 REPL，直接打 master / volume server gRPC，**不經 admin** |

`weed/admin/dash/admin_server.go:82-117` 把所有狀態裝在一個 `AdminServer` struct 裡：cache 過的 topology、credential manager、`maintenance.MaintenanceManager`、`plugin.Plugin`、`WorkerGrpcServer`。它本身不存 metadata（filer 才存），只是一個「**有狀態快取 + 排程器**」前端。HTTP 路由由 `admin/handlers/admin_handlers.go:62-150` 用 gorilla/mux 註冊——dashboard、object-store、cluster、storage、mq、plugin 各自一組 subrouter，view 走 `view/app/` 的 Templ 生成的 Go template。

---

## 2. Maintenance：把家政動作模型化

`weed/admin/maintenance/` 是整個排程系統的核心。它的資料模型放在 `maintenance_types.go:42-78`：

```go
type MaintenanceTask struct {
    ID         string
    Type       MaintenanceTaskType   // vacuum / erasure_coding / balance / replication / ec_balance / s3_lifecycle
    Priority   MaintenanceTaskPriority
    Status     MaintenanceTaskStatus // pending → assigned → in_progress → completed/failed/cancelled
    VolumeID   uint32
    Server     string
    TypedParams *worker_pb.TaskParams   // 強型別 protobuf 參數
    Reason     string
    AssignmentHistory []*TaskAssignmentRecord  // 歷史每次指派
    Progress   float64                          // 0–100
    RetryCount, MaxRetries int
    ...
}
```

注意三個設計：

1. **狀態機固定六態**（`maintenance_types.go:33-40`），轉移單向，所有歷史指派紀錄保留下來——這給 UI 上的 task detail view 提供原料，**也順便就是 audit log**。
2. **參數走 protobuf 強型別**（`worker_pb.TaskParams` 是 `oneof`，每個任務型別有自己的 sub-message：`VacuumParams`、`BalanceParams`、`ECParams`…）。比起拿 `map[string]string` 對付一切，這逼著 task author 在 proto schema 裡先把參數寫清楚，工人端可以直接 unmarshal。
3. **去重內建**（`maintenance_queue.go:184-214`）：同一 volume 在任意時刻最多只有一個 active task；同一 (type, volume, server) 三元組不允許重複；每種 type 的活躍上限是 `MaxTasksPerType = 100`。Scanner 跑出來再多偵測結果，AddTask 默默吃掉重複。

### 任務怎麼產生？三條來源

```
                                    ┌─────────────────────────────────┐
                                    │     MaintenanceTask Queue       │
                                    │   (pendingTasks, sorted by      │
                                    │    Priority desc, ScheduledAt)  │
                                    └─────────────────────────────────┘
                                              ▲
            ┌─────────────────────────────────┼─────────────────────────────────┐
            │                                 │                                 │
   ① Scanner (自動偵測)              ② Admin Dashboard UI            ③ Plugin (新協議, M7末)
   MaintenanceScanner.ScanFor-       使用者按按鈕送 task              external workers 透過
   MaintenanceTasks() 每 N 秒        (e.g. 手動觸發 EC encode)         RunDetectionRequest 回傳
   詢問 master 拿 topology，         經 HTTP API → AddTask             DetectionProposals
   交給每個註冊的 detector
   (vacuum/ec/balance 的
    detection.go:Detection)
```

來源 ① 在 `maintenance_scanner.go:34-68`：scanner 每輪向 master 要 `VolumeListRequest`，把全 cluster 的 `(volume_id, server, disk_id, size, deleted_bytes, modified_at, replica_count, ...)` 攤平成 `VolumeHealthMetrics`，再丟給 `integration.ScanWithTaskDetectors` 跑所有註冊的偵測器。每個偵測器（如 `worker/tasks/vacuum/detection.go:15`）按自己的閾值決定要不要產生 task。Vacuum 用 `GarbageRatio >= GarbageThreshold && Age >= MinVolumeAge`；balance 看 server-level fullness 偏離；EC 看 fullness + quietFor 時間。

> **設計觀察**：偵測邏輯與執行邏輯都封裝在 worker 那一側（`weed/worker/tasks/{vacuum,balance,erasure_coding}/`），admin 透過註冊機制（`tasks.GetGlobalTypesRegistry()`）載入。這讓「新增一種維運任務」只需要在 `worker/tasks/` 加一個新 package、實作 `Detection()` 和 `Execute()` 兩個函式、auto-register，admin 端不必改。但代價是 admin binary 必須 import 所有 worker task packages 才能跑 detection——admin 與 worker 沒做到完全解耦，仍然共享 Go binary。後面 `admin/plugin/DESIGN.md` 提出的 gRPC-based plugin 系統就是要解這個耦合（讓 detector 也跑在 worker 那邊，admin 純粹做排程）。

---

## 3. Worker Pool：為什麼把執行拆出去？

`weed/worker/worker.go` 是工人本體：950 行的 actor，所有狀態變更走一個 `cmds chan workerCommand` 串行化（`worker.go:203-294` 的 `managerLoop`）。它的生命週期是四條 goroutine：

```
                ┌────────────────────────────────────────────┐
                │              Worker process                │
                │                                            │
                │  managerLoop (actor, serialize all state)  │
                │     ↑                                      │
                │     │                                      │
                │  ┌──┴───────────┐  ┌────────────────┐      │
                │  │heartbeatLoop │  │taskRequestLoop │      │
                │  │ 每 N 秒上報   │  │ 空閒時拉一個   │      │
                │  └──┬───────────┘  └────────┬───────┘      │
                │     │                       │              │
                │     │                       ▼              │
                │     │             go executeTask(task)     │
                │     │             ↑                        │
                │     │   factory.Create(task.Type).Execute  │
                │     │   (進度條 0→100, log → admin)        │
                │     ▼                                      │
                │  GrpcAdminClient (bidi stream to admin)    │
                └────────────────────────────────────────────┘
                                ▲
                                │ gRPC: worker_pb.WorkerService
                                ▼
                ┌────────────────────────────────────────────┐
                │  Admin server: WorkerGrpcServer            │
                │  (admin/dash/worker_grpc_server.go)        │
                └────────────────────────────────────────────┘
```

關鍵抽象在 `worker.go:77-87` 的 `AdminClient` interface：`RequestTask`、`UpdateTaskProgress`、`CompleteTask`、`SendHeartbeat`。Worker 不認識「admin server 是個 Go 程式」這件事——只要對端有實作這個 interface 就行。實際的線路是 `weed/worker/client.go` 的 `GrpcAdminClient`：跟 admin 開一條 **bidirectional streaming gRPC**，admin 主動派 task 跟 cancel、worker 回 heartbeat 跟 progress，這條 stream 斷了會無限指數退避重連（`client.go:97-113`）。每個 worker 還會在工作目錄留一個 `worker.id` 檔讓重啟後身分不變（`worker.go:90-158`）。

**為什麼不讓 master 自己做維運？** 三個原因：

1. **隔離**：vacuum 一顆 32GB volume 要 10 分鐘起跳，期間滿載讀寫整顆 disk；EC encode 要拉 10 份 shard 跨網路；balance 一根 volume 要在兩台機器間搬 GB 級資料。這些動作對 master（要保持 raft 心跳、處理 leader election）絕對是噪音。
2. **橫向擴展**：你想跑更多 task，加 worker process 就行。Worker 之間無狀態，admin 是唯一 coordinator，協調點集中在 task queue 的 dedup 邏輯。
3. **權限分層**：worker 只需要 gRPC 連 admin + 連 volume servers，**不需要 raft 投票權**。如果未來想跑非 Go 寫的 worker（plugin design doc 已經在準備），這個邊界更清楚。

> **對比 Hadoop YARN**：NodeManager + ResourceManager 是同樣的 split——RM 排程、NM 執行，scheduler 用 capacity / fair 策略派 container。SeaweedFS 的 worker pool 更輕：沒有 container 隔離、沒有 capacity policy、沒有跨 worker 的 fairness。是一個簡化版的 YARN，但對「家政」這個有限的 workload 來說剛好夠用。**對比 Ceph mgr**：Ceph 把 balancer、scrubber、PG autoscaler 全塞進一個 mgr daemon 跑成 Python module。SeaweedFS 的 worker pool 把這些拆成獨立 process。維運上 mgr 模式更省機器但 mgr 一掛全停；worker pool 模式更貴但任一 worker 死了不影響其他 task。

---

## 4. 任務執行的循環

```mermaid
sequenceDiagram
    participant S as Scanner (admin)
    participant Q as TaskQueue (admin)
    participant W as Worker
    participant V as VolumeServer

    loop 每 ScanIntervalSeconds
        S->>Q: ScanForMaintenanceTasks()<br/>產生 TaskDetectionResult[]
        Q->>Q: dedup / dispatch by Priority
    end

    loop 工人空閒
        W->>Q: RequestTask(workerID, capabilities)
        Q-->>W: MaintenanceTask (TypedParams)
        Q->>Q: status = assigned
    end

    W->>W: factory.Create(task.Type)<br/>go executeTask()
    W->>Q: UpdateTaskProgress(0.0)
    Q->>Q: status = in_progress

    W->>V: gRPC: VacuumVolumeCheck / Compact / Commit<br/>(Balance 則是 VolumeCopy + VolumeMount/Unmount)
    V-->>W: stream progress

    loop 每階段
        W->>Q: UpdateTaskProgress(p)
    end

    alt 成功
        W->>Q: CompleteTask(taskID, success=true)
        Q->>Q: status = completed, persist log
    else 失敗 & RetryCount < MaxRetries
        W->>Q: CompleteTask(taskID, success=false, err)
        Q->>Q: status = failed, retry 排隊
    end
```

以 vacuum 為例（`worker/tasks/vacuum/vacuum_task.go:43-104`）：worker 拿到 task 後做三段——`VacuumVolumeCheck` 確認 garbage ratio 仍超標、`VacuumVolumeCompact`（streaming RPC，每 chunk 回 progress）、`VacuumVolumeCommit` + `VacuumVolumeCleanup`。每步都 `ReportProgress(p)` 把 0→10→50→90→100 推回 admin，admin 寫入 task 的 `Progress` 欄位、UI 即時刷新。Timeout 動態按 volume size 算（`vacuumTimeout` per-GB scaling）——一顆 32GB 的 compact 比一顆 1GB 多 32 倍時間預算。

Balance task（`balance_task.go:43-100`）邏輯不同但結構一樣：標 readonly → VolumeCopy 到目標 → mount 目標 + unmount 源 → cleanup。重要的是 `defer` 裡有 **rollback**：若中間任一步失敗，把源 volume 重新標 writable，**不能讓使用者的 volume 永遠卡在 readonly**。這種「失敗回退」的細節是把家政動作從 shell script 升級成 task 模型才有條件做的——shell 跑 `volume.balance -apply` 一旦 SSH 斷線，readonly 標就回不來了。

---

## 5. Shell：人類的逃生口

`weed/shell/` 裡 124 個 `command_*.go` 檔，每個實作一個 `command` interface（`shell/command.go`，只有 4 個 method：`Name`、`Help`、`Do`、`HasTag`）。所有命令在 `init()` 註冊到全域 `Commands` slice，REPL 啟動時排序、tab 補齊都從這份 slice 來。

代表性命令清單（涵蓋全模組）：

| 命令家族 | 範例 | 對應 M 章 |
|---------|------|----------|
| `cluster.*` | `cluster.check`, `cluster.ps`, `cluster.raft.leader.transfer` | M2 |
| `volume.*` | `volume.balance`, `volume.vacuum`, `volume.fix.replication`, `volume.fsck`, `volume.move`, `volume.check.disk`, `volume.server.evacuate`, `volume.tier.upload/download/move` | M1, M2 |
| `ec.*` | `ec.encode`, `ec.decode`, `ec.balance`, `ec.rebuild`, `ec.scrub` | M1 (EC) |
| `collection.*` | `collection.list`, `collection.delete` | M2 |
| `fs.*` | `fs.cat`, `fs.ls`, `fs.tree`, `fs.meta.cat/save/load/notify`, `fs.verify`, `fs.merge.volumes`, `fs.log` | M3 |
| `mq.*` | `mq.balance`, `mq.topic.compact/configure/desc/truncate/list` | M6 |
| `remote.*` | `remote.mount`, `remote.cache`, `remote.uncache`, `remote.meta.sync` | M3 / cloud tier |
| `s3.*` | `s3.bucket.create/quota/lock`, `s3.user.create`, `s3.circuitbreaker`, `s3.clean.uploads` | M4 |
| `s3tables.*` | `s3tables.bucket/namespace/table/tag` | M4 / Iceberg |
| `lock` / `unlock` | 取得 / 釋放 cluster-wide 維運鎖 | 全域 |

`command_volume_vacuum.go` 是最薄的代表：解析 `-garbageThreshold`、`-volumeId`、`-collection`，然後直接 `commandEnv.MasterClient.WithClient(...).VacuumVolume(ctx, req)`。**完全不經 admin server，shell 直連 master**。`command_ec_encode.go` 更重，會自己跑 EC encode 的 planning 邏輯（選 source volume、算 shard placement、調 rebalance），而那些邏輯被 `worker/tasks/erasure_coding/` 重新封裝成 detector + task。Shell 是 **直接呼叫底層 RPC、單次執行、沒有 retry、沒有 progress UI**；admin 是 **持續偵測、排程、retry、可監控**。

**所以 admin + shell 是雙軌制嗎？** 是，但不是冗餘，而是 **互補**：

- shell 是 **歷史核心**，最早的 SeaweedFS 維運就是 shell。今天它仍是 SRE 排查問題時的首選——`volume.list`、`cluster.check`、`fs.meta.cat` 這些診斷命令在 admin GUI 不見得有對應頁面。
- admin 是 **新層**，把「應該自動做的」（vacuum / balance / EC）從人類手按變成排程器跑。但你仍然需要 shell 來：(a) 強制觸發一次性動作；(b) 跑 cron script（看 `cluster/maintenance/maintenance_config.go` 的 `DefaultMasterMaintenanceScripts`，那是一段 shell-style 的 `ec.encode ... volume.balance ... volume.fix.replication ...` 連續命令，給 master 自己嵌入跑）；(c) 在 admin server 自己掛掉時還能維運。

雙軌的代價是 **同一段邏輯被寫兩遍**。`command_volume_balance.go` 跟 `worker/tasks/balance/balance_task.go` 都會 mark readonly、call VolumeCopy、做 cleanup——只是前者是同步迴圈、後者是有狀態機跟 progress report 的版本。這份耦合是 SeaweedFS 維運層最明顯的技術債：如果未來要消除，比較合理的路徑是讓 shell 命令在 admin server 在線時都 forward 到 admin queue，不在線時才退化成直連 master，但目前還沒走到那一步。

---

## 6. Plugin 系統：擴展給非 Go worker

`weed/admin/plugin/DESIGN.md` 與 `weed/admin/plugin/plugin.go` 是另一套**平行的** task 系統，跟 `maintenance/` 並存而非替代。它解決一個 maintenance 系統的硬限制：**所有 task 必須是 Go 寫的、必須跟 admin/worker 同一個 binary import**。Plugin 系統把這個邊界打開：

- 通訊：`weed/pb/plugin.proto` 定義 `PluginControlService.WorkerStream`，worker initiative 連 admin（NAT-friendly）。
- 註冊：Worker 連上後送 `WorkerHello` 宣告自己 `can_detect` / `can_execute` 哪些 job type。
- Schema：Admin 跟 worker 要 `ConfigSchemaResponse`（含 UI form schema），dashboard 動態渲染配置頁——**完全宣告式**，admin 不必預先知道 worker 支援什麼。
- 角色拆分：同一個 job type 可以有 detector worker 跟 executor worker 兩種角色，admin 用 `DetectorScheduler` 選一個 detector 跑偵測、用 `JobDispatcher` 把產生的 job 派給 executor。

這就是 `admin/plugin/scheduler_lane.go` 出現 `LaneLifecycle` 之類獨立排程通道的原因：S3 lifecycle 這種跨檔案系統的 job 不該擠在 default lane 跟 volume 維運搶 admin lock。Plugin 系統目前主要載體是 `worker/tasks/iceberg/` 跟 `worker/tasks/s3_lifecycle/`——這些 task 比起 vacuum/balance 更接近「應用層業務邏輯」，把它們從 maintenance 系統挪到 plugin 系統，等於是預備一個讓第三方寫 worker 的擴展點。

---

## 7. 收束：把人會做的事拆成任務，給 worker pool

回到引子的問題：**append-only 的垃圾怎麼回收、EC 什麼時候做、多盤多節點怎麼 balance？** SeaweedFS 的答案是：

> **把所有橫切、長跑、需要協調的維運動作建模成 task；admin server 負責偵測與排程；worker pool 負責執行；shell 保留為直接干預的逃生口；plugin 系統留下擴展給未來。**

這個觀念貫穿整個專案。Master 不知道誰需要 vacuum（M2），它只回答「目前 volume 有多少 garbage」；vacuum scanner（M7）把這個資訊變成 task，worker（M7）拿著 task 去 volume server 跑 RPC（M1）。EC encode 同樣——shell 命令是給人按的、scanner 偵測是給排程的、worker task 是給執行的、erasure_coding storage layer（M1）是給最終把 shard 寫到磁碟的。一條維運動作從 metric 偵測到磁碟落地，分裂成四個不同層級各自負責的步驟。

這套設計的優點是 **可觀測**（每個 task 有 ID、有 progress、有 log）、**可演化**（新增 task 型別只要加一個 `worker/tasks/` 子 package）、**可隔離**（worker 死了不影響線上請求）。缺點是 **shell 跟 admin 邏輯重複**、**maintenance 跟 plugin 兩套並存**、**所有 task type 仍然要 import 進 admin binary**（雖然 plugin 系統正在解這個）。對一個還在演化的開源專案來說，這些技術債是合理的——它代表 SeaweedFS 正在從「一個 binary 加幾個 shell 命令搞定的小系統」進化到「dashboard + 自動化 + 可擴展插件的大系統」，而中間的過渡狀態自然會留下兩套並存的痕跡。

**對比 Ceph mgr 與 CRDB job system**：Ceph 的 mgr 把所有 cluster-wide service 塞進同一個 daemon，模組化靠 Python plugin；好處是調度集中、壞處是 mgr 變成新的單點。CockroachDB 的 job system 把所有 DDL、backup、changefeed 都當 job 持久化進系統表，replica 之間透過 lease 抓 job 來跑；好處是 job 跟資料層共享 raft、壞處是 job 邏輯都得用 Go 寫死。SeaweedFS 的 admin + worker pool 介於兩者之間：協調點集中（像 mgr）、執行點分散（像 CRDB worker），但用獨立 process 跟 gRPC 把界面切得更乾淨。對一個以 simplicity 為賣點的儲存系統來說，這條路徑算是恰到好處——比起把 vacuum 邏輯硬塞進 master，這個 cost 是值得付的。

---

## 覆蓋率

| 檔案 | 用途 | 狀態 |
|------|------|------|
| `weed/admin/dash/admin_server.go` | AdminServer 主 struct | 讀 1-120 |
| `weed/admin/dash/worker_grpc_server.go` | gRPC server for workers | 讀 1-80 |
| `weed/admin/handlers/admin_handlers.go` | HTTP route 註冊 | 讀 1-150 |
| `weed/admin/maintenance/maintenance_types.go` | task / queue / worker 資料模型 | 全讀 |
| `weed/admin/maintenance/maintenance_manager.go` | 排程器主迴圈 | 讀 1-200 |
| `weed/admin/maintenance/maintenance_scanner.go` | 偵測迴圈、跟 master 拿 topology | 全讀 |
| `weed/admin/maintenance/maintenance_queue.go` | dedup / dispatch / capacity 邏輯 | 讀 1-320 |
| `weed/admin/maintenance/maintenance_integration.go` | 連接 task system 與 maintenance | 讀 1-80 |
| `weed/admin/plugin/plugin.go` | 平行的 plugin task 系統 | 讀 1-80 |
| `weed/admin/plugin/DESIGN.md` | plugin 協議設計文件 | 讀 1-80 |
| `weed/cluster/maintenance/maintenance_config.go` | 預設 master 內嵌 maintenance script | 全讀 |
| `weed/worker/worker.go` | Worker actor 主體 | 讀 1-200, 540-620, grep loops |
| `weed/worker/client.go` | gRPC bidi streaming admin client | 讀 1-150 |
| `weed/worker/registry.go` | worker registry stub | 全讀 |
| `weed/worker/types/task_types.go` | TaskType 列舉 + TaskInput | 全讀 |
| `weed/worker/tasks/vacuum/vacuum_task.go` | Vacuum 執行邏輯（代表 task） | 全讀 |
| `weed/worker/tasks/vacuum/detection.go` | Vacuum 偵測邏輯 | 讀 1-80 |
| `weed/worker/tasks/balance/balance_task.go` | Balance 執行邏輯 | 讀 1-100 |
| `weed/shell/command.go` | command interface | 全讀 |
| `weed/shell/shell_liner.go` | REPL + command dispatch | 全讀 |
| `weed/shell/command_volume_vacuum.go` | shell vacuum 命令 | 全讀 |
| `weed/shell/command_volume_balance.go` | shell balance 命令 | 讀 1-100 |
| `weed/shell/command_ec_encode.go` | shell ec.encode 命令 | 讀 1-120 |
| `weed/shell/command_*.go` 其餘 | 名稱清單掃過 | 列表掃描 |

模組覆蓋率估計 **≥ 35%**：核心 maintenance/worker/shell 都已讀到能畫互動圖；plugin 系統讀了 DESIGN doc 跟入口 struct；topology/view/dash 其他檔案僅做名稱掃描，未深入。
