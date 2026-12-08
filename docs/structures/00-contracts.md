# 共同資料、事件與執行契約

狀態：實作規格，尚未實作。各階段沿用本契約，只有章節明列的差異才覆寫。讀完此文件再讀當階段架構。

## 執行單元與介面

| 預計入口 | 責任 | 開始階段 |
|---|---|---|
| `cmd/api` | 建立／查詢訂單、初期查詢統計 | 01 |
| `cmd/realtime` | 消費事件、更新即時統計 | 01 |
| `cmd/migrate` | up／status／有對應腳本的 down；按 DB owner 選 migration | 01 |
| `cmd/seed` | 固定商品與可重現情境資料，與 schema migration 分開 | 01 |
| `cmd/lab` | topic 初始化、拓樸檢查、資料核對、故障及實驗協調 | 01 起逐步加入 |
| `cmd/publisher` | 輪詢 Outbox、發送事件、記錄結果 | 02～06；07 保留對照模式 |
| `cmd/archive` | micro-batch 保存 Kafka 原始交付與事件 | 03 |
| `cmd/query` | 統計查詢與簡易 dashboard；08 起獨立資料 owner | 03 |
| `cmd/batch` | 有界日期範圍的日結、重算與核對；執行完成即退出 | 03 |
| `cmd/replay` | 有界歷史重建／切換協調，支援 Kafka 或 archive 來源 | 04 |
| `cmd/redrive` | 按 consumer 路線補處理 DLQ，保留修復稽核 | 02 起簡易版本，04 完善 |
| `cmd/cdc-supervisor` | 依 Patroni leader 與 slot 就緒狀態協調 CDC 重連 | 09 |

初期是單 repo 的 Go modules／packages 與多個入口；publisher 是發送事件的角色，不表示一定要有獨立微服務。02 才因 Outbox 將 publisher 獨立成程序，07 的主要發布者改為 Debezium。

HTTP 起始介面：`POST /orders`、`GET /orders/{id}`、`GET /sales?date=YYYY-MM-DD&country=TW&order_type=normal`、`GET /healthz`、`GET /readyz`、`GET /metrics`。01 的 sales 查詢由 api 提供；03 起由 query 提供。回應包含統計 generation、更新時間與已知失敗數，避免隱藏不完整資料。

02 起下單要求 `Idempotency-Key`；相同 key＋相同正規化 request hash 回傳原訂單，相同 key＋不同內容回傳 409。唯一約束在 PostgreSQL 執行，因此多 API 實例仍一致。客戶端逾時可能是提交結果未知，使用同一個 key 查詢／重試。

## 訂單與事件

第一版只產生 `OrderCreated`。商品為 seed 固定資料；付款狀態為模擬資料，尚未接真實金流。國家先選 TW／JP／US，訂單類型先選 normal／promotion，皆為分析標籤；初期統一 TWD，不做跨幣別加總或換匯。

金額用最小貨幣單位的 `int64`／`bigint`；TWD 的單位在本專案定為分。例如 NT$100 儲存 `10000`。價格與數量由 API 驗證，訂單成立時保存快照，事件與歷史報表使用該快照。

```json
{
  "event_id": "5d9ca209-4b41-43ae-8a55-970b17368d64",
  "event_type": "OrderCreated",
  "schema_version": 1,
  "occurred_at": "2026-12-08T15:59:00Z",
  "order_id": "53c37bc7-b0b9-4679-8650-c62626361e1d",
  "country": "TW",
  "order_type": "normal",
  "data": {
    "currency": "TWD",
    "total_minor": 10000,
    "items": [{"product_id": "p-001", "quantity": 1, "unit_price_minor": 10000}]
  }
}
```

- Kafka key 是 UTF-8 `order_id`。固定 partition 數與相同 key partitioner 下，同 key 路由一致；實作時以測試確認 Go producer／CDC 的 key bytes 與雜湊規則一致。
- `event_id` 在第一次業務交易建立，重試、Outbox、CDC、replay 都保留同一個值。不同內容卻重用同 ID 是契約錯誤，不可當普通重複略過。
- 內容 hash 針對完整邏輯事件的 canonical encoding，保留整數精度並固定 object key 順序；不直接以 Kafka JSON bytes 的空白／欄位順序判斷事件衝突。Go／CDC golden-record 測試同時核對語意 hash 與 key bytes；原始 transport bytes 另外完整保存。
- `occurred_at` 是訂單成立的業務時間；所有時間以 UTC 儲存，日結日期以 `Asia/Taipei` 換算。
- Kafka headers 攜帶 OTel context；Outbox 也保存建立事件時的 context，讓非同步發布後仍能關聯。重播建立新的 trace 並 link 歷史 context。
- 允許添加非必要欄位。刪除必要欄位、改變金額單位或含義視為 breaking change，04 安排版本遷移。
- Kafka 的分區寫入順序不自動等於業務因果順序。第一版每訂單只有一事件；未來加入取消／退款，需另設 aggregate version、發布排序與缺號策略。

## PostgreSQL 資料所有權

01～07 使用一個 `shop` database，schema 分為 `orders`、`analytics`；08 起分成獨立 PG instances。下表是邏輯資料規格，實際 DDL 由 migration 提供。

| 資料表 | 主鍵／主要欄位與約束 | Writer／用途 | 開始階段 |
|---|---|---|---|
| `orders.products` | product_id PK、price_minor、currency | seed；固定商品 | 01 |
| `orders.orders` | order_id PK、created_at、country、order_type、currency、total_minor | api；訂單事實 | 01 |
| `orders.order_items` | (order_id,line_no) PK、商品／價格／數量快照 | api，與訂單同交易 | 01 |
| `orders.request_keys` | request_key PK、request_hash、order_id UNIQUE | api，與訂單同交易 | 02 |
| `orders.outbox_events` | event_id PK、aggregateid=order_id、aggregatetype=`orders`、type、payload JSONB、trace_context、created_at | api 只 INSERT；供輪詢／CDC | 02 |
| `orders.outbox_deliveries` | event_id PK/FK、lease_owner、lease_until、attempts、published_at、last_error | polling publisher；可更新的交付狀態 | 02 |
| `analytics.sales_realtime` | (generation,business_date,country,order_type,currency) PK、order_count、total_minor | realtime；先逐筆 UPSERT | 01 |
| `analytics.projection_receipts` | (projection,generation,event_id) PK、payload_hash | realtime／replay；與統計更新同交易 | 02 |
| `analytics.event_archive` | event_id PK、payload_hash、原始事件及業務時間／維度 | archive；同 ID 不同內容報錯 | 03 |
| `analytics.archive_deliveries` | (source_topic,source_partition,source_offset) PK、event_id nullable、原始 key/value/headers、broker timestamp | archive；每次交付皆保留，包括無效 bytes | 03 |
| `analytics.archive_checkpoints` | (source_topic,source_partition) PK、next_offset | archive；同歸檔交易推進連續進度 | 03 |
| `analytics.daily_sales` | (business_date,country,order_type,currency) PK、count、total、run_id、revision | batch；覆寫該次完整重算結果 | 03 |
| `analytics.batch_runs` | run_id PK、日期、來源邊界、狀態、驗證摘要 | batch；遲到資料重算稽核 | 03 |
| `analytics.sales_rebuild` | 與 sales_realtime 同結構；generation 區隔各重建 | replay；新結果表 | 04 |
| `analytics.projection_routes` | projection PK、active_target、active_generation | replay 切換／realtime 讀取 | 04 |
| `analytics.rebuild_runs` | run_id PK、source、start/end offsets、generation、schema、狀態 | replay；持久化有界進度 | 04 |
| `analytics.projection_positions` | (projection,generation,topic,partition) PK、next_offset | realtime／replay；DB 已套用的連續位置 | 04 |
| `analytics.redrive_audit` | redrive_id PK、來源 DLQ 座標、修正理由、原 event_id、結果 | redrive；修復歷程 | 02 |
| `analytics.processing_errors` | (route,source_cluster,topic,partition,offset) PK、原始內容／錯誤、pending_dlq／sent／resolved | realtime／archive／redrive；持久化不完整狀態與修復 | 02 |

Outbox 的不可變事件內容與可變交付狀態分表，避免 07 CDC 把 publisher 的狀態 UPDATE 當新業務事件。依查詢建立索引：待發送索引、成立時間範圍、歸檔事件日期／維度。05 以 EXPLAIN、鎖等待與寫入量驗證，再調整索引。

realtime 只維護自己的統計與 receipts，日結讀歸檔事件；執行時不回頭 JOIN 訂單 owner 的表來補資料。08 的離線測試工具可比較兩邊匯出的核對摘要，但這不是 runtime 的跨 DB 依賴。

來源座標在持久化時包含 Kafka cluster ID，表中的 `(topic,partition,offset)` 是同一 cluster 內的簡寫。跨階段／cluster 匯入 archive 時不能讓同數字的 offset 相互覆蓋。連續 checkpoint 指已完成的 log 前綴，依 consumer position／可見 record 推進，不假設 Kafka 所有整數 offset 都是可見的業務 record。冪等略過的重複事件也需推進該交付的處理位置。

## Migration

預計採 `goose/v3` 作為 `cmd/migrate` 內部引擎，SQL 放 `migrations/orders/`、`migrations/analytics/`。兩套 owner 使用各自的 migration version table；01～07 在同 DB 也分開記錄，08 搬到各自 DB。SQL 與該階段程式一起打 tag。[Goose 文件](https://github.com/pressly/goose)

wrapper 先取得初始化鎖、建立 owner schema，再使用該 schema 內的 version table；避免 version table 要先存在 schema，而 schema 又要靠第一個 migration 建立的循環。版本表與 bootstrap 行為納入同一 `cmd/migrate` 契約。

`up` 套用未完成版本；`status` 顯示目前／待執行版本；`down --steps=N` 僅執行有對應回退腳本的版本。資料轉換先設計 forward 修正與備份，舊階段重跑採獨立空 DB，不把新版 DB 反覆 down 當作階段切換機制。

API／worker 啟動檢查需要的 schema version；migration 是一次性 job，取得鎖後執行。seed、資料清空、歷史 backfill 各有命令，與 schema 的版本遷移分開。09 的 migration 只連 primary。

## Kafka topic 與 group

| 名稱 | 用途 | 出現階段 |
|---|---|---|
| `orders.events.v1` | 所有訂單建立事件；key=order_id | 01 |
| `orders.sales.dlq.v1` | realtime 無法處理的事件；key 保留原 key | 02 |
| `orders.archive.dlq.v1` | archive 無法轉成合法 canonical event 的事件 | 03 |
| `lab.orders.by-country.v1` | 與主線隔離的 country key 對照 | 05，可選實驗期間 |

長駐 group：`sales-realtime-v1`、`analytics-archive-v1`。Replay 使用 `sales-rebuild-<run_id>`；batch 從 PG 讀取有界資料，因此沒有 Kafka consumer group。DLQ redrive 按任務另建 group `redrive-<route>-<run_id>`，不更改正式 consumer group 的進度。

預設業務 topic：`cleanup.policy=delete`、`retention.ms=604800000`、`retention.bytes=1073741824`（每 partition）、`segment.bytes=67108864`、`segment.ms=3600000`。保留時間和大小任一條件都可能讓舊資料被清除，且清理以 segment 為單位，大小不是硬性磁碟上限。DLQ 同起始保留設定，修復前先將任務所需原始資料匯出保存。

Kafka 不因已消費而刪除事件，也不等待所有 group 消費完才執行 retention。歸檔 checkpoint 必須持續追在來源 earliest offset 之後；若超出保留範圍，標示缺口，不可宣稱完整重建。Outbox 在有限實驗中保留不可變事件，清理需先有歸檔核對與備份證據；磁碟預算不足先停負載。[Kafka 概念](https://kafka.apache.org/41/getting-started/introduction/)

01～05：RF=1、`min.insync.replicas=1`。06 起：RF=3、min ISR=2、producer `acks=all`，啟用 idempotent producer、停用 unclean leader election。Kafka producer 的冪等不取代 DB consumer 的事件冪等。

`__consumer_offsets`：本機學習固定 3 partitions；01～05 RF=1，06 起 RF=3。若實驗使用 Kafka transactions，再明列 `__transaction_state` 的 partitions、RF 與 min ISR；一般 Go → PG 路線不依賴 Kafka transaction。06 重新建 isolated cluster，不把既有 RF=1 topic 自動當成 RF=3。

KRaft controller 的 metadata log 與業務 topic 不同；不提供給應用 consumer 訂閱。各章 topic 清單列業務與會影響本實驗的 internal topics，不把 metadata quorum 當額外業務 topic。

## 處理成功、重試與 offset

02 起 Go consumers 停用自動提交，先使用 partition 內順序處理。一次只提交「該 partition 已連續成功處理」的下一個 offset；不可因後面的 record 成功而越過前面的失敗 record。poll 到一批不代表業務已成功。

realtime：同 PG transaction 插入 receipt、檢查內容 hash、更新統計；commit 後才 commit Kafka offset。若 offset commit 失敗，重讀由 receipt 擋住重複加總。DB 可用但 client 不知道 commit 是否成功時，也用同 event_id 重試。

archive：一批原始 deliveries、canonical events、各 partition 的連續 checkpoint 在同交易落地後，再提交相同進度；未 flush 資料在當機後重讀。合法事件以 event_id 去重，所有 Kafka 交付以來源座標保存，兩者數量可能不同。

暫時故障（DB 斷線等）採有界退避，pause 受影響 partition 並持續維持 group 心跳；超過本地嘗試上限則讓程序標示 degraded／退出等待重啟，保留未提交進度。永久契約錯誤寫 DLQ，確認成功才提交輸入進度。02 的序列實作最容易看懂，05 平行化後維持同樣連續提交規則。

DLQ 是普通 topic，由應用程式轉送。保存原始 bytes、headers、source topic／partition／offset、group、錯誤、attempts、time、trace_id。DLQ 寫入與來源 offset 提交間仍可當機，所以 DLQ 訊息也以 `(route,source_topic,partition,offset)` 識別重複。Kafka Connect 有自己的錯誤處理設定，其適用範圍不等於自訂 Go consumer。[Connect 錯誤處理](https://kafka.apache.org/44/kafka-connect/user-guide/)

處理程式先持久化 processing_errors，再發送 DLQ、標記已送，最後提交來源 offset。archive 的 durable raw checkpoint 只表示 bytes 已保存，不表示壞事件已修復；啟動時也恢復 pending_dlq 的轉送。DB commit、DLQ ack 與來源 offset 之間沒有單一 transaction，所有重試都保留相同錯誤身份與冪等稽核。

redrive 是指定路線的修復 job，直接呼叫該路線的處理 module／Interface；先保存 redrive_audit，再處理、記錄結果，最後提交 DLQ 進度。修復未曾套用的壞事件保留 event_id；已成功處理事件若需業務更正，使用新事件或新 generation 重建，避免改寫既有 ID 的含義。重播不觸發付款或通知。

## 階段命令契約

**以下命令尚未實作。** 統一入口的目的是讓各 tag 都能用相同操作重跑；執行時載入該 tag 的設定，不能用最新版工具假設舊版命令相容。

```bash
make doctor
make lab-up STAGE=01
make migrate STAGE=01 OWNER=orders ACTION=up
make migrate STAGE=01 OWNER=analytics ACTION=up
make migrate STAGE=01 OWNER=analytics ACTION=status
make seed STAGE=01 SEED=20261208
make smoke STAGE=01
make load STAGE=01 SCENARIO=baseline RATE=100
make verify STAGE=01
make lab-down STAGE=01
```

預計 `make migrate` 包裝 `go run ./cmd/migrate --owner=orders up`；連線由該 stage 的環境變數提供。`doctor` 檢查 Docker、Go、可用記憶體、port 與磁碟；`lab-up` 依序啟動依賴、migration、topic 初始化及程序，健康後才完成。手動 migrate 命令供教學、狀態檢查與部署拆分使用；API 本身不偷偷升 schema。

每階段另有明列的 `make experiment STAGE=NN CASE=...`／`make batch`／`make replay`，由後續實作提供。down 預設保留資料；清空必須是另外的明確 reset 操作。

## 環境與連線命名

Compose project name：`kp-sNN-vX-Y-Z`，包含階段與修訂，避免同階段不同 tag 共用資料。named volumes、network 依 project 加前綴；不固定全域 `container_name`，不使用共用 external volumes。bind mount 的可寫資料路徑同樣含 project ID。

本機 host port 起始值 `B = 10000 + 100 × 階段整數`；不同修訂同時執行時再指定不同 base。01 的 base=10100。

| Offset | 服務 |
|---|---|
| B+0／B+3 | 訂單 API／query |
| B+1／B+2／B+32 | Grafana／Prometheus／Tempo |
| B+10／B+11 | 初期 PG／08 起 orders PG、analytics PG |
| B+20～25 | broker 外部 listeners |
| B+30／B+31 | Collector OTLP gRPC／HTTP |
| B+40／B+41 | 09 的兩個 HTTP proxies |
| B+50／B+51 | 09 的兩個 DB proxies（orders；analytics 用 B+52／53） |

容器內：API/query 8080、PG 5432、Kafka INTERNAL 9092／CONTROLLER 9093／EXTERNAL 9094。host client 使用映射後的 localhost；容器 client 使用 Compose DNS。每個 broker 的 `advertised.listeners` 必須與 client 所在網路相符，不能讓容器取得 localhost 位址。

版本規範、圖表與實驗保存方式見 [versioning](versioning.md) 與 [observability](observability.md)。
