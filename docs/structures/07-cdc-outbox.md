# 階段 07：使用 Debezium CDC 發布 Outbox

狀態：設計，尚未實作／測試。前置：[06](06-kafka-ha.md)，先掌握 polling publisher 的重試與冪等，再比較 CDC。

## 完整拓樸與實例

```mermaid
flowchart TD
    CLIENT[k6／client] --> API[api x2]
    API -->|同交易 INSERT 訂單＋不可變事件| PG[(PG x1：wal_level=logical)]
    PG -->|pgoutput／slot／WAL| CONNECT[Connect workers x2：同 worker group]
    CONNECT --> TASK[Debezium PG connector x1／source task x1]
    TASK --> SMT[Outbox Event Router：key／payload／topic]
    SMT --> K[Kafka combined x3：orders.events.v1 P6 RF3]
    CONNECT <--> INT[Connect configs P1／offsets P3／status P3：RF3]
    K --> S[realtime x3：sales-realtime-v1]
    K --> A[archive x3：analytics-archive-v1]
    S --> PG
    A --> PG
    PG --> Q[query x2]
    PG --> JOB[batch／replay／redrive jobs]
    S --> SD[sales DLQ P6 RF3]
    A --> AD[archive DLQ P6 RF3]
    API -.-> OBS[共同 OBS；Kafka JMX x3／Connect JMX x2／PG exporter x1]
    CONNECT -.-> OBS
    S -.-> OBS
    A -.-> OBS
    Q -.-> OBS
```

業務 api=2、realtime=3、archive=3、query=2；Go polling publisher=0（主配置），Connect workers=2、connector=1、PG source task=1。PG=1、Kafka combined=3、OBS 各 1。

兩個 Connect workers 提供 task 重新分配，不會把單一 PG connector 變成兩條並行 WAL capture。停止所在 worker 後會有 task restart／重複交付；下游仍依 event_id 去重。[Debezium PG connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)

## Topic／group 完整配置

| Topic | Partitions | RF／min ISR | policy／用途 |
|---|---|---|---|
| orders.events.v1 | 6 | 3／2 | delete；正式事件 |
| orders.sales.dlq.v1 | 6 | 3／2 | delete；統計失敗 |
| orders.archive.dlq.v1 | 6 | 3／2 | delete；canonical 轉換失敗 |
| kp-connect-configs | 1 | 3／2 | compact；connector configs |
| kp-connect-offsets | 3 | 3／2 | compact；PG LSN 等 source offsets |
| kp-connect-status | 3 | 3／2 | compact；task／connector status |
| __consumer_offsets | 3 | 3／2 | Kafka internal |

3 個業務 topics＋3 個 Connect storage topics。Connect worker `group.id=kp-connect-workers-v1`，realtime／archive group 不變。Connect 的 source offsets 和 consumer group offsets 是兩種不同狀態；config topic 要單 partition。[Connect internal topic 設計](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/69409783/KIP-154%2BAdd%2BKafka%2BConnect%2Bconfiguration%2Bproperties%2Bfor%2Bcreating%2Binternal%2Btopics)

## PG、Outbox 與 connector 配置契約

PG 啟用 `wal_level=logical`，起始 `max_replication_slots=4`、`max_wal_senders=4`，按需求量測調整。publication=`kp_orders_outbox`，只包含 `orders.outbox_events`；slot=`kp_orders_outbox`，plugin=`pgoutput`。應用角色與 replication 角色分開，以環境配置提供連線。

Outbox 表與 02 一樣不可變。polling 使用的 outbox_deliveries 不在 publication，避免狀態更新變成新事件。事件 payload 保存完整共同 JSON envelope，aggregateid 作 key、aggregatetype=`orders` 用於路由。

connector 起始契約：

| 設定 | 值／作用 |
|---|---|
| name | `orders-outbox-v1`，恢復時保持相同身份 |
| connector.class | `io.debezium.connector.postgresql.PostgresConnector` |
| tasks.max | 1 |
| topic.prefix | `kp-orders-source`，source identity 固定 |
| table.include.list | `orders.outbox_events` |
| publication.name／slot.name | `kp_orders_outbox` |
| publication.autocreate.mode | disabled，migration／管理 job 顯式建立 |
| snapshot.mode | initial；第一次捕捉已存在事件，之後從已保存進度恢復 |
| transforms | Outbox Event Router；event id field=`event_id`、key field=`aggregateid` |
| route.by.field | aggregatetype；topic replacement 路由到 `orders.events.v1` |
| value／key 格式 | 保持與 Go producer 完全相同 JSON envelope／UTF-8 order_id，避免額外 Connect schema wrapper |
| tracing context field | 對應保存的 trace_context；實作時鎖版驗證 W3C 編碼與 SMT 行為 |

實際 converter／SMT JSON expansion 的組合需以所鎖 Debezium 版本做 golden-record 測試：輸出不得是雙重 JSON 字串，key 不得多加 JSON 引號。source trace context 需能被 consumer 取出與 link；不能只因設定欄位就宣稱已串通。[Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)

## Polling → CDC 的切換

先在隔離 stage 07 環境跑 CDC 主配置；需要保留 polling 對照時另開互斥 profile。遷移實驗先 pause API、drain polling publisher、停止 publisher，再啟動 connector、核對 snapshot／WAL 產出的邏輯 events，最後恢復 API。既有 Outbox snapshot 可能重送，receipts 必須擋住。

不能同時讓兩個發布者當正式主線，再把重複當作 CDC 自己的錯誤。切換時記錄事件邊界、connector offset、slot 與 payload hashes。回切 polling 時也先停止 CDC，再對未有發布紀錄的事件做可去重的補送。

## 失敗與觀測

- Kafka 暫停：source 無法前進，PG slot 保留 WAL；觀察 retained WAL bytes／磁碟、connector queue 與 source lag，磁碟預算不足先停負載。
- Connect worker 當機：source task 轉移，從保存進度恢復；可能重複，但不重複計算。
- slot／offset 遺失：不能隨意重建空 slot 並宣稱補齊；先核對 Outbox、snapshot 與歷史完整性，再設計恢復。
- PG primary 故障：本階段仍單 PG，CDC 等待 PG 恢復；09 處理 primary 切換與 failover slot。

觀測新增 connector/task state、source LSN、slot confirmed flush／restart LSN、WAL 保留量、捕捉延遲；pending_delivery 不再是 CDC 主線進度，改看 source offset／archive 完整性。

## 操作與完成條件

預計 `make experiment STAGE=07 CASE=publisher-comparison`、`CASE=connect-worker-failure`、`CASE=cdc-backpressure`。共同啟動 job 依序建立 publication／slot 必要配置、Connect topics、workers，再註冊 connector 並確認 RUNNING。

完成條件：同 seed 下 polling／CDC 的邏輯事件格式、key bytes、統計與歸檔一致；worker restart 不遺漏；Kafka 恢復後可追趕；能解釋 slot、LSN、Connect offsets 和 group offsets 的不同。觀測 stack 不使用業務 Kafka 作 trace queue。

通過後 tag `stage-07-v1.0.0`。文章焦點是發布策略的替換及 WAL／維運成本，不預設 CDC 一定比 polling 快。
