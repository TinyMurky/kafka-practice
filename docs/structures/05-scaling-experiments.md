# 階段 05：用流量實驗改善架構

狀態：設計與候選配置，尚未壓測。前置：[04](04-replay-evolution.md)、共同契約／觀測方式。

## 完整拓樸與起始配置

```mermaid
flowchart TD
    LOAD[k6 arrival-rate x1] --> API[api x2：不同 host ports]
    API --> PG[(PG x1：shop；連線 pool 有總預算)]
    PG --> PUB[publisher x2：lease claim]
    PUB --> K[Kafka combined x1]
    K --> P[orders.events.v1：P0／P1／P2，RF1]
    P --> S[realtime x3：同 sales-realtime-v1 group]
    P --> A[archive x3：同 analytics-archive-v1 group]
    S --> PG
    A --> PG
    S --> SD[sales DLQ：3 partitions RF1]
    A --> AD[archive DLQ：3 partitions RF1]
    PG --> Q[query x1：dashboard]
    PG --> JOB[batch／replay／redrive：按需各 x1]
    PUB -->|隔離對照時雙送相同邏輯資料| CT[lab.orders.by-country.v1：3 partitions RF1]
    CT --> CC[lab-country-run_id group：1 或 3 consumers]
    API -.-> OBS[共同 OBS x1；PG exporter x1／JMX x1]
    PUB -.-> OBS
    S -.-> OBS
    A -.-> OBS
    Q -.-> OBS
    CC -.-> OBS
```

| 單元 | 起始實例數 | 對照範圍 |
|---|---|---|
| api | 2 | 1／2；k6 分散到明列的兩個 URL |
| polling publisher | 2 | 1／2；lease 與未交付事件量一起觀察 |
| realtime | 3 | 1／2／3／6，group 不改名 |
| archive | 3 | 1／3；buffer／pool 總量按實例計算 |
| query | 1 | 固定；避免同時改多個變因 |
| Kafka／PG | 各 1 | 先隔離 consumer／partition 效果 |
| OBS | 共同 stack 各 1 | 所有 replicas 單獨被 discover |

正式 orders／sales DLQ／archive DLQ 各 3 partitions、RF1、min ISR1，共 3 個業務 topics。country 對照期間另加 1 個 lab topic 與 lab group，結果寫 `analytics.lab_sales`，不污染正式統計。batch／archive-based replay 不建立 Kafka group。

## 實驗矩陣

每組使用獨立資料環境、相同 seed／payload／國家分布。以下逐步執行，不一次把所有組合跑滿：

| 實驗 | Topic partitions | realtime replicas | 要回答的問題 |
|---|---|---|---|
| A | 1 | 1 | 單一 consumer 基準 |
| B | 1 | 3 | 額外 consumers 為何可能閒置？ |
| C | 3 | 1 | 一個 consumer 同時處理多 partitions 的表現 |
| D | 3 | 3 | 並行 consumer 是否改善瓶頸？ |
| E | 6 | 3 | 更多 partitions 的收益與成本 |
| F | 3 | 6 | consumer 數超過 partitions 時的分配 |

主線的 group 使用一般 consumer group，不使用 share groups；一個 partition 同時只分配給該 group 中的一個 consumer。實際 assignment 由協調機制決定，不把 P0→實例1 寫死。[Kafka consumer groups](https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

正式環境增加 partition 會改變 key 到 partition 的映射；舊事件仍在舊位置，同 order 跨新舊位置不再有單一分區的排序保證。因此 A～F 先使用獨立乾淨環境。原地擴 partition 的排序／遷移另列實驗，不用它偷偷替代乾淨對照。

## 國家與熱門 key

先測 TW／JP／US 均勻，再測 90% TW。country key 相同的事件進同一 partition，不代表每個國家有專屬 partition，不同 key 仍可 hash 碰撞。對照 order_id key 的每 partition records／bytes／lag。

country topic 仍攜帶完整 order_id 與 event_id，只改 message key。這項實驗需 2～3 partitions 以上才有分布差異，不能在 01 單 partition 斷言哪個 key 比較好。[分區選擇](https://docs.confluent.io/kafka/operations-tools/partition-determination.html)

## 資料庫與程式改善候選

維持既有資料表與 owner。先觀察 pool wait、熱點統計 row 鎖、transaction 次數、CPU、磁碟與 WAL，再選擇一項改善：

- 調整每程序 pool 上限，控制總連線數，避免 replicas 增加後所有程式一起超額。
- 對歸檔調整 batch 大小、multi-row insert／COPY 及索引；保留先落地再提交的契約。
- 統計仍逐筆計算，可探索短週期合併 DB 寫入；一次交易只對新插入 receipts 的事件計算 delta，重複 receipt 不得加入總和。
- 若觀察到統計 row 爭用，再實驗分桶結果表／查詢聚合，新增 migration 與 replay 計算版本，不能只增加 Kafka partitions 就假設 DB 不再有瓶頸。

這些是候選實驗，預設先跑未優化版本；每次改動需保存其實作／migration／對照數據。主要學習的是如何證明假設，不預寫「增加 consumer 一定更快」的結論。

## 操作、觀測與完成條件

共同命令使用 `STAGE=05`；預計 `CASE=partition-consumer-matrix`、`CASE=country-hot-key`、`CASE=rebalance`、`CASE=db-bottleneck`。負載從可穩定解釋的低點逐級增加，記錄 offered／actual rate、consumer idle、lag、API p95/p99、visible latency、DB 與 generator 資源。

測試 consumer 加入／退出及 rebalance：停止 partition 工作、drain／取消在途交易、只提交已連續完成進度，重新分配後允許重讀；以 receipts 核對沒有重算。若要固定較少 rebalance 干擾，再另做 static membership 對照，屬明列的變因。

完成條件：A～D 與熱門 key 實驗可重現；能解釋 assignment、瓶頸位置與至少一次未奏效的改動；所有組合最終 count／金額正確。若主機已先飽和，記錄限制並停止升載，不把它當 Kafka 本身極限。

通過後 tag `stage-05-v1.0.0`。文章素材是完整實驗條件、前後圖表與推翻／支持假設的證據。下一階段把 Kafka 的可用性獨立拿出來實驗。
