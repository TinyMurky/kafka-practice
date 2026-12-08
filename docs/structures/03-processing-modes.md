# 階段 03：依用途使用 stream、micro-batch 與 batch

狀態：設計，尚未實作／測試。前置：[02](02-reliable-processing.md)、共同契約／OBS。

## 完整拓樸

```mermaid
flowchart TD
    CLIENT[client／k6 x1] --> API[api x1：orders owner]
    API --> PG[(PG x1：orders＋analytics)]
    PG --> PUB[polling publisher x1]
    PUB --> K[Kafka combined x1]
    K --> E[orders.events.v1：P0／RF1]
    E --> S[realtime x1：sales-realtime-v1]
    S -->|逐筆處理／receipt＋統計交易| PG
    E --> A[archive x1：analytics-archive-v1]
    A -->|500 筆或 1 秒 flush| PG
    S --> SD[orders.sales.dlq.v1：P0／RF1]
    A --> AD[orders.archive.dlq.v1：P0／RF1]
    PG --> B[batch job x1：指定台北日期範圍]
    B -->|覆寫該次日結| PG
    PG --> Q[query x1：API＋簡易 dashboard]
    CLIENT --> Q
    API -.-> OBS[共同 OBS stack x1；PG exporter x1／JMX x1]
    PUB -.-> OBS
    S -.-> OBS
    A -.-> OBS
    B -.-> OBS
    Q -.-> OBS
```

長駐業務：api／publisher／realtime／archive／query 各 1。PG 1、Kafka 1、共同 OBS。batch／migrate／seed／redrive 按需執行。

| Topic | Partitions | RF／min ISR | Consumers |
|---|---|---|---|
| orders.events.v1 | 1 | 1／1 | realtime group 1 實例；archive group 1 實例，彼此進度獨立 |
| orders.sales.dlq.v1 | 1 | 1／1 | sales redrive job |
| orders.archive.dlq.v1 | 1 | 1／1 | archive redrive job |

batch 直接讀 PG 歸檔資料，不建立永不結束的 Kafka consumer。國家／訂單類型是查詢維度；金額初期固定同幣別。

## 三條工作路線

### 即時統計

realtime 延續 02 receipt＋統計交易。query 讀 sales_realtime，以日期／國家／類型篩選；小型 dashboard 起始每秒輪詢，不先加入 WebSocket gateway。畫面顯示更新時間、generation 與已知不完整狀態。Grafana 是工程觀測，商業 dashboard 是應用功能。

### Micro-batch 歸檔

archive 持續 poll，每 500 筆或最久 1 秒 flush；上限起始 8 MiB 或 5,000 筆記憶體 buffer，達到上限先 flush／pause，不能無限累積。資料庫 transaction 保存原始 deliveries、合法 canonical events、各 partition 的連續 archive checkpoint；成功後才提交 Kafka offset。

壞 bytes 仍保存原始 delivery，再送 archive DLQ；只有完整保存／成功隔離後才能讓該 partition 的進度前進。raw delivery 存在不表示 canonical event 已合法，所以完整性報告同時列 unresolved error。

checkpoint 依 partition 記錄，不以一個全域 offset 代表所有 partition。01～03 雖只有 P0，資料表先具備多 partition key，05 可直接驗證。

### Batch 日結與核對

執行指定日期區間的有界 job。先停負載並等待 archive 追到記錄下來的 source end offsets，取得完整性證據，再計算基準答案。SQL 依 `occurred_at AT TIME ZONE 'Asia/Taipei'` 分日期及維度，對 event_id 去重後重算；以新 revision transaction 覆寫該範圍的 daily_sales，重跑不重複增加。

線上日結可以先標 provisional；23:59 成立、00:01 才抵達的事件仍屬前一天，發現新資料後補算、增加 revision。沒有完整性證據時不標 final。訂單與日結的離線核對由測試工具比較摘要。

同日期的 batch jobs 使用 DB lock 協調，取得鎖後再固定來源邊界與 revision，防止較舊快照的慢工作覆蓋較新結果。初期由命令手動啟動有界工作；排程器若後續加入，需列為新的執行單元與故障情境。

## 操作與實驗

共同命令使用 `STAGE=03`。預計新增：

```bash
make batch STAGE=03 FROM=2026-12-08 TO=2026-12-09
make experiment STAGE=03 CASE=archive-flush-crash
make experiment STAGE=03 CASE=independent-groups
make experiment STAGE=03 CASE=late-order
```

日期範圍採左閉右開；此例只處理台北日期 12/08。archive 對照 batch sizes=1／100／500、flush interval=100ms／1s；每次固定其他條件，觀察 PG transaction 次數、寫入量與歸檔延遲。

## 完成條件與觀測

- 同一事件兩個 group 都可收到；暫停 archive 仍可更新即時統計，但共用 PG 的資源競爭另量測，不宣稱完全隔離。
- archive 未 flush／commit 前當機可重讀，已 commit 未提交 offset 時重讀不增加重複資料。
- 固定資料集的即時統計、canonical events 與 batch 報表 count／金額一致；原始 delivery 數容許更大。
- 遲到事件歸正確日期，日結重跑不重算累加。
- Trace 有 batch links，圖表可區分即時可見延遲與歸檔 flush 延遲。

通過後 tag `stage-03-v1.0.0`。文章焦點：處理節奏由用途決定、兩個 group 的獨立進度、批次寫入的成本與延遲。下一階段使用已保存的事件重建結果。
