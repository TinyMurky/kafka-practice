# 階段 04：有界 Replay、結果切換與事件版本

狀態：設計，尚未實作／測試。前置：[03](03-processing-modes.md) 與共同契約；保留完整原始事件是重要前提。

## 完整拓樸與數量

```mermaid
flowchart TD
    CLIENT[client／k6] --> API[api x1]
    API --> PG[(PG x1：訂單／Outbox／archive／新舊投影)]
    PG --> PUB[publisher x1]
    PUB --> E[Kafka x1：orders.events.v1 P0 RF1]
    E --> LIVE[realtime x1：sales-realtime-v1]
    LIVE -->|依 projection_routes 寫 active target| PG
    E --> ARCH[archive x1：analytics-archive-v1]
    ARCH --> PG
    E --> RP[replay job x1：sales-rebuild-run_id]
    PG -->|歷史 archive 來源替代路徑| RP
    RP -->|新 generation／sales_rebuild| PG
    PG --> Q[query x1：依 active route 查詢]
    Q --> CLIENT
    PG --> BJ[batch／verify job]
    LIVE --> DLQ[sales DLQ P0 RF1]
    ARCH --> ADLQ[archive DLQ P0 RF1]
    RP --> ERR[rebuild_runs：error／incomplete]
    API -.-> OBS[共同 OBS x1；PG exporter x1／JMX x1]
    PUB -.-> OBS
    LIVE -.-> OBS
    ARCH -.-> OBS
    RP -.-> OBS
    Q -.-> OBS
```

api／publisher／realtime／archive／query 各 1，PG／Kafka 各 1；3 個業務 topics 的 partitions=1、RF=1、min ISR=1。正常群組同 03。每個 Kafka replay job 建立獨立 group，archive-based replay 直接讀 PG，因此不需要 Kafka group。一次先執行一個 rebuild，batch／redrive 同 03。

新增 sales_rebuild、projection_routes、rebuild_runs、projection_positions；receipt key 加上 target projection／generation，讓新版本可以重算同 event_id。

## Replay 的資料邊界

每次 run 固定來源、開始／結束邊界、計算版本與 schema 支援範圍；不是設定 earliest 後永遠跑下去。

Kafka 來源先記錄每 partition 的 earliest／end offsets，開始位置必須仍存在，結束位置為該次快照的 next offset，左閉右開。Kafka retention 在執行中可能前進，工作持續檢查，不可自動跳過缺口。

PG 來源讀 canonical events 並以 event_id 去重，完整性依 archive_deliveries／checkpoints 證明來源座標無缺口。日期過濾和邊界保持固定，遲到事件要補跑或納入後面的 catch-up；不能只用 MAX(event_id) 當完整性的證據。

有界資料可分塊處理與 checkpoint；新結果和其 receipts／positions 在同 transaction commit。中途停止可恢復；不更新原始訂單或原始事件。

## 新舊結果如何安全切換

1. 保持 query／live 使用舊 target，replay 寫 sales_rebuild 的新 generation。
2. 先完成快照範圍，執行 schema、金額、日期及逐維度比對；舊程式有 bug 時以獨立 batch／測試資料算預期答案，不要求新舊錯誤結果相同。
3. 為第一次切換採短暫 pause 統計處理的協調方式：pause 所有 live consumer partitions、停止新 DB work 並 drain 已開始的交易。下單與 Kafka 可持續接收，query 繼續讀舊結果。
4. 從舊投影 projection_positions 取得每 partition 已套用的連續 next offset 邊界 D。新 generation 透過 Kafka／archive catch up 到完全相同 D；若事件範圍或資料完整性不符，終止切換並恢復舊 consumer。
5. 在 DB transaction 鎖定 projection_routes，切換 target／generation。live 處理每筆事件時於交易內讀 route 並鎖定，防止工作寫向過時 target。
6. resume live，後續事件依新 route 寫入。Kafka 已提交 offset 可以落後 DB 邊界，重讀由新 generation 的 receipts 去重；不因切換任意跳過 offset。
7. 舊結果保留供比較。回切前舊 generation 也必須補齊到新的切換邊界；不可把過時結果直接當即時答案。

Kafka offset、DB 已套用位置、歸檔位置是三種不同進度；所有切換都以明確 per-partition 邊界和交易狀態協調。此流程的短暫統計更新停頓要量測，後續再探索雙寫／雙跑縮短停頓。

## 事件版本實驗

先實驗新增可選欄位，舊 consumer 忽略未知欄位；再讓新版 consumer 同時接受 schema v1/v2，將不同格式轉成相同的內部資料。最後才部署新版 producer。不支援的必要語意送指定路線 DLQ；replay 發現未知版本則記錄 incomplete，保留 run 進度。

若是金額單位等 breaking 語意，使用新 schema_version，必要時另建 v2 topic；這是額外實驗配置，需明列 topic 與遷移範圍，不偷偷改動 v1 的含義。新舊並存、回退與歷史 replay 都需測試。

## 操作、故障與完成條件

觀測新增每 run 的已處理／目標 records、各 partition 邊界與剩餘 lag、重建速度、錯誤／缺口、目前 target／generation、切換屏障等待時間。這些與正式 group 的 lag 分開呈現；大量重播時同時觀察正式 dashboard 延遲與 PG IO，不能讓重建進度掩蓋主線退化。

預計命令：`make replay STAGE=04 SOURCE=kafka RUN=fix-sales-001`、`SOURCE=archive`、`make experiment STAGE=04 CASE=rebuild-cutover`、`CASE=schema-compatibility`、`CASE=retention-gap`。命令尚未實作。

- 可以用 Kafka 與 PG 來源各重建一次，在固定資料上得到相同正確結果。
- 重播中止可恢復，重播同一 run 不重複增加結果；未知 schema 或 archive 缺口會阻擋成功狀態。
- 切換期間 query 仍可用，resume 後新舊邊界沒有遺漏／重算；以持續下單與 failpoint 驗證。
- 日結補算、DLQ redrive 與 replay 的稽核可追查到 event_id／run_id；新的 trace links 可關聯來源。

通過後 tag `stage-04-v1.0.0`。文章焦點：重播不只是 reset offsets，以及三種 checkpoint 與切換屏障。
