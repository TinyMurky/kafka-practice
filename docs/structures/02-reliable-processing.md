# 階段 02：Outbox、冪等、重試與 DLQ

狀態：設計，尚未實作／測試。前置：完成 [01](01-minimal-flow.md)，沿用 [共同契約](00-contracts.md) 與 OBS。

## 本階段完成後能做什麼

保留訂單與統計功能；Kafka 暫停時先保存訂單及待發事件，恢復後補送。事件重送與 consumer 重啟後不重複加總。永久壞事件進入可查詢、可補處理的 DLQ。

## 完整拓樸與實例

```mermaid
flowchart TD
    CLIENT[k6／client x1] --> API[api x1：HTTP idempotency]
    API -->|同一交易：訂單／request key／Outbox| PG[(PG x1：shop)]
    PG -->|claim 待發事件| PUB[publisher x1：lease／retry]
    PUB -->|key=order_id，確認 ack| T[Kafka x1：orders.events.v1 P0 RF1]
    PUB -->|獨立更新交付狀態| PG
    T --> C[realtime x1：sales-realtime-v1]
    C -->|receipt＋統計同交易| PG
    C -->|永久壞事件| D[orders.sales.dlq.v1：P0 RF1]
    D --> R[redrive job x1：人工選定任務]
    R -->|呼叫統計處理 module| PG
    PG --> API
    API -.-> OBS[共同 OBS stack x1]
    PUB -.-> OBS
    C -.-> OBS
    PG -.PG exporter x1.-> OBS
    T -.JMX exporter x1.-> OBS
```

長駐：api／publisher／realtime 各 1、PG 1、Kafka combined 1、共同 OBS；migrate／seed／topic-init／redrive 為一次性 job。

| Topic | Partitions | RF／min ISR | Producer | Consumer |
|---|---|---|---|---|
| orders.events.v1 | 1 | 1／1 | publisher x1 | sales-realtime-v1，1 實例 |
| orders.sales.dlq.v1 | 1 | 1／1 | realtime | redrive-sales-<run_id>，按需 1 實例 |

## 資料與狀態轉換

新增 request_keys、outbox_events、outbox_deliveries、projection_receipts、redrive_audit。API 以單 transaction 保存 request key、訂單／items、不可變 Outbox 事件及初始 pending delivery，commit 後直接回應；不等待 Kafka。

publisher 起始輪詢 100ms、每次最多 claim 100 筆、lease 起始 30 秒。短 transaction 使用 `FOR UPDATE SKIP LOCKED` claim 並寫 lease，commit 後做網路發送，不把 DB row lock 持續跨 Kafka IO。收到 ack 才寫 published_at；失敗退避重試；過期 lease 可重新 claim。逾時後原 worker 仍可能發送，靠事件冪等處理重複，不能把 lease 當成跨系統 exactly-once。

realtime 在同 transaction 以 receipt 唯一鍵判斷是否新事件，再更新統計。相同 ID 不同 payload hash 送契約錯誤處理。DB commit 後才提交 Kafka offset，失敗則重讀。第一版每訂單只有一事件；未實作多事件 aggregate 排序。

永久壞事件依共同 DLQ envelope 轉送，ack 後才前進；DB 斷線等暫時故障不直接變成壞資料。redrive 直接呼叫同一統計 Interface，保存稽核與 receipts；不把修復事件廣播回正式 topic，避免其他 group 誤收修正副本。

## 觀測與執行

沿用共同命令 `STAGE=02`。新增 `CASE=outbox-before-publish`、`CASE=publish-before-mark`、`CASE=db-before-offset`、`CASE=dlq-before-offset`、`CASE=http-timeout-retry`。

Trace 必須從 API 保存的 Outbox context 接到 publisher，再透過 headers 接到 realtime。圖表增加 pending age、leases、重試、duplicate receipts、DLQ 成功／失敗，以及 request key 衝突。

## 完成條件與限制

1. 同 request key 重試，只成立一張訂單；不同 request 內容使用相同 key 得到 409。
2. Kafka 停止時 PG 可接單；恢復後所有 pending 事件補送，統計正確。
3. 發送成功但未標記、統計成功但未提交 offset，重啟後結果各只計一次。
4. 壞事件被保存到 DLQ，後續事件可前進；DLQ 發送失敗時來源進度保留；補處理後核對正確。
5. 負載結束後比對訂單、Outbox、receipts 與統計，不以 Kafka delivery 數等同訂單數。

仍為單 PG／單 broker，本階段處理的是可恢復流程；PG 無法寫入時不能接新單，磁碟資料全部遺失也不在此階段容錯範圍。

通過後 tag `stage-02-v1.0.0`。文章用四個 failpoint 對照 01 與 02 的差異；下一階段加入第二個獨立消費用途。
