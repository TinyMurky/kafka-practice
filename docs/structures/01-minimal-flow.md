# 階段 01：最小可跑的訂單流程

狀態：設計，尚未實作／測試。前置：[共同契約](00-contracts.md)、[觀測設計](observability.md)。

## 本階段完成後能做什麼

建立與查詢訂單、查詢即時銷售統計、看到跨程序 trace、執行第一輪下單壓測。先理解 producer、topic、partition、broker、consumer、group 與 offset 的實際位置。

## 完整拓樸

```mermaid
flowchart TD
    K6[k6／HTTP client x1] --> API[Go api x1：含 producer 與 sales query]
    API -->|transaction：訂單＋items| PG[(PG x1：shop DB)]
    API -->|commit 後 publish，key=order_id| K[Kafka x1：broker＋controller]
    K --> T[orders.events.v1：P0／RF1]
    T --> C[Go realtime x1：sales-realtime-v1]
    C -->|逐筆 UPSERT| PG
    PG -->|sales_realtime| API
    API -.OTLP.-> OBS[OBS：Collector／Tempo／Prometheus／Grafana 各 x1]
    C -.OTLP／metrics.-> OBS
    PG -.PG exporter x1.-> OBS
    K -.JMX exporter x1.-> OBS
```

| 程序／job | 數量 | 設計 |
|---|---|---|
| api | 1 | net/http；同一程序內 publisher；查詢兩個 schema |
| realtime | 1 | group=`sales-realtime-v1`，取得 P0 |
| PostgreSQL | 1 | `shop` DB，orders／analytics schema；具持久 volume |
| Kafka | 1 | KRaft combined，持久資料／metadata volume |
| migrate／seed／topic-init | 各 1，執行後結束 | migrate 兩 owner；seed 固定商品；topic-init 顯式建 topic |
| OBS／exporters | [共同數量](observability.md) | k6 為按需 job；每個 Go 程序有 metrics endpoint |

| Topic | Partition | RF／min ISR | Producer | Consumer group／實例 |
|---|---|---|---|---|
| `orders.events.v1` | 1：P0 | 1／1 | api x1 | sales-realtime-v1／1 |

`__consumer_offsets` 使用共同配置；本階段沒有 DLQ／Connect topic。Producer 要求 broker ack；只有一個 broker，所以此 ack 不代表有其他機器的副本。

## 資料庫與流程

Migration 建立 products、orders、order_items、sales_realtime；欄位及 key 依共同契約。generation 起始固定 `live-v1`。API 保存訂單快照，consumer 依 UTC occurred_at 換算台北日期，原子 UPSERT `(date,country,order_type,currency)` 的 count 與 total。

正常流程：驗證商品 → PG transaction 保存訂單／items → commit → 發送 OrderCreated → Kafka ack → consumer 讀取 → PG 統計 commit → 提交下一個 offset → sales query 可見。

訂單成功的事實以 DB 為準。若 DB 已 commit 但 publish 失敗，API 仍能讓 client 用 order_id 查到訂單，另記錄 `event_delivery_failed`；這個原型沒有可恢復的待發事件紀錄。此故障缺口是 02 的起點，不把 API 回傳成功當成統計已完成。

## 限制與故障實驗

- 存訂單後、publish 前停止 API：可重現有訂單但無事件。
- 統計 DB commit 後、offset 提交前停止 realtime：可重現重讀／重算；本階段先沒有 event receipt。
- 停止 consumer 再恢復：在 retention 尚保留資料的條件下可追趕。
- 停止唯一 broker：Kafka 暫時不可用；此階段不具 broker 容錯。

原型需要顯式 failpoint 才能穩定重現中間位置；failpoint 僅在 lab 配置啟用。故障造成的遺漏或重算作為已知結果保存，正常流程仍須驗證成功。

## 啟動與實作順序

命令尚未實作，形式依共同契約：`make doctor` → `make lab-up STAGE=01` → `make seed STAGE=01 SEED=20261208` → `make smoke STAGE=01`。

1. 確認 Docker daemon 可用，先啟動 PG 並完成第一個 migration／status。
2. 實作 POST／GET orders、商品驗證與小量資料測試。
3. 啟動 Kafka、顯式建立 topic，實作 producer 與 realtime。
4. 加入 OTel context、metrics、JSON logs 與 Grafana 圖表。
5. 實作 smoke、固定 seed 核對與第一個 k6 情境。

## 實驗與完成條件

預計 `make experiment STAGE=01 CASE=publish-gap`、`CASE=consumer-redelivery`。先用小量訂單查看單筆 trace，再用 `make load STAGE=01 SCENARIO=baseline RATE=100` 作候選負載；資源不足就降低並記錄原因。

完成證據：正常情境訂單 count／金額與統計相同；可以指出 topic、P0、group 與當前 offset；看得見 HTTP 與非同步處理的延遲差別；兩個故障缺口可重現並解釋。尚不設定必須達到的 QPS。

通過後保存 `stage-01-v1.0.0`。部落格素材：一筆訂單旅程、初始架構與正常結果、刻意重現的雙寫缺口。下一階段加入可恢復發布與冪等處理。
