# 階段 08：按資料所有權拆成微服務

狀態：設計，尚未實作／測試。前置：[07](07-cdc-outbox.md)。Kafka 不要求微服務；本階段刻意比較拆分前後的部署、資料與故障成本。

## 完整拓樸

```mermaid
flowchart TD
    CLIENT[client／k6] --> ORD[Order service：api x2]
    subgraph OWN1[訂單 owner；獨立 image／migration／連線]
      ORD --> OPG[(orders PG x1：orders_db)]
    end
    OPG -->|WAL／Outbox| CW[Connect workers x2；PG task x1]
    CW --> K[Kafka combined x3：events P6 RF3]
    CW <--> CI[3 個 Connect storage topics：RF3]
    subgraph OWN2[分析 owner；各入口獨立啟動]
      RT[realtime x3：sales-realtime-v1] --> APG[(analytics PG x1：analytics_db)]
      AR[archive x3：analytics-archive-v1] --> APG
      APG --> QUERY[query x2：dashboard]
      APG <--> JOB[batch／replay／redrive jobs]
    end
    K --> RT
    K --> AR
    RT --> SD[sales DLQ P6 RF3]
    AR --> AD[archive DLQ P6 RF3]
    CLIENT --> QUERY
    ORD -.-> OBS[共同 OBS；PG exporters x2／Kafka JMX x3／Connect JMX x2]
    CW -.-> OBS
    RT -.-> OBS
    AR -.-> OBS
    QUERY -.-> OBS
```

## 程序、topic 與 group

Order service 的 API=2；Analytics owner 的 query=2、realtime=3、archive=3。Connect=2 workers／1 source task；Go polling publisher=0。PG=2 獨立 instances，各有自己的 volume／schema versions；Kafka combined=3；共同 OBS 各 1。按需 jobs 同 07。

3 個業務 topics：orders.events.v1、orders.sales.dlq.v1、orders.archive.dlq.v1，均 P6／RF3／min ISR2。3 個 Connect storage topics：configs P1、offsets P3、status P3，RF3／min ISR2／compact。__consumer_offsets P3／RF3／min ISR2。

業務 groups 不變；新增微服務不代表需要新增 group。group 代表獨立消費用途，replica 是該用途的並行工作者。Connect worker group 仍 `kp-connect-workers-v1`。

## 模組、部署與資料分工

repo 保持一份 Go module，分出 orders、analytics、event contracts 與 infrastructure packages；各 owner 有自己的入口與 image build target。獨立 image／版本可以分開部署，並不是把每個 Go package 都拆成網路呼叫。

| Owner | 資料庫／表 | 對外 Interface |
|---|---|---|
| Orders | orders_db：products、orders、order_items、request_keys、outbox_events／outbox_deliveries | 下單／查訂單 HTTP、版本化訂單事件 |
| Analytics | analytics_db：投影、receipts、歸檔、日結、runs、routes、checkpoints、redrive audit | 統計／dashboard HTTP、replay／batch 管理命令 |

應用 runtime 的 DB 角色只取得自己 owner 所需表的權限。Analytics 完整地從事件取得統計所需欄位，缺欄位先演進事件契約，不在處理期間跨 DB JOIN。查詢訂單交給 Order HTTP；dashboard 查詢分析 DB。

初期各 owner 的不同入口可使用同一 image 的不同 command；兩個 owner 的 release 分開。共用 event contracts package 保持向後相容，消費者不必在 producer 部署當下同步升級。

## Migration 與既有資料轉移

`cmd/migrate --owner=orders` 指向 orders_db，analytics 指向 analytics_db。沿用各自 migration history；單一 migration 不跨兩個 DB transaction。

日常重現使用乾淨 stage 環境＋seed。另做真正資料遷移實驗，保留既有 Kafka cluster：

1. 記錄兩個 group／archive／投影邊界，pause API 與消費工作，drain 在途交易，暫停 connector。
2. 分別匯出 orders／analytics schema、資料與 migration history，還原到兩個新 instances，核對 row counts／hashes／已保存邊界。
3. logical dump 還原後的 PG 是新來源，不能沿用舊 cluster LSN 假裝連續。新 connector identity=`orders-outbox-v2`、source prefix=`kp-orders-source-v2`、slot／publication=`kp_orders_outbox_v2`；新的 initial snapshot 允許重送既有 Outbox。
4. 分別設定兩邊服務連線，啟動新 connector 與 consumers，既有 receipts 去重，確認無遺漏，再恢復下單與查詢。
5. 舊 DB 保留作回復證據；切回前需處理新 DB 已接收的訂單及進度，不能只把環境變數改回去。

source offsets 只可在同一資料來源身份下延續；PG failover 到同一 physical cluster 的 standby 和本階段 logical dump 到新 instance 是不同操作。

## 故障、壓測與完成條件

觀測資料以 owner／instance 區分：兩個 PG 的 pool wait／IO／locks、Order API latency、Analytics query latency、兩條 group lag 與歸檔完整性。OTel service.name 分出 orders-api、analytics-realtime、analytics-archive、analytics-query；共同 event_id／trace links 保留跨 owner 關係。

預計 `make experiment STAGE=08 CASE=owner-isolation`、`CASE=independent-release`、`CASE=db-split-migration`。

- 停止 analytics PG：下單與 Outbox 可繼續，分析 backlog 上升；恢復後追齊，核對結果。
- 停止 orders PG：新下單失敗，已有分析結果仍可查；已在 Kafka 的事件仍可消費。
- 升級 producer 添加可選欄位，舊 analytics 仍可工作；分別部署／回退有紀錄。
- 用 07 同 seed／流量對照 DB 資源隔離後的結果；觀察共享 Kafka／主機仍可能競爭。
- 搬遷前後訂單與統計正確，request keys、Outbox、receipts、archive checkpoint 沒有遺漏。

兩個 PG 仍各有一個資料節點；本階段的獨立性不等同資料庫高可用。通過後 tag `stage-08-v1.0.0`，文章討論實際增加的部署／migration／契約成本，以及得到的隔離能力。
