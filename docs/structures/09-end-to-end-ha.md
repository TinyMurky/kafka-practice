# 階段 09：包含 PostgreSQL 的完整流程高可用

狀態：候選完整架構，尚未實作／故障驗證。前置：[08](08-microservices.md)。先在本機低流量驗證程序故障；跨主機證據屬 10。

## 故障模型與目標

目標是單一業務程序／一個 PG 節點／一個 Kafka 節點／一個 etcd 成員／一個 proxy 故障後，自動恢復訂單與分析路線，核對故障前已確認訂單。短暫 timeout 與重試允許出現，實際恢復時間由實驗量測。

不把多節點同時故障、所有磁碟毀損、網路分區與任意手動強制 promotion 都當成同一保證。本機所有容器仍共享主機與儲存，不能代表主機容錯。可用性與保留已確認資料的選擇需由同步／quorum 設定明確表達。

## 完整拓樸

```mermaid
flowchart TD
    CLIENT[具有雙入口重試的 client／k6] --> H1[HTTP proxy A]
    CLIENT --> H2[HTTP proxy B]
    H1 --> API[Order api x2]
    H2 --> API
    H1 --> QUERY[Analytics query x2]
    H2 --> QUERY
    API --> D1[DB proxy A：兩個 owner listeners]
    API --> D2[DB proxy B：兩個 owner listeners]
    QUERY --> D1
    QUERY --> D2
    D1 --> OPG[Orders Patroni cluster：PG x3]
    D2 --> OPG
    D1 --> APG[Analytics Patroni cluster：PG x3]
    D2 --> APG
    OPG <-->|leader／租約；獨立 scope| ETCD[etcd quorum x3]
    APG <--> ETCD
    OPG -->|pgoutput／failover slot| CW[Connect workers x2：source task x1]
    SUP[cdc-supervisor x2：單一租約持有者] -->|發現 primary／slot 檢查／重連| CW
    SUP <--> ETCD
    CW --> K[Kafka combined x3：P6 RF3 minISR2]
    CW <--> CI[Connect storage：configs P1／offsets P3／status P3 RF3]
    K --> RT[realtime x3]
    K --> AR[archive x3]
    RT --> D1
    RT --> D2
    AR --> D1
    AR --> D2
    RT --> SD[sales DLQ P6 RF3]
    AR --> AD[archive DLQ P6 RF3]
    JOB[batch／replay／redrive／migration jobs] --> D1
    JOB --> D2
    API -.-> OBS[共同 OBS x1；PG exporters x6／Kafka JMX x3／Connect JMX x2]
    QUERY -.-> OBS
    RT -.-> OBS
    AR -.-> OBS
    CW -.-> OBS
    SUP -.-> OBS
    ETCD -.-> OBS
```

## 實例與儲存清單

| 程序 | 數量 | 職責與狀態 |
|---|---|---|
| HTTP HAProxy | 2 | 兩個入口；健康檢查／分流；config 相同 |
| DB HAProxy | 2 | 每個有 orders／analytics 兩個 listener；只路由目前健康 primary |
| Order api／Analytics query | 各 2 | 無本地 authoritative state；request key 在 DB |
| realtime／archive | 各 3 | consumer groups 各自 rebalance；寫 analytics primary |
| Connect workers | 2 | source task=1，offsets 在 Kafka；task 可重新分配 |
| cdc-supervisor | 2 | 使用 etcd lease 保證只有一個修改 connector 配置 |
| Orders PG＋Patroni | 3 | 一 primary＋兩 replicas，每節點獨立 data volume |
| Analytics PG＋Patroni | 3 | 同上，使用另一 scope／DB |
| etcd | 3 | 持久 quorum；兩個 Patroni scopes 與 supervisor lease |
| Kafka combined | 3 | 同 06 的副本／quorum |
| OBS | 各 1 | 診斷設施；不包含在本階段業務 HA 保證 |

business topics／consumer groups／Connect storage topics 數量同 08：3 個業務 topics P6 RF3／min ISR2，Connect storage P1/P3/P3 RF3，__consumer_offsets P3 RF3。沒有因 PG failover 建立新業務 group。

## 入口與連線切換

HTTP client 明列 proxy A/B，逾時用同 Idempotency-Key 重試；API 連線池明列 DB proxy A/B，query／workers 同理。proxy 依 Patroni primary 健康端點選寫入主庫；初期 query 也讀 primary，避免另外引入 replica stale-read 問題。

這是一個具有 client failover 的 lab 契約。若要讓一般瀏覽器只使用單一公開網域，需在 10 另選跨主機的 HA load balancer／VIP 等入口；單放一個 HAProxy 不能解決它本身的單點。禁止把一個 proxy 的成功結果當雙入口都已驗證。

## PostgreSQL replication／選主

起始採 PostgreSQL 17 系列＋Patroni＋etcd，兩個獨立 scopes。`synchronous_mode=true`、`synchronous_mode_strict=true`、`synchronous_node_count=1`、`synchronous_commit=on`、`check_timeline=true`。Patroni 依資格管理同步 standby 與 promotion；所有寫入使用相同耐久設定。

此選擇優先保護已確認的寫入：找不到合格同步副本時可能暫停寫入。同步複製不是任何故障下的零資料損失保證，取消中的 transaction 也可能結果未知；用 request key 查詢收斂，避免客戶端自行產生新訂單。[Patroni replication modes](https://patroni.readthedocs.io/en/latest/replication_modes.html)

DCS 失去多數、舊 primary 被隔離時，需驗證 demotion／fencing，防止兩個 primary 同時對外接受寫入。受控 partition 實驗與單純 kill 程序分開記錄；無法證明 fencing 的配置不能標記此情境完成。

## CDC 在 primary 切換後如何接續

同一 physical PG cluster 的 failover 保持 connector name／source identity／slot，不使用 08 新來源 snapshot 流程。新增的 failover slot 要求：

1. Debezium 設 `slot.failover=true`，所鎖版本支援 PG17 failover slots。
2. primary／standbys 配合 physical slots、`primary_slot_name`、`hot_standby_feedback` 與有效 `dbname`。
3. standby 啟用 `sync_replication_slots`；primary 的 `synchronized_standby_slots` 與可升級同步候選配合管理，避免已被 CDC 看見的交易尚未到可升級副本。
4. 驗證 replica 上 slot 已持久化且 `synced=true`；Patroni 的 slot 管理與手動配置不能互相覆寫。具體版本組合在實作時鎖定並測試。

這些是接續 WAL 的必要前提，僅有 PG primary 自動切換還不夠。[PG17 slot 同步](https://www.postgresql.org/docs/17/logicaldecoding-explanation.html)、[Debezium failover slots](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)

supervisor 持有 etcd lease 後發現新 primary，暫停 connector、檢查所需 slot／timeline／進度、將其連線指向新 primary，再恢復同一 connector。兩個 Connect REST endpoint 都可重試；leader supervisor 故障後另一個接手，更新需冪等。slot 不可接續時標 degraded，保留 Outbox 並進入明確恢復流程，不能自動建空 slot 然後宣稱無缺口。

`synchronized_standby_slots` 若等待已故障 replica，CDC 本身可能被阻塞；測試 replica 故障時配置協調與重新選同步候選，量測恢復時間。不得只測 primary kill 的一條正常路徑。

## Migration、備份與恢復

維持兩 owner 的 migration version table，migration job 經 DB proxies 只寫 primary，取得 migration lock 後執行。切換時失敗的 job 依 transaction／version 狀態重跑，不假設 SQL 執行回應遺失代表未執行。

每 owner 保存可驗證的 base backup 與必要 WAL，另在隔離環境演練 restore、訂單／Outbox／archive 核對及 CDC 新來源初始化。副本不是備份；本機同磁碟的備份只能驗證還原流程，不能證明主機毀損可恢復。備份保留／RPO／RTO 記錄實測，不預先填成功值。

## 故障矩陣與完成條件

觀測新增每 cluster 的 primary／timeline、同步 replica 資格與 replay lag、logical slot 同步／保留量、etcd quorum／leader、proxy 健康 backend、supervisor lease／connector 重連狀態。以故障時序標記對齊訂單可見延遲、HTTP 重試、Outbox／CDC lag；缺乏 telemetry 的區間標示為資料缺口。

預計 `make experiment STAGE=09 CASE=orders-primary-failure`、`CASE=analytics-primary-failure`、`CASE=proxy-failure`、`CASE=cdc-supervisor-failure`、`CASE=etcd-member-failure`、`CASE=replica-failure`、`CASE=restore`。

- 一次故障一個受測單元，持續下單與查詢，記錄失敗／恢復時間、request key 收斂及已確認訂單核對。
- Order primary promotion 後 CDC 自動接續，Outbox／source LSN／Kafka／archive／投影最終一致；暫停期間 backlog 可見。
- Analytics primary promotion 後既有 receipts 與 checkpoints 存在，重讀不重算，query 恢復。
- 一個 proxy 故障後 client／DB pool 自動換另一個，恢復後兩條入口都測試。
- quorum／同步副本不足時可靠拒絕或等待，不宣稱所有故障都持續可寫。
- supervisor／Connect worker 分別故障可恢復，不能依賴單一手動操作人員才能接續正常路線。

所有必要情境實測通過後才建立 `stage-09-v1.0.0`。若資源或組件相容性未滿足，保持該階段未完成並調整設計，不把只畫圖的流程標為高可用成果。
