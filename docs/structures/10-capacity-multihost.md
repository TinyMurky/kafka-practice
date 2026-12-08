# 階段 10：跨主機壓測與容量研究

狀態：具體研究起始拓樸，尚未配置機器或壓測。前置：[09](09-end-to-end-ha.md)；額外主機／雲端支出需另行確認，這份文件不會自行配置資源。

## 本階段要回答的問題

把本機結果帶到實際故障域，量測 end-to-end 能承受的負載，辨識單一 PG source／CDC task、DB 寫入、Kafka、network 或 generator 的上限。百萬 events/sec 是待研究的目標，不把下面的節點數當成達標保證。

## 完整起始拓樸

```mermaid
flowchart TD
    LOAD[獨立 load generators x2] --> EDGE[HTTP proxies x2：跨主機；client failover]
    EDGE --> API[Order api x8]
    EDGE --> Q[Analytics query x4]
    API --> DBP[DB proxies x2：兩 owner listeners]
    Q --> DBP
    DBP --> OPG[Orders PG cluster x3]
    DBP --> APG[Analytics PG cluster x3]
    OPG <--> ETCD[etcd x3：跨故障域]
    APG <--> ETCD
    OPG --> CW[Connect workers x3／PG source task x1]
    SUP[cdc-supervisor x2] --> CW
    SUP <--> ETCD
    CW --> KB[Kafka brokers x6：rack-aware；P24 RF3]
    KC[KRaft controllers x3：獨立程序／資源] <--> KB
    CW <--> CI[Connect storage P1／P3／P3 RF3]
    KB --> RT[realtime x12：sales-realtime-v1]
    KB --> AR[archive x12：analytics-archive-v1]
    RT --> DBP
    AR --> DBP
    RT --> SD[sales DLQ P24 RF3]
    AR --> AD[archive DLQ P24 RF3]
    JOB[batch／replay／redrive：按需各 x1] --> DBP
    API -.-> OBS[每 app host Collector；集中 Tempo／Prometheus／Grafana]
    RT -.-> OBS
    AR -.-> OBS
    Q -.-> OBS
    CW -.-> OBS
    KB -.-> OBS
    KC -.-> OBS
    OPG -.-> OBS
    APG -.-> OBS
```

## 起始配置與部署映射

| 項目 | 起始數量／設定 |
|---|---|
| Kafka brokers | 6，各有獨立 data volume／網路可達 advertised address |
| KRaft controllers | 3，獨立 role／資源；不再使用 combined process |
| 業務 topics | orders.events.v1、兩個 DLQ；各 P24／RF3／min ISR2 |
| Internal topics | __consumer_offsets P3 RF3；Connect configs P1／offsets P3／status P3 RF3 |
| Order api／query | 8／4；依實測擴縮，不預設每實例吞吐 |
| realtime／archive | 各 12；24 partitions 提供重分配與擴充空間 |
| Connect／source | 3 workers、1 PG connector task；增加 workers 不解除 source 單 task 限制 |
| PostgreSQL | Orders、Analytics 各 3 節點 HA cluster |
| HTTP／DB proxies | 各 2，跨 host，保留雙入口 client 契約 |
| etcd／supervisor | 3／2，依單主機故障仍有 quorum 與接手者配置 |
| Load generators | 2 獨立於 app／DB／Kafka 的機器 |
| 觀測 | 每個 app host 一 Collector；集中 Tempo／Prometheus／Grafana 各 1；每 host 的 metrics 與每 JVM／PG exporters |

部署前先列出「程序 → 主機 → 儲存 → 故障域」實際表，決定需要幾台實體／虛擬機。角色數不等於機器數；共置節點會共享 CPU／IO／故障域，需在文章與實驗清楚揭露。

以下是完整角色配置的一份參考 inventory，尚未購置或建立；實際預算若需要合併主機，先修改配置與故障模型再實驗：

| 參考主機 | 數量 | 每台放置的角色 |
|---|---|---|
| kafka-1～6 | 6 | 各 1 broker／data volume／JMX endpoint |
| controller-1～3 | 3 | 各 1 KRaft controller／metadata volume／JMX endpoint |
| data-1～3 | 3 | 各 1 orders PG、1 analytics PG、1 etcd；各資料目錄隔離 |
| app-1～2 | 2 | 各 4 api、2 query、6 realtime、6 archive、1 supervisor、1 HTTP proxy、1 DB proxy、1 Collector |
| Connect 配置於 app-1／2 | 不增加主機 | app-1 放 2 workers，app-2 放 1；單 source task 隨 assignment 所在 |
| observation-1 | 1 | Prometheus／Tempo／Grafana 各 1，獨立觀測資料 volumes |
| load-1～2 | 2 | 各 1 generator；不兼任受測業務程序 |

此參考形狀合計 17 個主機角色位置，用來讓故障域與計數具體化，不是本機階段的資源要求。實際 CPU／RAM／disk／網卡配置由前階段量測的工作量與資源預算決定，尚無實測數值。controller／broker 分開是部署起點，也可研究共置的成本，但要重新揭露共享故障域。

Kafka 設定 `broker.rack` 對應主機／故障域，檢查每 partition 的 RF3 replicas 分布在不同可用故障域；不是只因有 6 broker 程序就能承受任意主機故障。PG、etcd 與入口 replicas 同樣檢查單主機停止後剩餘配置。

主線使用雙入口 client failover，若要單一公開網址，另外選定與驗證外部 HA LB／VIP 方案後更新本圖。初期不要求 Kubernetes；部署方式要能保存設定、健康檢查與可重現命令，跨機 Compose 各自的 network 不會自動互通。

## 研究順序

1. 同 09 功能與故障測試先跑通，驗證跨機網路／DNS／listeners。
2. generator 單獨驗證 offered load 能送出，量測實際 rate 與 dropped iterations。
3. Kafka-only 量測：固定 record bytes、key 分布、壓縮、acks、RF、partitions，分開測 producer／consumer。
4. end-to-end 量測：HTTP 下單 → 訂單 DB → CDC → Kafka → stream 可見與 archive 入庫，保留所有可靠性規則。
5. 找到第一個瓶頸，只改一項設定／實作／資源，再同條件重測；不因 Kafka-only 成績較高就忽略 source／DB。
6. 在可穩定解釋的負載下逐一做主機故障、恢復、lag 追趕與資料核對，記錄 headroom。

跨機的成立時間／處理時間相減會受到 clock skew 影響；檢查主機時間同步並記錄偏差，搭配 client probe 的單調時鐘耗時判讀，不把負延遲或時鐘偏差當成處理效能。

從目前可穩定承受的負載起步，依結果往 100／1,000／10,000 或更大推進，必要時加入中間階梯。穩態、突發、恢復追趕和歷史 replay 競爭 IO 分成不同實驗。

## 容量估算範例

假設序列化後每事件平均 **1 KiB**，單 topic 流量 **1,000,000 events/sec**，尚未考慮壓縮、索引、protocol、重送或 DLQ：

| 量 | 算式 | 約略值，十進位單位 |
|---|---|---|
| 入口 payload | 1,000,000 × 1,024 bytes/sec | 1.024 GB/sec |
| 一天邏輯事件資料 | 入口 × 86,400 sec | 88.47 TB/day |
| RF3 的 payload 儲存量 | 邏輯事件 × 3 | 265.42 TB/day |
| 兩個完整 consumer groups 的讀取 | 入口 × 2 | 2.048 GB/sec |

這些是數學下限，不是實測磁碟或網路需求，還沒包含 PG 訂單、Outbox、archive、replicas／WAL、traces 與備份。容量估算使用實際 payload histogram／compression ratio 改寫，不拿平均值掩蓋大事件。

初期每 partition 1 GiB 的 retention 大小門檻在這種流量下只涵蓋很短歷史；不能因 retention.ms 是 7 天就宣稱可讀 7 天。每次升載前重新計算 Kafka／Outbox／archive／WAL／OBS 的磁碟預算與停止條件。

## 若 source 或 archive 先達到上限

先量測單 Orders PG、單 WAL task 與單 Analytics PG 的可持續能力。增加 consumer 不會自動讓單一 source task 並行。可以研究來源分片、分析儲存變更、歷史事件外移到物件儲存、壓縮與不同序列化格式，但這些是下一個有證據支持的架構提案，不預先假裝本拓樸已解決。

引入分片前要重新設計 order 路由、全域 event identity、每來源 checkpoint、跨分片核對與 replay 邊界；引入另一儲存則需 migration／完整性驗證／恢復方案。每個新方案在實作前補齊 topic／程序／資料圖。

## 操作、證據與完成條件

預計 `make experiment STAGE=10 CASE=kafka-only`、`CASE=end-to-end-capacity`、`CASE=host-failure`；命令需先具備明列的機器 inventory，不能沿用本機 hostname 假設。

完成條件是產出可重現的容量研究：機器與故障域清單、來源／Kafka／下游各瓶頸的實測、實際負載與延遲、資源曲線、故障恢復與資料核對，以及下一個改善方向。若未達百萬，也需能用證據說明原因與所需改動；沒有負載或資源不夠的部分清楚標未驗證。

通過已訂定的研究範圍後保存 `stage-10-v1.0.0`。文章以實際結果、容量估算與限制為主，不將拓樸圖當效能保證。
