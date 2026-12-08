# 觀測與壓測

狀態：共同架構規格，尚未部署。目標是讓使用者觀察自己的設計，能用證據解釋一次改動是否有幫助。

## 所有階段的 OBS 拓樸

```mermaid
flowchart LR
    LOAD[k6：HTTP 下單與查詢] --> APP[API／publisher／workers／jobs]
    APP -->|OTel spans，OTLP| COL[OTel Collector x1]
    COL --> TEMPO[Tempo monolithic x1：local volume]
    APP -->|metrics endpoint| PROM[Prometheus x1]
    EXP[Kafka JMX exporter／PG exporter／主機 metrics] --> PROM
    COL -->|自身 metrics| PROM
    PROM --> GRAF[Grafana x1]
    TEMPO --> GRAF
    APP --> LOG[stdout JSON logs：trace_id／event_id／order_id]
```

箭頭表示資料傳輸方向；Grafana 主動查詢 Prometheus／Tempo。圖中 APP 依每階段表格展開，所有長駐業務實例都要被 discover／scrape；不能因為 replica 增加仍只看到一個實例。

OpenTelemetry SDK 負責產生並匯出 traces；Collector 負責接收與轉送；Tempo 儲存 traces，Grafana 呈現。Prometheus 收集應用 metrics 與 exporters。OTel 不取代儲存與查詢 backend。[OTel 定義](https://opentelemetry.io/docs/what-is-opentelemetry/)

Tempo 採單程序 `target=all`、local filesystem，與業務 Kafka 獨立；實作時確認所鎖版本的 monolithic 設定。現行部署模式文件說明此模式不需 Kafka；microservices 模式則有不同依賴。[Tempo 部署模式](https://grafana.com/docs/tempo/latest/reference-tempo-architecture/deployment-modes/)

每階段 OBS 起始數量：Collector／Tempo／Prometheus／Grafana 各 1；每個 Kafka JVM 各 1 組 JMX exporter endpoint；每個 PG 節點各 1 組 PG exporter；本機主機 metrics collector 1，10 的每台機器各 1。Prometheus 起始 scrape interval 5 秒、retention 24 小時，Tempo traces 保留 24 小時。日誌先用 stdout 與 Compose logs 查詢，文章需要的片段另行保存。

OBS 是診斷設施，01～09 不宣稱這套單實例監控本身高可用。Collector/backend 故障時 OTel 使用有界 queue 與 timeout，telemetry 不可無限阻塞訂單交易。監控缺口要標出，不能把「沒有資料」解讀成系統沒有錯誤。

## Metrics：先回答問題再增加圖表

| 問題 | 起始指標與觀察 |
|---|---|
| 流量是否真的送進來？ | k6 offered rate、實際開始／完成 requests、dropped iterations、API accepted orders/sec |
| API 是否變慢？ | request duration histogram、p50/p95/p99、HTTP 錯誤與 client timeout |
| Kafka 是否接住？ | producer ack latency／errors／retries、record bytes、broker bytes in/out |
| 哪個 consumer 跟不上？ | 每 group／topic／partition 的 lag、處理速率、DB 已套用位置、commit failure、rebalance |
| Dashboard 多久看到訂單？ | order accepted／occurred 到 projection applied；另以小量 probe 輪詢查詢 API 量測 visible latency |
| Outbox 是否堆積？ | pending count、oldest pending age、publisher attempts、lease expiration |
| 歸檔是否完整？ | archive next_offset、來源 earliest/end offsets、最近 flush、資料缺口、payload hash 衝突 |
| 壞資料是否被隱藏？ | DLQ publish／failure、unresolved errors、redrive 成功／失敗 |
| DB 是否成為瓶頸？ | pool wait、transaction／flush duration、batch size、locks、deadlocks、IO／WAL、query plan |
| 基礎設施如何？ | CPU、memory、swap、disk available、disk throughput／latency、network |
| 改善是否轉移成本？ | 同流量下資源、寫入數、延遲、throughput、正確性一起比較 |

Prometheus labels 使用 route、status_class、group、topic、partition、instance 等有界值。`order_id`、`event_id`、`trace_id` 放 logs／trace attributes，避免每筆訂單建立新 metric series。

## Traces：觀察個別事件

下單 span 包含業務驗證與 PG transaction；publisher 另有 publish span，consumer 有 process 與 DB write span。保存 Outbox 時帶入 trace context，再透過 Kafka headers 傳遞，consumer 抽取後建立 parent/link。所有步驟都必須有相容 instrumentation，不能假設 broker 會自動補上。[OTel 訊息語意](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/)

micro-batch 使用 batch span，link 該批事件的 context；batch／replay 建立新 trace，帶 run_id 與來源邊界。相隔幾天的重播不是讓原 HTTP request span 一直開著。[Trace data model](https://opentelemetry.io/docs/specs/otel/trace/data-model/)

診斷小流量先 100% 採樣。高流量測試另外比較 1% head sampling 與全採樣的成本；採樣率寫入實驗。trace 不能保證看到所有失敗，也不能單靠 trace 代替 lag、歸檔完整性及數值核對。

## 壓測循環

1. 定義一個問題，例如「consumer 增加到 3 個有沒有用」。
2. 固定程式版本、payload、seed、流量分布、硬體、採樣與持續時間。
3. 起始 warm-up 30 秒，低流量基準持續 2 分鐘；更長穩態先設 5 分鐘，依資源與問題調整。
4. 保留目前架構的基準，再只改一個主要變因重測。
5. 停止送新單，等待下游追完或記錄追不完的原因，再做完整數值核對。
6. 保存實測結果，根據結果選下一項改動。沒有改善也是有效結論。

HTTP 入口用 k6 arrival-rate 模式，讓「預計送入」和「實際送入」都看得見；VU 不足的 dropped iterations 是壓測器限制訊號，不應當成服務成功處理了目標流量。[k6 metrics](https://grafana.com/docs/k6/latest/using-k6/metrics/reference/)

100 → 1,000 → 10,000 是候選階梯，可加入 10、50、200、500。若在 100 已出現瓶頸就先解讀，不硬推下一檔。額外做 burst、慢 consumer、停止依賴、恢復後追趕。01 原型的故障結果要與 02 可靠版區分。

Kafka-only capacity 使用 Kafka producer/consumer performance tools 或專用 Go generator，繞過 API／PG，作為隔離瓶頸的實驗；其結果不能當整條購物流程的容量。10 的 generator 放獨立機器，確認 client 本身有餘裕。

## 正確性核對

負載端記錄 request_key、order_id、預期金額與維度；逾時單以相同 key 查詢收斂結果，不能直接當成不存在。比對已成立訂單、Outbox 邏輯事件、成功歸檔事件、投影 receipts 與銷售結果。Kafka delivery 數可能因重送大於邏輯事件數。

日結與 replay 使用固定日期、來源 offset 邊界、相同 schema／計算版本及完整性證據。壞事件未修復、archive 尚未追完或 retention 有缺口時，結果標示 incomplete；修復後重新計算再驗證。

每階段的必要功能／故障檢查是完成條件。吞吐與延遲數值是實驗結果；實測建立基準後，才共同選擇有意義的效能門檻。

## 實驗產物

依 [範本](../experiments/TEMPLATE.md) 在 `docs/experiments/stage-NN/<experiment-id>/` 保存 Markdown 摘要、精簡 CSV／JSON、圖表與設定。大型原始 telemetry 放本機 artifact 目錄，在摘要記檔案校驗碼與保存位置；不把整個 DB volume 或大量 traces 提交到 repo。
