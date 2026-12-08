# 階段架構索引

狀態：全部為設計初稿；尚未建立應用程式、Compose、migration 或階段 tag。文件採已討論的十階段路線，每階段實作完都要能建立訂單、查詢訂單、查詢當階段統計並驗證資料。

## 先讀共同文件

- [共同契約](00-contracts.md)：資料庫、事件格式、topic／group 命名、處理語意、命令及環境隔離。
- [觀測與壓測](observability.md)：所有階段共同的觀測拓樸、指標與實驗方式。
- [版本與重現](versioning.md)：tag、worktree、環境與資料版本。

各階段圖中的 OBS 節點代表觀測文件定義的完整 stack。表格列出每階段的確切實例數；共同文件定義的資料結構與命令則以連結引用，作為該階段架構的一部分。

## 學習路線與起始拓樸

| 階段 | 文件 | Broker／controller | 訂單 topic partitions／RF | 長駐業務群組 | PostgreSQL |
|---|---|---|---|---|---|
| 01 | [最小流程](01-minimal-flow.md) | 1 個 combined 節點 | 1／1 | `sales-realtime-v1`，1 實例 | 1 instance，`shop` DB |
| 02 | [可靠處理](02-reliable-processing.md) | 1 個 combined 節點 | 1／1 | realtime，1 實例 | 同 01，加入 Outbox／冪等狀態 |
| 03 | [依用途分工](03-processing-modes.md) | 1 個 combined 節點 | 1／1 | realtime、archive，各 1 實例 | 同 02，加入完整事件歸檔及日結 |
| 04 | [Replay 與事件演進](04-replay-evolution.md) | 1 個 combined 節點 | 1／1 | 同 03；每次 replay 另建 group | 同 03，加入重建結果表及路由 |
| 05 | [流量與分區實驗](05-scaling-experiments.md) | 1 個 combined 節點 | 3／1；另測 1、6 | realtime、archive，各 3 實例 | 1 instance，量測寫入瓶頸 |
| 06 | [Kafka 高可用](06-kafka-ha.md) | 3 個 combined 節點 | 6／3 | realtime、archive，各 3 實例 | 1 instance，仍是單點 |
| 07 | [CDC publisher](07-cdc-outbox.md) | 同 06 | 6／3 | 同 06；Connect 自有 worker group | 同 06，啟用 logical replication |
| 08 | [微服務拆分](08-microservices.md) | 同 06 | 6／3 | realtime、archive，各 3 實例 | 2 instances：orders、analytics |
| 09 | [完整流程高可用](09-end-to-end-ha.md) | 同 06 | 6／3 | 同 08 | 2 個 HA cluster，各 3 個 PG 節點 |
| 10 | [多機與容量](10-capacity-multihost.md) | 6 brokers＋3 獨立 controllers | 24／3 | realtime、archive，各 12 實例 | 沿用 09 的 2 個 HA cluster |

RF 是 topic 的 replication factor；controller quorum 和資料副本是不同機制。Kafka 自動維護的 internal topics 不計入業務 topic 數，各階段另列其設定。

100 → 1,000 → 10,000 → 更大流量是探索方向。實驗逐級增加負載、記錄瓶頸；不將某個流量值和微服務、broker 數或某種架構硬性綁定。百萬 events/sec 是容量研究目標，並非這組本機設定能達到的承諾。

## 已確認的業務與合作規則

- 初期固定商品、模擬付款、API 優先；不需要先完成前端。階段 03 才加入小型商業 dashboard。
- 訂單可靠存入 PostgreSQL 後回應成功，統計允許稍後更新。可靠版保證保存待發事件並在依賴恢復後繼續交付。
- Go 為主；API 和 worker 獨立程序、同一 repo，後期再按資料所有權拆成微服務。
- Stream 做即時統計，micro-batch 歸檔分析事件，batch 做日結與核對；replay 重建新的統計結果。
- `country`、`order_type` 是分析維度。主 topic 使用 `order_id` key；另外安排 `country` key 的熱點對照。
- 日結依訂單成立時間與 `Asia/Taipei` 日期，儲存 UTC 時間；允許遲到事件補算。
- 錯誤事件可送入各處理路線的 DLQ，記錄統計不完整狀態，修正後補處理。
- 本機 Docker Compose 起步；後期跨機器驗證前先確定資源與支出。
- 使用者先實作，agent 說明、review 與協助排錯；討論時一次問一題。

## 可調整的設計起始值

下列是為了讓文件可實作而提出的起點，並非量測結論：初期金額統一 TWD、以分為最小整數單位；事件為 JSON；micro-batch 為 500 筆或 1 秒；topic retention 為 7 天搭配每 partition 1 GiB 的大小門檻；診斷流量 traces 全採樣，壓測另試 1%。每個實驗記錄實際設定與修改理由。

資料庫起始選 PostgreSQL 17 系列，以便後續驗證 failover logical slots。Go 起始使用 `net/http`、`pgx/v5`、`franz-go`、`goose/v3` 與 OTel SDK。階段 01 實作時鎖定實際依賴及映像版本；Go 版本以 repo 的 `go.mod` 為準，不在文件複製版本號。

## 每階段如何完成

1. 閱讀當階段圖、狀態轉換與故障限制。
2. 拆成小任務，由使用者實作與逐步驗證。
3. 使用固定 seed 跑端到端正確性，再執行當階段故障實驗。
4. 執行基準壓測，解讀圖表，記錄尚未解決的瓶頸。
5. 更新架構及 [實驗紀錄](../experiments/TEMPLATE.md)，在通過驗證的 commit 建立固定階段 tag。

目前沒有任何階段可以標成實測完成。下一步是階段 01 的第一個小任務。
