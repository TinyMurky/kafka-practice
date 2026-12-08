# 階段 06：Kafka 多副本與故障恢復

狀態：設計，尚未驗證。前置：[05](05-scaling-experiments.md)。此階段在本機實驗程序故障；整台主機、電源或磁碟故障需 10 的跨機驗證。

## 完整拓樸

```mermaid
flowchart TD
    CLIENT[k6／client] --> API[api x2]
    API --> PG[(PG x1：仍為單點)]
    PG --> PUB[publisher x2]
    PUB --> BOOT[kafka-1／2／3 bootstrap 列表]
    subgraph KF[3 個 KRaft combined 節點；各自獨立 volume]
      K1[kafka-1：broker＋controller]
      K2[kafka-2：broker＋controller]
      K3[kafka-3：broker＋controller]
      K1 <-->|副本／controller quorum| K2
      K2 <--> K3
      K3 <--> K1
    end
    BOOT --> KF
    KF --> S[realtime x3：sales-realtime-v1]
    KF --> A[archive x3：analytics-archive-v1]
    S --> PG
    A --> PG
    PG --> Q[query x2：dashboard]
    PG --> JOB[batch／replay／redrive job]
    API -.-> OBS[共同 OBS；JMX x3／PG exporter x1]
    PUB -.-> OBS
    KF -.-> OBS
    S -.-> OBS
    A -.-> OBS
    Q -.-> OBS
```

api=2、publisher=2、realtime=3、archive=3、query=2；PG=1；Kafka combined=3；OBS 各 1。client 暫時用明列的兩個 api/query 地址分流，09 再完善多入口 failover。

## Topic 與副本配置

| Topic | Partitions | RF | min ISR | Producers／consumers |
|---|---|---|---|---|
| orders.events.v1 | 6 | 3 | 2 | publisher x2；realtime group x3、archive group x3 |
| orders.sales.dlq.v1 | 6 | 3 | 2 | realtime；按需 redrive |
| orders.archive.dlq.v1 | 6 | 3 | 2 | archive；按需 redrive |
| __consumer_offsets | 3 | 3 | 2 | broker group coordinator 使用 |

每個資料 partition 在 3 brokers 上各有副本，leader 分散。起始 assignment：P0/P3 leader 在 broker1，P1/P4 在 broker2，P2/P5 在 broker3；正式觀察以 describe 的實際結果為準。

Producer `acks=all`、idempotence、適當 delivery timeout；topic `unclean.leader.election.enable=false`。ISR 不足 2 時停止接受該 partition 的成功寫入，保留 Outbox 待恢復。單 broker 故障、其餘 replicas 同步且 controller quorum 仍有多數時，預期可重新選 leader、恢復寫入；短暫失敗仍會出現。

KRaft controllers 也需要多數存活。3 controllers 失去 1 個仍有多數；失去 2 個不能宣稱可用。資料 RF 和 controller quorum 分別觀測。Combined 適合本機小型 lab，10 改成獨立 roles。[KRaft 官方文件](https://kafka.apache.org/41/operations/kraft/)

## 與前階段的狀態遷移

使用新的 isolated stage 環境與 topic-init，明確建立 RF3；既有 topic 不能只改 broker default 就宣稱副本已變 3。若要練 05→06 的原地遷移，另做 partition reassignment job，等待 ISR 完整、核對資料與 metadata，再做故障實驗。

每個 broker 保留自己的 node.id／cluster ID／data volume；正常重啟不重新 format metadata。內外 listeners、bootstrap 與 port 依共同契約，client 列出多個 bootstrap 地址，但 bootstrap 只負責初始發現，實際各 broker advertised 位址都必須可達。

PG schema、Outbox lease、consumer DB transactions 與 receipts 維持不變。多實例 consumer 透過 group 重分配 partitions；publisher 透過 PG claim 分工。

## 故障矩陣與觀測

| 實驗 | 預期觀察與資料核對 |
|---|---|
| 停止有 leader 的 broker | leader election、ISR 縮減、producer 重試；恢復後 catch up |
| 只剩 1 broker | min ISR／quorum 不足；API 的訂單＋Outbox 可保存，Kafka 寫入暫停 |
| 停止 1 個 realtime | rebalance 後其他實例接手，可能重讀但不重算 |
| 停止 1 個 publisher | lease 到期後其他 publisher 接手，可能重送 |
| 停止唯一 PG | 下單與統計寫入不可用；指出此階段高可用範圍 |

新增 Grafana：under-replicated partitions、offline partitions、ISR changes、controller 狀態、leader 分布、producer retries、group rebalances。量測「注入故障 → 新的訂單統計可見」的恢復時間，並核對故障前已確認訂單。

## 操作與完成條件

預計 `make experiment STAGE=06 CASE=broker-leader-failure`、`CASE=insufficient-isr`、`CASE=consumer-failover`。先低流量做受控故障，再與 05 相同負載比較 RF1／RF3 的延遲與 IO 成本。

完成條件：單 broker 故障可恢復、資料核對正確；不足副本時可靠停止發布而非回報假成功；重新加入節點後 ISR 補齊；能區分 controller 多數、資料副本與 PG 單點。沒有實測證據前不寫成零停頓／零資料損失保證。

通過後 tag `stage-06-v1.0.0`。下一階段替換 Outbox 的發布實作，維持相同事件契約與下游。
