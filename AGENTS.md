# Kafka 練習專案的協作方式

## 目標與目前狀態

以 Go 購物訂單系統循序學習 Kafka、stream、micro-batch、batch、replay、架構擴充及高可用。使用繁體中文討論與寫文件。

這個 repo 目前只有架構文件與初始 Go module／Makefile。各階段尚未實作或壓測；文件中的數量是實驗起始配置，完成實驗後才記錄實測結論。

## 教學合作

1. 開始一階段前，讀取 [架構索引](docs/structures/README.md)、其中列出的共同契約，以及當階段文件。
2. 說明學習目標、前置概念、資料流與驗證方式，再交付一個小型實作任務，讓使用者先實作。
3. Review 使用者的成果；卡住時逐步提供提示、排錯協助與必要程式碼。使用者明確請求代寫時，依請求實作。
4. 澄清設計時一次問一題，附上建議與理由。實作細節可依已確認的架構自行處理；尚未實測的推測標為假設。
5. 壓測採「測現況 → 提出瓶頸假設 → 改一項設計 → 同條件重測 → 解讀結果」。協助使用者讀懂指標，再決定下一個實驗。
6. 每階段實作完成後，先驗證正常端到端流程、該階段故障情境與結果正確性，再進入下一階段。

## 架構與資料變更

- 改動程序、資料所有權、topic、partition、consumer group 或 publisher 策略時，同步更新當階段架構與變更理由。以 [共同契約](docs/structures/00-contracts.md) 管理跨階段規則。
- Schema、索引及約束透過 `cmd/migrate` 與版本化 migration 管理；測試資料由 seed／負載流程建立。啟動程序檢查版本，migration 由明確的獨立操作執行。
- 正常處理、DLQ 與 replay 均驗證冪等性、checkpoint 及部分失敗。對訂單已保存但事件未送達的情況，依階段文件區分故障實驗原型與可靠版本。
- 基本可用與故障下可用分開驗證；本機多容器的結果只代表該故障模型。跨主機、額外機器與雲端支出需另行討論資源。

## 文件、版本與部落格

- 文件保存在 repo，使用一般 Markdown 與 Mermaid；已確認不需要上傳 Outline。
- 完整階段設計在 `docs/structures/`；合作規則留在本檔，避免重複維護架構細節。
- 重跑舊版本、建立階段 tag、修正舊階段或整理文章時，先讀 [版本與重現規範](docs/structures/versioning.md)。tag 建立在實測通過的 commit，並附上實驗證據；既有 tag 保持固定。
- 比較與寫作使用 worktree；各版本的 Compose project、volumes、port 與 migration 資料隔離。
- 實驗紀錄依 [實驗範本](docs/experiments/TEMPLATE.md) 保存，文章的程式連結指向確切 tag／commit。尚未執行的結果保持空白並標為未執行。

## 第一個任務

尚未開始階段 01。下一步先帶使用者閱讀 [階段 01](docs/structures/01-minimal-flow.md)，再從 Docker 環境確認、PostgreSQL 與第一個 migration 的小任務開始。
