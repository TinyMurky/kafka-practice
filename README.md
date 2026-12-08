# Kafka Practice

以 Go 購物訂單系統練習 Kafka，從單 broker 的可跑流程，逐步加入可靠處理、不同處理模式、replay、擴充、CDC、微服務與高可用。

**目前狀態：設計完成初稿，程式尚未實作，所有壓測尚未執行。** 本 repo 目前的 `Makefile` 只有 help；文件中的啟動與實驗命令是後續實作契約，並非已存在的功能。

- [十個階段的架構索引](docs/structures/README.md)
- [第一階段：最小流程](docs/structures/01-minimal-flow.md)
- [共同資料、事件與執行契約](docs/structures/00-contracts.md)
- [觀測與壓測設計](docs/structures/observability.md)
- [階段切換、worktree 與部落格重現](docs/structures/versioning.md)
- [實驗紀錄範本](docs/experiments/TEMPLATE.md)
- [Agent 協作規則](AGENTS.md)

每階段都有完整的正常流程與可驗證成果；「完成實作後可以跑」和「目前已經可以跑」是兩個不同的狀態。後期拓樸的實例數是具體的實驗起點，容量必須用實測確認。
