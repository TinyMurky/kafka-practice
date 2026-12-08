# 階段切換、worktree 與部落格重現

狀態：操作規範；目前 repo 尚無 commit 或 tag。此文件的範例需在相應階段實作、驗證與 commit 後才可使用。

## 主線、tag 與修正版

沿單一開發主線累積能力。每階段經驗證後，保存 annotated tag，例如 `stage-01-v1.0.0`、`stage-02-v1.0.0`。tag 對應程式、migration、Compose、設定、文件與測試腳本的同一份快照。

已發布文章的 tag 保持固定；修正舊階段使用修正 branch，完成後新增 `stage-01-v1.0.1`。文章可註明原始版與修正版差異，避免同一連結在不同時間指向不同程式。commit／push／tag 發布依使用者明確要求操作，文件建立不等於現在建立這些版本。

## 回到某一階段

當 `stage-01-v1.0.0` 已存在時：

```bash
git worktree add --detach ../kafka-stage-01 stage-01-v1.0.0
```

回顧資料夾可查看程式、執行既有測試與重跑實驗；目前開發資料夾繼續保留工作。需要修改舊版時建立 branch：

```bash
git worktree add -b fix/stage-01-observation ../kafka-stage-01-fix stage-01-v1.0.0
```

相較反覆切換有未提交改動的資料夾，worktree 讓對照版本各有自己的工作目錄。不同目錄仍共享同一份 Git repository 的物件與 refs。[Git worktree](https://git-scm.com/docs/git-worktree)

## 程式、環境、資料三者一起切換

| 層次 | 保存內容 | 隔離方法 |
|---|---|---|
| 程式 | Go、測試、事件格式、文件 | 固定 tag／worktree |
| 環境 | Compose、映像 digest、設定、ports | stage＋revision 專屬 project |
| 資料 | schema 版本、seed、Kafka logs／offsets、投影 generation | project 專屬 volumes，或具 manifest 的備份 |

Compose project 名使用 `kp-s01-v1-0-0`。network 與 named volumes 依 project 加前綴；可寫 bind mount 路徑也區分 revision。避免全域固定名稱或共用 external volumes。[Compose project name](https://docs.docker.com/compose/how-tos/project-name/)

不同 project 不會自動解決 host port 衝突；依 [共同 port 配置](00-contracts.md) 指定 base，Kafka advertised listeners 同步更新。平常只啟動一個階段；要對照才同時啟動兩份，先確認記憶體與磁碟。

重跑舊版使用該 tag 的 migration 與全新 volumes，不把已被後期修改的 DB 直接交給舊程式。要驗證升級路徑，另開獨立實驗：還原上一版資料備份、套用新版 migration、核對結果。

## 各 tag 的重現契約

每個已驗證 tag 須能在該 worktree 執行相同形式的 doctor／lab-up／seed／smoke／load／verify／lab-down。入口實作見 [共同命令契約](00-contracts.md)；目前尚無這些 Make targets。

tag 前的 manifest 保存：

- commit SHA、tag、stage、驗證日期、實驗 ID。
- `go.mod`／`go.sum`、容器映像完整版本與 digest；避免浮動 `latest`。
- Compose 解析後的非敏感設定摘要、topic／group 拓樸、migration versions。
- seed、資料量、country／order_type 分布、payload bytes 分布、測試持續時間。
- 主機／WSL／Docker 資源限制、CPU／RAM／disk、trace 採樣率。
- 正常流程、故障恢復、資料正確性檢查與結果所在路徑。

映像鎖版不保證 registry 永遠保留該映像；正式發表時可另保存可重建 Dockerfile、來源版本與映像封存方式。硬體和排程差異也會影響數字，文章的結果需附條件。

## 部落格的章節素材

每階段文章建議串起：問題 → 當時架構 → 假設 → 實作取捨 → 實驗 → 圖表 → 解讀 → 限制 → 下一個問題。圖表引用當次 commit，實驗資料保存來源與產生方式。

文章中的程式連結指向 tag／commit；不要只連開發主線。寫作草稿是後續任務，目前只建立保存規範，不預先編造測試結果或文章結論。
