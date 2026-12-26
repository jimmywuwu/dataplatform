# Handoff：python-batch 引擎（2026-12-26）

為了 [finance_pipeline](https://github.com/jimmywuwu/finance_pipeline)（以 DuckDB 為運算的投資數倉），在平台上新增第三種引擎 `python`，任務類型為 `python-batch`。

## 做了什麼

**API**（`internal/api`）：
- `JobConfig.Python`（`PythonSpec{cpu, memory, timeoutMinutes}`）。預設值是 1 CPU、1g 記憶體、60 分鐘。驗證範圍：CPU 1 到 8、逾時 1 到 1440 分鐘。
- 程式檔只接受 `.py` 或 `.pyz`（zipapp）。
- `conf` 對 python 任務代表**環境變數**：key 必須符合 `^[A-Z_][A-Z0-9_]*$`，而 `AWS_*`、`DP_*`、`S3_ENDPOINT` 由平台注入，使用者不能覆寫。
- `Engines` 新增 `{"python","3.12","dataplatform/python-runtime:3.12-1"}`。資源估算和 Submit 時的引擎判斷都已支援 python。

**K8s**（`internal/k8s`）：
- `PythonJob()` 產生 `batch/v1` Job，設定如下：
  - init container 從 S3 下載程式檔，沿用 `fetchInit`，不經過 shell。
  - 主容器 `main` 執行 `python /artifacts/<file> <args>`。
  - `backoffLimit: 0`：失敗就回報，不偷偷重試。
  - `activeDeadlineSeconds` 取自 `timeoutMinutes`，`ttlSecondsAfterFinished` 沿用平台的 TTL。
  - requests 等於 limits。
- 注入的環境變數：S3 憑證（來自 secret）、`S3_ENDPOINT`、`DP_INSTANCE_ID`、`DP_JOB_ID`、`DP_JOB_VERSION`、`DP_WORKLOAD`。
- `MapJob()` 的狀態對應：Complete 對到 SUCCEEDED；Failed 對到 FAILED，訊息為 reason 加 message；`ready>0` 對到 RUNNING；其他都是 SUBMITTED。
- Logs 用 `job-name=<ref>` 找 pod，讀 `main` 容器。ProxyUI 對 python 任務直接回錯誤，因為沒有 web UI。
- 停止任務會刪掉 Job，走背景刪除傳播。

**Runtime image**：
- 原始碼在 `deploy/python-runtime/`：python 3.12-slim，加上 duckdb 1.5.6（預先裝好 httpfs extension，任務執行時不必再下載）和 boto3 1.45.8，以 uid 1000 執行。
- 用 `make python-runtime` 建置並 load 進 kind。**本機已經 build 並 load 完成。**

**Web**：
- 任務類型下拉選單新增「Python 批次（DuckDB）」，並有 Python 專用的資源欄位（CPU、記憶體、逾時）。
- python 任務不顯示主類別欄位，conf 欄位改標為環境變數，也不顯示 Spark/Flink UI 的連結。
- 新增 `py` 引擎圖示。`tsc` 和 `pnpm build` 都通過。

**測試**：
- 新增 `internal/api/python_test.go`，涵蓋設定驗證、預設值和 Submit。
- `internal/k8s/spec_test.go` 新增 `TestPythonJobShape` 和 `TestMapJob`。
- `go test ./...` 全部通過。

## 還沒做或沒驗證

- **還沒在叢集上真的跑過 python Job**。目前只驗證到 spec 單元測試，以及 image 已經 load 進 kind。下一步：
  1. 用 `K8S_ENABLED=true` 啟動 API。
  2. 上傳 `fp.pyz`。
  3. 建立 python-batch 任務並執行。
  4. 確認 init container 下載成功、狀態對應正確、logs 讀得到，以及停止任務會刪除 Job。
- **kind 的 pod 能不能連外網沒確認過**。finance_pipeline 需要連到 SEC、Yahoo、FRED。
- **cron 還沒有實作**：`Trigger: "cron"` 目前只出現在種子資料裡。finance_pipeline 需要每天跑一次。
- **MCP 的 `list_engines` 會自動列出 python**，因為它讀的是 `Engines`。但其他工具的描述文字裡沒有提到 python。

## 注意

根目錄的 `tatefulset.spec.replicas` 是之前就存在、未被追蹤的檔案，跟這次的改動無關，所以沒有 commit。
