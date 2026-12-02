# Transaction Daily Summary Pipeline

[English](README.md) | **繁體中文**

以 Apache Airflow 實作的每日批次 Pipeline：讀取來源系統每天拋送的交易 CSV，進行資料檢查與清理，產出「每日成功交易彙總」，並在每次執行時回溯重算前兩個交易日，處理晚到與更正的資料。

## 情境

- 來源系統每天 **00:00（UTC+8）** 拋送一份交易檔，檔名為 `transactions_YYYYMMDD.csv`，`YYYYMMDD` 是**拋送日期**，內容是**前一天**的交易。
  例如 `transactions_20260602.csv` 在 6/2 00:00 送達，內容是 6/1 的交易。
- Pipeline 每天 **00:30（UTC+8）** 執行，處理當天凌晨送達的檔案。
- 來源資料並不乾淨：同一筆交易可能重複出現、隔天才送達、在之後的檔案中被更正，也可能有格式錯誤或無法使用的檔案。
- `sample_data/` 是用 [scripts/generate_sample_data.py](scripts/generate_sample_data.py) 產生的假資料，刻意放入上述各種問題（見 3.1 節）。

### 目標

1. 檢查檔案，有問題時判定失敗並發出告警：
   - 檔案小於 50 bytes
   - header 以外沒有資料
   - 缺少必要欄位
2. 依交易日期產出每日成功交易彙總：`transaction_date`、`transaction_count`、`total_amount`。
3. 每次執行時，重算本次涉及的交易日期，以及前兩個交易日。
4. 支援指定日期重新執行（backfill / rerun），重跑結果一致。
5. 失敗時告警，並保留排查與日常維運需要的資訊。

---

## 1. 環境需求

| 項目 | 需求 |
|---|---|
| Docker Desktop | 需包含 Docker Compose v2 以上 |
| 記憶體 | 分配給 Docker 至少 4 GB |
| 磁碟 | 至少 10 GB 可用空間 |
| Port | `8080` 未被占用（Airflow Web UI） |

本機不需要安裝 Python 或 Airflow，所有元件都在容器內執行。

## 2. 使用版本

| 元件 | 版本 |
|---|---|
| Apache Airflow | 2.11.2（image：`apache/airflow:2.11.2-python3.12`） |
| Python（容器內） | 3.12 |
| Executor | LocalExecutor |
| Metadata DB | PostgreSQL 13 |
| 開發測試環境 | macOS、Docker 29.9.3、Docker Compose v5.7.0 |

處理邏輯只使用 Python 標準函式庫（`csv`、`decimal`、`datetime`、`json`），沒有額外的依賴套件。

## 3. 專案結構

```
transaction-pipeline/
├── dags/
│   └── transaction_daily_summary.py   # DAG 與所有處理邏輯
├── scripts/
│   └── generate_sample_data.py        # 產生 sample_data/ 的假資料
├── sample_data/                       # 輸入檔案（掛載到容器內 /opt/airflow/data/input）
├── output/                            # 輸出結果（掛載到容器內 /opt/airflow/data/output，執行後產生，不納入 git）
│   ├── daily_summary.csv              # 每日成功交易彙總
│   ├── rejected_YYYYMMDD.csv          # 該日檔案中被排除的資料與原因
│   └── alerts.jsonl                   # 告警紀錄
├── docker-compose.yaml
├── README.md                          # English
└── README.zh-TW.md                    # 繁體中文
```

### 3.1 產生 sample data

```bash
python3 scripts/generate_sample_data.py                     # 預設：資料日期 6/1 起，5 天正常檔案 + 2 個問題檔案
python3 scripts/generate_sample_data.py --days 10 --seed 7  # 產生 10 天、另一組亂數的資料
```

- 只使用 Python 標準函式庫，本機有 Python 3.10 以上即可執行。
- random seed 固定，同樣的參數每次都會產生完全相同的檔案。
- 執行時會先刪除輸出資料夾中既有的 `transactions_*.csv`，再寫入新檔案。
- 執行完會印出放入了哪些異常資料，以及**預期的 `daily_summary.csv`**，可以用來和 Pipeline 的輸出比對。
- 預設產生的 7 個檔案：

  | 檔案 | 資料日期 | 內容 |
  |---|---|---|
  | `transactions_20260602.csv` ～ `0606` | 6/1 ～ 6/5 | 每天 15～25 筆交易，異常資料集中在前 3 個檔案 |
  | `transactions_20260607.csv` | 6/6 | 只有 header |
  | `transactions_20260608.csv` | 6/7 | 格式錯誤，只有 `id` 欄位 |

## 4. 啟動方式

在專案根目錄執行：

```bash
# 1. 設定容器使用者 UID，讓容器寫出的檔案擁有者是本機使用者
echo "AIRFLOW_UID=$(id -u)" > .env

# 2. 建立資料夾（先自己建立，避免 Docker 以 root 身分自動建立而無法寫入）
mkdir -p output logs plugins config

# 3. 初始化 Metadata DB 並建立管理員帳號（只需執行一次）
docker compose up airflow-init

# 4. 啟動 Airflow
docker compose up -d
```

啟動後開啟 http://localhost:8080，帳號與密碼皆為 `airflow`。

相對於 Airflow 官方 docker-compose 範本，主要做了這些調整：

| 設定 | 值 | 原因 |
|---|---|---|
| `AIRFLOW__CORE__EXECUTOR` | `LocalExecutor` | 單機執行即可，移除 Redis、Celery worker、Flower |
| `AIRFLOW__CORE__DEFAULT_TIMEZONE` | `Asia/Taipei` | 來源系統與排程時間皆為 UTC+8 |
| `AIRFLOW__CORE__LOAD_EXAMPLES` | `false` | 範例 DAG 的 `start_date` 為 `datetime.min`，搭配 UTC+8 時區時，轉換成 UTC 會溢位而 import 失敗 |
| volumes | `./sample_data`、`./output` | 讓容器讀得到輸入檔、寫得出結果 |

停止服務：`docker compose down`（保留執行紀錄）。若要連 Metadata DB 一起清除，使用 `docker compose down -v`。

## 5. Pipeline 設計

### 5.1 排程與日期

- `schedule="30 0 * * *"`，時區為 `Asia/Taipei`：每天 00:30（UTC+8）執行。
- 每次執行的資料區間是「前一天 00:30 ～ 當天 00:30」：
  - **讀取的檔案** = `data_interval_end` 當天拋送的檔案
  - **資料日期** = 檔案日期的前一天 = `logical_date`（區間起點）的日期

  | 排程執行時間 | logical_date | 讀取的檔案 | 資料日期 |
  |---|---|---|---|
  | 6/2 00:30 | 6/1 00:30 | transactions_20260602.csv | 6/1 |
  | 6/3 00:30 | 6/2 00:30 | transactions_20260603.csv | 6/2 |

- 日期一律在台北時區計算。不使用 `{{ ds }}`，因為 `ds` 是 UTC 日期：台北 6/2 00:30 等於 UTC 6/1 16:30。
- `catchup=False`：DAG 啟用時不自動補跑歷史日期，歷史日期一律用 backfill 明確指定。
- `max_active_runs=1`：同一時間只跑一個日期，避免兩次執行同時改寫 `daily_summary.csv`，也確保 backfill 依時間順序執行。

### 5.2 Task 流程

```
resolve_input_file → wait_for_file → validate_file → build_summary
```

| Task | 說明 | 失敗條件 |
|---|---|---|
| `resolve_input_file` | 由 `data_interval_end` 推算本次要讀取的檔案路徑 | — |
| `wait_for_file` | Sensor：每 5 分鐘檢查檔案是否送達，最多等 2 小時（`mode="reschedule"`，等待期間不占用 worker） | 2 小時內檔案沒有送達 |
| `validate_file` | 檢查檔案大小、必要欄位、是否有資料列 | 小於 50 bytes、缺少必要欄位、header 以外沒有非空白資料列 |
| `build_summary` | 讀取 → 清理 → 去重複 → 彙總 → 寫出結果 | 程式錯誤（會自動重試 2 次） |

`validate_file` 失敗時拋出 `AirflowFailException`：檔案本身有問題時，重試也不會成功，所以直接失敗並告警，不進行重試。

### 5.3 回溯重算

每次執行要重算的交易日期 =

1. **本次資料日期**
2. **本次檔案中出現的所有交易日期**：處理晚到的資料，例如 6/2 的檔案中出現 6/1 的交易
3. **前兩個交易日**：往回讀取之前的檔案，收集到 2 個有交易的日期為止（最多往回找 7 個檔案）

X 日的交易最早會出現在 X+1 日拋送的檔案中，所以讀取範圍是「最早目標日期 + 1」到本次檔案日期之間拋送的所有檔案，可以涵蓋目標日期的全部交易。

### 5.4 冪等性

同一個日期重跑任意次數，結果都相同：

- 每次都從原始 CSV 重新計算，不依賴上一次的計算結果。
- 寫入 `daily_summary.csv` 時，先移除目標日期的舊資料，再寫入新結果；其他日期保留不動。
- 先寫到暫存檔，再用 `os.replace` 替換正式檔案，中途失敗不會留下寫到一半的檔案。

## 6. Pipeline 執行方式

### 6.1 排程執行

在 Web UI 將 `transaction_daily_summary` 切換為啟用（unpause），之後每天 00:30（UTC+8）會自動執行。

> 注意：因為 `catchup=False`，啟用的當下 Airflow 會立刻執行「最近一次」的排程，也就是讀取今天拋送的檔案。`sample_data/` 只有 2026/06/02～06/08 的檔案，所以這次執行會在 `wait_for_file` 等待 2 小時後失敗並觸發告警。這是預期行為，不是 Pipeline 壞掉。要驗證 sample data，請使用第 7、8 節的 backfill 指令。

### 6.2 手動測試單一檔案

```bash
docker compose exec airflow-scheduler airflow dags test transaction_daily_summary 2026-06-03T00:30:00+08:00
```

`dags test` 會將指定的時間視為區間結束，所以 **指定 06-03 就是讀取 `transactions_20260603.csv`**（6/2 的資料）。log 會直接輸出在終端機，適合開發除錯。

## 7. Backfill / Rerun 執行方式

### 7.1 指令

`airflow dags backfill` 的 `-s` / `-e` 是 logical date（區間起點），**剛好等於資料日期**：

| backfill 指定日期 | 資料日期 | 讀取的檔案 |
|---|---|---|
| 2026-06-01T00:30:00+08:00 | 6/1 | transactions_20260602.csv |
| 2026-06-02T00:30:00+08:00 | 6/2 | transactions_20260603.csv |
| 2026-06-03T00:30:00+08:00 | 6/3 | transactions_20260604.csv |

```bash
# 重跑資料日期 6/1 ~ 6/3
docker compose exec airflow-scheduler airflow dags backfill transaction_daily_summary \
  -s 2026-06-01T00:30:00+08:00 -e 2026-06-03T00:30:00+08:00 --reset-dagruns -y

# 只重跑資料日期 6/3（起訖相同）
docker compose exec airflow-scheduler airflow dags backfill transaction_daily_summary \
  -s 2026-06-03T00:30:00+08:00 -e 2026-06-03T00:30:00+08:00 --reset-dagruns -y
```

- 時間請寫完整的 `T00:30:00+08:00`。若只寫 `2026-06-03`，會被解讀為 00:00，6/3 00:30 那次就不在範圍內。
- `--reset-dagruns -y`：已經執行過的日期會清除狀態後重跑，不會詢問確認。
- 範圍中任一日期失敗時，backfill 會停止，不會繼續執行之後的日期。修正檔案後，從失敗的日期重新 backfill 即可。
- 也可以在 Web UI 的 Grid 頁面選取該次執行，按 **Clear** 重跑。

### 7.2 重跑時的注意事項

- **重跑結果以「該次檔案送達時已存在的檔案」為準。** 例如 6/1～6/3 都跑完後，單獨重跑 6/2，6/2 的彙總會使用 0603 檔案中 TXN000045 的金額（4800），而不是 0604 檔案中更正後的金額（4900）。這是為了讓同一日期無論何時重跑，結果都一致，也確保 backfill 不會用到「當時還沒送達」的資料。
  → 單獨重跑舊日期後，需要接著重跑之後的日期；建議直接用 backfill 指定到最新日期的整個範圍。
- **同一個日期不要混用 `dags test` 與 backfill。** 兩者推算資料區間的方式不同，backfill 會沿用 `dags test` 建立的執行紀錄而讀到錯誤的檔案。若已混用，可先執行 `airflow dags delete transaction_daily_summary -y` 清除此 DAG 的執行紀錄（不影響 output 資料）。

## 8. 執行結果驗證方式

### 8.1 執行全部 sample data

```bash
# 資料日期 6/1 ~ 6/6（檔案 0602 ~ 0607）
docker compose exec airflow-scheduler airflow dags backfill transaction_daily_summary \
  -s 2026-06-01T00:30:00+08:00 -e 2026-06-06T00:30:00+08:00 --reset-dagruns -y

# 資料日期 6/7（檔案 0608）。backfill 遇到失敗的日期就會停止，所以要另外執行
docker compose exec airflow-scheduler airflow dags backfill transaction_daily_summary \
  -s 2026-06-07T00:30:00+08:00 -e 2026-06-07T00:30:00+08:00 --reset-dagruns -y
```

| 檔案 | 資料日期 | 預期結果 |
|---|---|---|
| 0602 ～ 0606 | 6/1 ～ 6/5 | 成功 |
| 0607 | 6/6 | 失敗：`no non-empty data rows`，並觸發告警；backfill 在此停止，指令結尾顯示 `Some task instances failed` |
| 0608 | 6/7 | 失敗：`file too small: 5 bytes < 50`，並觸發告警 |

### 8.2 `output/daily_summary.csv`

```
transaction_date,currency,transaction_count,total_amount
2026-06-01,TWD,24,70140.00
2026-06-02,TWD,16,38780.00
2026-06-03,TWD,14,21970.00
2026-06-03,USD,1,122.00
2026-06-04,TWD,19,44800.00
2026-06-05,TWD,21,55830.00
```

這和 `generate_sample_data.py` 印出的預期結果完全相同。

前 3 個檔案處理完後，彙總的變化如下，可以看出回溯重算的效果：

| 處理完 | 6/1 TWD | 6/2 TWD | 6/3 TWD | 6/3 USD | 說明 |
|---|---|---|---|---|---|
| 0602 | 23 筆 / 66,010 | | | | |
| 0603 | 24 筆 / 70,140 | 16 筆 / 38,680 | | | 晚到的 TXN000115（6/1 23:26 的交易，4,130）使 6/1 被重算 |
| 0604 | 24 筆 / 70,140 | 16 筆 / 38,780 | 14 筆 / 21,970 | 1 筆 / 122 | TXN000045 金額更正（4,800 → 4,900）使 6/2 被重算 |

### 8.3 冪等性

重跑最新的日期，`daily_summary.csv` 內容應完全不變：

```bash
cp output/daily_summary.csv /tmp/before.csv
docker compose exec airflow-scheduler airflow dags backfill transaction_daily_summary \
  -s 2026-06-05T00:30:00+08:00 -e 2026-06-05T00:30:00+08:00 --reset-dagruns -y
diff /tmp/before.csv output/daily_summary.csv && echo "IDENTICAL"
```

### 8.4 被排除的資料

每個 `rejected_YYYYMMDD.csv` 只記錄**該日檔案**中被排除的資料。回溯時重讀的舊檔案，排除的資料已經記錄在它自己的 rejected 檔中，不會重複出現。

| 檔案 | 內容 |
|---|---|
| `rejected_20260602.csv` | `TXN000016,transactions_20260602.csv,7,negative amount` |
| `rejected_20260603.csv` | `TXN000027,transactions_20260603.csv,20,empty amount` |
| `rejected_20260604.csv` | `TXN000056,transactions_20260604.csv,22,invalid transaction_time` |
| `rejected_20260605.csv`、`rejected_20260606.csv` | 只有 header（沒有被排除的資料） |

`source_file` 與 `source_row` 可以直接對應回原始檔案的行號。

## 9. 告警機制

所有 task 都設定了 `on_failure_callback`。任何 task 失敗時，會把排查需要的資訊：

- 以 `PIPELINE ALERT` 為開頭寫入 Airflow task log
- 追加一行 JSON 到 `output/alerts.jsonl`

```json
{
  "alert_time": "2026-11-27T18:46:32+08:00",
  "dag_id": "transaction_daily_summary",
  "task_id": "validate_file",
  "run_id": "backfill__2026-06-07T00:30:00+08:00",
  "data_interval_end": "2026-06-08T00:30:00+08:00",
  "input_file": "/opt/airflow/data/input/transactions_20260608.csv",
  "try_number": 1,
  "error_type": "AirflowFailException",
  "error": "file too small: 5 bytes < 50",
  "log_url": "http://localhost:8080/dags/transaction_daily_summary/grid?...&tab=logs"
}
```

| 欄位 | 用途 |
|---|---|
| `task_id` | 判斷問題出在哪一步：檔案沒送達（`wait_for_file`）、檔案內容錯誤（`validate_file`）、處理錯誤（`build_summary`） |
| `run_id`、`data_interval_end` | 是哪一天的排程，重跑時要指定的日期 |
| `input_file` | 有問題的檔案，不需要從日期自行推算 |
| `error` | 錯誤訊息附上實際數值，不用打開檔案就能判斷原因 |
| `try_number` | 第一次就失敗，或重試後仍失敗 |
| `log_url` | 直接開啟 Web UI 上該 task 的完整 log |

其他有助於維運的設計：

- 每個 task 的 log 都會輸出關鍵數值：資料日期、讀取筆數、目標日期、彙總結果、排除筆數。
- 被排除的資料保留在 `rejected_YYYYMMDD.csv`，附上原因與原始行號。
- 目前告警只寫入 log 與檔案，可在 `alert_on_failure` 中加上 Email、Slack 或 Teams 通知。

> log 中的路徑可能顯示為 `/opt/***/data/...`：Airflow 會遮蔽 log 中與連線密碼相同的字串，而 Metadata DB 的密碼是 `airflow`，所以路徑中的 airflow 也被遮蔽。只影響顯示，不影響功能。

## 10. Data Observation / Assumption

### 10.1 輸入資料

| 檔案 | 資料日期 | 筆數 | 觀察 |
|---|---|---|---|
| 0602 | 6/1 | 26 | 5 個欄位，沒有 `currency` |
| 0603 | 6/2 | 22 | 5 個欄位；金額格式變成 `4800.0` |
| 0604 | 6/3 | 21 | 多了 `currency` 欄位（第 6 欄） |
| 0605 | 6/4 | 25 | 正常 |
| 0606 | 6/5 | 24 | 正常 |
| 0607 | 6/6 | 0 | 只有 header |
| 0608 | 6/7 | 1 | 只有一個 `id` 欄位，檔案 5 bytes，格式完全不同 |

### 10.2 資料問題、假設與處理方式

| # | 資料 | 問題 | 假設 / 處理方式 | 原因 |
|---|---|---|---|---|
| 1 | TXN000011（0602 第 14、15 行） | 同一檔案內完全重複 | 依 `transaction_id` 去重複，只算一次 | 同一筆交易重複拋送，不應重複計算 |
| 2 | TXN000008（0602、0603） | 跨檔案重複出現，金額格式 `4220` / `4220.0` | 以較新檔案的版本為準 | 數值相同，不影響結果 |
| 3 | TXN000045（0603：4800.0，0604：4900） | 跨檔案出現且金額不同 | 以**較新檔案**的版本為準 | 視為來源系統送出的更正資料 |
| 4 | TXN000115（0603） | 交易時間是 6/1 23:26，卻出現在 6/2 資料的檔案中 | 依 `transaction_time` 歸入 6/1，並重算 6/1 | 晚到資料（例如跨日前後的交易延遲入帳），彙總以交易時間為準，不以檔案為準 |
| 5 | TXN000008 | 日期格式為 `2026/06/01` | 接受 `YYYY-MM-DD` 與 `YYYY/MM/DD` 兩種格式 | 格式不同但日期明確，可以正確解析 |
| 6 | TXN000056（0604） | 日期不合法：`2026-13-03` | 排除，記錄於 rejected | 無法判斷所屬日期 |
| 7 | TXN000027（0603） | 金額空白 | 排除，記錄於 rejected | 無法計入金額 |
| 8 | TXN000016（0602） | 金額為負數 `-4050`，狀態卻是 SUCCESS | 排除，記錄於 rejected | 退款應該有獨立的狀態或交易類型，視為異常資料 |
| 9 | TXN000055（0604） | 金額為 `0`，狀態 SUCCESS | **計入**筆數與金額 | 0 元交易（例如全額折抵）可能是合法的，且不影響總金額。若業務定義不同，可將 `amount < 0` 改為 `amount <= 0` |
| 10 | 各檔案 | 部分交易狀態為 FAILED、PENDING | 不計入彙總，也不列為 rejected | 資料本身正確，只是不屬於成功交易 |
| 11 | TXN000025（0602） | `customer_id` 空白 | 保留並計入 | 不影響交易筆數與金額的彙總 |
| 12 | TXN000065（0604） | 幣別為 USD，金額 122 | 彙總加入 `currency` 欄位，依幣別分開計算 | 不同幣別的金額不能直接相加，且沒有匯率資料 |
| 13 | 0602、0603 | 沒有 `currency` 欄位 | 預設為 TWD | 假設新增 `currency` 欄位之前，來源系統只有台幣交易 |
| 14 | 0604 起 | 多出 `currency` 欄位 | 以欄位名稱讀取，只檢查必要欄位是否存在，額外欄位不視為錯誤 | 來源格式新增欄位時，Pipeline 不應因此中斷 |
| 15 | 0607 | 只有 header | 驗證失敗並告警 | 一整天沒有任何交易不合理，較可能是來源系統匯出失敗 |
| 16 | 0608 | 5 bytes、欄位完全不同 | 驗證失敗並告警（檔案大小檢查先觸發） | 檔案格式錯誤，可能是匯出錯誤的資料表 |

### 10.3 其他假設

- **「前兩個交易日」** 定義為有交易資料的日期，而不是日曆天。若遇到沒有交易的日子，會往前找到最近的 2 個有交易的日期（最多往回找 7 個檔案）。
- **回溯讀取歷史檔案時，若檔案不存在或缺少必要欄位，會跳過並記錄 warning**，不讓本次執行失敗。這些檔案在自己那天的執行中已經觸發過告警。
- **金額使用 `Decimal` 計算**，避免浮點數誤差，輸出到小數點後 2 位。
- **時間欄位視為台北時間（UTC+8）**，檔案中沒有時區資訊。
- **`transaction_id` 空白的資料列無法判斷是否為同一筆交易**，因此不參與去重複，每一列都會被排除並記錄到 rejected，不會互相覆蓋而遺漏。

## 11. 設計取捨與可延伸方向

| 目前做法 | 原因 | 可延伸為 |
|---|---|---|
| 結果存成 CSV | 可以直接開啟查看，不需要額外工具 | 寫入資料倉儲（Postgres、BigQuery 等），以 `DELETE + INSERT` 或 `MERGE` 維持冪等 |
| 每次從原始 CSV 重算 | 資料量小，邏輯簡單且天然冪等 | 資料量大時，先將原始資料載入 staging table，再增量處理 |
| 告警寫入 log 與檔案 | 不依賴外部服務，clone 下來就能執行 | Email、Slack、Teams、PagerDuty |
| LocalExecutor | 單機即可 | 多台機器時改用 CeleryExecutor 或 KubernetesExecutor |

## 12. 資料處理流程

```
validate_file()        檢查「本次檔案」整體能不能用
   │                    ├─ 檔案小於 50 bytes
   │                    ├─ 缺少必要欄位
   │                    └─ header 以外沒有資料
   │                    任一項不合格 → 整次執行失敗、發告警，不會進到 build_summary
   ↓ 通過
build_summary()
   ├─ read_rows()      讀取本次檔案與回溯範圍內的舊檔案，每一列變成 dict，附上來源資訊，回傳 list
   │                    （不排除任何一列；舊檔案不存在或缺少必要欄位時，整個檔案跳過並記錄 warning）
   ├─ 合併多個檔案的 list
   ├─ 去重複           同一個 transaction_id 只留最新版本
   ├─ clean(row)       逐列檢查 transaction_id、交易時間、金額
   │    ├─ 合格   → 回傳 (清理後的資料, None)   → 是 SUCCESS 才計入 totals
   │    └─ 不合格 → 回傳 (None, "排除原因")    → 加進 rejected list
   └─ 最後寫檔
        ├─ totals   → daily_summary.csv
        └─ rejected → rejected_YYYYMMDD.csv
```

