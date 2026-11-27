import csv
import json
import logging
import os
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException

TZ = "Asia/Taipei"
INPUT_DIR = Path("/opt/airflow/data/input")
OUTPUT_DIR = Path("/opt/airflow/data/output")
MIN_FILE_SIZE = 50
REQUIRED_COLUMNS = {"transaction_id", "customer_id", "transaction_time", "amount", "status"}
LOOKBACK_DAYS = 2
DEFAULT_CURRENCY = "TWD"
TIME_FORMATS = ("%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S")
SUMMARY_FIELDS = ["transaction_date", "currency", "transaction_count", "total_amount"]
ALERT_LOG = OUTPUT_DIR / "alerts.jsonl"

log = logging.getLogger(__name__)


def parse_time(text):
    """試每一種格式，都解析不了就回傳 None"""
    for fmt in TIME_FORMATS:
        try:
            return datetime.strptime(text.strip(), fmt)
        except ValueError:
            pass
    return None


def read_rows(file_date):
    """讀某一天的檔案。檔案不存在或缺欄位就跳過（回傳空 list），不讓整個執行失敗"""
    path = INPUT_DIR / f"transactions_{file_date:%Y%m%d}.csv"
    if not path.exists():
        log.warning("skip %s: file not found", path.name)
        return []
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        missing = REQUIRED_COLUMNS - set(reader.fieldnames or [])
        if missing:
            log.warning("skip %s: missing columns %s", path.name, sorted(missing))
            return []
        rows = []
        for row_num, row in enumerate(reader, start=2):
            row["source_file"] = path.name     # 記錄來源，排除資料時方便回查
            row["file_date"] = file_date       # 用來判斷哪個版本比較新
            row["source_row"] = row_num
            rows.append(row)
    log.info("read %s: %s rows", path.name, len(rows))
    return rows


def clean(row):
    """回傳 (清理後的資料, None)；不合格就回傳 (None, 排除原因)"""
    if not (row["transaction_id"] or "").strip():
        return None, "empty transaction_id"

    ts = parse_time(row["transaction_time"] or "")
    if ts is None:
        return None, "invalid transaction_time"

    amount_text = (row["amount"] or "").strip()
    if not amount_text:
        return None, "empty amount"
    try:
        amount = Decimal(amount_text)
    except InvalidOperation:
        return None, "invalid amount"
    if amount < 0:
        return None, "negative amount"

    return {
        "transaction_date": ts.date(),
        "amount": amount,
        "status": (row["status"] or "").strip().upper(),
        "currency": (row.get("currency") or "").strip().upper() or DEFAULT_CURRENCY,
    }, None


def previous_trading_dates(data_date, n=LOOKBACK_DAYS, max_scan=7):
    """找出 data_date 之前、最近 n 個有交易的日期（最多往回找 max_scan 個檔案）。
    檔名是拋送日期，裝的是前一天的資料，所以從「data_date 當天送出的檔案」開始往回找。"""
    found = set()
    d = data_date
    for _ in range(max_scan):
        for row in read_rows(d):
            cleaned, _ = clean(row)
            if cleaned and cleaned["transaction_date"] < data_date:
                found.add(cleaned["transaction_date"])
        if len(found) >= n:
            break
        d -= timedelta(days=1)
    return sorted(found)[-n:]          # 取最近的 n 個日期

def alert_on_failure(context):
    """task 失敗時呼叫：整理排查需要的資訊，寫進 log 和 alerts.jsonl。
    正式環境可以把同樣的內容送到 Email / Slack / Teams。"""
    try:
        ti = context["task_instance"]
        alert = {
            "alert_time": pendulum.now(TZ).to_iso8601_string(),
            "dag_id": ti.dag_id,
            "task_id": ti.task_id,
            "run_id": context["run_id"],
            "data_interval_end": context["data_interval_end"].in_timezone(TZ).to_iso8601_string(),
            "input_file": ti.xcom_pull(task_ids="resolve_input_file"),
            "try_number": ti.try_number,
            "error_type": type(context.get("exception")).__name__,
            "error": str(context.get("exception")),
            "log_url": ti.log_url,
        }
        log.error("PIPELINE ALERT: %s", json.dumps(alert, ensure_ascii=False))
        with open(ALERT_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(alert, ensure_ascii=False) + "\n")
    except Exception:
        # 告警本身出錯不能蓋掉原本的錯誤，只記錄下來
        log.exception("failed to send alert")


@dag(
    dag_id="transaction_daily_summary",
    schedule="30 0 * * *",
    start_date=pendulum.datetime(2026, 6, 1, tz=TZ),   # 第一次排程：6/2 00:30 處理 6/1 的資料
    catchup=False,
    max_active_runs=1,
    tags=["transactions", "daily-batch"],
    default_args={
        "on_failure_callback": alert_on_failure,   # 任何 task 失敗都會觸發告警
        "retries": 2,                              # 暫時性錯誤（例如磁碟忙碌）自動重試
        "retry_delay": pendulum.duration(minutes=5),
    },
)
def transaction_daily_summary():

    @task
    def resolve_input_file(logical_date=None, data_interval_end=None):
        # 來源系統每天 00:00 拋送檔案，檔名是拋送日期，內容是前一天的交易。
        # 排程在拋送後的 00:30 執行，所以讀取「data_interval_end 當天」拋送的檔案。
        local_end = data_interval_end.in_timezone(TZ)
        file_date = local_end.strftime("%Y%m%d")
        path = INPUT_DIR / f"transactions_{file_date}.csv"

        log.info("logical_date :      %s", logical_date)
        log.info("data_interval_end : %s (UTC)", data_interval_end)
        log.info("data_interval_end : %s (Asia/Taipei)", local_end)
        log.info("data date   : %s", local_end.subtract(days=1).to_date_string())
        log.info("input file  : %s", path)
        log.info("exists : %s", path.exists())
        return str(path)

    @task.sensor(poke_interval=300, timeout=2 * 60 * 60, mode="reschedule")
    def wait_for_file(path: str) -> bool:
        exists = Path(path).exists()
        log.info("waiting for %s, exists=%s", path, exists)
        return exists

    @task
    def validate_file(path: str) -> str:
        # 檢查 1：檔案太小 
        size = Path(path).stat().st_size
        if size < MIN_FILE_SIZE:
            raise AirflowFailException(f"file too small: {size} bytes < {MIN_FILE_SIZE}")

        with open(path, newline="", encoding="utf-8-sig") as f:
            reader = csv.reader(f)
            header = next(reader, [])

            # 檢查 2：缺欄位 
            missing = REQUIRED_COLUMNS - set(header)
            if missing:
                raise AirflowFailException(f"missing columns: {sorted(missing)}, header={header}")

            # 數資料列
            row_count = 0
            for row in reader:
                if any(cell.strip() for cell in row):
                    row_count += 1

        # 檢查 3：沒有資料 
        if row_count == 0:
            raise AirflowFailException(f"no non-empty data rows: {path}")
        
        log.info("validated %s: size=%s bytes, header=%s, rows=%s", path, size, header, row_count)
        return path

    @task
    def build_summary(path: str) -> str:
        file_date = datetime.strptime(Path(path).stem.split("_")[1], "%Y%m%d").date()  # 拋送日期
        data_date = file_date - timedelta(days=1)                                         # 資料日期

        # 決定要重算哪幾天：這次檔案裡出現的交易日期 + 資料日期 + 前兩個交易日
        current_rows = read_rows(file_date)
        involved = set()
        for row in current_rows:
            cleaned, _ = clean(row)
            if cleaned:
                involved.add(cleaned["transaction_date"])
        target_dates = involved | {data_date} | set(previous_trading_dates(data_date))

        # 讀取範圍：X 日的交易最早出現在 X+1 日拋送的檔案，
        # 所以從「最早目標日期 + 1」拋送的檔案，讀到這次的檔案為止
        all_rows = list(current_rows)
        d = min(target_dates) + timedelta(days=1)
        while d < file_date:
            all_rows += read_rows(d)
            d += timedelta(days=1)
        log.info("data date: %s, target dates: %s", data_date, sorted(str(x) for x in target_dates))

        # 去重複：同一個 transaction_id 留最新的版本（檔案日期越新、行數越後面越新）
        # transaction_id 空白的列無法判斷是不是同一筆，用「來源檔案 + 行號」當 key，每列各自保留，
        # 之後在 clean() 被排除並記錄到 rejected，不會因為 key 相同而互相覆蓋、默默消失
        latest = {}
        for row in sorted(all_rows, key=lambda r: (r["file_date"], r["source_row"])):
            tid = (row["transaction_id"] or "").strip()
            key = tid or f"<blank>:{row['source_file']}:{row['source_row']}"
            latest[key] = row

        # 清理 + 彙總
        rejected = []
        totals = {}   # {(日期, 幣別): [筆數, 金額]}
        for row in latest.values():
            cleaned, reason = clean(row)
            if cleaned is None:
                # 只記錄本次檔案裡被排除的資料；回溯讀到的舊檔案，在它自己那天的 rejected 檔已經記錄過
                if row["file_date"] == file_date:
                    rejected.append({"transaction_id": (row["transaction_id"] or "").strip(),
                                     "source_file": row["source_file"],
                                     "source_row": row["source_row"], "reason": reason})
                continue
            if cleaned["status"] != "SUCCESS" or cleaned["transaction_date"] not in target_dates:
                continue
            key = (cleaned["transaction_date"].isoformat(), cleaned["currency"])
            totals.setdefault(key, [0, Decimal(0)])
            totals[key][0] += 1
            totals[key][1] += cleaned["amount"]

        # 寫回 daily_summary.csv：保留其他日期，只替換目標日期
        out = OUTPUT_DIR / "daily_summary.csv"
        target_str = {x.isoformat() for x in target_dates}
        kept = []
        if out.exists():
            with open(out, newline="") as f:
                kept = [r for r in csv.DictReader(f) if r["transaction_date"] not in target_str]
        new = [
            {"transaction_date": d, "currency": cur, "transaction_count": n,
             "total_amount": str(amt.quantize(Decimal("0.01")))}
            for (d, cur), (n, amt) in totals.items()
        ]
        rows = sorted(kept + new, key=lambda r: (r["transaction_date"], r["currency"]))

        tmp = out.with_suffix(".tmp")             # 先寫到暫存檔，寫完再換名字
        with open(tmp, "w", newline="") as f:     # 中途失敗不會留下寫一半的檔案
            writer = csv.DictWriter(f, fieldnames=SUMMARY_FIELDS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        os.replace(tmp, out)

        # 被排除的資料另外存一份，方便追蹤
        rej_path = OUTPUT_DIR / f"rejected_{file_date:%Y%m%d}.csv"
        with open(rej_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=["transaction_id", "source_file", "source_row", "reason"],
                                    lineterminator="\n")
            writer.writeheader()
            writer.writerows(rejected)

        log.info("summary updated: %s", new)
        log.info("rejected %s rows -> %s", len(rejected), rej_path)
        return str(out)

    path = resolve_input_file()
    waited = wait_for_file(path)
    checked = validate_file(path)
    build_summary(checked)            
    waited >> checked


transaction_daily_summary()