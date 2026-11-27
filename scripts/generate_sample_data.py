"""產生 sample_data/ 的假交易資料。

每個檔案模擬來源系統在 D 日 00:00 拋送的檔案：檔名是拋送日期 D，內容是 D-1 日的交易。
除了正常交易之外，會刻意加入真實資料常見的問題，用來驗證 Pipeline 的檢查、清理與回溯重算：

    檔案內重複、跨檔案重送、晚到資料、金額更正、日期格式不一致、日期不合法、
    金額空白、負數金額、0 元交易、非 SUCCESS 狀態、customer_id 空白、
    新增 currency 欄位、外幣交易、只有 header 的檔案、格式錯誤的檔案

使用固定的 random seed，每次執行都會產生完全相同的檔案。

用法：
    python3 scripts/generate_sample_data.py                    # 使用預設值
    python3 scripts/generate_sample_data.py --days 10 --seed 7 # 產生 10 天的正常資料
"""

import argparse
import csv
import random
from collections import defaultdict
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

BASE_COLUMNS = ["transaction_id", "customer_id", "transaction_time", "amount", "status"]
CURRENCY_FROM_DAY = 3          # 第 3 個檔案開始，來源系統新增 currency 欄位
CUSTOMERS = [f"C{i:03d}" for i in range(1, 51)]


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", default="2026-06-01", help="第一個資料日期（預設 2026-06-01）")
    parser.add_argument("--days", type=int, default=5, help="正常檔案的天數，至少 3 天（預設 5）")
    parser.add_argument("--seed", type=int, default=42, help="random seed（預設 42）")
    parser.add_argument("--out", default=str(Path(__file__).resolve().parent.parent / "sample_data"),
                        help="輸出資料夾（預設 sample_data/）")
    args = parser.parse_args()
    if args.days < 3:
        parser.error("--days 至少要 3 天，才放得進所有類型的異常資料")
    return args


class Generator:
    def __init__(self, start: date, days: int, seed: int):
        self.start = start
        self.days = days
        self.rng = random.Random(seed)
        self.seq = 0
        self.files = defaultdict(list)   # 檔案序號(1 起算) -> rows (dict)
        self.anomalies = []              # (檔案序號, transaction_id, 說明)

    # ── 基本工具 ──────────────────────────────────────────

    def new_id(self):
        self.seq += 1
        return f"TXN{self.seq:06d}"

    def random_time(self, data_date: date, start_hour=8, end_hour=22):
        seconds = self.rng.randint(start_hour * 3600, end_hour * 3600 - 1)
        return datetime.combine(data_date, datetime.min.time()) + timedelta(seconds=seconds)

    def normal_row(self, data_date: date):
        return {
            "transaction_id": self.new_id(),
            "customer_id": self.rng.choice(CUSTOMERS),
            "transaction_time": self.random_time(data_date).strftime("%Y-%m-%d %H:%M:%S"),
            "amount": str(self.rng.randrange(100, 5001, 10)),
            "status": self.rng.choices(["SUCCESS", "FAILED", "PENDING"], weights=[85, 10, 5])[0],
            "currency": "TWD",
        }

    def data_date(self, day: int) -> date:
        return self.start + timedelta(days=day - 1)

    def note(self, day, tid, text):
        self.anomalies.append((day, tid, text))

    # ── 產生資料 ──────────────────────────────────────────

    def build(self):
        for day in range(1, self.days + 1):
            rows = [self.normal_row(self.data_date(day)) for _ in range(self.rng.randint(15, 25))]
            self.files[day] = rows

        self.inject_anomalies()

        for rows in self.files.values():
            rows.sort(key=lambda r: r["transaction_time"])

    def pick(self, day, status="SUCCESS"):
        """從某天的檔案挑一筆指定狀態、尚未被修改過的正常交易"""
        candidates = [r for r in self.files[day] if r["status"] == status and not r.get("_touched")]
        row = self.rng.choice(candidates)
        row["_touched"] = True
        return row

    def inject_anomalies(self):
        d1, d2, d3 = 1, 2, 3

        # 第 1 個檔案
        dup = self.pick(d1)
        self.files[d1].append(dict(dup))
        self.note(d1, dup["transaction_id"], "同一檔案內完全重複")

        neg = self.pick(d1)
        neg["amount"] = str(-int(neg["amount"]))
        self.note(d1, neg["transaction_id"], "負數金額，狀態為 SUCCESS")

        no_cust = self.pick(d1)
        no_cust["customer_id"] = ""
        self.note(d1, no_cust["transaction_id"], "customer_id 空白")

        slash = self.pick(d1)
        slash["transaction_time"] = slash["transaction_time"].replace("-", "/")
        self.note(d1, slash["transaction_id"], "日期格式為 YYYY/MM/DD")

        # 第 2 個檔案：金額改成 "1200.0" 的格式
        for r in self.files[d2]:
            r["amount"] = f"{r['amount']}.0"

        late = self.normal_row(self.data_date(d1))
        late["status"] = "SUCCESS"
        late["transaction_time"] = self.random_time(self.data_date(d1), 23, 24).strftime("%Y-%m-%d %H:%M:%S")
        late["amount"] = f"{late['amount']}.0"
        self.files[d2].append(late)
        self.note(d2, late["transaction_id"], f"晚到資料：{self.data_date(d1)} 23 點後的交易，出現在隔天的檔案")

        resend = dict(slash)
        resend.pop("_touched", None)
        resend["amount"] = f"{resend['amount']}.0"
        self.files[d2].append(resend)
        self.note(d2, resend["transaction_id"], "跨檔案重送：與前一個檔案相同的交易，金額格式不同")

        empty_amt = self.pick(d2)
        empty_amt["amount"] = ""
        self.note(d2, empty_amt["transaction_id"], "金額空白")

        # 第 3 個檔案起：新增 currency 欄位
        corrected = self.pick(d2)
        fixed = dict(corrected)
        fixed.pop("_touched", None)
        old_amount = Decimal(corrected["amount"])
        fixed["amount"] = str(int(old_amount) + 100)
        self.files[d3].append(fixed)
        self.note(d3, fixed["transaction_id"], f"金額更正：前一個檔案是 {old_amount}，這次是 {fixed['amount']}")

        bad_date = self.pick(d3)
        bad_date["transaction_time"] = bad_date["transaction_time"].replace(f"-{self.data_date(d3):%m}-", "-13-", 1)
        self.note(d3, bad_date["transaction_id"], "日期不合法（13 月）")

        zero = self.pick(d3)
        zero["amount"] = "0"
        self.note(d3, zero["transaction_id"], "0 元交易，狀態為 SUCCESS")

        usd = self.pick(d3)
        usd["currency"] = "USD"
        usd["amount"] = str(self.rng.randrange(5, 201))
        self.note(d3, usd["transaction_id"], "外幣交易（USD）")

    # ── 寫檔 ─────────────────────────────────────────────

    def write(self, out: Path):
        out.mkdir(parents=True, exist_ok=True)
        for old in out.glob("transactions_*.csv"):
            old.unlink()

        for day, rows in self.files.items():
            columns = BASE_COLUMNS + (["currency"] if day >= CURRENCY_FROM_DAY else [])
            path = out / f"transactions_{self.data_date(day) + timedelta(days=1):%Y%m%d}.csv"
            with open(path, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore", lineterminator="\n")
                writer.writeheader()
                writer.writerows(rows)

        # 最後兩個檔案：來源系統出問題
        header_only = self.data_date(self.days + 1) + timedelta(days=1)
        (out / f"transactions_{header_only:%Y%m%d}.csv").write_text(
            ",".join(BASE_COLUMNS + ["currency"]) + "\n", encoding="utf-8")
        self.note(self.days + 1, "-", "只有 header，沒有任何交易")

        broken = self.data_date(self.days + 2) + timedelta(days=1)
        (out / f"transactions_{broken:%Y%m%d}.csv").write_text("id\n1\n", encoding="utf-8")
        self.note(self.days + 2, "-", "格式錯誤：只有 id 欄位，5 bytes")

    # ── 預期結果（用來驗證 Pipeline） ───────────────────────

    def expected_summary(self):
        latest = {}
        for day in sorted(self.files):
            for r in self.files[day]:
                latest[r["transaction_id"]] = r
        totals = defaultdict(lambda: [0, Decimal(0)])
        for r in latest.values():
            try:
                ts = datetime.strptime(r["transaction_time"].replace("/", "-"), "%Y-%m-%d %H:%M:%S")
            except ValueError:
                continue
            if r["status"] != "SUCCESS" or not r["amount"] or Decimal(r["amount"]) < 0:
                continue
            key = (ts.date().isoformat(), r["currency"])
            totals[key][0] += 1
            totals[key][1] += Decimal(r["amount"])
        return sorted(totals.items())


def main():
    args = parse_args()
    gen = Generator(date.fromisoformat(args.start), args.days, args.seed)
    gen.build()
    out = Path(args.out)
    gen.write(out)

    print(f"wrote {len(list(out.glob('transactions_*.csv')))} files to {out}\n")
    print("injected anomalies:")
    for day, tid, text in gen.anomalies:
        file_date = gen.data_date(day) + timedelta(days=1)
        print(f"  transactions_{file_date:%Y%m%d}.csv  {tid:<10} {text}")
    print("\nexpected daily_summary.csv:")
    print("  transaction_date,currency,transaction_count,total_amount")
    for (d, cur), (n, amt) in gen.expected_summary():
        print(f"  {d},{cur},{n},{amt.quantize(Decimal('0.01'))}")


if __name__ == "__main__":
    main()
