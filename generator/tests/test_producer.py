import json
import subprocess
import sys
from pathlib import Path

GEN = Path(__file__).parent.parent / "producer.py"


def test_dry_run_produces_valid_json_events():
    out = subprocess.run(
        [sys.executable, str(GEN), "--dry-run", "--count", "25"],
        capture_output=True, text=True, check=True,
    )
    lines = [l for l in out.stdout.strip().splitlines() if l]
    assert len(lines) == 25
    for line in lines:
        row = json.loads(line)
        for key in ("txn_id", "account_id", "amount", "txn_type", "is_fraud"):
            assert key in row
        assert row["amount"] > 0
        assert row["is_fraud"] in (0, 1)


def test_fraud_concentrates_in_cash_out_and_transfer():
    out = subprocess.run(
        [sys.executable, str(GEN), "--dry-run", "--count", "8000"],
        capture_output=True, text=True, check=True,
    )
    rows = [json.loads(l) for l in out.stdout.strip().splitlines()]

    by_type_fraud = {}
    by_type_total = {}
    for r in rows:
        t = r["txn_type"]
        by_type_total[t] = by_type_total.get(t, 0) + 1
        by_type_fraud[t] = by_type_fraud.get(t, 0) + r["is_fraud"]

    risky_rate = (by_type_fraud.get("CASH_OUT", 0) + by_type_fraud.get("TRANSFER", 0)) / (
        by_type_total.get("CASH_OUT", 1) + by_type_total.get("TRANSFER", 1)
    )
    safe_rate = (by_type_fraud.get("PAYMENT", 0) + by_type_fraud.get("CASH_IN", 0)) / (
        by_type_total.get("PAYMENT", 1) + by_type_total.get("CASH_IN", 1)
    )
    # fraud-prone types should show a meaningfully higher fraud rate
    assert risky_rate > safe_rate * 3
