"""
Evaluates RiskModel's logic (mirrored here in Python) against the
ground-truth is_fraud label the generator attaches to every synthetic
event. The Scala job never sees is_fraud — it's stripped before
scoring — so this is an honest, if limited, check of the scoring logic.

Important limitation, stated plainly: the generator and this scorer
share hand-written heuristics (round amounts, balance-draining,
cash-out concentration), so precision looks better here than it would
against real fraud patterns a model hasn't been tuned to know about.
Treat this as a correctness check on the pipeline's plumbing, not a
claim about real-world fraud-detection performance.

Usage:
    python producer.py --sample-file sample.jsonl --count 20000
    python evaluate_risk_model.py sample.jsonl
"""
import json
import sys
from collections import defaultdict


def score(e, hist):
    s = 0.0
    if e["txn_type"] in ("CASH_OUT", "TRANSFER"):
        s += 0.25
    if e["amount"] >= 500 and e["amount"] % 100 < 1.0:
        s += 0.20
    if e["account_balance_after"] <= 0.01 and e["account_balance_before"] > 0:
        s += 0.25
    cash_out_ratio = hist["cash_out"] / hist["count"] if hist["count"] else 0.0
    if hist["count"] >= 5 and cash_out_ratio > 0.6:
        s += 0.15
    avg_amount = hist["total"] / hist["count"] if hist["count"] else e["amount"]
    if avg_amount > 0 and e["amount"] > avg_amount * 6:
        s += 0.15
    return min(s, 1.0)


def decide(s):
    return "STOP" if s >= 0.75 else ("HOLD" if s >= 0.5 else "CLEAR")


def main(path):
    histories = defaultdict(lambda: {"count": 0, "cash_out": 0, "total": 0.0})
    tp = fp = tn = fn = 0
    rows = [json.loads(l) for l in open(path)]

    for r in rows:
        h = histories[r["account_id"]]
        s = score(r, h)
        flagged = decide(s) in ("STOP", "HOLD")
        actual = bool(r["is_fraud"])
        if flagged and actual:
            tp += 1
        elif flagged and not actual:
            fp += 1
        elif not flagged and actual:
            fn += 1
        else:
            tn += 1
        h["count"] += 1
        h["cash_out"] += 1 if r["txn_type"] == "CASH_OUT" else 0
        h["total"] += r["amount"]

    precision = tp / (tp + fp) if (tp + fp) else 0
    recall = tp / (tp + fn) if (tp + fn) else 0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0

    print(f"n={len(rows)}  tp={tp} fp={fp} fn={fn} tn={tn}")
    print(f"precision={precision:.3f}  recall={recall:.3f}  f1={f1:.3f}")
    print(f"flag_rate={(tp + fp) / len(rows):.3%}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: python evaluate_risk_model.py <sample.jsonl>", file=sys.stderr)
        sys.exit(1)
    main(sys.argv[1])
