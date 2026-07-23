"""
Ledgerwatch synthetic transaction generator.

Produces PaySim-style mobile-money transactions to a Kafka topic
(transactions.raw). No real account, customer, or company data is
used anywhere in this project — every event is generated here.

Run modes:
  --dry-run       print events to stdout instead of publishing to Kafka
  --sample-file   write N events to a JSONL file (useful for testing
                  the fraud rate / distribution without a broker running)

Usage:
  python producer.py --dry-run --count 20
  python producer.py --sample-file sample.jsonl --count 5000
  python producer.py --bootstrap-servers localhost:9092 --rate 50
"""
import argparse
import json
import random
import sys
import time
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timezone

MERCHANTS = [
    "Meridian Foods", "Northgate Auto", "Pixel Supply", "Coastal Utilities",
    "Kestrel Travel", "Union Hardware", "Sable Electronics", "Ashford Rentals",
    "Briar Market", "Falcon Freight", "Harbor Pharmacy", "Linden Electronics",
]

TXN_TYPES = ["PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT"]

# Fraud is rare and concentrated in a few transaction types and a higher
# amount band, mirroring the class imbalance found in PaySim / real
# fraud datasets (roughly 0.1-1% of traffic, much higher within
# CASH_OUT / TRANSFER specifically).
FRAUD_PRONE_TYPES = {"TRANSFER", "CASH_OUT"}
BASE_FRAUD_RATE = 0.006


@dataclass
class Transaction:
    txn_id: str
    account_id: str
    counterparty_id: str
    merchant: str
    txn_type: str
    amount: float
    account_balance_before: float
    account_balance_after: float
    event_time: str
    is_fraud: int  # ground truth label, held out from the scoring job


def gen_account_id(pool_size: int = 5000) -> str:
    return f"ACC{random.randint(1, pool_size):07d}"


def gen_transaction(fraud_rate: float = BASE_FRAUD_RATE) -> Transaction:
    txn_type = random.choice(TXN_TYPES)
    is_fraud_prone = txn_type in FRAUD_PRONE_TYPES
    is_fraud = int(random.random() < (fraud_rate * (6 if is_fraud_prone else 0.3)))

    if is_fraud:
        # fraud skews toward large, round, balance-draining amounts
        amount = round(random.choice([500, 1000, 2500, 5000, 9999]) * random.uniform(0.9, 1.15), 2)
    else:
        amount = round(random.lognormvariate(3.2, 1.1), 2)
        amount = min(amount, 4000.0)

    balance_before = round(random.uniform(amount, amount * 8 + 50), 2)
    drained = is_fraud and random.random() < 0.6
    balance_after = 0.0 if drained else round(max(balance_before - amount, 0), 2)

    return Transaction(
        txn_id=f"TX{uuid.uuid4().hex[:10].upper()}",
        account_id=gen_account_id(),
        counterparty_id=gen_account_id(),
        merchant=random.choice(MERCHANTS),
        txn_type=txn_type,
        amount=amount,
        account_balance_before=balance_before,
        account_balance_after=balance_after,
        event_time=datetime.now(timezone.utc).isoformat(),
        is_fraud=is_fraud,
    )


def run_dry(count: int):
    for _ in range(count):
        print(json.dumps(asdict(gen_transaction())))


def run_sample_file(path: str, count: int):
    fraud_count = 0
    with open(path, "w") as f:
        for _ in range(count):
            t = gen_transaction()
            fraud_count += t.is_fraud
            f.write(json.dumps(asdict(t)) + "\n")
    rate = fraud_count / count if count else 0
    print(f"wrote {count} events to {path}  |  fraud: {fraud_count} ({rate:.3%})", file=sys.stderr)


def run_kafka(bootstrap_servers: str, topic: str, rate: float):
    try:
        from kafka import KafkaProducer
    except ImportError:
        print("kafka-python is not installed. Run: pip install -r requirements.txt", file=sys.stderr)
        sys.exit(1)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )
    interval = 1.0 / rate if rate > 0 else 0
    print(f"publishing to {bootstrap_servers}/{topic} at ~{rate}/sec (ctrl-c to stop)", file=sys.stderr)
    try:
        while True:
            t = gen_transaction()
            producer.send(topic, key=t.account_id, value=asdict(t))
            if interval:
                time.sleep(interval)
    except KeyboardInterrupt:
        producer.flush()
        print("\nstopped", file=sys.stderr)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dry-run", action="store_true", help="print events to stdout, no Kafka needed")
    p.add_argument("--sample-file", type=str, help="write events to a JSONL file instead of Kafka")
    p.add_argument("--count", type=int, default=1000, help="number of events for --dry-run / --sample-file")
    p.add_argument("--bootstrap-servers", type=str, default="localhost:9092")
    p.add_argument("--topic", type=str, default="transactions.raw")
    p.add_argument("--rate", type=float, default=20.0, help="events/sec when publishing to Kafka")
    args = p.parse_args()

    if args.dry_run:
        run_dry(args.count)
    elif args.sample_file:
        run_sample_file(args.sample_file, args.count)
    else:
        run_kafka(args.bootstrap_servers, args.topic, args.rate)
