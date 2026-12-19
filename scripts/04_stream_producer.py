"""
Real-time pipeline - producer: replays the December 1998 transactions into Kinesis,
as if the bank's core system were sending them live.

- Reads data/sample/trans_stream.csv (held back from the batch pipeline)
- Sends each transaction as JSON to the Kinesis stream, partition key = account_id
  (all transactions of one account go to the same shard, in order)
- Sends in small batches (put_records) at a fixed rate, so you can watch it live

Run (PowerShell, venv active, $env:AWS_PROFILE = "bank"):
    python scripts\\04_stream_producer.py                # first 2,000 transactions (demo)
    python scripts\\04_stream_producer.py --limit 500 --rate 20
    python scripts\\04_stream_producer.py --all          # all 23,553 December transactions
"""
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pandas as pd

PROJECT = Path(__file__).resolve().parent.parent
STREAM_FILE = PROJECT / "data" / "sample" / "trans_stream.csv"
STREAM_NAME = "priyanka-bank-transactions-stream"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=2000, help="number of transactions to send")
    ap.add_argument("--all", action="store_true", help="send every December transaction")
    ap.add_argument("--rate", type=int, default=50, help="transactions per second")
    ap.add_argument("--stream", default=STREAM_NAME)
    args = ap.parse_args()

    df = pd.read_csv(STREAM_FILE, sep=";", dtype=str, keep_default_na=False)
    if not args.all:
        df = df.head(args.limit)
    rows = df.to_dict("records")
    print(f"Sending {len(rows):,} transactions to '{args.stream}' at ~{args.rate}/second ...")

    kinesis = boto3.client("kinesis")
    batch_size = max(1, min(args.rate, 500))
    sent = failed = 0
    start = time.time()

    for i in range(0, len(rows), batch_size):
        batch = rows[i:i + batch_size]
        entries = []
        for r in batch:
            r["event_time"] = datetime.now(timezone.utc).isoformat()
            entries.append({"Data": json.dumps(r).encode("utf-8"), "PartitionKey": str(r["account_id"])})

        resp = kinesis.put_records(StreamName=args.stream, Records=entries)
        failed += resp.get("FailedRecordCount", 0)
        sent += len(entries) - resp.get("FailedRecordCount", 0)
        print(f"  sent {sent:>6,} / {len(rows):,}   failed {failed}", end="\r")

        # keep the rate: after N transactions, N / rate seconds should have passed
        target = start + (i + len(batch)) / args.rate
        time.sleep(max(0.0, target - time.time()))

    print(f"\nDone: {sent:,} sent, {failed} failed, in {time.time() - start:.0f} seconds.")


if __name__ == "__main__":
    main()
