"""
Day 1 - Step 1: Prepare the project data from the raw Berka files.

We keep the FULL transaction history (about 1.05 million rows), split by time:
- BATCH  = every transaction up to 30 Nov 1998  (about 1,032,768 rows, history)
- STREAM = every transaction in December 1998  (about 23,553 rows, replayed live into Kinesis)

Why not a random 10,000 sample?  With 4,500 accounts, a random 10k sample leaves
only ~2 transactions per account, so balances, monthly trends per customer and the
streaming rules (e.g. "many withdrawals in a short time") would not make sense.
1 million rows is still small for AWS (about 70 MB).

The split is by date, so running this script again always gives the same result (idempotent).
The other 7 files are small, so they are copied as they are (full load).

Run from the project folder:   python scripts/01_create_sample.py
"""
from pathlib import Path
import shutil
import pandas as pd

PROJECT = Path(__file__).resolve().parent.parent
RAW = PROJECT / "data" / "raw"
SAMPLE = PROJECT / "data" / "sample"
SAMPLE.mkdir(parents=True, exist_ok=True)

STREAM_FROM = 981201   # YYMMDD: December 1998 onwards = live stream

# 1. Read transactions (Berka files use ';' as the separator)
trans = pd.read_csv(RAW / "trans.csv", sep=";", low_memory=False)
print(f"Raw transactions: {len(trans):,}")

# 2. Sort oldest -> newest (date is YYMMDD, so it sorts correctly) and split by date
trans = trans.sort_values(["date", "trans_id"]).reset_index(drop=True)
batch = trans[trans["date"] < STREAM_FROM]
stream = trans[trans["date"] >= STREAM_FROM]

# Keep the original Berka format (';' separator) so the raw "messiness" stays for the cleaning step
batch.to_csv(SAMPLE / "trans_batch.csv", sep=";", index=False)
stream.to_csv(SAMPLE / "trans_stream.csv", sep=";", index=False)

print(f"Batch : {len(batch):,} rows  dates {batch['date'].min()} -> {batch['date'].max()}")
print(f"Stream: {len(stream):,} rows  dates {stream['date'].min()} -> {stream['date'].max()}")

# 3. Copy the small reference files unchanged
for name in ["account", "client", "disp", "card", "loan", "order", "district"]:
    shutil.copy(RAW / f"{name}.csv", SAMPLE / f"{name}.csv")
    rows = sum(1 for _ in open(SAMPLE / f"{name}.csv", encoding="utf-8")) - 1
    print(f"{name:9s}: {rows:,} rows")

print("Done. Files are in data/sample/")
