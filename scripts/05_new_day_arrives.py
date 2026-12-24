"""
Incremental load demo - Step 1: simulate NEW transactions arriving in the source system.

The batch source (data/sample/trans_batch.csv) holds transactions up to 30 Nov 1998.
December 1998 was held back in data/sample/trans_stream.csv. This script copies the next
day(s) of December into the batch source, exactly like a core banking system that has
received new transactions overnight. Then 03_ingest_to_s3.py picks up ONLY those new rows,
because it compares each row's date with the saved watermark.

Safe to run twice: rows already in the source (same trans_id) are never added again.
A one-time backup of the original source is kept as data/sample/trans_batch_original.csv.

Run (PowerShell, from the project folder, venv active):
    python scripts\\05_new_day_arrives.py --until 981203    # 1-3 Dec 1998 arrive (1,066 rows)
    python scripts\\05_new_day_arrives.py --until 981204    # next day arrives (363 more rows)
    python scripts\\05_new_day_arrives.py --reset           # put the original source back
"""
import argparse
import shutil
from pathlib import Path

PROJECT = Path(__file__).resolve().parent.parent
BATCH = PROJECT / "data" / "sample" / "trans_batch.csv"
STREAM = PROJECT / "data" / "sample" / "trans_stream.csv"
BACKUP = PROJECT / "data" / "sample" / "trans_batch_original.csv"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--until", type=int, help="copy December rows up to this date (YYMMDD), e.g. 981203")
    ap.add_argument("--reset", action="store_true", help="restore the original batch source")
    args = ap.parse_args()

    if args.reset:
        if BACKUP.exists():
            shutil.copyfile(BACKUP, BATCH)
            print(f"Source restored from {BACKUP.name}")
        else:
            print("No backup found: the source was never changed.")
        return
    if not args.until:
        raise SystemExit("Give --until YYMMDD, for example --until 981203")

    if not BACKUP.exists():
        shutil.copyfile(BATCH, BACKUP)
        print(f"Backup of the original source saved as {BACKUP.name}")

    with open(BATCH, encoding="utf-8") as f:
        lines = f.read().splitlines()
    existing = {line.split(";", 1)[0] for line in lines[1:] if line.strip()}
    last_date = max(int(l.split(";")[2]) for l in lines[1:] if l.strip())

    new = []
    with open(STREAM, encoding="utf-8") as f:
        f.readline()
        for line in f:
            line = line.rstrip("\n")
            if not line.strip():
                continue
            parts = line.split(";")
            if int(parts[2]) <= args.until and parts[0] not in existing:
                new.append(line)

    print(f"Source had transactions up to {last_date}: {len(existing):,} rows")
    if not new:
        print(f"Nothing new up to {args.until}: those days are already in the source.")
        return
    with open(BATCH, "a", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(new) + "\n")
    days = sorted({int(l.split(';')[2]) for l in new})
    print(f"New transactions arrived: {len(new):,} rows for {days[0]} to {days[-1]}")
    print(f"Source now has {len(existing) + len(new):,} rows")
    print("Next: python scripts\\03_ingest_to_s3.py --sources trans")


if __name__ == "__main__":
    main()
