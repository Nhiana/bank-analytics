"""
Day 1 - Step 3: Metadata-driven ingestion into the S3 BRONZE layer (raw, as received).

How it works
- Reads config/sources.json and loops over every source. Add a source there = no code change.
- postgres sources -> extracted with SQL from the core_banking database
- file sources     -> read from data/sample
- "full" load        -> the whole source every run (small reference tables)
- "incremental" load -> only rows newer than the last WATERMARK (trans, by date).
                        The watermark is saved in S3: control/watermarks.json
- Idempotent: each load goes to a fixed path, so re-running overwrites instead of duplicating.
    bronze/<source>/ingest_date=YYYY-MM-DD/<source>.csv
    bronze/trans/ingest_date=YYYY-MM-DD/trans_<fromdate>_<todate>.csv
- Audit: every run writes a log (rows per source, status, time) to audit/ingestion/<run_id>.json

Run (PowerShell, venv active, $env:PGPASSWORD set, aws configure done):
    python scripts\\03_ingest_to_s3.py                      # upload everything to S3
    python scripts\\03_ingest_to_s3.py --local              # test: write to data\\bronze_local instead of S3
    python scripts\\03_ingest_to_s3.py --sources card,trans # only some sources
    python scripts\\03_ingest_to_s3.py --max-date 971231    # incremental demo: load trans only up to 31 Dec 1997
"""
import argparse
import io
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

PROJECT = Path(__file__).resolve().parent.parent
CONFIG = PROJECT / "config" / "sources.json"
LOCAL_ROOT = PROJECT / "data" / "bronze_local"
WATERMARK_KEY = "control/watermarks.json"


# ---------- storage: S3 or a local folder (same keys) ----------
class Storage:
    def __init__(self, bucket, local):
        self.local = local
        self.bucket = bucket
        if not local:
            import boto3
            self.s3 = boto3.client("s3")

    def put(self, key, data: bytes):
        if self.local:
            path = LOCAL_ROOT / key
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
            return str(path)
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=data, ServerSideEncryption="AES256")
        return f"s3://{self.bucket}/{key}"

    def get_json(self, key, default):
        try:
            if self.local:
                return json.loads((LOCAL_ROOT / key).read_text())
            obj = self.s3.get_object(Bucket=self.bucket, Key=key)
            return json.loads(obj["Body"].read())
        except Exception:
            return default


# ---------- extract ----------
def read_postgres(table):
    import psycopg2
    conn = psycopg2.connect(
        host=os.getenv("PGHOST", "localhost"), port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "bank_source"), user=os.getenv("PGUSER", "postgres"),
        password=os.getenv("PGPASSWORD", ""))
    try:
        buf = io.StringIO()
        with conn.cursor() as cur:
            cur.copy_expert(f"COPY (SELECT * FROM {table}) TO STDOUT WITH (FORMAT csv, HEADER, DELIMITER ';')", buf)
        buf.seek(0)
        return pd.read_csv(buf, sep=";", dtype=str, keep_default_na=False)
    finally:
        conn.close()


def read_file(src):
    return pd.read_csv(PROJECT / src["path"], sep=src.get("sep", ","), dtype=str, keep_default_na=False)


def to_csv_bytes(df):
    # Bronze keeps one format for every source: ';' separated CSV with header
    return df.to_csv(sep=";", index=False).encode("utf-8")


# ---------- main ----------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--local", action="store_true", help="write to data/bronze_local instead of S3")
    ap.add_argument("--sources", help="comma separated list, e.g. card,trans")
    ap.add_argument("--max-date", type=int, help="incremental demo: only load trans up to this YYMMDD")
    args = ap.parse_args()

    cfg = json.loads(CONFIG.read_text())
    bucket = cfg["s3_bucket"]
    if not args.local and bucket.startswith("CHANGE-ME"):
        raise SystemExit("Put your S3 bucket name in config/sources.json (s3_bucket) or use --local")

    store = Storage(bucket, args.local)
    wanted = set(args.sources.split(",")) if args.sources else None
    now = datetime.now(timezone.utc)
    ingest_date = now.strftime("%Y-%m-%d")
    run_id = now.strftime("%Y%m%dT%H%M%SZ")

    watermarks = store.get_json(WATERMARK_KEY, {})
    audit = {"run_id": run_id, "started_utc": now.isoformat(), "target": "local" if args.local else bucket,
             "sources": []}

    for src in cfg["sources"]:
        name = src["name"]
        if wanted and name not in wanted:
            continue
        entry = {"source": name, "type": src["type"], "load": src["load"]}
        try:
            df = read_postgres(src["table"]) if src["type"] == "postgres" else read_file(src)
            entry["rows_read"] = len(df)

            if src["load"] == "incremental":
                col = src["watermark_column"]
                old_wm = int(watermarks.get(name, 0))
                dates = df[col].astype(int)
                mask = dates > old_wm
                if args.max_date:
                    mask &= dates <= args.max_date
                df = df[mask]
                entry["watermark_before"] = old_wm
                if df.empty:
                    entry.update(rows_written=0, status="SKIPPED - no new rows")
                    print(f"{name:9s}: no new rows after {old_wm} (already loaded)")
                    audit["sources"].append(entry)
                    continue
                new_wm = int(df[col].astype(int).max())
                first = int(df[col].astype(int).min())
                key = f"bronze/{name}/ingest_date={ingest_date}/{name}_{first}_{new_wm}.csv"
            else:
                key = f"bronze/{name}/ingest_date={ingest_date}/{name}.csv"

            where = store.put(key, to_csv_bytes(df))
            if src["load"] == "incremental":
                watermarks[name] = new_wm           # only move the watermark after a successful write
                entry["watermark_after"] = new_wm
            entry.update(rows_written=len(df), target=where, status="SUCCESS")
            print(f"{name:9s}: {len(df):>9,} rows -> {where}")
        except Exception as e:
            entry.update(status="FAILED", error=str(e))
            print(f"{name:9s}: FAILED - {e}")
        audit["sources"].append(entry)

    store.put(WATERMARK_KEY, json.dumps(watermarks, indent=2).encode())
    audit["finished_utc"] = datetime.now(timezone.utc).isoformat()
    audit["status"] = "FAILED" if any(s["status"] == "FAILED" for s in audit["sources"]) else "SUCCESS"
    log = store.put(f"audit/ingestion/{run_id}.json", json.dumps(audit, indent=2).encode())
    print(f"\nRun {run_id}: {audit['status']}  (audit log: {log})")
    if audit["status"] == "FAILED":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
