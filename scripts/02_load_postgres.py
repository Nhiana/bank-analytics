"""
Day 1 - Step 2: Load the 5 core-banking files into PostgreSQL (source system).

Before running:
  1. In pgAdmin create a database called  bank_source
  2. Run sql/01_create_source_db.sql in it
  3. pip install pandas psycopg2-binary
  4. Set your password (Git Bash):   export PGPASSWORD=yourpassword

Run:   python scripts/02_load_postgres.py
       python scripts/02_load_postgres.py --dry-run   (checks the files, no database)
"""
import io
import os
import sys
from pathlib import Path
import pandas as pd

PROJECT = Path(__file__).resolve().parent.parent
SAMPLE = PROJECT / "data" / "sample"

DB = dict(
    host=os.getenv("PGHOST", "localhost"),
    port=int(os.getenv("PGPORT", "5432")),
    dbname=os.getenv("PGDATABASE", "bank_source"),
    user=os.getenv("PGUSER", "postgres"),
    password=os.getenv("PGPASSWORD", ""),
)

DISTRICT_COLS = ["district_id", "district_name", "region", "inhabitants",
                 "munic_lt_500", "munic_500_1999", "munic_2000_9999", "munic_gt_10000",
                 "num_cities", "urban_ratio", "avg_salary", "unemployment_95",
                 "unemployment_96", "entrepreneurs_per_1000", "crimes_95", "crimes_96"]

# Order matters: parent tables first (foreign keys)
TABLES = ["district", "client", "account", "disp", "loan"]


def read_file(name: str) -> pd.DataFrame:
    df = pd.read_csv(SAMPLE / f"{name}.csv", sep=";", dtype=str, na_values=["?"])
    if name == "district":
        df.columns = DISTRICT_COLS
    return df


def main():
    dry_run = "--dry-run" in sys.argv
    frames = {t: read_file(t) for t in TABLES}
    for t, df in frames.items():
        print(f"{t:9s}: {len(df):,} rows, nulls={int(df.isna().sum().sum())}")
    if dry_run:
        print("Dry run only - nothing loaded.")
        return

    import psycopg2
    with psycopg2.connect(**DB) as conn, conn.cursor() as cur:
        # Idempotent: empty the tables first, so re-running never creates duplicates
        cur.execute("TRUNCATE core_banking.loan, core_banking.disp, core_banking.account, "
                    "core_banking.client, core_banking.district")
        for t, df in frames.items():
            buf = io.StringIO()
            df.to_csv(buf, index=False, header=False, na_rep="")
            buf.seek(0)
            cols = ", ".join(df.columns)
            cur.copy_expert(
                f"COPY core_banking.{t} ({cols}) FROM STDIN WITH (FORMAT csv, NULL '')", buf)
            print(f"Loaded {t}")
        conn.commit()
        for t in TABLES:
            cur.execute(f"SELECT COUNT(*) FROM core_banking.{t}")
            print(f"  core_banking.{t}: {cur.fetchone()[0]:,} rows in database")


if __name__ == "__main__":
    main()
