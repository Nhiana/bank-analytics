"""
v2: put a batch into the BRONZE layer of the new bucket.

  Batch 1 = initial load, batch_date 1998-11-30: the bronze data you already have from v1 (read only, v1 is not changed)
            December 1998 rows are left out here, even if the v1 incremental demo already loaded them
  Batch 2 = next day's load, batch_date 1998-12-01:
      trans            the REAL December 1998 transactions (data/sample/trans_stream.csv)
      client, account  full extracts with SIMULATED changes, because the Berka dataset has no change history:
                       50 customers move to another district, 40 accounts change their statement frequency
      + 5 SIMULATED bad transactions, to show the quarantine
  Batch 3 = for the automatic start (EventBridge), batch_date 1999-01-01:
      client           25 of the moved customers move again (SIMULATED) -> they get a third version

The last file written is always bronze/_ready/batch_date=....json: "the batch is complete". EventBridge starts the
pipeline on this one file, so it never starts halfway through an upload.

Every row gets two technical columns: batch_date and source_file (lineage).

PowerShell:
    python scripts\\06_v2_load_bronze.py --batch 1 --bucket <v2 bucket>
    python scripts\\06_v2_load_bronze.py --batch 2 --bucket <v2 bucket>
    python scripts\\06_v2_load_bronze.py --batch 3 --bucket <v2 bucket>
"""
import argparse
import io
import json
from pathlib import Path

import pandas as pd

PROJECT = Path(__file__).resolve().parent.parent
TABLES = ["district", "client", "account", "disp", "loan", "card", "trans"]
BATCH_DATE = {1: "1998-11-30", 2: "1998-12-01", 3: "1999-01-01"}
MOVED_CUSTOMERS, CHANGED_ACCOUNTS, MOVED_AGAIN = 50, 40, 25


def read_csv(source):
    return pd.read_csv(source, sep=";", dtype=str, keep_default_na=False)


class Folder:
    """A lake in a local folder (tests)."""
    def __init__(self, root):
        self.root = Path(root)

    def list(self, prefix):
        return sorted(p.relative_to(self.root).as_posix() for p in (self.root / prefix).rglob("*.csv"))

    def read(self, key):
        return read_csv(self.root / key)

    def write(self, key, data):
        (self.root / key).parent.mkdir(parents=True, exist_ok=True)
        (self.root / key).write_bytes(data)


class Bucket:
    """A lake in S3."""
    def __init__(self, name):
        import boto3
        self.name, self.s3 = name, boto3.client("s3")

    def list(self, prefix):
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.name, Prefix=prefix)
        return sorted(o["Key"] for page in pages for o in page.get("Contents", []) if o["Key"].endswith(".csv"))

    def read(self, key):
        return read_csv(io.BytesIO(self.s3.get_object(Bucket=self.name, Key=key)["Body"].read()))

    def write(self, key, data):
        self.s3.put_object(Bucket=self.name, Key=key, Body=data)      # encrypted with our KMS key by default


def v1_table(v1, name):
    """Small tables: the newest v1 snapshot. trans: all incremental files together."""
    keys = v1.list(f"bronze/{name}/")
    if not keys:
        raise SystemExit(f"No v1 bronze files found for {name}. Was the v1 bucket emptied?")
    if name != "trans":
        newest = max(k.split("/")[2] for k in keys)
        keys = [k for k in keys if k.split("/")[2] == newest]
    df = pd.concat([v1.read(k) for k in keys], ignore_index=True)
    if name == "trans":                      # December belongs to batch 2 (05_new_day_arrives.py may have added it to v1)
        df = df[~df["date"].str.startswith("9812")]
    return df


def simulate_changes(client, account, n_customers=MOVED_CUSTOMERS):
    """Always the same rows (sorted, not random), so the result can be explained and repeated."""
    client, account = client.copy(), account.copy()
    districts = sorted(client["district_id"].unique(), key=int)
    for i in client.sort_values("client_id", key=lambda s: s.astype(int)).index[:n_customers]:
        old = districts.index(client.at[i, "district_id"])
        client.at[i, "district_id"] = districts[(old + 1) % len(districts)]
    for i in account.sort_values("account_id", key=lambda s: s.astype(int)).index[:CHANGED_ACCOUNTS]:
        weekly = account.at[i, "frequency"] == "POPLATEK TYDNE"
        account.at[i, "frequency"] = "POPLATEK MESICNE" if weekly else "POPLATEK TYDNE"
    return client, account


def bad_transactions(columns, account_id):
    good = dict(account_id=account_id, date="981215", type="VYDAJ", operation="VYBER", amount="100.0", balance="500.0")
    rows = [{**good, "trans_id": "9900001", "account_id": "999999"},     # account does not exist
            {**good, "trans_id": "9900002", "amount": "-50.0"},          # negative amount
            {**good, "trans_id": "9900003", "date": "981399"},           # month 13
            {**good, "trans_id": "9900004", "type": "???"},              # unknown type
            {**good, "trans_id": "9900005", "balance": ""}]              # no balance
    return pd.DataFrame(rows).reindex(columns=columns).fillna("")


def build(batch, v1, december_file):
    if batch == 1:
        return {name: v1_table(v1, name) for name in TABLES}
    client, account = simulate_changes(v1_table(v1, "client"), v1_table(v1, "account"))
    if batch == 3:
        return {"client": simulate_changes(client, account, MOVED_AGAIN)[0]}
    trans = read_csv(december_file)
    trans = pd.concat([trans, bad_transactions(trans.columns, account["account_id"].iloc[0])], ignore_index=True)
    return {"client": client, "account": account, "trans": trans}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch", type=int, choices=[1, 2, 3], required=True)
    ap.add_argument("--bucket", help="the v2 bucket (terraform output v2_bucket)")
    ap.add_argument("--target-folder", help="tests: write to a local folder instead of S3")
    ap.add_argument("--v1-folder", help="read v1 bronze from a local folder instead of S3")
    ap.add_argument("--december", default=str(PROJECT / "data" / "sample" / "trans_stream.csv"))
    a = ap.parse_args()
    if bool(a.bucket) == bool(a.target_folder):
        raise SystemExit("Give either --bucket or --target-folder")
    v1_bucket = json.loads((PROJECT / "config" / "sources.json").read_text())["s3_bucket"]
    if a.bucket == v1_bucket:
        raise SystemExit("That is the v1 bucket. Use the new v2 bucket (terraform output v2_bucket).")
    v1 = Folder(a.v1_folder) if a.v1_folder else Bucket(v1_bucket)
    v2 = Folder(a.target_folder) if a.target_folder else Bucket(a.bucket)

    date = BATCH_DATE[a.batch]
    for name, df in build(a.batch, v1, a.december).items():
        key = f"bronze/{name}/batch_date={date}/{name}.csv"
        df["batch_date"], df["source_file"] = date, f"{name}_batch{a.batch}"
        v2.write(key, df.to_csv(sep=";", index=False).encode("utf-8"))
        print(f"{name:9s}{len(df):>10,} rows -> {key}")
    v2.write(f"bronze/_ready/batch_date={date}.json", json.dumps({"batch_date": date}).encode())


if __name__ == "__main__":
    main()
