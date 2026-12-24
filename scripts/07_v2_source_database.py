"""
v2 DMS demo: the bank's customer table in a real database (RDS PostgreSQL). DMS copies it and then follows every change.

PowerShell (host: terraform output -raw source_db_host):
    python scripts\\07_v2_source_database.py --setup  --bucket <v2 bucket> --host <host>   # create + fill the table (once)
    python scripts\\07_v2_source_database.py --change --host <host>                        # SQL UPDATE + INSERT = new changes

--setup fills the table with the newest customer batch in bronze, so database and data lake start equal:
the DMS full load must then give 0 changes in the pipeline. That is a check, not a mistake.
"""
import argparse
import io

import boto3
import psycopg2

SECRET = "priyanka-bank-source-db"
TABLE = "core_banking.client"
# Customer 1 again (4th version) + the first 9 customers after number 100, who never moved before
MOVING = f"client_id = 1 OR client_id IN (SELECT client_id FROM {TABLE} WHERE client_id > 100 ORDER BY client_id LIMIT 9)"
NEW_CUSTOMER = (20001, "706213", 1)     # invented person


def newest_customers(bucket):
    s3 = boto3.client("s3")
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="bronze/client/")
    keys = sorted(o["Key"] for p in pages for o in p.get("Contents", []) if o["Key"].endswith("/client.csv"))
    if not keys:
        raise SystemExit("No customer batch in bronze yet. Do Step 5 first.")
    print(f"Source: {keys[-1]}")
    lines = s3.get_object(Bucket=bucket, Key=keys[-1])["Body"].read().decode().splitlines()
    assert lines[0].split(";")[:3] == ["client_id", "birth_number", "district_id"], lines[0]
    return "\n".join(";".join(line.split(";")[:3]) for line in lines[1:]) + "\n"


def setup(cur, bucket):
    data = newest_customers(bucket)
    cur.execute("CREATE SCHEMA IF NOT EXISTS core_banking")
    cur.execute(f"""CREATE TABLE IF NOT EXISTS {TABLE} (
        client_id INTEGER PRIMARY KEY, birth_number VARCHAR(6) NOT NULL, district_id INTEGER NOT NULL)""")
    cur.execute(f"SELECT COUNT(*) FROM {TABLE}")
    if cur.fetchone()[0]:
        print("The table is already filled: nothing done.")
        return
    cur.copy_expert(f"COPY {TABLE} FROM STDIN WITH (FORMAT csv, DELIMITER ';')", io.StringIO(data))
    print(f"{TABLE}: {cur.rowcount:,} customers loaded")


def change(cur):
    cur.execute(f"UPDATE {TABLE} SET district_id = district_id % 77 + 1 WHERE {MOVING}")
    print(f"UPDATE: {cur.rowcount} customers moved to another district")
    cur.execute(f"INSERT INTO {TABLE} VALUES (%s, %s, %s) ON CONFLICT DO NOTHING", NEW_CUSTOMER)
    print(f"INSERT: {cur.rowcount} new customer")


def main():
    ap = argparse.ArgumentParser()
    action = ap.add_mutually_exclusive_group(required=True)
    action.add_argument("--setup", action="store_true")
    action.add_argument("--change", action="store_true")
    ap.add_argument("--host", required=True)
    ap.add_argument("--bucket")
    a = ap.parse_args()
    if a.setup and not a.bucket:
        raise SystemExit("--setup needs --bucket")
    password = boto3.client("secretsmanager").get_secret_value(SecretId=SECRET)["SecretString"]
    with psycopg2.connect(host=a.host, dbname="bank_source", user="bank_admin", password=password, sslmode="require",
                          connect_timeout=15) as conn, conn.cursor() as cur:      # one transaction = one CDC batch
        setup(cur, a.bucket) if a.setup else change(cur)


if __name__ == "__main__":
    main()
