"""
v2: DMS landing zone -> BRONZE

DMS writes CSV files to landing/dms/core_banking/client/. The first column is the operation: I(nsert), U(pdate), D(elete).
EventBridge calls this function for every new file. It
  1. keeps the LAST state per customer (a customer can change several times in one file)
  2. leaves out deletes: a closed customer stays in the warehouse as history (they are counted in the log)
  3. writes the rows to bronze in the same layout as every other batch, then the "batch is ready" file -> pipeline starts
The same file always gives the same output file, so a repeated event does no harm.
"""
import csv
import io
import json
import os

COLUMNS = ["client_id", "birth_number", "district_id"]
KEY = "client_id"
_s3 = None


def s3():
    global _s3
    if _s3 is None:
        import boto3
        _s3 = boto3.client("s3")
    return _s3


def convert(text, batch_date, source_file):
    """DMS file -> (bronze CSV or None, numbers for the log)"""
    rows = list(csv.reader(io.StringIO(text), delimiter=";"))
    if not rows:
        return None, {"rows": 0}
    header = [h.strip().lower() for h in rows[0]]
    if header[1:] != COLUMNS:                       # column 0 is the operation
        raise ValueError(f"unexpected columns from DMS: {rows[0]}")
    last, count = {}, {"I": 0, "U": 0, "D": 0}
    for op, *values in rows[1:]:
        count[op] += 1
        row = dict(zip(COLUMNS, values))
        if op != "D":
            last[row[KEY]] = row
        else:
            last.pop(row[KEY], None)
    if not last:
        return None, count
    out = io.StringIO()
    w = csv.DictWriter(out, [*COLUMNS, "batch_date", "source_file"], delimiter=";", lineterminator="\n")
    w.writeheader()
    w.writerows({**r, "batch_date": batch_date, "source_file": source_file} for r in last.values())
    return out.getvalue(), {**count, "rows": len(last)}


def handler(event, context):
    bucket, key = event["detail"]["bucket"]["name"], event["detail"]["object"]["key"]
    batch_date = event["time"][:10]                 # the day the change arrived
    name = key.split("/")[-1].removesuffix(".csv")
    text = s3().get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    body, numbers = convert(text, batch_date, f"dms_{name}")
    if body:
        s3().put_object(Bucket=bucket, Key=f"bronze/client/batch_date={batch_date}/dms_{name}.csv", Body=body.encode())
        s3().put_object(Bucket=bucket, Key=f"bronze/_ready/batch_date={batch_date}_dms_{name}.json",
                        Body=json.dumps({"batch_date": batch_date, "source": key}).encode())
    print(json.dumps({"file": key, **numbers}))
    return numbers
