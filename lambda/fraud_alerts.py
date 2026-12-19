"""
Real-time pipeline - Lambda: Kinesis -> alert rules -> S3 + SNS email

Every few seconds Kinesis hands this function a batch of card/account transactions
(raw Berka format, sent by scripts/04_stream_producer.py). For each batch it:
  1. decodes the records and translates the Czech type codes (PRIJEM / VYDAJ / VYBER)
  2. checks the alert rules:
       LARGE_WITHDRAWAL   withdrawal >= LARGE_WITHDRAWAL CZK          (severity MEDIUM)
       NEGATIVE_BALANCE   balance after the transaction < 0           (severity HIGH)
       RAPID_WITHDRAWALS  >= RAPID_COUNT withdrawals, same account,
                          same day, inside this batch                 (severity HIGH)
  3. writes all transactions and all alerts to S3 (stream/ prefix) as JSON lines
  4. sends ONE summary email (SNS) per batch that contains alerts

Bad records are counted and stored, never stop the batch. If the function itself fails
(e.g. S3 is unreachable), Kinesis retries; after the retries the batch goes to the SQS
dead-letter queue, so no event is lost.
"""
import base64
import json
import os
import uuid
from collections import Counter
from datetime import datetime, timezone

TYPE = {"PRIJEM": "Credit", "VYDAJ": "Withdrawal", "VYBER": "Withdrawal"}
LARGE_WITHDRAWAL = float(os.environ.get("LARGE_WITHDRAWAL", "50000"))
RAPID_COUNT = int(os.environ.get("RAPID_COUNT", "3"))
MAX_ALERTS_IN_EMAIL = 20

_s3 = None
_sns = None


def clients():
    """Create the AWS clients only when needed (keeps the module importable in tests)."""
    global _s3, _sns
    if _s3 is None:
        import boto3
        _s3, _sns = boto3.client("s3"), boto3.client("sns")
    return _s3, _sns


def decode(record):
    """Kinesis record -> transaction dict (raises ValueError for bad data)."""
    raw = json.loads(base64.b64decode(record["kinesis"]["data"]))
    return {
        "trans_id": int(raw["trans_id"]),
        "account_id": int(raw["account_id"]),
        "date": str(raw["date"]),
        "trans_type": TYPE.get(str(raw.get("type", "")).strip(), "Unknown"),
        "amount": float(raw["amount"]),
        "balance": float(raw["balance"]),
        "event_time": raw.get("event_time"),
    }


def evaluate(transactions):
    """Apply the alert rules to one batch. Pure function: easy to unit test."""
    alerts = []
    for t in transactions:
        if t["trans_type"] == "Withdrawal" and t["amount"] >= LARGE_WITHDRAWAL:
            alerts.append({"rule": "LARGE_WITHDRAWAL", "severity": "MEDIUM", "account_id": t["account_id"],
                           "trans_id": t["trans_id"], "date": t["date"], "amount": t["amount"],
                           "detail": f"Withdrawal of {t['amount']:,.0f} CZK"})
        if t["balance"] < 0:
            alerts.append({"rule": "NEGATIVE_BALANCE", "severity": "HIGH", "account_id": t["account_id"],
                           "trans_id": t["trans_id"], "date": t["date"], "amount": t["amount"],
                           "detail": f"Balance is {t['balance']:,.2f} CZK after this transaction"})

    withdrawals = Counter((t["account_id"], t["date"]) for t in transactions if t["trans_type"] == "Withdrawal")
    for (account_id, date), count in sorted(withdrawals.items()):
        if count >= RAPID_COUNT:
            alerts.append({"rule": "RAPID_WITHDRAWALS", "severity": "HIGH", "account_id": account_id,
                           "trans_id": None, "date": date, "amount": None,
                           "detail": f"{count} withdrawals on the same day"})
    return alerts


def email_text(alerts, total):
    lines = [f"{len(alerts)} alert(s) in a batch of {total} transactions.", ""]
    for a in alerts[:MAX_ALERTS_IN_EMAIL]:
        lines.append(f"[{a['severity']}] {a['rule']} - account {a['account_id']} on 19{a['date'][:2]}-"
                     f"{a['date'][2:4]}-{a['date'][4:6]}: {a['detail']}")
    if len(alerts) > MAX_ALERTS_IN_EMAIL:
        lines.append(f"... and {len(alerts) - MAX_ALERTS_IN_EMAIL} more (see S3 stream/alerts/).")
    return "\n".join(lines)


def to_json_lines(rows):
    return ("\n".join(json.dumps(r) for r in rows) + "\n").encode("utf-8")


def handler(event, context):
    records = event.get("Records", [])
    transactions, bad = [], []
    for r in records:
        try:
            transactions.append(decode(r))
        except (ValueError, KeyError, TypeError) as e:
            bad.append({"error": str(e), "data": r.get("kinesis", {}).get("data")})

    alerts = evaluate(transactions)
    now = datetime.now(timezone.utc)
    batch_id = f"{now:%H%M%S}-{uuid.uuid4().hex[:8]}"
    day = f"ingest_date={now:%Y-%m-%d}"
    bucket = os.environ["BUCKET"]

    s3, sns = clients()
    if transactions:
        s3.put_object(Bucket=bucket, Key=f"stream/transactions/{day}/{batch_id}.json", Body=to_json_lines(transactions))
    if alerts:
        s3.put_object(Bucket=bucket, Key=f"stream/alerts/{day}/{batch_id}.json", Body=to_json_lines(alerts))
        sns.publish(TopicArn=os.environ["TOPIC_ARN"],
                    Subject=f"Bank alert: {len(alerts)} suspicious event(s)",
                    Message=email_text(alerts, len(transactions)))
    if bad:
        s3.put_object(Bucket=bucket, Key=f"stream/bad_records/{day}/{batch_id}.json", Body=to_json_lines(bad))

    summary = {"received": len(records), "processed": len(transactions), "bad": len(bad),
               "alerts": len(alerts), "by_rule": dict(Counter(a["rule"] for a in alerts))}
    print(json.dumps(summary))  # -> CloudWatch Logs
    return summary
