"""
v2 real-time: Kinesis -> alert rules -> DYNAMODB (second, independent consumer of the same stream)

The v1 Lambda (fraud_alerts.py) keeps sending emails and writing to S3. This function reuses its rules
(import, no copy) and stores every alert in DynamoDB, so the API can show the alerts of one account in milliseconds.

Table key: account_id + alert_id. alert_id is built from the event itself (date, rule, trans_id), so when Kinesis
delivers a batch twice, the same item is written again instead of a duplicate (idempotent).
"""
import json
import os
from datetime import datetime, timezone
from decimal import Decimal

from fraud_alerts import decode, evaluate

_table = None


def table():
    global _table
    if _table is None:
        import boto3
        _table = boto3.resource("dynamodb").Table(os.environ["ALERTS_TABLE"])
    return _table


def to_item(alert, now):
    """Alert -> DynamoDB item (DynamoDB does not accept float, only Decimal; empty values are left out)."""
    day = f"19{alert['date'][:2]}-{alert['date'][2:4]}-{alert['date'][4:6]}"
    item = {"account_id": alert["account_id"], "alert_id": f"{day}#{alert['rule']}#{alert['trans_id'] or 'day'}",
            "rule": alert["rule"], "severity": alert["severity"], "alert_date": day, "trans_id": alert["trans_id"],
            "amount": None if alert["amount"] is None else Decimal(str(alert["amount"])),
            "detail": alert["detail"], "stored_utc": now}
    return {k: v for k, v in item.items() if v is not None}


def handler(event, context):
    transactions, bad = [], 0
    for record in event.get("Records", []):
        try:
            transactions.append(decode(record))
        except (ValueError, KeyError, TypeError):
            bad += 1                                  # the v1 Lambda already stores bad records in S3
    now = datetime.now(timezone.utc).isoformat()
    # one entry per key: a batch write may not contain the same key twice
    items = {(i["account_id"], i["alert_id"]): i for i in (to_item(a, now) for a in evaluate(transactions))}
    with table().batch_writer() as batch:
        for item in items.values():
            batch.put_item(Item=item)
    summary = {"processed": len(transactions), "bad": bad, "alerts_stored": len(items)}
    print(json.dumps(summary))
    return summary
