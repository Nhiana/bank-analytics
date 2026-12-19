"""
CI tests for the real-time alert Lambda (rules only, no AWS needed).   Run:  pytest -v
"""
import base64
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "lambda"))
import fraud_alerts as fa  # noqa: E402


def txn(trans_id, account_id=1, type_="VYDAJ", amount=100.0, balance=1000.0, date="981201"):
    return {"trans_id": trans_id, "account_id": account_id, "date": date,
            "trans_type": fa.TYPE[type_], "amount": amount, "balance": balance, "event_time": None}


def kinesis_record(payload):
    return {"kinesis": {"data": base64.b64encode(json.dumps(payload).encode()).decode()}}


def rules(alerts):
    return sorted(a["rule"] for a in alerts)


def test_normal_transactions_raise_no_alert():
    assert fa.evaluate([txn(1), txn(2, type_="PRIJEM", amount=99999)]) == []


def test_large_withdrawal():
    assert rules(fa.evaluate([txn(1, amount=50000)])) == ["LARGE_WITHDRAWAL"]
    assert fa.evaluate([txn(1, amount=49999)]) == []


def test_large_credit_is_not_an_alert():
    assert fa.evaluate([txn(1, type_="PRIJEM", amount=80000)]) == []


def test_negative_balance():
    assert rules(fa.evaluate([txn(1, balance=-10.5)])) == ["NEGATIVE_BALANCE"]


def test_rapid_withdrawals_same_account_same_day():
    batch = [txn(1), txn(2), txn(3)]
    assert rules(fa.evaluate(batch)) == ["RAPID_WITHDRAWALS"]


def test_rapid_withdrawals_needs_same_day_and_same_account():
    batch = [txn(1), txn(2), txn(3, date="981202"), txn(4, account_id=2)]
    assert fa.evaluate(batch) == []


def test_cash_withdrawal_code_vyber_counts_as_withdrawal():
    assert rules(fa.evaluate([txn(1, type_="VYBER", amount=60000)])) == ["LARGE_WITHDRAWAL"]


def test_decode_kinesis_record():
    raw = {"trans_id": "38", "account_id": "1", "date": "981201", "type": "VYDAJ",
           "amount": "570.0", "balance": "14225.7", "event_time": "2026-12-19T10:00:00+00:00"}
    t = fa.decode(kinesis_record(raw))
    assert t["trans_type"] == "Withdrawal" and t["amount"] == 570.0 and t["account_id"] == 1


def test_email_lists_alerts():
    text = fa.email_text(fa.evaluate([txn(1, amount=60000, balance=-5)]), total=1)
    assert "LARGE_WITHDRAWAL" in text and "NEGATIVE_BALANCE" in text and "1998-12-01" in text
