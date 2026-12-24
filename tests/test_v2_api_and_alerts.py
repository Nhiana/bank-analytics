"""Unit tests for the v2 API and the DynamoDB alert Lambda: AWS is replaced by small fakes."""
import base64
import json
import sys
from decimal import Decimal
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
for folder in ("api", "api/v2", "lambda"):
    sys.path.insert(0, str(ROOT / folder))

import bank_api_v2 as api          # noqa: E402
import v2_alert_store as store     # noqa: E402


# ---------------------------------------------------------------- alert Lambda
class FakeTable:
    def __init__(self):
        self.items = {}

    def batch_writer(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def put_item(self, Item):
        assert not any(isinstance(v, float) or v is None for v in Item.values())
        self.items[(Item["account_id"], Item["alert_id"])] = Item


def event(*transactions):
    return {"Records": [{"kinesis": {"data": base64.b64encode(json.dumps(t).encode()).decode()}} for t in transactions]}


def trans(trans_id, amount, balance=1000.0):
    return {"trans_id": trans_id, "account_id": 7, "date": "981205", "type": "VYDAJ", "amount": amount, "balance": balance}


def test_alerts_are_stored_once_even_if_the_batch_is_delivered_twice(monkeypatch):
    fake = FakeTable()
    monkeypatch.setattr(store, "_table", fake)
    batch = event(trans(1, 60000.5), trans(2, 10, balance=-5), trans(3, 10), {"broken": True})
    assert store.handler(batch, None) == {"processed": 3, "bad": 1, "alerts_stored": 3}
    store.handler(batch, None)
    assert sorted(k[1] for k in fake.items) == ["1998-12-05#LARGE_WITHDRAWAL#1", "1998-12-05#NEGATIVE_BALANCE#2",
                                                "1998-12-05#RAPID_WITHDRAWALS#day"]
    assert fake.items[(7, "1998-12-05#LARGE_WITHDRAWAL#1")]["amount"] == Decimal("60000.5")


# ---------------------------------------------------------------- API
@pytest.fixture
def client(monkeypatch):
    return api.app.test_client()


def test_v2_sql_reads_only_gold_v2():
    for sql in (api.v1.SQL_KPIS, api.v1.SQL_REGIONS, api.v1.SQL_MONEY_FLOW, api.SQL_HISTORY):
        assert "gold_v2." in sql and "gold." not in sql
    assert "f.district_key = d.district_key" in api.v1.SQL_REGIONS


def test_customer_history(client, monkeypatch):
    rows = [{"customer_key": 1, "is_current": False}, {"customer_key": 5370, "is_current": True}]
    monkeypatch.setitem(api.app.config, "QUERY", lambda sql, client_id: rows if client_id == 1 else [])
    assert len(client.get("/customers/1/history").get_json()["versions"]) == 2
    assert client.get("/customers/2/history").status_code == 404


def test_alerts_filter_and_validation(client, monkeypatch):
    asked = []

    def fake(table, **kw):
        asked.append(kw["ExpressionAttributeValues"][":r"])
        return [{"account_id": Decimal(7), "amount": Decimal("60000.5"), "alert_date": "1998-12-05", "rule": asked[-1]}]
    monkeypatch.setitem(api.app.config, "DYNAMO", fake)
    body = client.get("/alerts?rule=large_withdrawal").get_json()
    assert body["count"] == 1 and body["alerts"][0]["amount"] == 60000.5 and asked == ["LARGE_WITHDRAWAL"]
    assert client.get("/alerts").get_json()["count"] == 3
    assert client.get("/alerts?rule=x").status_code == 400


def test_errors_do_not_show_internal_details(client, monkeypatch):
    def broken(sql):
        raise RuntimeError("secret host name")
    monkeypatch.setitem(api.app.config, "QUERY", broken)
    r = client.get("/kpis")
    assert r.status_code == 500 and "secret" not in r.get_data(as_text=True)


def test_data_api_rows_are_converted(monkeypatch):
    class Fake:
        def execute_statement(self, **kw):
            assert kw["Parameters"] == [{"name": "client_id", "value": "1"}]
            return {"Id": "q"}

        def describe_statement(self, Id):
            return {"Status": "FINISHED"}

        def get_statement_result(self, Id, NextToken=None):
            page = {"ColumnMetadata": [{"name": "a"}, {"name": "b"}],
                    "Records": [[{"longValue": 2 if NextToken else 1}, {"isNull": True}]]}
            return page if NextToken else {**page, "NextToken": "n"}
    import boto3
    monkeypatch.setattr(boto3, "client", lambda name: Fake())
    monkeypatch.setenv("REDSHIFT_WORKGROUP", "w")
    assert api.run_query("SELECT 1", client_id=1) == [{"a": 1, "b": None}, {"a": 2, "b": None}]
