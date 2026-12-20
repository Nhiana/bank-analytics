"""Unit tests for the Flask KPI API: no database and no internet needed (both are faked)."""
import importlib.util
import os

import pytest

spec = importlib.util.spec_from_file_location("api_app", os.path.join(os.path.dirname(__file__), "..", "api", "app.py"))
api = importlib.util.module_from_spec(spec)
spec.loader.exec_module(api)

FAKE_RATE = 0.035  # pretend 1 CZK = 0.035 GBP


def fake_query(sql):
    if "dim_customer" in sql:
        return [{"customers": 5369, "loans": 682, "defaulted_loans": 76, "loan_amount": 103_261_740.0,
                 "avg_loan": 151_410.18, "transactions": 1_032_767}]
    if "region" in sql:
        return [{"region": "north Bohemia", "loans": 61, "defaulted_loans": 1, "loan_amount": 1000.0, "amount_at_risk": 10.0},
                {"region": "west Bohemia", "loans": 57, "defaulted_loans": 9, "loan_amount": 2000.0, "amount_at_risk": 300.0}]
    return [{"year": 1993, "money_in": 100.0, "money_out": 80.0}]


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setitem(api._fx_cache, "rate", FAKE_RATE)
    monkeypatch.setitem(api._fx_cache, "date", "2026-12-18")
    monkeypatch.setitem(api._fx_cache, "source", "test")
    monkeypatch.setitem(api._fx_cache, "fetched", 1e12)  # far future: cache never expires
    api.app.config["QUERY"] = fake_query
    return api.app.test_client()


def test_convert_czk_unchanged():
    assert api.convert(1234.567, "CZK", FAKE_RATE) == 1234.57


def test_convert_to_gbp():
    assert api.convert(1000, "GBP", FAKE_RATE) == 35.0


def test_convert_none_stays_none():
    assert api.convert(None, "GBP", FAKE_RATE) is None


def test_kpis_default_currency_is_czk(client):
    body = client.get("/kpis").get_json()
    assert body["fx"]["currency"] == "CZK"
    assert body["loans"] == 682
    assert body["default_rate_pct"] == 11.1
    assert body["loan_amount"] == 103_261_740.0


def test_kpis_in_gbp(client):
    body = client.get("/kpis?currency=gbp").get_json()
    assert body["fx"]["currency"] == "GBP"
    assert body["loan_amount"] == round(103_261_740.0 * FAKE_RATE, 2)
    assert body["default_rate_pct"] == 11.1  # percentages do not change with currency


def test_regions_sorted_by_default_rate(client):
    regions = client.get("/loans/by-region?currency=GBP").get_json()["regions"]
    assert [r["region"] for r in regions] == ["west Bohemia", "north Bohemia"]
    assert regions[0]["amount_at_risk"] == round(300.0 * FAKE_RATE, 2)


def test_unknown_currency_rejected(client):
    assert client.get("/kpis?currency=USD").status_code == 400


def test_report_page_shows_both_currencies(client):
    resp = client.get("/report")
    html = resp.get_data(as_text=True)
    assert resp.status_code == 200
    assert "CZK" in html and "&pound;" in html
    assert "west Bohemia" in html
