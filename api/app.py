"""
BankGuard KPI API (Flask)
-------------------------
A small REST API on top of the Redshift gold star schema.
Amounts are stored in Czech koruna (CZK). Add ?currency=GBP to any endpoint
to get them in British pounds, converted with the latest ECB rate
(Frankfurter API, free, no key).

Note: the Berka data is from 1993-1998, but the rate is today's rate.
The GBP figures show what the amounts are worth in today's money terms
for a UK audience; they are not historical exchange rates.

Run locally (PowerShell, from the project folder):
    py -m pip install -r requirements.txt
    py api/app.py
Then open http://127.0.0.1:5000/report (or the JSON endpoints)
"""
import json
import os
import time
import urllib.request

from flask import Flask, jsonify, render_template_string, request

FX_URL = "https://api.frankfurter.dev/v1/latest?base=CZK&symbols=GBP"
FX_CACHE_SECONDS = 3600
SUPPORTED = {"CZK", "GBP"}

app = Flask(__name__)
_fx_cache = {"rate": None, "date": None, "source": None, "fetched": 0.0}


# ---------------------------------------------------------------- settings
def load_env(path=os.path.join(os.path.dirname(__file__), "..", ".env")):
    """Read KEY=VALUE lines from the project's .env file (gitignored). No extra library needed."""
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())


# ---------------------------------------------------------------- currency
def fetch_rate():
    """1 CZK = ? GBP. Cached for an hour; falls back to FX_CZK_GBP in .env when offline."""
    now = time.time()
    if _fx_cache["rate"] and now - _fx_cache["fetched"] < FX_CACHE_SECONDS:
        return _fx_cache
    try:
        with urllib.request.urlopen(FX_URL, timeout=5) as resp:
            data = json.load(resp)
        _fx_cache.update(rate=float(data["rates"]["GBP"]), date=data.get("date"),
                         source="ECB via Frankfurter API", fetched=now)
    except Exception:
        fallback = os.environ.get("FX_CZK_GBP")
        if not fallback:
            raise RuntimeError("Exchange rate service unreachable and FX_CZK_GBP is not set in .env")
        _fx_cache.update(rate=float(fallback), date=None, source="fallback rate from .env", fetched=now)
    return _fx_cache


def convert(amount_czk, currency, rate):
    """Pure function (unit tested): CZK -> requested currency, rounded to 2 decimals."""
    if amount_czk is None:
        return None
    if currency == "CZK":
        return round(float(amount_czk), 2)
    return round(float(amount_czk) * rate, 2)


def requested_currency():
    currency = request.args.get("currency", "CZK").upper()
    if currency not in SUPPORTED:
        return None
    return currency


def fx_info(currency):
    if currency == "CZK":
        return {"currency": "CZK", "rate": 1.0, "note": "amounts as stored (Czech koruna)"}
    fx = fetch_rate()
    return {"currency": "GBP", "rate_czk_to_gbp": fx["rate"], "rate_date": fx["date"], "source": fx["source"],
            "note": "today's rate applied to 1993-1998 amounts; not a historical rate"}


# ---------------------------------------------------------------- database
def run_query(sql):
    """Run a read-only query on Redshift with the read-only user. Returns a list of dicts."""
    import psycopg2  # imported here so the unit tests do not need a database driver

    conn = psycopg2.connect(host=os.environ["REDSHIFT_HOST"], port=int(os.environ.get("REDSHIFT_PORT", "5439")),
                            dbname=os.environ.get("REDSHIFT_DB", "bank_dw"), user=os.environ["REDSHIFT_USER"],
                            password=os.environ["REDSHIFT_PASSWORD"], sslmode="require", connect_timeout=15)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        conn.close()


SQL_KPIS = """
SELECT (SELECT COUNT(*) FROM gold.dim_customer)                                   AS customers,
       (SELECT COUNT(*) FROM gold.fact_loans)                                     AS loans,
       (SELECT SUM(CASE WHEN is_default THEN 1 ELSE 0 END) FROM gold.fact_loans)  AS defaulted_loans,
       (SELECT SUM(amount) FROM gold.fact_loans)                                  AS loan_amount,
       (SELECT AVG(amount) FROM gold.fact_loans)                                  AS avg_loan,
       (SELECT COUNT(*) FROM gold.fact_transactions)                              AS transactions
"""

SQL_REGIONS = """
SELECT d.region,
       COUNT(*)                                                    AS loans,
       SUM(CASE WHEN f.is_default THEN 1 ELSE 0 END)               AS defaulted_loans,
       SUM(f.amount)                                               AS loan_amount,
       SUM(CASE WHEN f.is_default THEN f.amount ELSE 0 END)        AS amount_at_risk
FROM gold.fact_loans f
JOIN gold.dim_district d ON f.district_id = d.district_id
GROUP BY d.region
ORDER BY d.region
"""

SQL_MONEY_FLOW = """
SELECT dd.year,
       SUM(CASE WHEN f.signed_amount > 0 THEN f.signed_amount ELSE 0 END)  AS money_in,
       SUM(CASE WHEN f.signed_amount < 0 THEN -f.signed_amount ELSE 0 END) AS money_out
FROM gold.fact_transactions f
JOIN gold.dim_date dd ON f.date_key = dd.date_key
GROUP BY dd.year
ORDER BY dd.year
"""


def pct(part, whole):
    return round(100.0 * float(part) / float(whole), 1) if whole else None


# ---------------------------------------------------------------- endpoints
@app.get("/")
def index():
    return jsonify({
        "service": "BankGuard KPI API",
        "endpoints": ["/report", "/health", "/fx", "/kpis", "/loans/by-region", "/money-flow"],
        "currency": "add ?currency=GBP (default CZK)",
    })


@app.get("/health")
def health():
    return jsonify({"status": "ok"})


@app.get("/fx")
def fx():
    return jsonify(fx_info("GBP"))


@app.get("/kpis")
def kpis():
    currency = requested_currency()
    if not currency:
        return jsonify({"error": "currency must be CZK or GBP"}), 400
    info = fx_info(currency)
    rate = info.get("rate_czk_to_gbp", 1.0)
    row = app.config["QUERY"](SQL_KPIS)[0]
    return jsonify({
        "customers": int(row["customers"]),
        "loans": int(row["loans"]),
        "defaulted_loans": int(row["defaulted_loans"]),
        "default_rate_pct": pct(row["defaulted_loans"], row["loans"]),
        "transactions": int(row["transactions"]),
        "loan_amount": convert(row["loan_amount"], currency, rate),
        "avg_loan": convert(row["avg_loan"], currency, rate),
        "fx": info,
    })


@app.get("/loans/by-region")
def loans_by_region():
    currency = requested_currency()
    if not currency:
        return jsonify({"error": "currency must be CZK or GBP"}), 400
    info = fx_info(currency)
    rate = info.get("rate_czk_to_gbp", 1.0)
    rows = [{
        "region": r["region"],
        "loans": int(r["loans"]),
        "default_rate_pct": pct(r["defaulted_loans"], r["loans"]),
        "loan_amount": convert(r["loan_amount"], currency, rate),
        "amount_at_risk": convert(r["amount_at_risk"], currency, rate),
    } for r in app.config["QUERY"](SQL_REGIONS)]
    rows.sort(key=lambda r: r["default_rate_pct"] or 0, reverse=True)
    return jsonify({"regions": rows, "fx": info})


@app.get("/money-flow")
def money_flow():
    currency = requested_currency()
    if not currency:
        return jsonify({"error": "currency must be CZK or GBP"}), 400
    info = fx_info(currency)
    rate = info.get("rate_czk_to_gbp", 1.0)
    rows = [{"year": int(r["year"]), "money_in": convert(r["money_in"], currency, rate),
             "money_out": convert(r["money_out"], currency, rate)} for r in app.config["QUERY"](SQL_MONEY_FLOW)]
    return jsonify({"years": rows, "fx": info})


# ---------------------------------------------------------------- human-friendly page
REPORT_HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>BankGuard KPI API</title>
<style>
  body{margin:0;font-family:Segoe UI,Arial,sans-serif;background:#F6F5F1;color:#0F1E33}
  header{background:#0F1E33;color:#fff;padding:24px 40px}
  header h1{margin:0;font-size:26px} header p{margin:6px 0 0;color:#C9CED6}
  main{padding:28px 40px;max-width:1100px}
  .rate{background:#fff;border-left:6px solid #E9A23B;padding:14px 18px;border-radius:8px;margin-bottom:24px}
  .grid{display:grid;grid-template-columns:repeat(3,1fr);gap:16px;margin-bottom:28px}
  .card{background:#fff;border:1px solid #E3E1DA;border-radius:10px;padding:16px 18px}
  .lbl{font-size:13px;color:#5B6B82;text-transform:uppercase;letter-spacing:.04em}
  .czk{font-size:24px;font-weight:600;margin-top:6px} .gbp{font-size:20px;color:#9A5A0C;font-weight:600}
  table{width:100%;border-collapse:collapse;background:#fff;border-radius:10px;overflow:hidden}
  th,td{padding:10px 14px;text-align:right;border-bottom:1px solid #EEE} th{background:#0F1E33;color:#fff}
  td:first-child,th:first-child{text-align:left} .note{font-size:13px;color:#5B6B82;margin-top:18px}
</style></head><body>
<header><h1>BankGuard KPI API</h1><p>Flask REST API on Redshift (gold star schema) &middot; CZK to GBP with a live exchange rate</p></header>
<main>
  <div class="rate"><b>1 CZK = {{ "%.6f"|format(fx.rate_czk_to_gbp) }} GBP</b> &middot; rate date {{ fx.rate_date or "n/a" }} &middot; source: {{ fx.source }}</div>
  <div class="grid">
    <div class="card"><div class="lbl">Total loan amount</div><div class="czk">{{ "{:,.0f}".format(k.loan_amount) }} CZK</div><div class="gbp">&pound;{{ "{:,.0f}".format(g.loan_amount) }}</div></div>
    <div class="card"><div class="lbl">Average loan</div><div class="czk">{{ "{:,.0f}".format(k.avg_loan) }} CZK</div><div class="gbp">&pound;{{ "{:,.0f}".format(g.avg_loan) }}</div></div>
    <div class="card"><div class="lbl">Default rate</div><div class="czk">{{ k.default_rate_pct }}%</div><div class="gbp">{{ k.defaulted_loans }} of {{ k.loans }} loans</div></div>
  </div>
  <table>
    <tr><th>Region</th><th>Loans</th><th>Default rate</th><th>Loan amount (CZK)</th><th>Loan amount (GBP)</th><th>Amount at risk (GBP)</th></tr>
    {% for r in regions %}
    <tr><td>{{ r.region }}</td><td>{{ r.loans }}</td><td>{{ r.default_rate_pct }}%</td>
        <td>{{ "{:,.0f}".format(r.loan_amount_czk) }}</td><td>&pound;{{ "{:,.0f}".format(r.loan_amount) }}</td><td>&pound;{{ "{:,.0f}".format(r.amount_at_risk) }}</td></tr>
    {% endfor %}
  </table>
  <p class="note">Note: today's exchange rate is applied to 1993-1998 amounts, so pounds figures help a UK audience read the numbers; they are not historical values.
  Raw JSON: <a href="/kpis?currency=GBP">/kpis?currency=GBP</a> &middot; <a href="/loans/by-region?currency=GBP">/loans/by-region?currency=GBP</a></p>
</main></body></html>"""


@app.get("/report")
def report():
    fx_gbp = fx_info("GBP")
    rate = fx_gbp["rate_czk_to_gbp"]
    row = app.config["QUERY"](SQL_KPIS)[0]
    k = {"loan_amount": float(row["loan_amount"]), "avg_loan": float(row["avg_loan"]), "loans": int(row["loans"]),
         "defaulted_loans": int(row["defaulted_loans"]), "default_rate_pct": pct(row["defaulted_loans"], row["loans"])}
    g = {"loan_amount": convert(row["loan_amount"], "GBP", rate), "avg_loan": convert(row["avg_loan"], "GBP", rate)}
    regions = [{"region": r["region"], "loans": int(r["loans"]), "default_rate_pct": pct(r["defaulted_loans"], r["loans"]),
                "loan_amount_czk": float(r["loan_amount"]), "loan_amount": convert(r["loan_amount"], "GBP", rate),
                "amount_at_risk": convert(r["amount_at_risk"], "GBP", rate)} for r in app.config["QUERY"](SQL_REGIONS)]
    regions.sort(key=lambda r: r["default_rate_pct"] or 0, reverse=True)
    return render_template_string(REPORT_HTML, fx=fx_gbp, k=k, g=g, regions=regions)


@app.errorhandler(Exception)
def on_error(err):
    from werkzeug.exceptions import HTTPException
    if isinstance(err, HTTPException):  # 404, 405 ... keep their normal status
        return jsonify({"error": err.description}), err.code
    app.logger.exception(err)
    return jsonify({"error": str(err)}), 500


app.config.setdefault("QUERY", run_query)

if __name__ == "__main__":
    load_env()
    app.run(host="127.0.0.1", port=int(os.environ.get("API_PORT", "5000")), debug=False)
