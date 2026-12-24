"""
Banking Customer and Loan Analytics API, version 2 (runs in a container on ECS Fargate or EKS)

Reuses the v1 app (api/app.py: pages, currency conversion) without changing it. New in v2:
  - reads the SCD2 star schema gold_v2 through the REDSHIFT DATA API: login with the IAM role of the container,
    so there is no database password anywhere
  - /customers/<id>/history  all SCD type 2 versions of one customer
  - /alerts?rule=...         real-time alerts from DynamoDB
  - /pipeline/runs           run history of the Glue jobs from DynamoDB
"""
import os
import time

from flask import jsonify, request
from werkzeug.exceptions import HTTPException

import app as v1

app = v1.app
RULES = ["LARGE_WITHDRAWAL", "NEGATIVE_BALANCE", "RAPID_WITHDRAWALS"]
JOBS = ["silver_incremental", "gold_scd2"]

# ---------------- the v1 pages, now on gold_v2 ----------------
v1.REPORT_HTML = v1.REPORT_HTML.replace("BankGuard KPI API", "Banking Customer and Loan Analytics")
v1.SQL_KPIS = """
SELECT (SELECT COUNT(*) FROM gold_v2.dim_customer WHERE is_current AND customer_key <> -1)  AS customers,
       (SELECT COUNT(*) FROM gold_v2.fact_loans)                                            AS loans,
       (SELECT SUM(CASE WHEN is_default THEN 1 ELSE 0 END) FROM gold_v2.fact_loans)         AS defaulted_loans,
       (SELECT SUM(amount) FROM gold_v2.fact_loans)                                         AS loan_amount,
       (SELECT AVG(amount) FROM gold_v2.fact_loans)                                         AS avg_loan,
       (SELECT COUNT(*) FROM gold_v2.fact_transactions)                                     AS transactions
"""
v1.SQL_REGIONS = v1.SQL_REGIONS.replace("gold.", "gold_v2.").replace("f.district_id = d.district_id",
                                                                    "f.district_key = d.district_key")
v1.SQL_MONEY_FLOW = v1.SQL_MONEY_FLOW.replace("gold.", "gold_v2.")
SQL_HISTORY = """
SELECT customer_key, client_id, district_name, region, age_band,
       CAST(valid_from AS VARCHAR) AS valid_from, CAST(valid_to AS VARCHAR) AS valid_to, is_current
FROM gold_v2.dim_customer WHERE client_id = CAST(:client_id AS INTEGER) ORDER BY valid_from
"""


# ---------------- Redshift Data API ----------------
def run_query(sql, **params):
    """Start the query, wait until it is finished, return a list of dicts."""
    import boto3
    client = boto3.client("redshift-data")
    extra = {"Parameters": [{"name": k, "value": str(v)} for k, v in params.items()]} if params else {}
    query = client.execute_statement(WorkgroupName=os.environ["REDSHIFT_WORKGROUP"],
                                     Database=os.environ.get("REDSHIFT_DB", "bank_dw"), Sql=sql, **extra)["Id"]
    deadline = time.time() + 90                      # Redshift Serverless may need to wake up first
    while True:
        state = client.describe_statement(Id=query)
        if state["Status"] == "FINISHED":
            break
        if state["Status"] in ("FAILED", "ABORTED"):
            raise RuntimeError(f"Redshift: {state.get('Error', state['Status'])}")
        if time.time() > deadline:
            raise TimeoutError("Redshift did not answer within 90 seconds")
        time.sleep(0.3)
    rows, page = [], {}
    while True:
        result = client.get_statement_result(Id=query, **page)
        names = [c["name"] for c in result["ColumnMetadata"]]
        rows += [{n: None if cell.get("isNull") else next(iter(cell.values())) for n, cell in zip(names, record)}
                 for record in result["Records"]]
        if not result.get("NextToken"):
            return rows
        page = {"NextToken": result["NextToken"]}


def dynamo_query(table_variable, **kwargs):
    import boto3
    return boto3.resource("dynamodb").Table(os.environ[table_variable]).query(**kwargs)["Items"]


app.config["QUERY"] = run_query
app.config["DYNAMO"] = dynamo_query


# ---------------- endpoints ----------------
def index():
    return jsonify({"service": "Banking Customer and Loan Analytics API", "version": 2,
                    "endpoints": ["/report", "/health", "/fx", "/kpis", "/loans/by-region", "/money-flow",
                                  "/customers/1/history", "/alerts", "/pipeline/runs"],
                    "currency": "add ?currency=GBP (default CZK)"})


app.view_functions["index"] = index


@app.get("/customers/<int:client_id>/history")
def customer_history(client_id):
    versions = app.config["QUERY"](SQL_HISTORY, client_id=client_id)
    if not versions:
        return jsonify({"error": f"customer {client_id} not found"}), 404
    return jsonify({"client_id": client_id, "versions": versions})


@app.get("/alerts")
def alerts():
    rule = request.args.get("rule", "").upper()
    if rule and rule not in RULES:
        return jsonify({"error": f"rule must be one of {', '.join(RULES)}"}), 400
    found = []
    for r in [rule] if rule else RULES:              # Query on the index, never a full table Scan
        found += app.config["DYNAMO"]("ALERTS_TABLE", IndexName="by_rule", KeyConditionExpression="#r = :r",
                                      ExpressionAttributeNames={"#r": "rule"}, ExpressionAttributeValues={":r": r},
                                      ScanIndexForward=False, Limit=50)
    found = [{k: float(v) if k == "amount" else int(v) if k in ("account_id", "trans_id") else v
              for k, v in a.items()} for a in found]
    found.sort(key=lambda a: a["alert_date"], reverse=True)
    return jsonify({"count": len(found), "alerts": found})


@app.get("/pipeline/runs")
def pipeline_runs():
    runs = []
    for job in JOBS:                                 # run ids start with a digit, so they sort before "WATERMARK"
        runs += app.config["DYNAMO"]("CONTROL_TABLE", KeyConditionExpression="job_name = :j AND run_id < :w",
                                     ExpressionAttributeValues={":j": job, ":w": "WATERMARK"},
                                     ScanIndexForward=False, Limit=10)
    fields = ["job_name", "run_id", "load_type", "status", "started_utc", "finished_utc"]
    runs.sort(key=lambda r: r["started_utc"], reverse=True)
    return jsonify({"runs": [{f: r.get(f) for f in fields} for r in runs]})


@app.errorhandler(Exception)
def on_error(err):
    if isinstance(err, HTTPException):
        return jsonify({"error": err.description}), err.code
    app.logger.exception(err)                        # full details only in CloudWatch Logs, not for the caller
    return jsonify({"error": "internal error, see the logs"}), 500
