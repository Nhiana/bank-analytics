"""
CI tests for the silver cleaning job (run automatically by GitHub Actions on every push).

The real Glue script runs locally on a small test dataset (tests/fixtures/bronze):
20 real accounts (5 loans of each status A/B/C/D) + 5 deliberately broken transactions.
Then we check the results.   Run locally:  pytest -v
"""
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
JOB = ROOT / "glue_jobs" / "silver_clean.py"
FIXTURES = ROOT / "tests" / "fixtures" / "bronze"


@pytest.fixture(scope="session")
def run(tmp_path_factory):
    """Run the silver job once on the test data; return (base folder, audit log)."""
    base = tmp_path_factory.mktemp("lake")
    shutil.copytree(FIXTURES, base / "bronze")
    result = subprocess.run([sys.executable, str(JOB), "--base", str(base)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr[-3000:]
    audit_file = next((base / "audit" / "silver").glob("*.json"))
    return base, json.loads(audit_file.read_text())


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[1]").appName("tests").getOrCreate()


def table(audit, name):
    return next(t for t in audit["tables"] if t["table"] == name)


def test_job_succeeds_and_writes_all_8_tables(run):
    base, audit = run
    assert audit["status"] == "SUCCESS"
    for name in ["district", "client", "account", "disp", "loan", "card", "order", "trans"]:
        assert (base / "silver" / name).exists(), f"silver/{name} missing"


def test_duplicate_transaction_removed(run):
    _, audit = run
    assert table(audit, "trans")["duplicates_removed"] == 1


def test_bad_transactions_quarantined_with_reason(run, spark):
    base, audit = run
    assert table(audit, "trans")["rows_quarantined"] == 4
    bad = spark.read.option("header", True).csv(str(base / "quarantine" / "trans"))
    reasons = {r["trans_id"]: r["dq_errors"] for r in bad.collect()}
    assert "valid trans_date" in reasons["9000002"]
    assert "account_id exists in parent table" in reasons["9000001"]
    assert "amount not null and >= 0" in reasons["9000003"]
    assert "balance not null" in reasons["9000004"]


def test_no_row_lost(run):
    _, audit = run
    for t in audit["tables"]:
        assert t["rows_in"] == t["duplicates_removed"] + t["rows_quarantined"] + t["rows_out"], t


def test_pii_removed_and_gender_decoded(run, spark):
    base, _ = run
    client = spark.read.parquet(str(base / "silver" / "client"))
    assert "birth_number" not in client.columns
    assert "birth_number_hash" in client.columns
    assert {r["gender"] for r in client.select("gender").distinct().collect()} <= {"F", "M"}


def test_czech_codes_translated(run, spark):
    base, _ = run
    trans = spark.read.parquet(str(base / "silver" / "trans"))
    types = {r["trans_type"] for r in trans.select("trans_type").distinct().collect()}
    assert types <= {"Credit", "Withdrawal"}
    unknown = trans.filter(trans.operation.startswith("Unknown") | trans.purpose.startswith("Unknown")).count()
    assert unknown == 0


def test_dates_converted(run, spark):
    base, _ = run
    account = spark.read.parquet(str(base / "silver" / "account"))
    assert dict(account.dtypes)["open_date"] == "date"
    assert account.filter(account.open_date.isNull()).count() == 0


def test_default_flag_only_for_status_b_and_d(run, spark):
    base, _ = run
    loan = spark.read.parquet(str(base / "silver" / "loan"))
    for r in loan.select("status", "is_default").distinct().collect():
        assert r["is_default"] == (r["status"] in ("B", "D"))
