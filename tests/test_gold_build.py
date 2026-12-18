"""
CI tests for the gold star schema job (run automatically by GitHub Actions on every push).

Runs silver_clean.py and then gold_build.py on the small test dataset (tests/fixtures/bronze)
and checks the star schema.   Run locally:  pytest -v
"""
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "tests" / "fixtures" / "bronze"


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    """Bronze test data -> silver job -> gold job. Returns (base folder, gold audit log)."""
    base = tmp_path_factory.mktemp("lake_gold")
    shutil.copytree(FIXTURES, base / "bronze")
    for job in ["silver_clean.py", "gold_build.py"]:
        result = subprocess.run([sys.executable, str(ROOT / "glue_jobs" / job), "--base", str(base)],
                                capture_output=True, text=True)
        assert result.returncode == 0, f"{job} failed:\n{result.stderr[-3000:]}"
    audit = json.loads(next((base / "audit" / "gold").glob("*.json")).read_text())
    return base, audit


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.master("local[1]").appName("tests").getOrCreate()


def gold(spark, base, name):
    return spark.read.parquet(str(base / "gold" / name))


def test_gold_job_succeeds_with_all_7_tables(lake):
    base, audit = lake
    assert audit["status"] == "SUCCESS"
    names = {t["table"] for t in audit["tables"]}
    assert names == {"dim_date", "dim_district", "dim_customer", "dim_account", "dim_card",
                     "fact_transactions", "fact_loans"}


def test_dim_date_covers_1993_to_1998(lake, spark):
    base, _ = lake
    d = gold(spark, base, "dim_date")
    assert d.count() == 2191                       # 6 years + 1 leap day (1996)
    assert d.select("date_key").distinct().count() == 2191


def test_every_fact_row_has_customer_district_and_valid_date(lake):
    _, audit = lake
    for fact, checks in audit["checks"].items():
        assert checks == {"missing_client": 0, "missing_district": 0, "date_not_in_dim_date": 0}, fact


def test_no_transaction_lost_between_silver_and_gold(lake, spark):
    base, _ = lake
    silver_rows = spark.read.parquet(str(base / "silver" / "trans")).count()
    assert gold(spark, base, "fact_transactions").count() == silver_rows


def test_dimension_keys_are_unique(lake, spark):
    base, _ = lake
    for name, key in [("dim_customer", "client_id"), ("dim_account", "account_id"),
                      ("dim_district", "district_id"), ("dim_card", "card_id")]:
        df = gold(spark, base, name)
        assert df.count() == df.select(key).distinct().count(), f"duplicate {key} in {name}"


def test_account_flags_match_loans(lake, spark):
    base, _ = lake
    accounts_with_loan = gold(spark, base, "dim_account").filter("has_loan").count()
    loans = gold(spark, base, "fact_loans").select("account_id").distinct().count()
    assert accounts_with_loan == loans


def test_no_pii_in_gold(lake, spark):
    base, _ = lake
    for name in ["dim_customer", "dim_account", "fact_transactions", "fact_loans"]:
        cols = gold(spark, base, name).columns
        assert "birth_number" not in cols and "birth_number_hash" not in cols, name
