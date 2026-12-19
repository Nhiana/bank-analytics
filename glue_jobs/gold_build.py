"""
Day 3 - Glue job: SILVER (clean Parquet) -> GOLD (star schema, Parquet)

Same logic as notebooks/02_gold_star_schema.ipynb (lessons G1-G5), as one production script.

Star schema
  Dimensions: dim_date, dim_district, dim_customer, dim_account, dim_card
  Facts:      fact_transactions (partitioned by year/month), fact_loans

Quality checks (written to the audit log, job fails if a fact row has no customer or no date):
  - every fact row has a client_id and a district_id
  - every fact date_key exists in dim_date

In AWS Glue:  job parameter  --BUCKET  bank-analytics-priyanka
Locally:      python glue_jobs/gold_build.py --base data/bronze_local   (needs pyspark + Java)
"""
import json
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame, functions as F

# ------------------------------------------------------------------ setup
try:  # running inside AWS Glue
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
    sc = SparkContext.getOrCreate()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)
    BUCKET = args["BUCKET"]
    BASE = f"s3://{BUCKET}"
    IN_GLUE = True
except ImportError:  # running locally for testing
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="data/bronze_local")
    BASE = ap.parse_args().base
    spark = SparkSession.builder.master("local[*]").appName("gold_build").getOrCreate()
    BUCKET = None
    IN_GLUE = False

spark.conf.set("spark.sql.session.timeZone", "UTC")
# No empty "_SUCCESS" marker files in gold: Redshift COPY reads every file in a folder
spark.sparkContext._jsc.hadoopConfiguration().set("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
AUDIT = {"run_id": RUN_ID, "job": "gold_build", "started_utc": datetime.now(timezone.utc).isoformat(),
         "tables": [], "checks": {}}


def silver(name: str) -> DataFrame:
    """Read a clean table from the silver layer."""
    return spark.read.parquet(f"{BASE}/silver/{name}/")


def save(df: DataFrame, name: str, partition_by=None):
    """Write a gold table as Parquet (overwrite = idempotent) and record the row count."""
    w = df.write.mode("overwrite")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.parquet(f"{BASE}/gold/{name}/")
    rows = spark.read.parquet(f"{BASE}/gold/{name}/").count()
    AUDIT["tables"].append({"table": name, "rows": rows})
    print(f"{name:18s}: {rows:>9,} rows")


# ------------------------------------------------------------------ G1 dim_date (generated)
dim_date = (spark.sql("""
        SELECT explode(sequence(to_date('1993-01-01'), to_date('1998-12-31'), interval 1 day)) AS full_date
    """)
    .withColumn("date_key",   F.date_format("full_date", "yyyyMMdd").cast("int"))
    .withColumn("year",       F.year("full_date"))
    .withColumn("quarter",    F.quarter("full_date"))
    .withColumn("month",      F.month("full_date"))
    .withColumn("month_name", F.date_format("full_date", "MMMM"))
    .withColumn("day",        F.dayofmonth("full_date"))
    .withColumn("day_name",   F.date_format("full_date", "EEEE"))
    .withColumn("is_weekend", F.dayofweek("full_date").isin(1, 7)))
save(dim_date, "dim_date")

# ------------------------------------------------------------------ G2 dim_district, dim_customer
district = silver("district")
dim_district = district.select(
    "district_id", "district_name", "region", "inhabitants", "urban_ratio", "avg_salary",
    F.col("unemployment_96").alias("unemployment_rate"),
    F.col("crimes_96").alias("crimes"),
    F.round(F.col("crimes_96") / F.col("inhabitants") * 1000, 2).alias("crimes_per_1000"),
    "entrepreneurs_per_1000")
save(dim_district, "dim_district")

district_names = district.select("district_id", "district_name", "region")
dim_customer = (silver("client")
    .join(district_names, on="district_id", how="left")
    .select("client_id", "gender", "age", "age_band", "birth_year", "district_id", "district_name", "region"))
save(dim_customer, "dim_customer")

# ------------------------------------------------------------------ G3 dim_account
account, disp, loan, card = silver("account"), silver("disp"), silver("loan"), silver("card")

owners        = disp.filter(F.col("disp_type") == "Owner").select("account_id", F.col("client_id").alias("owner_client_id"))
people        = disp.groupBy("account_id").agg(F.count("*").alias("num_people"))
loan_accounts = loan.select("account_id").distinct().withColumn("has_loan", F.lit(True))
card_accounts = card.join(disp, on="disp_id").select("account_id").distinct().withColumn("has_card", F.lit(True))

dim_account = (account
    .join(owners,        on="account_id", how="left")
    .join(people,        on="account_id", how="left")
    .join(loan_accounts, on="account_id", how="left")
    .join(card_accounts, on="account_id", how="left")
    .join(district_names, on="district_id", how="left")
    .withColumn("has_loan", F.coalesce("has_loan", F.lit(False)))
    .withColumn("has_card", F.coalesce("has_card", F.lit(False)))
    .withColumn("open_year", F.year("open_date"))
    .select("account_id", "owner_client_id", "num_people", "open_date", "open_year", "statement_frequency",
            "has_loan", "has_card", "district_id", "district_name", "region"))
save(dim_account, "dim_account")

# ------------------------------------------------------------------ G4 dim_card
dim_card = (card
    .join(disp.select("disp_id", "account_id", "client_id", "disp_type"), on="disp_id", how="left")
    .withColumn("issued_year", F.year("issued_date"))
    .select("card_id", "card_type", "issued_date", "issued_year", "account_id", "client_id",
            F.col("disp_type").alias("holder_type")))
save(dim_card, "dim_card")

# ------------------------------------------------------------------ G5 facts
acct_keys = dim_account.select("account_id", F.col("owner_client_id").alias("client_id"), "district_id")

fact_transactions = (silver("trans")
    .join(acct_keys, on="account_id", how="left")
    .withColumn("date_key", F.date_format("trans_date", "yyyyMMdd").cast("int"))
    .select("trans_id", "date_key", "account_id", "client_id", "district_id",
            "trans_type", "operation", "purpose", "amount", "signed_amount", "balance", "year", "month"))
save(fact_transactions, "fact_transactions", partition_by=["year", "month"])

fact_loans = (loan
    .join(acct_keys, on="account_id", how="left")
    .withColumn("date_key", F.date_format("loan_date", "yyyyMMdd").cast("int"))
    .select("loan_id", "date_key", "account_id", "client_id", "district_id",
            "amount", "duration_months", "monthly_payment", "status", "status_text", "is_default"))
save(fact_loans, "fact_loans")

# ------------------------------------------------------------------ quality checks (star schema integrity)
date_keys = dim_date.select("date_key")
for name, fact in [("fact_transactions", fact_transactions), ("fact_loans", fact_loans)]:
    AUDIT["checks"][name] = {
        "missing_client": fact.filter(F.col("client_id").isNull()).count(),
        "missing_district": fact.filter(F.col("district_id").isNull()).count(),
        "date_not_in_dim_date": fact.join(date_keys, on="date_key", how="left_anti").count(),
    }
problems = {t: c for t, c in AUDIT["checks"].items() if any(v > 0 for v in c.values())}

# ------------------------------------------------------------------ audit log
AUDIT["finished_utc"] = datetime.now(timezone.utc).isoformat()
AUDIT["status"] = "FAILED" if problems else "SUCCESS"
body = json.dumps(AUDIT, indent=2)
if IN_GLUE:
    import boto3
    boto3.client("s3").put_object(Bucket=BUCKET, Key=f"audit/gold/{RUN_ID}.json", Body=body.encode())
else:
    import os
    os.makedirs(f"{BASE}/audit/gold", exist_ok=True)
    with open(f"{BASE}/audit/gold/{RUN_ID}.json", "w") as f:
        f.write(body)
print(body)

if problems:
    raise SystemExit(f"Star schema integrity check failed: {problems}")
if IN_GLUE:
    job.commit()
