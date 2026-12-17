"""
Day 2 - Glue job: BRONZE (raw CSV) -> SILVER (clean Parquet)

What this job does for every source
1. Reads the raw files from bronze/ (small tables: latest ingest_date only, trans: every incremental file)
2. Cleans:   trims text, empty -> null, YYMMDD -> real dates, Czech codes -> English,
             casts every column to a fixed type (schema enforcement)
3. Masks PII: birth_number is decoded into gender / birth date / age, then replaced by a SHA-256 hash
4. Data quality: removes duplicate keys, checks rules (not null, valid values, parent key exists).
             Bad rows go to quarantine/<table>/run_id=.../ with the reason, good rows go to silver.
5. Writes silver/<table>/ as Parquet (trans partitioned by year and month). Overwrite = idempotent.
6. Writes an audit log to audit/silver/<run_id>.json (rows in, duplicates, quarantined, rows out)

In AWS Glue:  job parameter  --BUCKET  bank-analytics-priyanka
Locally:      python glue_jobs/silver_clean.py --base data/bronze_local   (needs pyspark + Java)
"""
import json
import sys
from datetime import datetime, timezone
from itertools import chain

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
    spark = SparkSession.builder.master("local[*]").appName("silver_clean").getOrCreate()
    BUCKET = None
    IN_GLUE = False

spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
spark.conf.set("spark.sql.session.timeZone", "UTC")
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
AUDIT = {"run_id": RUN_ID, "job": "silver_clean", "started_utc": datetime.now(timezone.utc).isoformat(), "tables": []}


# ------------------------------------------------------------------ helpers
def read_bronze(name: str, latest_only: bool = True) -> DataFrame:
    """Read bronze CSV (';' separated, everything as text). Full-load tables: keep only the newest ingest_date."""
    df = (spark.read.option("header", True).option("sep", ";").option("inferSchema", False)
          .csv(f"{BASE}/bronze/{name}/"))
    if latest_only:
        latest = df.agg(F.max("ingest_date")).first()[0]
        df = df.filter(F.col("ingest_date") == latest)
    return df.drop("ingest_date")


def txt(c: str):
    """Trim text; empty or blank -> null."""
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))


def yymmdd(c: str):
    """Berka date 930101 (or '931107 00:00:00') -> 1993-01-01."""
    # try_to_timestamp: an impossible date (e.g. month 13) becomes null instead of crashing the job
    return F.to_date(F.try_to_timestamp(F.concat(F.lit("19"), F.substring(F.trim(F.col(c)), 1, 6)), F.lit("yyyyMMdd")))


def translate(c: str, mapping: dict, default: str = "Not specified"):
    """Czech code -> English text. Null -> default, unknown code -> 'Unknown (<code>)'."""
    m = F.create_map(*[F.lit(x) for x in chain(*mapping.items())])
    v = txt(c)
    return (F.when(v.isNull(), F.lit(default))
             .otherwise(F.coalesce(m[v], F.concat(F.lit("Unknown ("), v, F.lit(")")))))


def quality(name: str, df: DataFrame, key: str, rows_in: int, rules: dict, parents: dict = None) -> DataFrame:
    """Remove duplicate keys, apply rules, send failures to quarantine, return the good rows."""
    before = df.count()
    df = df.dropDuplicates([key])
    duplicates = before - df.count()

    # parent-key checks (referential integrity): add a flag column per parent
    for col, parent_df in (parents or {}).items():
        flag = f"_has_{col}"
        p = parent_df.select(F.col(col).alias("_pk")).distinct().withColumn(flag, F.lit(True))
        df = df.join(p, df[col] == p["_pk"], "left").drop("_pk")
        rules[f"{col} exists in parent table"] = F.col(flag).isNotNull() | F.col(col).isNull()

    errors = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(rule)) for rule, cond in rules.items()]
    df = df.withColumn("_dq_errors", F.concat_ws("; ", *errors))
    flags = [c for c in df.columns if c.startswith("_has_")]

    bad = df.filter(F.col("_dq_errors") != "").drop(*flags)
    good = df.filter(F.col("_dq_errors") == "").drop("_dq_errors", *flags)
    n_bad = bad.count()
    if n_bad:
        (bad.withColumnRenamed("_dq_errors", "dq_errors")
            .write.mode("overwrite").option("header", True)
            .csv(f"{BASE}/quarantine/{name}/run_id={RUN_ID}/"))
    n_good = good.count()
    AUDIT["tables"].append({"table": name, "rows_in": rows_in, "duplicates_removed": duplicates,
                            "rows_quarantined": n_bad, "rows_out": n_good})
    print(f"{name:9s}: in={rows_in:>9,}  duplicates={duplicates:>5,}  quarantined={n_bad:>5,}  silver={n_good:>9,}")
    return good


def write_silver(name: str, df: DataFrame, partition_by=None):
    w = df.write.mode("overwrite")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.parquet(f"{BASE}/silver/{name}/")


# ------------------------------------------------------------------ code lists (Czech -> English)
FREQUENCY = {"POPLATEK MESICNE": "Monthly statement", "POPLATEK TYDNE": "Weekly statement",
             "POPLATEK PO OBRATU": "Statement after transaction"}
DISP_TYPE = {"OWNER": "Owner", "DISPONENT": "Authorised user"}
LOAN_STATUS = {"A": "Finished - paid", "B": "Finished - not paid",
               "C": "Running - OK", "D": "Running - in debt"}
TRANS_TYPE = {"PRIJEM": "Credit", "VYDAJ": "Withdrawal", "VYBER": "Withdrawal"}
OPERATION = {"VYBER KARTOU": "Card withdrawal", "VKLAD": "Cash deposit",
             "PREVOD Z UCTU": "Collection from another bank", "VYBER": "Cash withdrawal",
             "PREVOD NA UCET": "Transfer to another bank"}
TRANS_PURPOSE = {"POJISTNE": "Insurance payment", "SLUZBY": "Statement fee", "UROK": "Interest credited",
                 "SANKC. UROK": "Penalty interest", "SIPO": "Household bills", "DUCHOD": "Pension",
                 "UVER": "Loan payment"}
ORDER_PURPOSE = {"POJISTNE": "Insurance payment", "SIPO": "Household bills",
                 "LEASING": "Leasing", "UVER": "Loan payment"}

# ------------------------------------------------------------------ 1. district
raw = read_bronze("district")
ints = ["district_id", "inhabitants", "munic_lt_500", "munic_500_1999", "munic_2000_9999", "munic_gt_10000",
        "num_cities", "avg_salary", "entrepreneurs_per_1000", "crimes_95", "crimes_96"]
decs = ["urban_ratio", "unemployment_95", "unemployment_96"]
district = raw.select(
    *[txt(c).cast("int").alias(c) for c in ints[:1]],
    txt("district_name").alias("district_name"), txt("region").alias("region"),
    *[txt(c).cast("int").alias(c) for c in ints[1:]],
    *[txt(c).cast("double").alias(c) for c in decs])
district = quality("district", district, "district_id", raw.count(), {
    "district_id not null": F.col("district_id").isNotNull(),
    "district_name not null": F.col("district_name").isNotNull()})
# known gaps ('?' in the source) stay as null; we only report them
AUDIT["tables"][-1]["known_nulls"] = {c: district.filter(F.col(c).isNull()).count() for c in ["unemployment_95", "crimes_95"]}
write_silver("district", district)

# ------------------------------------------------------------------ 2. client  (PII masking)
raw = read_bronze("client")
month_raw = F.substring(F.col("bn"), 3, 2).cast("int")
client = (raw.select(txt("client_id").cast("int").alias("client_id"), txt("birth_number").alias("bn"),
                     txt("district_id").cast("int").alias("district_id"))
          .withColumn("gender", F.when(month_raw > 50, "F").otherwise("M"))
          .withColumn("birth_date", F.to_date(F.try_to_timestamp(F.concat(
              F.lit("19"), F.substring("bn", 1, 2),
              F.lpad(F.when(month_raw > 50, month_raw - 50).otherwise(month_raw).cast("string"), 2, "0"),
              F.substring("bn", 5, 2)), F.lit("yyyyMMdd"))))
          # dataset ends on 31 Dec 1998, so age is calculated on 1 Jan 1999
          .withColumn("age", F.floor(F.months_between(F.lit("1999-01-01").cast("date"), F.col("birth_date")) / 12).cast("int"))
          .withColumn("age_band", F.when(F.col("age") < 18, "Under 18").when(F.col("age") < 30, "18-29")
                      .when(F.col("age") < 45, "30-44").when(F.col("age") < 60, "45-59").otherwise("60+"))
          .withColumn("birth_year", F.year("birth_date"))
          .withColumn("birth_number_hash", F.sha2(F.col("bn"), 256))   # PII masked: original number removed
          .drop("bn", "birth_date"))
client = quality("client", client, "client_id", raw.count(), {
    "client_id not null": F.col("client_id").isNotNull(),
    "valid birth date": F.col("birth_year").isNotNull()},
    parents={"district_id": district})
write_silver("client", client)

# ------------------------------------------------------------------ 3. account
raw = read_bronze("account")
account = raw.select(txt("account_id").cast("int").alias("account_id"),
                     txt("district_id").cast("int").alias("district_id"),
                     translate("frequency", FREQUENCY).alias("statement_frequency"),
                     yymmdd("date").alias("open_date"))
account = quality("account", account, "account_id", raw.count(), {
    "account_id not null": F.col("account_id").isNotNull(),
    "valid open_date": F.col("open_date").isNotNull()},
    parents={"district_id": district})
write_silver("account", account)

# ------------------------------------------------------------------ 4. disp (client <-> account)
raw = read_bronze("disp")
disp = raw.select(txt("disp_id").cast("int").alias("disp_id"), txt("client_id").cast("int").alias("client_id"),
                  txt("account_id").cast("int").alias("account_id"),
                  translate("type", DISP_TYPE).alias("disp_type"))
disp = quality("disp", disp, "disp_id", raw.count(), {
    "disp_id not null": F.col("disp_id").isNotNull(),
    "client_id not null": F.col("client_id").isNotNull(),
    "account_id not null": F.col("account_id").isNotNull()},
    parents={"client_id": client, "account_id": account})
write_silver("disp", disp)

# ------------------------------------------------------------------ 5. loan
raw = read_bronze("loan")
loan = (raw.select(txt("loan_id").cast("int").alias("loan_id"), txt("account_id").cast("int").alias("account_id"),
                   txt("amount").cast("double").alias("amount"), txt("status").alias("status"),
                   txt("duration").cast("int").alias("duration_months"),
                   txt("payments").cast("double").alias("monthly_payment"), yymmdd("date").alias("loan_date"))
        .withColumn("status_text", translate("status", LOAN_STATUS, "Unknown"))
        .withColumn("is_default", F.col("status").isin("B", "D")))
loan = quality("loan", loan, "loan_id", raw.count(), {
    "loan_id not null": F.col("loan_id").isNotNull(),
    "amount > 0": F.col("amount") > 0,
    "valid status A-D": F.col("status").isin("A", "B", "C", "D"),
    "valid loan_date": F.col("loan_date").isNotNull()},
    parents={"account_id": account})
write_silver("loan", loan)

# ------------------------------------------------------------------ 6. card
raw = read_bronze("card")
card = raw.select(txt("card_id").cast("int").alias("card_id"), txt("disp_id").cast("int").alias("disp_id"),
                  F.initcap(txt("type")).alias("card_type"), yymmdd("issued").alias("issued_date"))
card = quality("card", card, "card_id", raw.count(), {
    "card_id not null": F.col("card_id").isNotNull(),
    "valid card type": F.col("card_type").isin("Junior", "Classic", "Gold"),
    "valid issued_date": F.col("issued_date").isNotNull()},
    parents={"disp_id": disp})
write_silver("card", card)

# ------------------------------------------------------------------ 7. order (standing orders)
raw = read_bronze("order")
order = raw.select(txt("order_id").cast("int").alias("order_id"), txt("account_id").cast("int").alias("account_id"),
                   txt("bank_to").alias("bank_to"), txt("account_to").alias("account_to"),
                   txt("amount").cast("double").alias("amount"),
                   translate("k_symbol", ORDER_PURPOSE).alias("purpose"))
order = quality("order", order, "order_id", raw.count(), {
    "order_id not null": F.col("order_id").isNotNull(),
    "amount > 0": F.col("amount") > 0},
    parents={"account_id": account})
write_silver("order", order)

# ------------------------------------------------------------------ 8. trans (all incremental bronze files)
raw = read_bronze("trans", latest_only=False)
trans = (raw.select(txt("trans_id").cast("long").alias("trans_id"), txt("account_id").cast("int").alias("account_id"),
                    yymmdd("date").alias("trans_date"),
                    translate("type", TRANS_TYPE).alias("trans_type"),
                    translate("operation", OPERATION).alias("operation"),
                    txt("amount").cast("double").alias("amount"), txt("balance").cast("double").alias("balance"),
                    translate("k_symbol", TRANS_PURPOSE).alias("purpose"),
                    txt("bank").alias("partner_bank"),
                    # sampling with pandas turned account numbers into floats (41403269.0) -> remove the '.0'
                    F.regexp_replace(txt("account"), r"\.0$", "").alias("partner_account"))
         .withColumn("signed_amount", F.when(F.col("trans_type") == "Withdrawal", -F.col("amount")).otherwise(F.col("amount")))
         .withColumn("year", F.year("trans_date"))
         .withColumn("month", F.month("trans_date")))
trans = quality("trans", trans, "trans_id", raw.count(), {
    "trans_id not null": F.col("trans_id").isNotNull(),
    "valid trans_date": F.col("trans_date").isNotNull(),
    "amount not null and >= 0": F.col("amount") >= 0,
    "balance not null": F.col("balance").isNotNull(),
    "valid trans_type": F.col("trans_type").isin("Credit", "Withdrawal")},
    parents={"account_id": account})
write_silver("trans", trans, partition_by=["year", "month"])

# ------------------------------------------------------------------ audit log
AUDIT["finished_utc"] = datetime.now(timezone.utc).isoformat()
AUDIT["status"] = "SUCCESS"
body = json.dumps(AUDIT, indent=2)
if IN_GLUE:
    import boto3
    boto3.client("s3").put_object(Bucket=BUCKET, Key=f"audit/silver/{RUN_ID}.json", Body=body.encode())
    job.commit()
else:
    import os
    os.makedirs(f"{BASE}/audit/silver", exist_ok=True)
    with open(f"{BASE}/audit/silver/{RUN_ID}.json", "w") as f:
        f.write(body)
print(body)
