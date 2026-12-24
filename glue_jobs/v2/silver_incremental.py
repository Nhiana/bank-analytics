"""
v2 Glue job: BRONZE (raw CSV) -> SILVER (clean Parquet), FULL or INCREMENTAL

  --LOAD_TYPE full         rebuild silver from every bronze file (first load; reset the bookmark first)
  --LOAD_TYPE incremental  the GLUE JOB BOOKMARK hands over only new files
        small tables : UPSERT  (new key -> insert, changed row -> update, same row -> untouched)
        trans        : APPEND  (only trans_ids that are not in silver yet)

Data quality has two levels:
  1. row rules   : a bad row goes to quarantine/ with the reason, the good rows continue
  2. batch gates : too many bad rows, or a failed GLUE DATA QUALITY rule -> the job stops and silver is not changed
"""
from itertools import chain

from pyspark.sql import DataFrame, Window, functions as F

from lake_common import IN_GLUE, Lake, row_hash

lake = Lake("silver_incremental")
spark = lake.spark
MAX_BAD_PERCENT = 5.0      # gate: more than 5% bad rows means something is wrong with the whole file


# ------------------------------------------------------------------ cleaning helpers (same logic as v1)
def txt(c):
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))


def yymmdd(c):
    return F.to_date(F.try_to_timestamp(F.concat(F.lit("19"), F.substring(F.trim(F.col(c)), 1, 6)), F.lit("yyyyMMdd")))


def translate(c, mapping, default="Not specified"):
    m = F.create_map(*[F.lit(x) for x in chain(*mapping.items())])
    v = txt(c)
    return (F.when(v.isNull(), F.lit(default))
             .otherwise(F.coalesce(m[v], F.concat(F.lit("Unknown ("), v, F.lit(")")))))


FREQUENCY = {"POPLATEK MESICNE": "Monthly statement", "POPLATEK TYDNE": "Weekly statement",
             "POPLATEK PO OBRATU": "Statement after transaction"}
DISP_TYPE = {"OWNER": "Owner", "DISPONENT": "Authorised user"}
LOAN_STATUS = {"A": "Finished - paid", "B": "Finished - not paid", "C": "Running - OK", "D": "Running - in debt"}
TRANS_TYPE = {"PRIJEM": "Credit", "VYDAJ": "Withdrawal", "VYBER": "Withdrawal"}
OPERATION = {"VYBER KARTOU": "Card withdrawal", "VKLAD": "Cash deposit", "PREVOD Z UCTU": "Collection from another bank",
             "VYBER": "Cash withdrawal", "PREVOD NA UCET": "Transfer to another bank"}
TRANS_PURPOSE = {"POJISTNE": "Insurance payment", "SLUZBY": "Statement fee", "UROK": "Interest credited",
                 "SANKC. UROK": "Penalty interest", "SIPO": "Household bills", "DUCHOD": "Pension", "UVER": "Loan payment"}


# ------------------------------------------------------------------ one cleaning function per table
def clean_district(raw):
    ints = ["inhabitants", "avg_salary", "entrepreneurs_per_1000", "crimes_95", "crimes_96"]
    decs = ["urban_ratio", "unemployment_95", "unemployment_96"]
    return raw.select(txt("district_id").cast("int").alias("district_id"), txt("district_name").alias("district_name"),
                      txt("region").alias("region"), *[txt(c).cast("int").alias(c) for c in ints],
                      *[txt(c).cast("double").alias(c) for c in decs], "batch_date")


def clean_client(raw):
    bn, month = F.col("bn"), F.substring("bn", 3, 2).cast("int")
    df = raw.select(txt("client_id").cast("int").alias("client_id"), txt("birth_number").alias("bn"),
                    txt("district_id").cast("int").alias("district_id"), "batch_date")
    birth = F.to_date(F.try_to_timestamp(F.concat(
        F.lit("19"), F.substring("bn", 1, 2),
        F.lpad(F.when(month > 50, month - 50).otherwise(month).cast("string"), 2, "0"),   # women: month + 50
        F.substring("bn", 5, 2)), F.lit("yyyyMMdd")))
    age = F.floor(F.months_between(F.lit("1999-01-01").cast("date"), F.col("birth_date")) / 12).cast("int")
    return (df.withColumn("gender", F.when(month > 50, "F").otherwise("M"))
              .withColumn("birth_date", birth).withColumn("age", age)
              .withColumn("age_band", F.when(F.col("age") < 18, "Under 18").when(F.col("age") < 30, "18-29")
                          .when(F.col("age") < 45, "30-44").when(F.col("age") < 60, "45-59").otherwise("60+"))
              .withColumn("birth_year", F.year("birth_date"))
              .withColumn("birth_number_hash", F.sha2(F.concat(F.lit(lake.pii_salt()), bn), 256))   # salted hash
              .drop("bn", "birth_date"))


def clean_account(raw):
    return raw.select(txt("account_id").cast("int").alias("account_id"), txt("district_id").cast("int").alias("district_id"),
                      translate("frequency", FREQUENCY).alias("statement_frequency"),
                      yymmdd("date").alias("open_date"), "batch_date")


def clean_disp(raw):
    return raw.select(txt("disp_id").cast("int").alias("disp_id"), txt("client_id").cast("int").alias("client_id"),
                      txt("account_id").cast("int").alias("account_id"),
                      translate("type", DISP_TYPE).alias("disp_type"), "batch_date")


def clean_loan(raw):
    return (raw.select(txt("loan_id").cast("int").alias("loan_id"), txt("account_id").cast("int").alias("account_id"),
                       txt("amount").cast("double").alias("amount"), txt("duration").cast("int").alias("duration_months"),
                       txt("payments").cast("double").alias("monthly_payment"), txt("status").alias("status"),
                       yymmdd("date").alias("loan_date"), "batch_date")
               .withColumn("status_text", translate("status", LOAN_STATUS, "Unknown"))
               .withColumn("is_default", F.col("status").isin("B", "D")))


def clean_card(raw):
    return raw.select(txt("card_id").cast("int").alias("card_id"), txt("disp_id").cast("int").alias("disp_id"),
                      F.initcap(txt("type")).alias("card_type"), yymmdd("issued").alias("issued_date"), "batch_date")


def clean_trans(raw):
    return (raw.select(txt("trans_id").cast("long").alias("trans_id"), txt("account_id").cast("int").alias("account_id"),
                       yymmdd("date").alias("trans_date"), translate("type", TRANS_TYPE).alias("trans_type"),
                       translate("operation", OPERATION).alias("operation"),
                       translate("k_symbol", TRANS_PURPOSE).alias("purpose"),
                       txt("amount").cast("double").alias("amount"), txt("balance").cast("double").alias("balance"),
                       "batch_date")
               .withColumn("signed_amount", F.when(F.col("trans_type") == "Withdrawal", -F.col("amount"))
                           .otherwise(F.col("amount"))))


# table: (cleaning function, key, row rules, {foreign key: parent table}, Glue Data Quality rules)
c = F.col
TABLES = {
    "district": (clean_district, "district_id", {"district_name not null": c("district_name").isNotNull()}, {},
                 'IsComplete "region"'),
    "client": (clean_client, "client_id", {"valid birth date": c("birth_year").isNotNull()}, {"district_id": "district"},
               'ColumnValues "gender" in ["M", "F"]'),
    "account": (clean_account, "account_id", {"valid open_date": c("open_date").isNotNull()}, {"district_id": "district"},
                'IsComplete "statement_frequency"'),
    "disp": (clean_disp, "disp_id", {}, {"client_id": "client", "account_id": "account"},
             'ColumnValues "disp_type" in ["Owner", "Authorised user"]'),
    "loan": (clean_loan, "loan_id", {"amount > 0": c("amount") > 0, "valid status A-D": c("status").isin(*"ABCD"),
                                     "valid loan_date": c("loan_date").isNotNull()}, {"account_id": "account"},
             'ColumnValues "amount" > 0'),
    "card": (clean_card, "card_id", {"valid card type": c("card_type").isin("Junior", "Classic", "Gold"),
                                     "valid issued_date": c("issued_date").isNotNull()}, {"disp_id": "disp"},
             'IsComplete "issued_date"'),
    "trans": (clean_trans, "trans_id", {"valid trans_date": c("trans_date").isNotNull(), "amount >= 0": c("amount") >= 0,
                                        "balance not null": c("balance").isNotNull(),
                                        "valid trans_type": c("trans_type").isin("Credit", "Withdrawal")},
              {"account_id": "account"}, 'ColumnValues "amount" >= 0'),
}


# ------------------------------------------------------------------ data quality
def row_rules(name, df, key, rules, parents) -> DataFrame:
    """Level 1: good rows are returned, bad rows go to quarantine with the reason."""
    rules = {f"{key} not null": F.col(key).isNotNull(), **rules}
    for fk, parent in parents.items():
        ids = spark.read.parquet(lake.path("silver", parent)).select(F.col(fk).alias("_pk")).withColumn(f"_has_{fk}", F.lit(True))
        df = df.join(ids, df[fk] == ids["_pk"], "left").drop("_pk")
        rules[f"{fk} exists in {parent}"] = F.col(f"_has_{fk}").isNotNull()
    errors = [F.when(~F.coalesce(ok, F.lit(False)), F.lit(rule)) for rule, ok in rules.items()]
    df = df.withColumn("dq_errors", F.concat_ws("; ", *errors)).drop(*[f"_has_{fk}" for fk in parents]).cache()

    total, bad = df.count(), df.filter("dq_errors <> ''")
    n_bad = bad.count()
    if n_bad:
        bad.coalesce(1).write.mode("overwrite").option("header", True).csv(
            lake.path("quarantine", name, f"run_id={lake.run_id}"))
    if total and 100 * n_bad / total > MAX_BAD_PERCENT:
        raise RuntimeError(f"DQ gate: {n_bad} of {total} {name} rows are bad (limit {MAX_BAD_PERCENT}%)")
    return df.filter("dq_errors = ''").drop("dq_errors"), n_bad


def glue_data_quality(name, df, key, extra_rule):
    """Level 2: AWS Glue Data Quality (DQDL rules). Results are visible in the Glue console."""
    if not IN_GLUE:
        return "not run locally"
    from awsglue.dynamicframe import DynamicFrame
    from awsgluedq.transforms import EvaluateDataQuality
    ruleset = f'Rules = [ RowCount > 0, IsComplete "{key}", IsUnique "{key}", {extra_rule} ]'
    result = EvaluateDataQuality.apply(
        frame=DynamicFrame.fromDF(df, lake.glue, f"dq_{name}"), ruleset=ruleset,
        publishing_options={"dataQualityEvaluationContext": f"silver_{name}",
                            "enableDataQualityCloudWatchMetrics": True,
                            "enableDataQualityResultsPublishing": True}).toDF().collect()
    failed = [r["Rule"] for r in result if r["Outcome"] != "Passed"]
    if failed:
        raise RuntimeError(f"Glue Data Quality failed for {name}: {failed}")
    return f"{len(result)} rules passed"


# ------------------------------------------------------------------ load
def load(name):
    clean, key, rules, parents, dq_rule = TABLES[name]
    raw = lake.read_new_files(name)
    if raw is None or raw.limit(1).count() == 0:
        print(f"{name}: no new files")
        lake.audit["tables"].append({"table": name, "result": "no new files"})
        return
    rows_in = raw.count()
    good, n_bad = row_rules(name, clean(raw), key, rules, parents)

    # the same key several times (re-sent file or several snapshots) -> keep the newest batch
    newest = Window.partitionBy(key).orderBy(F.col("batch_date").desc())
    good = good.withColumn("_n", F.row_number().over(newest)).filter("_n = 1").drop("_n")
    good = good.withColumn("row_hash", row_hash([x for x in good.columns if x != "batch_date"])).cache()
    dq = glue_data_quality(name, good, key, dq_rule)

    target = lake.path("silver", name)
    first = lake.full or not lake.exists(target)
    entry = {"table": name, "rows_in": rows_in, "quarantined": n_bad, "glue_dq": dq}

    if name == "trans":
        new = good if first else good.join(spark.read.parquet(target).select(key), key, "left_anti")
        new = new.cache()
        entry.update(inserted=new.count(), updated=0)
        new.write.mode("overwrite" if first else "append").partitionBy("batch_date").parquet(target)
    elif first:
        entry.update(inserted=good.count(), updated=0)
        lake.replace_table(good, "silver", name)
    else:
        old = spark.read.parquet(target)
        known = old.select(key, F.col("row_hash").alias("_old_hash"))
        delta = good.join(known, key, "left").filter("_old_hash IS NULL OR _old_hash <> row_hash").cache()
        updated = delta.filter("_old_hash IS NOT NULL").count()
        entry.update(inserted=delta.count() - updated, updated=updated)
        delta = delta.drop("_old_hash")
        if entry["inserted"] or updated:
            lake.replace_table(old.join(delta.select(key), key, "left_anti").unionByName(delta), "silver", name)
    print(entry)
    lake.audit["tables"].append(entry)


try:
    for table in TABLES:           # parents first, so foreign keys can be checked
        load(table)
except Exception as e:
    lake.finish("FAILED", error=str(e))
    raise
lake.finish("SUCCESS")
