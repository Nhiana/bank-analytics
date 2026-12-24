"""
v2 Glue job: SILVER -> GOLD star schema with SURROGATE KEYS and SCD TYPE 2

Dimensions (the "who / what / where / when")
  dim_date              generated, never changes
  dim_customer          SCD type 2  (customer moves to another district -> new row, history kept)
  dim_account           SCD type 2  (statement frequency changes        -> new row, history kept)
  dim_district          SCD type 2  (region figures change              -> new row, history kept)
  dim_transaction_type  small "junk" dimension: type + operation + purpose
Facts (the numbers)
  fact_transactions     one row per transaction  (incremental: append only)
  fact_loans            one row per loan
  fact_cards_issued     one row per issued card

Every fact joins straight to every dimension with one integer key: a pure star, no dimension-to-dimension joins.
Key -1 = "Unknown" row, so a fact is never lost because its dimension row is missing.
"""
from pyspark.sql import DataFrame, Window, functions as F

from lake_common import Lake, row_hash

lake = Lake("gold_scd2")
spark = lake.spark
FIRST_DAY, LAST_DAY = "1900-01-01", "9999-12-31"      # "since always" and "until further notice"


def silver(name):
    return spark.read.parquet(lake.path("silver", name))


def gold(name):
    return spark.read.parquet(lake.path("gold", name))


def first_load(name):
    return lake.full or not lake.exists(lake.path("gold", name))


def day(text):
    return F.lit(text).cast("date")


def audit(name, **numbers):
    print(name, numbers)
    lake.audit["tables"].append({"table": name, **numbers})


# ------------------------------------------------------------------ SCD type 2
def scd2(name: str, source: DataFrame, natural_key: str, surrogate_key: str, tracked: list):
    """
    source: current state, one row per natural key, with batch_date.
    Compare a hash of the tracked columns with the current version in gold:
      new key       -> insert version 1
      hash differs  -> close the old version (valid_to = day before the change) + insert a new version
      hash is equal -> nothing to do
      changed again on the SAME day -> correct today's version, same key (a version of zero days would be wrong)
    """
    source = source.select(natural_key, *tracked, F.to_date("batch_date").alias("_changed_on")) \
                   .withColumn("row_hash", row_hash(tracked)).cache()

    if first_load(name):
        unknown = spark.range(1).select(
            F.lit(-1).alias(surrogate_key), F.lit(-1).alias(natural_key),
            *[(F.lit("Unknown") if t == "string" else F.lit(None)).cast(t).alias(n)
              for n, t in source.select(*tracked).dtypes],
            day(FIRST_DAY).alias("valid_from"), day(LAST_DAY).alias("valid_to"),
            F.lit(True).alias("is_current"), F.lit("-").alias("row_hash"))
        rows, start, old_versions = source, 0, unknown
        n_changed = 0
        incoming = (rows.withColumn("valid_from", day(FIRST_DAY))
                    .withColumn("_same_day", F.lit(False)).withColumn("_old_key", F.lit(None).cast("int")))
    else:
        dim = gold(name).cache()
        current = dim.filter(f"is_current AND {surrogate_key} <> -1") \
                     .select(natural_key, F.col("row_hash").alias("_old_hash"),
                             F.col("valid_from").alias("_old_from"), F.col(surrogate_key).alias("_old_key"))
        delta = source.join(current, natural_key, "left").filter("_old_hash IS NULL OR _old_hash <> row_hash").cache()
        same_day = F.coalesce(F.col("_old_from") >= F.col("_changed_on"), F.lit(False))
        delta = delta.withColumn("_same_day", same_day).cache()
        changed = delta.filter("_old_hash IS NOT NULL").select(natural_key, "_changed_on", "_same_day")
        n_changed = changed.count()
        start = max(dim.agg(F.max(surrogate_key)).first()[0], 0)
        # step 1: close the old version of every changed key
        close = F.col("is_current") & F.col("_changed_on").isNotNull()
        old_versions = (dim.join(changed, natural_key, "left")
                        .filter(~(F.col("is_current") & F.coalesce(F.col("_same_day"), F.lit(False))))
                        .withColumn("valid_to", F.when(close, F.date_sub("_changed_on", 1)).otherwise(F.col("valid_to")))
                        .withColumn("is_current", F.when(close, F.lit(False)).otherwise(F.col("is_current")))
                        .drop("_changed_on", "_same_day"))
        # step 2: the new versions. A brand-new key is valid "since always", a change is valid from the change date
        incoming = delta.withColumn("valid_from", F.when(F.col("_old_hash").isNull(), day(FIRST_DAY))
                                    .when(F.col("_same_day"), F.col("_old_from")).otherwise(F.col("_changed_on")))

    # step 3: surrogate key = highest key so far + 1, 2, 3 ...
    number = F.row_number().over(Window.partitionBy("_same_day").orderBy(natural_key))
    incoming = (incoming.withColumn(surrogate_key, F.when(F.col("_same_day"), F.col("_old_key"))
                                    .otherwise(number + F.lit(start)).cast("int"))
                .withColumn("valid_to", day(LAST_DAY)).withColumn("is_current", F.lit(True)))
    n_new_versions = incoming.count()
    columns = [surrogate_key, natural_key, *tracked, "valid_from", "valid_to", "is_current", "row_hash"]
    if n_new_versions or first_load(name):
        lake.replace_table(old_versions.select(*columns).unionByName(incoming.select(*columns)), "gold", name)
    audit(name, new_keys=n_new_versions - n_changed, changed_keys=n_changed, rows=gold(name).count())


# ------------------------------------------------------------------ dimensions
def build_dimensions():
    if first_load("dim_date"):
        dates = (spark.sql(f"SELECT explode(sequence(date'1993-01-01', date'1999-12-31')) AS full_date")
                 .select(F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"), "full_date",
                         F.year("full_date").alias("year"), F.quarter("full_date").alias("quarter"),
                         F.month("full_date").alias("month"), F.date_format("full_date", "MMMM").alias("month_name"),
                         F.dayofmonth("full_date").alias("day"), F.date_format("full_date", "EEEE").alias("day_name"),
                         F.dayofweek("full_date").isin(1, 7).alias("is_weekend")))
        dates.coalesce(1).write.mode("overwrite").parquet(lake.path("gold", "dim_date"))
        audit("dim_date", rows=dates.count())

    district = silver("district")
    scd2("dim_district",
         district.withColumn("crimes_per_1000", F.round(F.col("crimes_96") / F.col("inhabitants") * 1000, 2))
                 .withColumnRenamed("unemployment_96", "unemployment_rate"),
         "district_id", "district_key",
         ["district_name", "region", "inhabitants", "urban_ratio", "avg_salary", "unemployment_rate", "crimes_per_1000"])

    # name and region are copied in, so nobody has to join customer -> district (star, not snowflake)
    names = district.select("district_id", "district_name", "region", F.col("batch_date").alias("_district_batch"))

    def with_district(name):
        # a district can be renamed while the customer row stays the same -> the change date is the later of the two
        return (silver(name).join(names, "district_id", "left")
                .withColumn("batch_date", F.greatest("batch_date", "_district_batch")))

    scd2("dim_customer", with_district("client"), "client_id", "customer_key",
         ["gender", "age", "age_band", "birth_year", "district_id", "district_name", "region"])
    scd2("dim_account", with_district("account"), "account_id", "account_key",
         ["open_date", "statement_frequency", "district_id", "district_name", "region"])

    # junk dimension: only add combinations that are not known yet
    combo = ["trans_type", "operation", "purpose"]
    found = silver("trans").select(*combo).distinct()
    if first_load("dim_transaction_type"):
        old, start = spark.range(1).select(F.lit(-1).alias("transaction_type_key"),
                                           *[F.lit("Unknown").alias(x) for x in combo]), 0
    else:
        old = gold("dim_transaction_type").cache()
        start = max(old.agg(F.max("transaction_type_key")).first()[0], 0)
        found = found.join(old, combo, "left_anti")
    new = found.withColumn("transaction_type_key", (F.row_number().over(Window.orderBy(*combo)) + F.lit(start)).cast("int"))
    n_new = new.count()
    if n_new:
        lake.replace_table(old.unionByName(new), "gold", "dim_transaction_type")
    audit("dim_transaction_type", new_keys=n_new, rows=gold("dim_transaction_type").count())


# ------------------------------------------------------------------ facts
def add_keys(fact: DataFrame, event_date: str) -> DataFrame:
    """
    Replace business ids by surrogate keys. For SCD2 dimensions take the version that was valid
    ON THE DAY OF THE EVENT (point-in-time join), not simply today's version.
    """
    def lookup(df, dim, natural_key, surrogate_key, extra=()):
        d = gold(dim).filter(f"{surrogate_key} <> -1").select(
            F.col(natural_key).alias("_nk"), F.col(surrogate_key), "valid_from", "valid_to", *extra)
        return (df.join(F.broadcast(d), (df[natural_key] == d["_nk"]) & df[event_date].between(d["valid_from"], d["valid_to"]), "left")
                  .drop("_nk", "valid_from", "valid_to").fillna(-1, subset=[surrogate_key]))

    fact = lookup(fact, "dim_customer", "client_id", "customer_key")
    fact = lookup(fact, "dim_account", "account_id", "account_key", extra=["district_id"])
    fact = lookup(fact, "dim_district", "district_id", "district_key")
    return fact.withColumn("date_key", F.date_format(event_date, "yyyyMMdd").cast("int"))


def build_facts(watermark):
    owners = silver("disp").filter("disp_type = 'Owner'").select("account_id", "client_id")

    # ---- fact_transactions: only batches after the watermark
    new = silver("trans").filter(F.col("batch_date") > watermark)
    first = first_load("fact_transactions")
    if not first:                                            # safety net: a re-run can never add a row twice
        new = new.join(gold("fact_transactions").select("trans_id"), "trans_id", "left_anti")
    new = add_keys(new.join(owners, "account_id", "left"), "trans_date")
    types = gold("dim_transaction_type")
    new = (new.join(F.broadcast(types), ["trans_type", "operation", "purpose"], "left")
              .fillna(-1, subset=["transaction_type_key"])
              .select("trans_id", "date_key", "customer_key", "account_key", "district_key", "transaction_type_key",
                      "amount", "signed_amount", "balance", F.to_date("batch_date").alias("load_batch_date"),
                      F.year("trans_date").alias("year"), F.month("trans_date").alias("month"))).cache()
    n_new = new.count()
    if n_new or first:
        new.write.mode("overwrite" if first else "append").partitionBy("year", "month") \
           .parquet(lake.path("gold", "fact_transactions"))
    audit("fact_transactions", new_rows=n_new, rows=gold("fact_transactions").count())

    # ---- small facts: rebuilt every run (a loan status can change); same surrogate keys every time
    loans = add_keys(silver("loan").join(owners, "account_id", "left"), "loan_date").select(
        "loan_id", "date_key", "customer_key", "account_key", "district_key", "amount", "duration_months",
        "monthly_payment", "status", "status_text", "is_default")
    lake.replace_table(loans, "gold", "fact_loans")
    audit("fact_loans", rows=gold("fact_loans").count())

    holders = silver("disp").select("disp_id", "account_id", "client_id", F.col("disp_type").alias("holder_type"))
    cards = add_keys(silver("card").join(holders, "disp_id", "left"), "issued_date").select(
        "card_id", "date_key", "customer_key", "account_key", "district_key", "card_type", "holder_type",
        F.lit(1).alias("cards_issued"))
    lake.replace_table(cards, "gold", "fact_cards_issued")
    audit("fact_cards_issued", rows=gold("fact_cards_issued").count())


# ------------------------------------------------------------------ integrity checks on the finished star
def check_star():
    problems = {}
    for dim, nk, sk in [("dim_customer", "client_id", "customer_key"), ("dim_account", "account_id", "account_key"),
                        ("dim_district", "district_id", "district_key")]:
        d = gold(dim).cache()
        problems[f"{dim}: duplicate surrogate keys"] = d.count() - d.select(sk).distinct().count()
        problems[f"{dim}: keys without exactly one current version"] = (
            d.groupBy(nk).agg(F.sum(F.col("is_current").cast("int")).alias("n")).filter("n <> 1").count())
        previous_end = F.lag("valid_to").over(Window.partitionBy(nk).orderBy("valid_from"))
        problems[f"{dim}: gaps or overlaps in history"] = (
            d.withColumn("_p", previous_end)
             .filter("valid_to < valid_from OR (_p IS NOT NULL AND valid_from <> date_add(_p, 1))").count())
    dates = gold("dim_date").select("date_key")
    for fact, key in [("fact_transactions", "trans_id"), ("fact_loans", "loan_id"), ("fact_cards_issued", "card_id")]:
        f = gold(fact).cache()
        problems[f"{fact}: duplicate rows"] = f.count() - f.select(key).distinct().count()
        problems[f"{fact}: unknown customer, account or district"] = f.filter(
            "customer_key = -1 OR account_key = -1 OR district_key = -1").count()
        problems[f"{fact}: date not in dim_date"] = f.join(dates, "date_key", "left_anti").count()
    lake.audit["checks"] = problems
    failed = {k: v for k, v in problems.items() if v}
    if failed:
        raise RuntimeError(f"Star schema integrity check failed: {failed}")


try:
    mark = lake.get_watermark()
    lake.audit["watermark_before"] = mark
    newest_batch = silver("trans").agg(F.max("batch_date")).first()[0]
    build_dimensions()
    build_facts(mark)
    check_star()
except Exception as e:
    lake.finish("FAILED", error=str(e))
    raise
lake.finish("SUCCESS", watermark=max(mark, newest_batch))
