"""
EMR scale test, part 1: make N times more data from the real gold layer. SYNTHETIC data, kept apart in scale_test/.

Every copy is a new set of customers (new ids). Amounts vary by up to 20% and dates by up to 27 days, always in the same
way (from a hash, not random), so a rerun gives the same data. Copy 0 is the original, unchanged.
Part 2 is the normal job on the bigger folder:  customer_360.py --base s3://<bucket>/scale_test
"""
import argparse

from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--base", required=True)
ap.add_argument("--copies", type=int, default=50)
a = ap.parse_args()
base = a.base.rstrip("/")

spark = SparkSession.builder.appName("scale_test").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
gold = lambda name: spark.read.parquet(f"{base}/gold/{name}")
big = lambda name: f"{base}/scale_test/gold/{name}"

KEY_STEP, TRANS_STEP = 1_000_000, 100_000_000        # larger than every existing key: ids can never collide
copies = lambda: spark.range(0, a.copies, 1, a.copies).select(F.col("id").alias("copy"))
new_key = lambda c: F.when(F.col(c) == -1, -1).otherwise(F.col(c) + F.col("copy") * KEY_STEP).cast("int").alias(c)

customers = gold("dim_customer")
(copies().crossJoin(F.broadcast(customers.filter("customer_key <> -1")))
 .select(new_key("customer_key"), new_key("client_id"),
         *[c for c in customers.columns if c not in ("customer_key", "client_id")])
 .coalesce(4).write.mode("overwrite").parquet(big("dim_customer")))
gold("dim_date").write.mode("overwrite").parquet(big("dim_date"))

noise = F.when(F.col("copy") == 0, 1.0).otherwise(0.8 + F.pmod(F.hash("trans_id", "copy"), F.lit(401)) / 1000)
days = F.when(F.col("copy") == 0, 0).otherwise(F.pmod(F.hash("copy", "trans_id"), F.lit(28))).cast("int")
day = F.greatest(F.date_sub(F.to_date(F.col("date_key").cast("string"), "yyyyMMdd"), days), F.lit("1993-01-01").cast("date"))
facts = gold("fact_transactions").select("trans_id", "date_key", "customer_key", "account_key", "amount", "signed_amount")
(copies().crossJoin(F.broadcast(facts))
 .select((F.col("trans_id") + F.col("copy") * TRANS_STEP).alias("trans_id"),
         F.date_format(day, "yyyyMMdd").cast("int").alias("date_key"), new_key("customer_key"), new_key("account_key"),
         F.round(F.col("amount") * noise, 2).alias("amount"), F.round(F.col("signed_amount") * noise, 2).alias("signed_amount"))
 .write.mode("overwrite").parquet(big("fact_transactions")))

rows = spark.read.parquet(big("fact_transactions")).count()
if rows != facts.count() * a.copies:
    raise RuntimeError(f"expected {facts.count() * a.copies} rows, found {rows}")
print(f"scale_test OK: {rows:,} synthetic transactions ({a.copies} copies)")
