"""
EMR Serverless Spark job: GOLD star schema -> two customer marts

  mart_customer_monthly   one row per customer and month: money in, money out, 3-month average, change in spending
  mart_customer_segment   one row per customer: activity and value score (1-5) and a segment
                          (no recency score: interest is credited to almost every account on the last day, so it says nothing)

Why EMR next to Glue? Glue moves and cleans the data (bookmark, data quality, catalog). This is a heavy analytical
job over the whole transaction history: no bookmark needed, and on EMR the Spark size can be tuned and scaled freely.

SCD type 2 in practice: a customer who moved has several customer_keys. All of them are added up under the one
client_id, so the history of a customer stays complete.

Run: spark-submit customer_360.py --base s3://<v2 bucket>      (tests: a local folder)
"""
import argparse

from pyspark.sql import SparkSession, Window, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--base", required=True)
base = ap.parse_args().base.rstrip("/")

spark = SparkSession.builder.appName("customer_360").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
# Redshift COPY reads every file in a folder, so no empty _SUCCESS files
spark.sparkContext._jsc.hadoopConfiguration().set("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")

gold = lambda name: spark.read.parquet(f"{base}/gold/{name}")
# repartition(1), not coalesce(1): coalesce would squeeze the whole calculation before it into one task
save = lambda df, name: df.repartition(1).write.mode("overwrite").parquet(f"{base}/gold/{name}")

# ---------------- every transaction with its customer (natural key) and month ----------------
customers = gold("dim_customer").filter("customer_key <> -1")
trans = (gold("fact_transactions").select("trans_id", "date_key", "customer_key", "amount", "signed_amount")
         .join(F.broadcast(customers.select("customer_key", "client_id")), "customer_key")
         .join(F.broadcast(gold("dim_date").select("date_key", "full_date")), "date_key")
         .withColumn("month_start", F.trunc("full_date", "month")).cache())

# ---------------- mart 1: per customer and month ----------------
per_month = (trans.groupBy("client_id", "month_start")
             .agg(F.count("*").cast("int").alias("transactions"),
                  F.round(F.sum(F.when(F.col("signed_amount") > 0, F.col("signed_amount")).otherwise(0.0)), 2).alias("money_in"),
                  F.round(F.sum(F.when(F.col("signed_amount") < 0, -F.col("signed_amount")).otherwise(0.0)), 2).alias("money_out")))
history = Window.partitionBy("client_id").orderBy("month_start")
monthly = (per_month
           .withColumn("avg_money_out_3m", F.round(F.avg("money_out").over(history.rowsBetween(-2, 0)), 2))
           .withColumn("_previous", F.lag("money_out").over(history))
           .withColumn("money_out_change_pct", F.when(F.col("_previous") > 0, F.round(
               100 * (F.col("money_out") - F.col("_previous")) / F.col("_previous"), 1)))
           .drop("_previous"))

# ---------------- mart 2: customer segments ----------------
scores = (trans.groupBy("client_id")
       .agg(F.count("*").cast("int").alias("frequency"),
            F.round(F.sum(F.when(F.col("signed_amount") > 0, F.col("signed_amount")).otherwise(0.0)), 2).alias("monetary")))


def score(column, order):
    """1 to 5: the customers are sorted and cut into five equal groups. client_id breaks ties, so a rerun gives the same."""
    return F.ntile(5).over(Window.orderBy(order, "client_id")).alias(column)


scores = scores.select("*", score("f_score", F.col("frequency").asc()), score("m_score", F.col("monetary").asc()))
segment = (F.when((F.col("f_score") >= 4) & (F.col("m_score") >= 4), "Top customer")
           .when(F.col("m_score") >= 4, "High value, few transactions")
           .when(F.col("f_score") >= 4, "Very active, lower value")
           .when((F.col("f_score") <= 2) & (F.col("m_score") <= 2), "Low activity")
           .otherwise("Regular"))
current = customers.filter("is_current").select("client_id", "gender", "age_band", "district_name", "region")
segments = (scores.withColumn("segment", segment).join(current, "client_id")
            .select("client_id", "gender", "age_band", "district_name", "region", "frequency", "monetary",
                    "f_score", "m_score", "segment"))

save(monthly.select("client_id", "month_start", "transactions", "money_in", "money_out", "avg_money_out_3m",
                    "money_out_change_pct"), "mart_customer_monthly")
save(segments, "mart_customer_segment")

# ---------------- check: no transaction got lost on the way ----------------
in_mart = gold("mart_customer_monthly").agg(F.sum("transactions")).first()[0]
in_fact = gold("fact_transactions").filter("customer_key <> -1").count()
if in_mart != in_fact:
    raise RuntimeError(f"mart has {in_mart} transactions, fact table has {in_fact}")
print(f"customer_360 OK: {in_fact} transactions, {segments.count()} customers")
gold("mart_customer_segment").groupBy("segment").count().orderBy(F.desc("count")).show(truncate=False)
