"""
CI tests for v2: batch 1 (full load) -> batch 2 (incremental) -> batch 2 again (must change nothing).
"""
import csv
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
V1 = ROOT / "tests" / "fixtures"
DECEMBER = [("8800001", "1", "981205", "PRIJEM", "VKLAD", "1000.0", "9000.0"),
            ("8800002", "19", "981210", "VYDAJ", "VYBER", "200.0", "8800.0")] + \
           [(str(8800100 + i), "1", "981220", "PRIJEM", "VKLAD", "10.0", "9000.0") for i in range(120)]


def run(script, *args, ok=True):
    r = subprocess.run([sys.executable, str(ROOT / script), *map(str, args)], capture_output=True, text=True)
    assert (r.returncode == 0) == ok, r.stdout[-1500:] + r.stderr[-3000:]
    return r


def jobs(base, load_type):
    run("glue_jobs/v2/silver_incremental.py", "--base", base, "--load-type", load_type)
    run("glue_jobs/v2/gold_scd2.py", "--base", base, "--load-type", load_type)


def audit(base, layer):
    """{table: numbers} of the latest run"""
    log = json.loads(max((base / "audit" / layer).glob("*.json"), key=lambda p: p.stat().st_mtime).read_text())
    assert log["status"] == "SUCCESS"
    return {t["table"]: t for t in log["tables"]}


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.master("local[1]").appName("tests").getOrCreate()


@pytest.fixture(scope="module")
def lake(tmp_path_factory, spark):
    base = tmp_path_factory.mktemp("lake_v2")
    december = base / "december.csv"
    with open(december, "w", newline="") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow("trans_id;account_id;date;type;operation;amount;balance;k_symbol;bank;account".split(";"))
        w.writerows([*t, "", "", ""] for t in DECEMBER)
    # the v1 incremental demo (05_new_day_arrives.py) may already have put December into v1 bronze
    v1 = base / "v1"
    shutil.copytree(V1, v1)
    shutil.copy(december, v1 / "bronze" / "trans" / "ingest_date=2026-12-16" / "trans_981201_981231.csv")
    batch = lambda n: run("scripts/06_v2_load_bronze.py", "--batch", n, "--target-folder", base,
                          "--v1-folder", v1, "--december", december)
    logs, dims = {}, {}

    def snapshot(step):
        logs[step] = {**audit(base, "silver"), **audit(base, "gold")}
        dims[step] = {d: [r.asDict() for r in spark.read.parquet(str(base / "gold" / d)).collect()]
                      for d in ["dim_customer", "dim_account", "dim_date"]}
        spark.catalog.clearCache()

    batch(1); jobs(base, "full"); snapshot("full")
    batch(2); jobs(base, "incremental"); snapshot("incremental")
    jobs(base, "incremental"); snapshot("rerun")
    return base, logs, dims


def table(spark, base, name):
    return spark.read.parquet(str(base / "gold" / name))


def test_full_load_gives_every_customer_one_version(lake):
    _, logs, dims = lake
    assert len(dims["full"]["dim_customer"]) == 21 + 1                       # + the Unknown row
    assert all(r["is_current"] for r in dims["full"]["dim_customer"])


def test_december_already_in_v1_is_not_part_of_the_full_load(lake, spark):
    base, _, _ = lake
    first = spark.read.option("header", True).option("sep", ";").csv(str(base / "bronze" / "trans" / "batch_date=1998-11-30"))
    assert first.count() > 0 and first.filter("date LIKE '9812%'").count() == 0


def test_incremental_load_reads_only_new_files_and_rows(lake):
    _, logs, _ = lake
    assert logs["incremental"]["district"] == {"table": "district", "result": "no new files"}
    assert logs["incremental"]["trans"]["inserted"] == len(DECEMBER)
    assert logs["incremental"]["fact_transactions"]["new_rows"] == len(DECEMBER)


def test_bad_rows_go_to_quarantine(lake):
    base, logs, _ = lake
    assert logs["incremental"]["trans"]["quarantined"] == 5
    assert list((base / "quarantine" / "trans").rglob("*.csv"))


def test_scd2_closes_old_version_and_opens_new_one(lake):
    _, _, dims = lake
    old = {r["client_id"]: r for r in dims["full"]["dim_customer"]}
    versions = sorted((r for r in dims["incremental"]["dim_customer"] if r["client_id"] == 1), key=lambda r: r["valid_from"])
    assert len(versions) == 2
    v1, v2 = versions
    assert v1["customer_key"] == old[1]["customer_key"]                      # history keeps its key
    assert (str(v1["valid_to"]), v1["is_current"]) == ("1998-11-30", False)
    assert (str(v2["valid_from"]), str(v2["valid_to"]), v2["is_current"]) == ("1998-12-01", "9999-12-31", True)
    assert v2["district_id"] != v1["district_id"] and v2["customer_key"] != v1["customer_key"]


def test_facts_point_to_the_version_valid_on_that_day(lake, spark):
    base, _, _ = lake
    rows = (table(spark, base, "fact_transactions").join(table(spark, base, "dim_customer"), "customer_key")
            .filter("client_id = 1").select("date_key", "is_current").distinct().collect())
    assert {r.is_current for r in rows} == {True, False}
    assert all(r.is_current == (r.date_key >= 19981201) for r in rows)


def test_running_again_changes_nothing(lake):
    _, logs, dims = lake
    assert logs["rerun"]["fact_transactions"]["new_rows"] == 0
    assert logs["rerun"]["dim_customer"]["changed_keys"] == 0
    key = lambda r: r["customer_key"]
    assert sorted(dims["rerun"]["dim_customer"], key=key) == sorted(dims["incremental"]["dim_customer"], key=key)


def test_same_numbers_as_v1_for_loans_and_no_pii(lake, spark):
    base, _, _ = lake
    assert table(spark, base, "fact_loans").count() == 20
    assert not [c for c in table(spark, base, "dim_customer").columns if "birth_number" in c]


def test_bad_batch_is_stopped_and_can_be_retried(lake, spark):
    """More than 5% bad rows -> job fails, silver unchanged, bookmark not moved."""
    base, _, _ = lake
    before = spark.read.parquet(str(base / "silver" / "trans")).count()
    bad = base / "bronze" / "trans" / "batch_date=1998-12-02" / "trans.csv"
    bad.parent.mkdir()
    head = (base / "bronze" / "trans" / "batch_date=1998-12-01" / "trans.csv").read_text().splitlines()[0]
    bad.write_text(head + "\n7700001;999999;981220;PRIJEM;VKLAD;10.0;10.0;;;;1998-12-02;bad\n")
    run("glue_jobs/v2/silver_incremental.py", "--base", base, ok=False)
    spark.catalog.clearCache()
    assert spark.read.parquet(str(base / "silver" / "trans")).count() == before
    bad.write_text(head + "\n7700001;1;981220;PRIJEM;VKLAD;10.0;10.0;;;;1998-12-02;fixed\n")
    run("glue_jobs/v2/silver_incremental.py", "--base", base)
    spark.catalog.refreshByPath(str(base / "silver" / "trans"))
    assert spark.read.parquet(str(base / "silver" / "trans")).count() == before + 1


def test_renamed_district_versions_customers_from_the_right_day(lake, spark):
    """The customer row itself did not change, only its district name -> the date must come from the district batch."""
    base, _, _ = lake
    folder = base / "bronze" / "district"
    lines = next(folder.rglob("*.csv")).read_text().splitlines()
    head = lines[0].split(";")
    row = dict(zip(head, lines[1].split(";")))
    row.update(district_name="Renamed", batch_date="1998-12-03", source_file="test")
    new = folder / "batch_date=1998-12-03" / "district.csv"
    new.parent.mkdir()
    new.write_text(lines[0] + "\n" + ";".join(row[h] for h in head) + "\n")
    jobs(base, "incremental")
    spark.catalog.clearCache()
    spark.catalog.refreshByPath(str(base / "gold" / "dim_customer"))
    changed = table(spark, base, "dim_customer").filter("district_name = 'Renamed'").collect()
    assert changed and {str(r.valid_from) for r in changed} == {"1998-12-03"}


def test_batch_3_gives_a_third_version_and_marks_the_batch_ready(lake, spark):
    base, _, _ = lake
    run("scripts/06_v2_load_bronze.py", "--batch", 3, "--target-folder", base, "--v1-folder", base / "v1")
    assert (base / "bronze" / "_ready" / "batch_date=1999-01-01.json").exists()
    jobs(base, "incremental")
    spark.catalog.clearCache()
    spark.catalog.refreshByPath(str(base / "gold" / "dim_customer"))
    versions = table(spark, base, "dim_customer").filter("client_id = 1").orderBy("valid_from").collect()
    assert str(versions[-1].valid_from) == "1999-01-01"
    assert [v.is_current for v in versions] == [False] * (len(versions) - 1) + [True] and len(versions) >= 3


def test_emr_customer_marts(lake, spark):
    """Runs last: all versions of a customer are added up under one client_id, no transaction is lost."""
    base, _, _ = lake
    run("emr_jobs/customer_360.py", "--base", base)
    spark.catalog.clearCache()
    fact = table(spark, base, "fact_transactions")
    spark.catalog.refreshByPath(str(base / "gold" / "fact_transactions"))
    monthly = table(spark, base, "mart_customer_monthly")
    segments = table(spark, base, "mart_customer_segment")
    assert monthly.agg({"transactions": "sum"}).first()[0] == fact.filter("customer_key <> -1").count()
    assert monthly.count() == monthly.select("client_id", "month_start").distinct().count()
    assert segments.count() == segments.select("client_id").distinct().count() > 0


def test_dms_changes_become_versions_and_a_second_change_on_one_day_corrects_it(lake, spark):
    """DMS file -> Lambda code -> bronze -> SCD2, twice on the same day."""
    sys.path.insert(0, str(ROOT / "lambda"))
    from v2_dms_to_bronze import convert
    base, _, _ = lake
    dim = lambda: (spark.catalog.clearCache(), spark.catalog.refreshByPath(str(base / "gold" / "dim_customer")),
                   table(spark, base, "dim_customer").filter("client_id = 1").orderBy("valid_from").collect())[-1]
    before = dim()
    known = {r.district_id for r in spark.read.parquet(str(base / "silver" / "district")).select("district_id").collect()}
    first, second = [d for d in map(str, sorted(known)) if int(d) != before[-1].district_id][:2]
    results = []
    for n, district in enumerate([first, second]):
        body, numbers = convert(f"Op;client_id;birth_number;district_id\nU;1;706213;99\nU;1;706213;{district}\nD;2;;\n",
                                "2026-12-26", f"dms_{n}")
        assert numbers == {"I": 0, "U": 2, "D": 1, "rows": 1}
        folder = base / "bronze" / "client" / "batch_date=2026-12-26"
        folder.mkdir(exist_ok=True)
        (folder / f"dms_{n}.csv").write_text(body)
        jobs(base, "incremental")
        results.append(dim())
    assert [len(r) for r in results] == [len(before) + 1, len(before) + 1]
    assert str(results[0][-1].valid_from) == str(results[1][-1].valid_from) == "2026-12-26"
    assert results[0][-1].customer_key == results[1][-1].customer_key
    assert results[1][-1].district_id == int(second) and results[1][-1].is_current


def test_scale_test_multiplies_the_data(lake, spark):
    base, _, _ = lake
    run("emr_jobs/scale_test.py", "--base", base, "--copies", 3)
    run("emr_jobs/customer_360.py", "--base", base / "scale_test")
    small, large = table(spark, base, "fact_transactions"), table(spark, base / "scale_test", "fact_transactions")
    assert large.count() == 3 * small.count() == large.select("trans_id").distinct().count()
    assert table(spark, base / "scale_test", "mart_customer_segment").count() == 3 * table(spark, base, "mart_customer_segment").count()
