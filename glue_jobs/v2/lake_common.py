"""
Shared helpers for the v2 Glue jobs (silver_incremental.py and gold_scd2.py).

The same code runs in two places:
  - AWS Glue : files in S3, "what is new?" answered by the GLUE JOB BOOKMARK, run history in DynamoDB
  - laptop/CI: files in a folder, bookmark and DynamoDB replaced by small JSON files (for the tests)
"""
import json
import os
import sys
import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F

try:
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext
    IN_GLUE = True
except ImportError:
    IN_GLUE = False


class Lake:
    """Everything a job needs: Spark, the storage location, the load type and the control table."""

    def __init__(self, job_name: str):
        self.job_name = job_name
        if IN_GLUE:
            args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "LOAD_TYPE", "CONTROL_TABLE", "PII_SECRET"])
            self.glue = GlueContext(SparkContext.getOrCreate())
            self.spark = self.glue.spark_session
            self.job = Job(self.glue)
            self.job.init(args["JOB_NAME"], args)          # loads the bookmark
            self.base = f"s3://{args['BUCKET']}"
            self.load_type, self.control_table = args["LOAD_TYPE"], args["CONTROL_TABLE"]
            self.pii_secret = args["PII_SECRET"]
        else:
            import argparse
            ap = argparse.ArgumentParser()
            ap.add_argument("--base", required=True)
            ap.add_argument("--load-type", default="incremental")
            a = ap.parse_args()
            self.base, self.load_type = a.base, a.load_type
            self.spark = (SparkSession.builder.master("local[2]").appName(job_name)
                          .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
        if self.load_type not in ("full", "incremental"):
            raise ValueError(f"LOAD_TYPE must be full or incremental, not {self.load_type!r}")
        self.full = self.load_type == "full"

        self.spark.conf.set("spark.sql.session.timeZone", "UTC")
        self.spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        # Redshift COPY reads every file in a folder, so no empty _SUCCESS files
        self.spark.sparkContext._jsc.hadoopConfiguration().set(
            "mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")

        started = datetime.now(timezone.utc)
        self.run_id = f"{started:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
        self.audit = {"run_id": self.run_id, "job": job_name, "load_type": self.load_type,
                      "started_utc": started.isoformat(), "tables": []}

    # ------------------------------------------------------------ storage
    def path(self, *parts) -> str:
        return "/".join([self.base, *parts])

    def exists(self, path: str) -> bool:
        jvm, conf = self.spark._jvm, self.spark.sparkContext._jsc.hadoopConfiguration()
        p = jvm.org.apache.hadoop.fs.Path(path)
        return p.getFileSystem(conf).exists(p)

    def replace_table(self, df: DataFrame, *parts):
        """
        Safely overwrite a table that was also READ to build df.
        Spark is lazy: overwriting the folder it is still reading from would destroy the data.
        So: 1) write to _staging/   2) read it back   3) overwrite the real folder.
        If step 3 fails, the complete new version is still in _staging/.
        """
        staging = self.path("_staging", *parts)
        df.write.mode("overwrite").parquet(staging)
        self.spark.read.parquet(staging).coalesce(1).write.mode("overwrite").parquet(self.path(*parts))

    # ------------------------------------------------------------ new files only (bookmark)
    def read_new_files(self, name: str):
        """Read only the bronze files that were NOT processed by an earlier run. None = nothing new."""
        folder = self.path("bronze", name) + "/"
        if IN_GLUE:
            frame = self.glue.create_dynamic_frame.from_options(
                connection_type="s3",
                connection_options={"paths": [folder], "recurse": True},
                format="csv", format_options={"withHeader": True, "separator": ";"},
                transformation_ctx=f"bronze_{name}")       # <- the bookmark is stored under this name
            df = frame.toDF()
            return df if df.columns else None
        # local stand-in for the bookmark: remember the files already read
        state = self._local_json("bookmark.json")
        seen = [] if self.full else state.get(name, [])
        files = sorted(os.path.join(d, f) for d, _, fs in os.walk(folder) for f in fs if f.endswith(".csv"))
        new = [f for f in files if f not in seen]
        self._pending = {**getattr(self, "_pending", {}), name: files}
        if not new:
            return None
        return self.spark.read.option("header", True).option("sep", ";").csv(new)

    # ------------------------------------------------------------ control table (DynamoDB)
    def get_watermark(self) -> str:
        """Last batch_date this job finished. A full load starts from the beginning."""
        if self.full:
            return "0000-00-00"
        if IN_GLUE:
            item = self._table().get_item(Key={"job_name": self.job_name, "run_id": "WATERMARK"},
                                          ConsistentRead=True).get("Item", {})
        else:
            item = self._local_json("control.json").get(self.job_name, {})
        return item.get("batch_date", "0000-00-00")

    def finish(self, status: str, watermark: str = None, error: str = None):
        """Write the audit log + run history. Only on SUCCESS: move the watermark and commit the bookmark."""
        self.audit.update(status=status, finished_utc=datetime.now(timezone.utc).isoformat())
        if error:
            self.audit["error"] = error[:1000]
        body = json.dumps(self.audit, indent=2, default=str)
        print(body)
        layer = "silver" if "silver" in self.job_name else "gold"
        if IN_GLUE:
            import boto3
            boto3.client("s3").put_object(Bucket=self.base[5:], Key=f"audit/{layer}/{self.run_id}.json",
                                          Body=body.encode())
            self._table().put_item(Item={
                "job_name": self.job_name, "run_id": self.run_id, "status": status, "load_type": self.load_type,
                "started_utc": self.audit["started_utc"], "finished_utc": self.audit["finished_utc"],
                "tables": json.dumps(self.audit["tables"], default=str), "error": self.audit.get("error", "-")})
            if status == "SUCCESS":
                if watermark:
                    self._table().put_item(Item={"job_name": self.job_name, "run_id": "WATERMARK",
                                                 "batch_date": watermark, "updated_by": self.run_id})
                self.job.commit()                          # <- saves the bookmark
            return
        os.makedirs(self.path("audit", layer), exist_ok=True)
        with open(self.path("audit", layer, f"{self.run_id}.json"), "w") as f:
            f.write(body)
        if status == "SUCCESS":
            if watermark:
                self._local_json("control.json", {self.job_name: {"batch_date": watermark}})
            if getattr(self, "_pending", None):
                self._local_json("bookmark.json", self._pending)

    def _table(self):
        import boto3
        return boto3.resource("dynamodb").Table(self.control_table)

    def _local_json(self, name, update=None):
        p = self.path(name)
        data = json.load(open(p)) if os.path.exists(p) else {}
        if update:
            data.update(update)
            with open(p, "w") as f:
                json.dump(data, f)
        return data

    # ------------------------------------------------------------ security
    def pii_salt(self) -> str:
        """Secret text added before hashing. Without it, all possible birth numbers could be hashed and compared."""
        if IN_GLUE:
            import boto3
            return boto3.client("secretsmanager").get_secret_value(SecretId=self.pii_secret)["SecretString"]
        return "local-test-salt"


def row_hash(columns):
    """One fingerprint for several columns: if any value changes, the hash changes."""
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in columns]), 256)
