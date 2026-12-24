"""
EMR scale test: the same Spark job on the real data and on N times more SYNTHETIC data, with both run times.

    python scripts\\08_scale_test.py --bucket <v2 bucket>                 # 50 copies = about 53 million transactions
    python scripts\\08_scale_test.py --bucket <v2 bucket> --copies 10     # smaller
"""
import argparse
import time

import boto3

APP, ROLE = "priyanka-bank-emr", "priyanka-bank-v2-emr-job-role"
SPARK = ("--conf spark.driver.cores=1 --conf spark.driver.memory=4g --conf spark.executor.cores=2 "
         "--conf spark.executor.memory=4g --conf spark.executor.instances=2 --conf spark.dynamicAllocation.maxExecutors=3")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--copies", type=int, default=50)
    a = ap.parse_args()
    emr, s3 = boto3.client("emr-serverless"), f"s3://{a.bucket}"
    pages = emr.get_paginator("list_applications").paginate()
    apps = [x["id"] for p in pages for x in p["applications"] if x["name"] == APP and x["state"] != "TERMINATED"]
    if not apps:
        raise SystemExit("EMR application not found. Set enable_emr = true in terraform.tfvars first.")
    role = boto3.client("iam").get_role(RoleName=ROLE)["Role"]["Arn"]

    def run(name, script, *args):
        print(f"{name} ...", flush=True)
        job = emr.start_job_run(applicationId=apps[0], executionRoleArn=role, name=name, jobDriver={"sparkSubmit": {
            "entryPoint": f"{s3}/scripts/{script}", "entryPointArguments": list(args), "sparkSubmitParameters": SPARK}})
        while True:
            r = emr.get_job_run(applicationId=apps[0], jobRunId=job["jobRunId"])["jobRun"]
            if r["state"] == "SUCCESS":
                return r.get("totalExecutionDurationSeconds", 0)
            if r["state"] in ("FAILED", "CANCELLED"):
                raise SystemExit(f"{name} {r['state']}: {r.get('stateDetails')}")
            time.sleep(10)

    result = [("Real data, 1x", run("analytics-1x", "customer_360.py", "--base", s3)),
              (f"Make {a.copies}x data", run(f"generate-{a.copies}x", "scale_test.py", "--base", s3, "--copies", str(a.copies))),
              (f"Synthetic data, {a.copies}x", run(f"analytics-{a.copies}x", "customer_360.py", "--base", f"{s3}/scale_test"))]
    print("\nJob                        seconds")
    for name, seconds in result:
        print(f"{name:26s}{seconds:>8,}")
    print(f"\n{a.copies}x more data took {result[2][1] / max(result[0][1], 1):.1f}x as long.")


if __name__ == "__main__":
    main()
