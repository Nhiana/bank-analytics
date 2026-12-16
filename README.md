# Banking Customer and Loan Analytics

End-to-end data engineering project on AWS using the Berka Czech bank dataset (Kaggle).
Batch pipeline: PostgreSQL + CSV -> S3 (bronze/silver/gold) -> Glue -> Redshift -> dashboard.
Real-time pipeline: producer -> Kinesis -> Lambda -> S3 / Redshift + SNS alerts.

## Data
| File | Rows | Source type |
|---|---|---|
| district, client, account, disp, loan | 77 / 5,369 / 4,500 / 5,369 / 682 | PostgreSQL (core banking) |
| card, order | 892 / 6,471 | CSV files |
| trans_batch | 1,032,767 | CSV (batch history, 1993-01 to 1998-11) |
| trans_stream | 23,553 | Replayed into Kinesis (December 1998) |

## Folders
- `data/raw` original Kaggle files (not in Git) · `data/sample` project data
- `scripts` Python (sampling, loading, ingestion, stream producer)
- `sql` PostgreSQL and Redshift scripts · `glue_jobs` PySpark · `config` metadata
- `dashboard`, `docs`

## Run order (Day 1, PowerShell)
1. `py -m venv .venv` then `.\.venv\Scripts\Activate.ps1` and `pip install -r requirements.txt`
2. `python scripts\01_create_sample.py` (split trans into batch history and December 1998 stream)
3. pgAdmin: create database `bank_source`, run `sql\01_create_source_db.sql`
4. `$env:PGPASSWORD = "..."` then `python scripts\02_load_postgres.py`
5. Put your bucket name in `config\sources.json`, run `aws configure`, then `python scripts\03_ingest_to_s3.py`
   (test without AWS: add `--local`; incremental demo: first `--max-date 971231`, then run again without it)

## Future improvements (for the slides)
- Infrastructure as Code with Terraform or CloudFormation to recreate the whole platform automatically.
- Bonus at the end of the project (if time on Day 4): small Terraform file for the S3 bucket and Kinesis stream.
