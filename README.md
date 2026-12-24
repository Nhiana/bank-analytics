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

## AWS resources (shared account: every name starts with "priyanka", tags Owner=priyanka, Project=bank-analytics)
| Type | Name |
|---|---|
| S3 bucket | bank-analytics-priyanka (bronze/, silver/, gold/, quarantine/, audit/, control/, glue-scripts/, athena-results/) |
| IAM role (Glue) | priyanka-glue-role |
| IAM role (GitHub Actions CD, OIDC) | priyanka-github-glue-deploy |
| Glue job (silver) | priyanka-silver-clean |
| Glue database / crawler | priyanka_bank_silver / priyanka-silver-crawler |

## Dashboard (Power BI Desktop on Redshift)
- File: `dashboard/BankGuard_Dashboard.pbix`, colours in `dashboard/bankguard_theme.json`.
- Source: Redshift Serverless `priyanka-bank-redshift`, database `bank_dw`, schema `gold` (7 tables), **Import** mode.
- Login: read-only user `priyanka_bank_powerbi` (see `sql/redshift/04_powerbi_reader.sql`). The password is not stored in the repo or in the .pbix.
- Model: star schema with single-direction, many-to-one relationships; 11 DAX measures (Total Loans, Defaulted Loans, Default Rate %, Loan Amount CZK, Avg Loan CZK, Transactions, Money In CZK, Money Out CZK, Customers, Accounts, Cards).
- Pages: Executive overview, Loan risk, Customers and cards.
- Checks: 682 loans, 11.1% default rate, 1,032,767 transactions, 5,369 customers, 892 cards (same as Athena and Redshift).

## KPI API (Flask) with GBP conversion
- File: `api/app.py` (Flask). Reads the Redshift gold schema with the read-only user `priyanka_bank_powerbi`.
- Endpoints: `/health`, `/fx`, `/kpis`, `/loans/by-region`, `/money-flow`. Add `?currency=GBP` to convert CZK to British pounds.
- Exchange rate: latest ECB rate from the Frankfurter API (free, no key), cached 1 hour. Today's rate is applied to 1993-1998 amounts, so GBP figures are for a UK audience, not historical values.
- Settings in `.env` (gitignored): `REDSHIFT_HOST`, `REDSHIFT_DB`, `REDSHIFT_USER`, `REDSHIFT_PASSWORD`, optional `FX_CZK_GBP` fallback rate.
- Run: `py api/app.py` then open http://127.0.0.1:5000/kpis?currency=GBP. Container: `api/Dockerfile`.
- Tests: `tests/test_api.py` (7 tests, database and internet faked) run in CI.

## Real-time data in Athena
- Crawler `priyanka-bank-stream-crawler` registers `stream/alerts`, `stream/transactions` and `stream/bad_records` in the Glue database `priyanka_bank_stream`.

## Incremental load demo (watermark)
1. `python scripts\05_new_day_arrives.py --until 981203` - 1,066 December transactions "arrive" in the source (backup kept, `--reset` restores it).
2. `python scripts\03_ingest_to_s3.py --sources trans` - loads only rows after the watermark (981130) to `bronze/trans/ingest_date=.../trans_981201_981203.csv`; watermark moves to 981203.
3. Run the same command again - "no new rows": the load is idempotent.
4. Start the Step Functions pipeline `priyanka-bank-batch-pipeline` - silver, gold and Redshift now hold 1,033,833 transactions.

## Future improvements (for the slides)
- Infrastructure as Code with Terraform or CloudFormation to recreate the whole platform automatically.
- EKS instead of ECS, PostgreSQL on RDS/EC2, Redshift/EMR at larger scale.
- Salted hash or KMS tokenisation for PII instead of a plain SHA-256 hash.

## Day 4 to-do (end of project)
- [ ] Local Glue development like the trainer: official AWS Glue Docker image + VS Code (ask trainer for image/tag and setup)
- [ ] Bonus: small Terraform file for the S3 bucket and Kinesis stream
- [ ] "Future improvements" slide (list above)

## Version 2
Full and incremental load with Glue job bookmarks, data quality with quarantine, KMS encryption, a star schema with surrogate keys and SCD type 2, DynamoDB (job control, real-time alerts), customer marts on EMR Serverless, a raw archive with Data Firehose, automatic start with EventBridge, a source database with DMS (full load and CDC), and the API as a container on ECS Fargate and EKS. Version 1 is unchanged.
