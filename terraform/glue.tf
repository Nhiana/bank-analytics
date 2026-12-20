locals {
  glue_assets = "aws-glue-assets-${data.aws_caller_identity.current.account_id}-${var.region}"
}

# ============== Silver job (created in the Console -> imported) ==============
# Terraform manages the JOB (settings). The SCRIPT itself is deployed by CI/CD (GitHub Actions).
resource "aws_glue_job" "silver" {
  name              = "${local.prefix}-silver-clean"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 15
  max_retries       = 0

  command {
    name            = "glueetl" # = Spark job
    script_location = "s3://${aws_s3_bucket.lake.bucket}/glue-scripts/silver_clean.py"
    python_version  = "3"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  default_arguments = {
    "--BUCKET"                       = aws_s3_bucket.lake.bucket
    "--job-language"                 = "python"
    "--job-bookmark-option"          = "job-bookmark-disable"
    "--enable-metrics"               = ""
    "--enable-observability-metrics" = "true"
    "--enable-job-insights"          = "true"
    "--enable-glue-datacatalog"      = ""
    "--conf"                         = "spark.sql.catalog.glue_catalog.glue.skip-name-validation=true"
    "--TempDir"                      = "s3://${local.glue_assets}/temporary/"
    "--spark-event-logs-path"        = "s3://${local.glue_assets}/sparkHistoryLogs/"
  }
}

# ============== NEW: Data Catalog database + crawler for the silver layer ==============
resource "aws_glue_catalog_database" "silver" {
  name        = "${var.owner}_bank_silver" # underscores: Athena does not like '-'
  description = "Silver layer (clean Parquet) of the bank analytics project"
}

resource "aws_glue_crawler" "silver" {
  name          = "${local.prefix}-silver-crawler"
  role          = aws_iam_role.glue.arn
  database_name = aws_glue_catalog_database.silver.name

  s3_target {
    path = "s3://${aws_s3_bucket.lake.bucket}/silver/"
    # ignore Spark marker files, so they never become fake tables
    exclusions = ["**_$folder$", "**/_SUCCESS"]
  }

  # one table per folder (district, client, ... trans); year/month become partitions
  configuration = jsonencode({
    Version  = 1.0
    Grouping = { TableLevelConfiguration = 3 }
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
  })
}

# ============== NEW: Gold job (star schema) ==============
# Same settings as the silver job; the script is deployed to S3 by CI/CD.
resource "aws_glue_job" "gold" {
  name              = "${local.prefix}-gold-build"
  description       = "Silver -> gold star schema (5 dimensions, 2 facts)"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 20
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.lake.bucket}/glue-scripts/gold_build.py"
    python_version  = "3"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  default_arguments = {
    "--BUCKET"                       = aws_s3_bucket.lake.bucket
    "--job-language"                 = "python"
    "--job-bookmark-option"          = "job-bookmark-disable"
    "--enable-metrics"               = ""
    "--enable-observability-metrics" = "true"
    "--enable-job-insights"          = "true"
    "--TempDir"                      = "s3://${local.glue_assets}/temporary/"
  }
}

# ============== NEW: Data Catalog database + crawler for the gold layer ==============
resource "aws_glue_catalog_database" "gold" {
  name        = "${var.owner}_bank_gold"
  description = "Gold layer (star schema) of the bank analytics project"
}

resource "aws_glue_crawler" "gold" {
  name          = "${local.prefix}-gold-crawler"
  role          = aws_iam_role.glue.arn
  database_name = aws_glue_catalog_database.gold.name

  s3_target {
    path       = "s3://${aws_s3_bucket.lake.bucket}/gold/"
    exclusions = ["**_$folder$", "**/_SUCCESS"]
  }

  configuration = jsonencode({
    Version  = 1.0
    Grouping = { TableLevelConfiguration = 3 }
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
  })
}

# ============== NEW: Data Catalog database + crawler for the real-time (stream) layer ==============
# The alert Lambda writes JSON lines to stream/transactions/, stream/alerts/ and stream/bad_records/,
# partitioned by ingest_date=YYYY-MM-DD. This crawler turns each folder into an Athena table.
resource "aws_glue_catalog_database" "stream" {
  name        = "${var.owner}_bank_stream"
  description = "Real-time layer (Kinesis -> Lambda output) of the bank analytics project"
}

resource "aws_glue_crawler" "stream" {
  name          = "${local.prefix}-stream-crawler"
  role          = aws_iam_role.glue.arn
  database_name = aws_glue_catalog_database.stream.name

  s3_target {
    path       = "s3://${aws_s3_bucket.lake.bucket}/stream/"
    exclusions = ["**_$folder$"]
  }

  # one table per folder: alerts, transactions, bad_records; ingest_date becomes a partition
  configuration = jsonencode({
    Version  = 1.0
    Grouping = { TableLevelConfiguration = 3 }
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
  })
}
