# ======================= v2: Glue jobs (bookmark, data quality, SCD type 2) =======================

resource "aws_iam_role" "glue_v2" {
  name = "${local.prefix}-glue-v2-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_v2_service" {
  role       = aws_iam_role.glue_v2.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# Least privilege: only our v2 bucket, our key, our table and our secret
resource "aws_iam_role_policy" "glue_v2" {
  name = "${local.prefix}-glue-v2-access"
  role = aws_iam_role.glue_v2.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], Resource = "${aws_s3_bucket.v2.arn}/*" },
      { Effect = "Allow", Action = ["s3:ListBucket", "s3:GetBucketLocation"], Resource = aws_s3_bucket.v2.arn },
      { Effect = "Allow", Action = ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"], Resource = aws_kms_key.v2.arn },
      { Effect = "Allow", Action = ["dynamodb:GetItem", "dynamodb:PutItem"], Resource = aws_dynamodb_table.control.arn },
      { Effect = "Allow", Action = ["secretsmanager:GetSecretValue"], Resource = aws_secretsmanager_secret.salt.arn }
    ]
  })
}

# The scripts are uploaded by Terraform; a changed file is uploaded again (source_hash)
resource "aws_s3_object" "v2_script" {
  for_each    = toset(["lake_common.py", "silver_incremental.py", "gold_scd2.py"])
  bucket      = aws_s3_bucket.v2.id
  key         = "scripts/${each.key}"
  source      = "${path.module}/../glue_jobs/v2/${each.key}"
  source_hash = filemd5("${path.module}/../glue_jobs/v2/${each.key}")
  depends_on  = [aws_s3_bucket_server_side_encryption_configuration.v2]
}

locals {
  v2_jobs = {
    silver = { script = "silver_incremental.py", bookmark = "job-bookmark-enable", about = "Bronze -> silver, only new files (bookmark), data quality" }
    gold   = { script = "gold_scd2.py", bookmark = "job-bookmark-disable", about = "Silver -> gold star schema, surrogate keys, SCD type 2" }
  }
}

resource "aws_glue_job" "v2" {
  for_each          = local.v2_jobs
  name              = "${local.prefix}-v2-${each.key}"
  description       = each.value.about
  role_arn          = aws_iam_role.glue_v2.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 20
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.v2.bucket}/${aws_s3_object.v2_script[each.value.script].key}"
    python_version  = "3"
  }

  execution_property {
    max_concurrent_runs = 1 # two runs at the same time would confuse the bookmark
  }

  default_arguments = {
    "--BUCKET"              = aws_s3_bucket.v2.bucket
    "--LOAD_TYPE"           = "incremental"
    "--CONTROL_TABLE"       = aws_dynamodb_table.control.name
    "--PII_SECRET"          = aws_secretsmanager_secret.salt.name
    "--extra-py-files"      = "s3://${aws_s3_bucket.v2.bucket}/${aws_s3_object.v2_script["lake_common.py"].key}"
    "--job-bookmark-option" = each.value.bookmark
    "--job-language"        = "python"
    "--enable-metrics"      = "true"
    "--enable-job-insights" = "true"
    "--TempDir"             = "s3://${aws_s3_bucket.v2.bucket}/_staging/tmp/"
  }
}

# ---------------- Data Catalog: query silver and gold in Athena ----------------
resource "aws_glue_catalog_database" "v2" {
  for_each    = local.v2_jobs
  name        = "${var.owner}_bank_${each.key}_v2"
  description = "v2 ${each.key} layer"
}

resource "aws_glue_crawler" "v2" {
  for_each      = local.v2_jobs
  name          = "${local.prefix}-v2-${each.key}-crawler"
  role          = aws_iam_role.glue_v2.arn
  database_name = aws_glue_catalog_database.v2[each.key].name

  s3_target {
    path       = "s3://${aws_s3_bucket.v2.bucket}/${each.key}/"
    exclusions = ["**_$folder$"]
  }

  configuration = jsonencode({
    Version  = 1.0
    Grouping = { TableLevelConfiguration = 3 }
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
  })
}
