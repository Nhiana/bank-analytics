# ======================= v2 extras (enable_bigdata = true; EMR has its own switch: enable_emr = true) =======================
# 1. EMR Serverless : heavy Spark analytics on gold -> customer marts
# 2. Data Firehose  : every raw event of the stream -> S3 as Parquet, queryable in Athena
# 3. EventBridge    : a complete batch in bronze starts the pipeline automatically
# 4. CloudWatch     : one dashboard for the whole platform

locals {
  big_count      = var.enable_bigdata ? 1 : 0
  emr_count      = var.enable_emr ? 1 : 0
  firehose_count = var.enable_bigdata && var.enable_streaming ? 1 : 0 # needs the Kinesis stream
  account_id     = data.aws_caller_identity.current.account_id
}

# ---------------- 1. EMR Serverless ----------------
resource "aws_s3_object" "emr_script" {
  count       = local.emr_count
  bucket      = aws_s3_bucket.v2.id
  key         = "scripts/customer_360.py"
  source      = "${path.module}/../emr_jobs/customer_360.py"
  source_hash = filemd5("${path.module}/../emr_jobs/customer_360.py")
  depends_on  = [aws_s3_bucket_server_side_encryption_configuration.v2]
}

resource "aws_s3_object" "scale_test_script" {
  count       = local.emr_count
  bucket      = aws_s3_bucket.v2.id
  key         = "scripts/scale_test.py"
  source      = "${path.module}/../emr_jobs/scale_test.py"
  source_hash = filemd5("${path.module}/../emr_jobs/scale_test.py")
  depends_on  = [aws_s3_bucket_server_side_encryption_configuration.v2]
}

resource "aws_emrserverless_application" "main" {
  count         = local.emr_count
  name          = "${local.prefix}-emr"
  release_label = "emr-7.12.0" # Spark 3.5, like Glue 5.0
  type          = "spark"

  maximum_capacity { # cost guard
    cpu    = "8 vCPU"
    memory = "32 GB"
  }

  auto_start_configuration {
    enabled = true
  }

  auto_stop_configuration { # no workers and no cost while idle
    enabled              = true
    idle_timeout_minutes = 5
  }
}

resource "aws_iam_role" "emr_job" {
  count = local.emr_count
  name  = "${local.prefix}-v2-emr-job-role"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "emr-serverless.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy" "emr_job" {
  count = local.emr_count
  name  = "${local.prefix}-v2-emr-job-access"
  role  = aws_iam_role.emr_job[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:GetObject"], Resource = ["${aws_s3_bucket.v2.arn}/gold/*", "${aws_s3_bucket.v2.arn}/scripts/*", "${aws_s3_bucket.v2.arn}/scale_test/*"] },
      { Effect = "Allow", Action = ["s3:PutObject", "s3:DeleteObject"], Resource = ["${aws_s3_bucket.v2.arn}/gold/mart_*", "${aws_s3_bucket.v2.arn}/scale_test*"] }, # may only change the marts and the scale test
      { Effect = "Allow", Action = ["s3:ListBucket", "s3:GetBucketLocation"], Resource = aws_s3_bucket.v2.arn },
      { Effect = "Allow", Action = ["kms:Decrypt", "kms:GenerateDataKey"], Resource = aws_kms_key.v2.arn }
    ]
  })
}

# The extra step in the Step Functions pipeline (used in v2_pipeline.tf)
locals {
  emr_state = { for name, state in {
    "EMR - customer 360 marts" = {
      Type     = "Task"
      Resource = "arn:aws:states:::emr-serverless:startJobRun.sync"
      Parameters = {
        ApplicationId    = one(aws_emrserverless_application.main[*].id)
        ExecutionRoleArn = one(aws_iam_role.emr_job[*].arn)
        Name             = "customer-360"
        JobDriver = {
          SparkSubmit = {
            EntryPoint            = "s3://${aws_s3_bucket.v2.bucket}/scripts/customer_360.py"
            EntryPointArguments   = ["--base", "s3://${aws_s3_bucket.v2.bucket}"]
            SparkSubmitParameters = "--conf spark.driver.cores=1 --conf spark.driver.memory=4g --conf spark.executor.cores=2 --conf spark.executor.memory=4g --conf spark.executor.instances=2 --conf spark.dynamicAllocation.maxExecutors=3"
          }
        }
      }
      ResultPath = "$.emr"
      Catch      = local.v2_on_error
      Next       = "Redshift - load gold_v2"
    }
  } : name => state if var.enable_emr }
}

resource "aws_iam_role_policy" "pipeline_emr" {
  count = local.emr_count
  name  = "${local.prefix}-v2-stepfunctions-emr"
  role  = aws_iam_role.pipeline_v2.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["emr-serverless:StartJobRun"], Resource = aws_emrserverless_application.main[0].arn },
      { Effect = "Allow", Action = ["emr-serverless:GetJobRun", "emr-serverless:CancelJobRun"], Resource = "${aws_emrserverless_application.main[0].arn}/jobruns/*" },
      {
        Effect    = "Allow"
        Action    = ["iam:PassRole"]
        Resource  = aws_iam_role.emr_job[0].arn
        Condition = { StringEquals = { "iam:PassedToService" = "emr-serverless.amazonaws.com" } }
      },
      { # Step Functions waits for the job with this AWS-managed rule
        Effect   = "Allow"
        Action   = ["events:PutTargets", "events:PutRule", "events:DescribeRule"]
        Resource = "arn:aws:events:${var.region}:${local.account_id}:rule/StepFunctionsGetEventsForEMRServerlessJobRule"
      }
    ]
  })
}

# ---------------- 2. Data Firehose: stream -> Parquet in S3 ----------------
resource "aws_glue_catalog_database" "stream_v2" {
  count       = local.big_count
  name        = "${var.owner}_bank_stream_v2"
  description = "v2 raw transactions from the stream"
}

# The table tells Firehose which columns the Parquet file has, and Athena where the files are.
# Partition projection: Athena works out the date folders itself, no crawler needed.
resource "aws_glue_catalog_table" "stream_v2" {
  count         = local.big_count
  name          = "raw_transactions"
  database_name = aws_glue_catalog_database.stream_v2[0].name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    classification                  = "parquet"
    "projection.enabled"            = "true"
    "projection.ingest_date.type"   = "date"
    "projection.ingest_date.range"  = "2026-12-01,NOW"
    "projection.ingest_date.format" = "yyyy-MM-dd"
    "storage.location.template"     = "s3://${aws_s3_bucket.v2.bucket}/stream/raw_transactions/ingest_date=$${ingest_date}/"
  }

  partition_keys {
    name = "ingest_date"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.v2.bucket}/stream/raw_transactions/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" { # raw layer: everything stays text, exactly as sent
      for_each = ["trans_id", "account_id", "date", "type", "operation", "amount", "balance", "k_symbol", "bank", "account", "event_time"]
      content {
        name = columns.value
        type = "string"
      }
    }
  }
}

resource "aws_iam_role" "firehose" {
  count = local.big_count
  name  = "${local.prefix}-v2-firehose-role"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "firehose.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy" "firehose" {
  count = local.big_count
  name  = "${local.prefix}-v2-firehose-access"
  role  = aws_iam_role.firehose[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["kinesis:DescribeStream", "kinesis:GetShardIterator", "kinesis:GetRecords", "kinesis:ListShards"], Resource = local.stream_arn },
      { Effect = "Allow", Action = ["s3:AbortMultipartUpload", "s3:GetObject", "s3:PutObject"], Resource = "${aws_s3_bucket.v2.arn}/stream/*" },
      { Effect = "Allow", Action = ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"], Resource = aws_s3_bucket.v2.arn },
      { Effect = "Allow", Action = ["kms:Decrypt", "kms:GenerateDataKey"], Resource = aws_kms_key.v2.arn },
      {
        Effect = "Allow"
        Action = ["glue:GetTable", "glue:GetTableVersion", "glue:GetTableVersions"]
        Resource = [
          "arn:aws:glue:${var.region}:${local.account_id}:catalog",
          aws_glue_catalog_database.stream_v2[0].arn,
          aws_glue_catalog_table.stream_v2[0].arn
        ]
      }
    ]
  })
}

resource "aws_kinesis_firehose_delivery_stream" "raw" {
  count       = local.firehose_count
  name        = "${local.prefix}-raw-transactions"
  destination = "extended_s3"
  depends_on  = [aws_iam_role_policy.firehose]

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.transactions[0].arn
    role_arn           = aws_iam_role.firehose[0].arn
  }

  extended_s3_configuration {
    role_arn            = aws_iam_role.firehose[0].arn
    bucket_arn          = aws_s3_bucket.v2.arn
    kms_key_arn         = aws_kms_key.v2.arn
    prefix              = "stream/raw_transactions/ingest_date=!{timestamp:yyyy-MM-dd}/"
    error_output_prefix = "stream/errors/!{firehose:error-output-type}/ingest_date=!{timestamp:yyyy-MM-dd}/"
    buffering_interval  = 60
    buffering_size      = 64 # MB, the minimum for Parquet

    data_format_conversion_configuration {
      input_format_configuration {
        deserializer {
          open_x_json_ser_de {}
        }
      }
      output_format_configuration {
        serializer {
          parquet_ser_de {}
        }
      }
      schema_configuration {
        database_name = aws_glue_catalog_database.stream_v2[0].name
        table_name    = aws_glue_catalog_table.stream_v2[0].name
        role_arn      = aws_iam_role.firehose[0].arn
        region        = var.region
      }
    }
  }
}

# ---------------- 3. EventBridge: a complete batch starts the pipeline ----------------
resource "aws_s3_bucket_notification" "v2" {
  count       = local.big_count
  bucket      = aws_s3_bucket.v2.id
  eventbridge = true
}

resource "aws_cloudwatch_event_rule" "batch_ready" {
  count       = local.big_count
  name        = "${local.prefix}-v2-batch-ready"
  description = "The file bronze/_ready/... says: the batch is complete"
  event_pattern = jsonencode({
    source      = ["aws.s3"]
    detail-type = ["Object Created"]
    detail = {
      bucket = { name = [aws_s3_bucket.v2.bucket] }
      object = { key = [{ prefix = "bronze/_ready/" }] }
    }
  })
}

resource "aws_iam_role" "eventbridge" {
  count = local.big_count
  name  = "${local.prefix}-v2-eventbridge-role"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "events.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy" "eventbridge" {
  count = local.big_count
  name  = "${local.prefix}-v2-eventbridge-start"
  role  = aws_iam_role.eventbridge[0].id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["states:StartExecution"], Resource = aws_sfn_state_machine.v2.arn }]
  })
}

resource "aws_cloudwatch_event_target" "pipeline" {
  count    = local.big_count
  rule     = aws_cloudwatch_event_rule.batch_ready[0].name
  arn      = aws_sfn_state_machine.v2.arn
  role_arn = aws_iam_role.eventbridge[0].arn
  input    = jsonencode({ load_type = "incremental" })
}

# ---------------- 4. CloudWatch dashboard ----------------
locals {
  dashboard_charts = [
    { title = "Pipeline runs", stat = "Sum", metrics = [
      ["AWS/States", "ExecutionsSucceeded", "StateMachineArn", aws_sfn_state_machine.v2.arn],
      ["AWS/States", "ExecutionsFailed", "StateMachineArn", aws_sfn_state_machine.v2.arn]
    ] },
    { title = "Pipeline duration (ms)", stat = "Maximum", metrics = [
      ["AWS/States", "ExecutionTime", "StateMachineArn", aws_sfn_state_machine.v2.arn]
    ] },
    { title = "Kinesis: events received", stat = "Sum", metrics = [
      ["AWS/Kinesis", "IncomingRecords", "StreamName", local.stream_name]
    ] },
    { title = "Alert Lambdas: calls and errors", stat = "Sum", metrics = [
      ["AWS/Lambda", "Invocations", "FunctionName", aws_lambda_function.fraud_alerts.function_name],
      ["AWS/Lambda", "Invocations", "FunctionName", aws_lambda_function.alert_store.function_name],
      ["AWS/Lambda", "Errors", "FunctionName", aws_lambda_function.fraud_alerts.function_name],
      ["AWS/Lambda", "Errors", "FunctionName", aws_lambda_function.alert_store.function_name]
    ] },
    { title = "Dead-letter queue (must be 0)", stat = "Maximum", metrics = [
      ["AWS/SQS", "ApproximateNumberOfMessagesVisible", "QueueName", aws_sqs_queue.alerts_dlq.name]
    ] },
    { title = "API container on ECS (%)", stat = "Average", metrics = [
      ["AWS/ECS", "CPUUtilization", "ClusterName", aws_ecs_cluster.main.name, "ServiceName", aws_ecs_service.api.name],
      ["AWS/ECS", "MemoryUtilization", "ClusterName", aws_ecs_cluster.main.name, "ServiceName", aws_ecs_service.api.name]
    ] }
  ]
}

resource "aws_cloudwatch_dashboard" "main" {
  count          = local.big_count
  dashboard_name = "${local.prefix}-platform"
  dashboard_body = jsonencode({
    widgets = [for i, c in local.dashboard_charts : {
      type   = "metric"
      x      = (i % 3) * 8
      y      = floor(i / 3) * 6
      width  = 8
      height = 6
      properties = {
        title   = c.title
        region  = var.region
        stat    = c.stat
        period  = 300
        view    = "timeSeries"
        metrics = c.metrics
      }
    }]
  })
}
