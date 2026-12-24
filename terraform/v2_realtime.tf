# ======================= v2: real-time alerts in DynamoDB =======================
# Kinesis (v1 stream) -> second Lambda -> DynamoDB -> API /alerts
# The v1 Lambda (email + S3) keeps running next to it: two independent consumers of one stream.

resource "aws_dynamodb_table" "alerts" {
  name         = "${local.prefix}-fraud-alerts"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "account_id"
  range_key    = "alert_id"

  attribute {
    name = "account_id"
    type = "N"
  }

  attribute {
    name = "alert_id"
    type = "S"
  }

  attribute {
    name = "rule"
    type = "S"
  }

  # Second access path: "all alerts of one rule" without scanning the table
  global_secondary_index {
    name            = "by_rule"
    projection_type = "ALL"

    key_schema {
      attribute_name = "rule"
      key_type       = "HASH"
    }
    key_schema {
      attribute_name = "alert_id"
      key_type       = "RANGE"
    }
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.v2.arn
  }

  point_in_time_recovery {
    enabled = true
  }
}

data "archive_file" "alert_store" {
  type        = "zip"
  output_path = "${path.module}/build/v2_alert_store.zip"

  source {
    filename = "v2_alert_store.py"
    content  = file("${path.module}/../lambda/v2_alert_store.py")
  }
  source {
    filename = "fraud_alerts.py" # the v1 rules are reused, not copied
    content  = file("${path.module}/../lambda/fraud_alerts.py")
  }
}

resource "aws_iam_role" "alert_store" {
  name = "${local.prefix}-v2-alert-store-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "alert_store" {
  name = "${local.prefix}-v2-alert-store-access"
  role = aws_iam_role.alert_store.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = ["kinesis:GetRecords", "kinesis:GetShardIterator", "kinesis:DescribeStream",
        "kinesis:DescribeStreamSummary", "kinesis:ListShards", "kinesis:ListStreams"]
        Resource = local.stream_arn
      },
      { Effect = "Allow", Action = ["dynamodb:BatchWriteItem"], Resource = aws_dynamodb_table.alerts.arn },
      { Effect = "Allow", Action = ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"], Resource = aws_kms_key.v2.arn },
      { Effect = "Allow", Action = ["sqs:SendMessage"], Resource = aws_sqs_queue.alerts_dlq.arn },
      { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.alert_store.arn}:*" }
    ]
  })
}

resource "aws_cloudwatch_log_group" "alert_store" {
  name              = "/aws/lambda/${local.prefix}-v2-alert-store"
  retention_in_days = 7
}

resource "aws_lambda_function" "alert_store" {
  function_name    = "${local.prefix}-v2-alert-store"
  description      = "Stores real-time alerts in DynamoDB for the API"
  role             = aws_iam_role.alert_store.arn
  runtime          = "python3.12"
  handler          = "v2_alert_store.handler"
  filename         = data.archive_file.alert_store.output_path
  source_code_hash = data.archive_file.alert_store.output_base64sha256
  timeout          = 60
  memory_size      = 256

  environment {
    variables = {
      ALERTS_TABLE     = aws_dynamodb_table.alerts.name
      LARGE_WITHDRAWAL = "50000" # same limits as the v1 Lambda
      RAPID_COUNT      = "3"
    }
  }

  depends_on = [aws_cloudwatch_log_group.alert_store]
}

resource "aws_lambda_event_source_mapping" "alert_store" {
  count                              = local.stream_count
  function_name                      = aws_lambda_function.alert_store.arn
  event_source_arn                   = aws_kinesis_stream.transactions[0].arn
  starting_position                  = "TRIM_HORIZON"
  batch_size                         = 500
  maximum_batching_window_in_seconds = 10
  maximum_retry_attempts             = 2
  bisect_batch_on_function_error     = true

  destination_config {
    on_failure {
      destination_arn = aws_sqs_queue.alerts_dlq.arn
    }
  }

  depends_on = [aws_iam_role_policy.alert_store]
}
