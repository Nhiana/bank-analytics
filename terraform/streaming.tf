# ======================= Real-time pipeline =======================
# producer (laptop / ECS) -> Kinesis -> Lambda (alert rules) -> S3 stream/ + SNS email
#                                         \-> failed batches -> SQS dead-letter queue
# Kinesis is the only part that costs money while idle -> on/off switch: var.enable_streaming

locals {
  stream_name  = "${local.prefix}-transactions-stream"
  lambda_name  = "${local.prefix}-fraud-alerts"
  stream_arn   = "arn:aws:kinesis:${var.region}:${data.aws_caller_identity.current.account_id}:stream/${local.prefix}-transactions-stream"
  stream_count = var.enable_streaming ? 1 : 0
}

# ---------------- Kinesis data stream (1 shard, encrypted) ----------------
resource "aws_kinesis_stream" "transactions" {
  count            = local.stream_count
  name             = local.stream_name
  shard_count      = 1
  retention_period = 24 # hours
  encryption_type  = "KMS"
  kms_key_id       = "alias/aws/kinesis"

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
}

# ---------------- SNS topic: email alerts ----------------
resource "aws_sns_topic" "alerts" {
  name = "${local.prefix}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email # AWS sends a confirmation email first
}

# ---------------- SQS dead-letter queue: batches Lambda could not process ----------------
resource "aws_sqs_queue" "alerts_dlq" {
  name                      = "${local.prefix}-alerts-dlq"
  message_retention_seconds = 1209600 # 14 days
  sqs_managed_sse_enabled   = true
}

# ---------------- Lambda function (code: lambda/fraud_alerts.py) ----------------
data "archive_file" "fraud_alerts" {
  type        = "zip"
  source_file = "${path.module}/../lambda/fraud_alerts.py"
  output_path = "${path.module}/build/fraud_alerts.zip"
}

resource "aws_iam_role" "lambda" {
  name = "${local.prefix}-lambda-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_logs" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

# Least privilege: read OUR stream, publish to OUR topic, write OUR dlq + stream/ folder
resource "aws_iam_role_policy" "lambda" {
  name = "${local.prefix}-lambda-access"
  role = aws_iam_role.lambda.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = ["kinesis:GetRecords", "kinesis:GetShardIterator", "kinesis:DescribeStream",
        "kinesis:DescribeStreamSummary", "kinesis:ListShards", "kinesis:ListStreams", "kinesis:SubscribeToShard"]
        Resource = local.stream_arn
      },
      { Effect = "Allow", Action = "sns:Publish", Resource = aws_sns_topic.alerts.arn },
      { Effect = "Allow", Action = "sqs:SendMessage", Resource = aws_sqs_queue.alerts_dlq.arn },
      { Effect = "Allow", Action = "s3:PutObject", Resource = "${aws_s3_bucket.lake.arn}/stream/*" }
    ]
  })
}

resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${local.lambda_name}"
  retention_in_days = 7
}

resource "aws_lambda_function" "fraud_alerts" {
  function_name    = local.lambda_name
  description      = "Real-time alert rules on bank transactions from Kinesis"
  role             = aws_iam_role.lambda.arn
  runtime          = "python3.12"
  handler          = "fraud_alerts.handler"
  filename         = data.archive_file.fraud_alerts.output_path
  source_code_hash = data.archive_file.fraud_alerts.output_base64sha256
  timeout          = 60
  memory_size      = 256

  environment {
    variables = {
      BUCKET           = aws_s3_bucket.lake.bucket
      TOPIC_ARN        = aws_sns_topic.alerts.arn
      LARGE_WITHDRAWAL = "50000"
      RAPID_COUNT      = "3"
    }
  }

  depends_on = [aws_cloudwatch_log_group.lambda, aws_iam_role_policy_attachment.lambda_logs]
}

# Kinesis -> Lambda trigger: batches of up to 500, retries, then failed batch info -> SQS
resource "aws_lambda_event_source_mapping" "kinesis" {
  count                              = local.stream_count
  function_name                      = aws_lambda_function.fraud_alerts.arn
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

  depends_on = [aws_iam_role_policy.lambda]
}

# ---------------- CloudWatch alarms -> email ----------------
resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  alarm_name          = "${local.prefix}-fraud-alerts-errors"
  alarm_description   = "The alert Lambda failed"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.fraud_alerts.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "dlq_messages" {
  alarm_name          = "${local.prefix}-alerts-dlq-not-empty"
  alarm_description   = "Batches landed in the dead-letter queue"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.alerts_dlq.name }
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}
