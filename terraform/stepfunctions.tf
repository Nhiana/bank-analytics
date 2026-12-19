# ======================= Step Functions: batch pipeline orchestration =======================
# Silver Glue job -> Gold Glue job -> Redshift reload (DELETE + COPY in one transaction)
#   -> SNS email "succeeded"     (any failure -> SNS email "FAILED" with the error)

locals {
  pipeline_name = "${local.prefix}-batch-pipeline"
  gold_tables   = ["dim_date", "dim_district", "dim_customer", "dim_account", "dim_card", "fact_loans", "fact_transactions"]
  # One transaction: delete old rows + COPY new rows. Dashboards never see an empty table.
  reload_sql = flatten([for t in local.gold_tables : [
    "DELETE FROM gold.${t};",
    "COPY gold.${t} FROM 's3://${aws_s3_bucket.lake.bucket}/gold/${t}/' IAM_ROLE default FORMAT AS PARQUET;"
  ]])
}

resource "aws_cloudwatch_log_group" "pipeline" {
  name              = "/aws/states/${local.pipeline_name}"
  retention_in_days = 7
}

resource "aws_iam_role" "pipeline" {
  name = "${local.prefix}-stepfunctions-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "states.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "pipeline" {
  name = "${local.prefix}-stepfunctions-access"
  role = aws_iam_role.pipeline.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        # run our two Glue jobs and wait for them (.sync)
        Effect   = "Allow"
        Action   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
        Resource = [aws_glue_job.silver.arn, aws_glue_job.gold.arn]
      },
      {
        # run SQL in our Redshift workgroup through the Redshift Data API
        Effect   = "Allow"
        Action   = ["redshift-data:BatchExecuteStatement"]
        Resource = aws_redshiftserverless_workgroup.main.arn
      },
      {
        Effect   = "Allow"
        Action   = ["redshift-data:DescribeStatement"]
        Resource = "*"
      },
      {
        # the Redshift admin password (managed by Redshift in Secrets Manager)
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = aws_redshiftserverless_namespace.main.admin_password_secret_arn
      },
      {
        Effect   = "Allow"
        Action   = "sns:Publish"
        Resource = aws_sns_topic.alerts.arn
      },
      {
        # Step Functions execution logs -> CloudWatch Logs
        Effect = "Allow"
        Action = ["logs:CreateLogDelivery", "logs:GetLogDelivery", "logs:UpdateLogDelivery", "logs:DeleteLogDelivery",
        "logs:ListLogDeliveries", "logs:PutResourcePolicy", "logs:DescribeResourcePolicies", "logs:DescribeLogGroups"]
        Resource = "*"
      }
    ]
  })
}

resource "aws_sfn_state_machine" "pipeline" {
  name     = local.pipeline_name
  role_arn = aws_iam_role.pipeline.arn

  logging_configuration {
    log_destination        = "${aws_cloudwatch_log_group.pipeline.arn}:*"
    include_execution_data = true
    level                  = "ALL"
  }

  definition = jsonencode({
    Comment = "Bank analytics batch pipeline: silver -> gold -> Redshift, with email on success / failure"
    StartAt = "Silver - clean bronze data"
    States = {
      "Silver - clean bronze data" = {
        Type       = "Task"
        Resource   = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = { JobName = aws_glue_job.silver.name }
        ResultPath = "$.silver"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "Notify failure" }]
        Next       = "Gold - build star schema"
      }
      "Gold - build star schema" = {
        Type       = "Task"
        Resource   = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = { JobName = aws_glue_job.gold.name }
        ResultPath = "$.gold"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "Notify failure" }]
        Next       = "Redshift - reload gold"
      }
      "Redshift - reload gold" = {
        Type     = "Task"
        Resource = "arn:aws:states:::aws-sdk:redshiftdata:batchExecuteStatement"
        Parameters = {
          WorkgroupName = aws_redshiftserverless_workgroup.main.workgroup_name
          Database      = aws_redshiftserverless_namespace.main.db_name
          SecretArn     = aws_redshiftserverless_namespace.main.admin_password_secret_arn
          Sqls          = local.reload_sql
        }
        ResultPath = "$.redshift"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "Notify failure" }]
        Next       = "Wait for Redshift"
      }
      "Wait for Redshift" = {
        Type    = "Wait"
        Seconds = 20
        Next    = "Check Redshift load"
      }
      "Check Redshift load" = {
        Type       = "Task"
        Resource   = "arn:aws:states:::aws-sdk:redshiftdata:describeStatement"
        Parameters = { "Id.$" = "$.redshift.Id" }
        ResultPath = "$.redshift_status"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "Notify failure" }]
        Next       = "Redshift finished?"
      }
      "Redshift finished?" = {
        Type = "Choice"
        Choices = [
          { Variable = "$.redshift_status.Status", StringEquals = "FINISHED", Next = "Notify success" },
          { Variable = "$.redshift_status.Status", StringEquals = "FAILED", Next = "Notify failure" },
          { Variable = "$.redshift_status.Status", StringEquals = "ABORTED", Next = "Notify failure" }
        ]
        Default = "Wait for Redshift"
      }
      "Notify success" = {
        Type     = "Task"
        Resource = "arn:aws:states:::sns:publish"
        Parameters = {
          TopicArn    = aws_sns_topic.alerts.arn
          Subject     = "Bank pipeline: batch run succeeded"
          "Message.$" = "States.Format('The batch pipeline (silver -> gold -> Redshift) finished successfully. Execution: {}', $$.Execution.Name)"
        }
        End = true
      }
      "Notify failure" = {
        Type     = "Task"
        Resource = "arn:aws:states:::sns:publish"
        Parameters = {
          TopicArn    = aws_sns_topic.alerts.arn
          Subject     = "Bank pipeline: batch run FAILED"
          "Message.$" = "States.JsonToString($)"
        }
        Next = "Pipeline failed"
      }
      "Pipeline failed" = {
        Type  = "Fail"
        Error = "PipelineFailed"
        Cause = "A step of the batch pipeline failed - see the email / execution history"
      }
    }
  })
}
