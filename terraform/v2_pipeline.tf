# ======================= v2: Step Functions (full or incremental) =======================
# Start with {"load_type": "full"} or {"load_type": "incremental"}. Empty input {} = incremental.

locals {
  v2_gold_tables = ["dim_date", "dim_district", "dim_customer", "dim_account", "dim_transaction_type",
  "fact_loans", "fact_cards_issued", "fact_transactions"]
  # With enable_emr: one more step (EMR) and two more tables, see v2_bigdata.tf
  v2_load_tables = concat(local.v2_gold_tables, var.enable_emr ? ["mart_customer_monthly", "mart_customer_segment"] : [])
  v2_reload_sql = flatten([for t in local.v2_load_tables : [
    "DELETE FROM gold_v2.${t};",
    "COPY gold_v2.${t} FROM 's3://${aws_s3_bucket.v2.bucket}/gold/${t}/' IAM_ROLE default FORMAT AS PARQUET;"
  ]])
  v2_on_error = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "Notify failure" }]
}

# Extra permission for the existing Redshift role: read the v2 gold layer (its v1 policy stays as it is)
resource "aws_iam_role_policy" "redshift_read_gold_v2" {
  name = "${local.prefix}-redshift-read-gold-v2"
  role = aws_iam_role.redshift.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:GetObject"], Resource = "${aws_s3_bucket.v2.arn}/gold/*" },
      { Effect = "Allow", Action = ["s3:ListBucket", "s3:GetBucketLocation"], Resource = aws_s3_bucket.v2.arn },
      { Effect = "Allow", Action = ["kms:Decrypt"], Resource = aws_kms_key.v2.arn }
    ]
  })
}

resource "aws_iam_role" "pipeline_v2" {
  name = "${local.prefix}-v2-stepfunctions-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "states.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "pipeline_v2" {
  name = "${local.prefix}-v2-stepfunctions-access"
  role = aws_iam_role.pipeline_v2.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
        Resource = [for job in aws_glue_job.v2 : job.arn]
      },
      # AWS cannot limit this one action to a single job, so it needs "*". The pipeline only ever calls it for our silver job.
      { Effect = "Allow", Action = ["glue:ResetJobBookmark"], Resource = "*" },
      { Effect = "Allow", Action = ["redshift-data:BatchExecuteStatement"], Resource = aws_redshiftserverless_workgroup.main.arn },
      { Effect = "Allow", Action = ["redshift-data:DescribeStatement"], Resource = "*" },
      { Effect = "Allow", Action = ["secretsmanager:GetSecretValue"], Resource = aws_redshiftserverless_namespace.main.admin_password_secret_arn },
      { Effect = "Allow", Action = ["sns:Publish"], Resource = aws_sns_topic.alerts.arn }
    ]
  })
}

resource "aws_sfn_state_machine" "v2" {
  name     = "${local.prefix}-v2-pipeline"
  role_arn = aws_iam_role.pipeline_v2.arn

  definition = jsonencode({
    Comment = "v2: full or incremental load, bronze -> silver -> gold (SCD2) -> Redshift"
    StartAt = "Full or incremental?"
    States = merge(local.emr_state, {
      "Full or incremental?" = {
        Type = "Choice"
        Choices = [
          { And = [{ Variable = "$.load_type", IsPresent = true }, { Variable = "$.load_type", StringEquals = "full" }], Next = "Full - reset the bookmark" }
        ]
        Default = "Incremental - keep the bookmark"
      }
      "Full - reset the bookmark" = {
        Type       = "Task"
        Resource   = "arn:aws:states:::aws-sdk:glue:resetJobBookmark"
        Parameters = { JobName = aws_glue_job.v2["silver"].name }
        ResultPath = null
        Catch = concat(
          [{ ErrorEquals = ["Glue.EntityNotFoundException"], ResultPath = null, Next = "Silver - clean and check" }], # very first run: no bookmark yet
          local.v2_on_error
        )
        Next = "Silver - clean and check"
      }
      "Incremental - keep the bookmark" = {
        Type       = "Pass"
        Result     = "incremental"
        ResultPath = "$.load_type"
        Next       = "Silver - clean and check"
      }
      "Silver - clean and check" = {
        Type       = "Task"
        Resource   = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = { JobName = aws_glue_job.v2["silver"].name, Arguments = { "--LOAD_TYPE.$" = "$.load_type" } }
        ResultPath = "$.silver"
        Catch      = local.v2_on_error
        Next       = "Gold - star schema with SCD2"
      }
      "Gold - star schema with SCD2" = {
        Type       = "Task"
        Resource   = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = { JobName = aws_glue_job.v2["gold"].name, Arguments = { "--LOAD_TYPE.$" = "$.load_type" } }
        ResultPath = "$.gold"
        Catch      = local.v2_on_error
        Next       = var.enable_emr ? "EMR - customer 360 marts" : "Redshift - load gold_v2"
      }
      "Redshift - load gold_v2" = {
        Type     = "Task"
        Resource = "arn:aws:states:::aws-sdk:redshiftdata:batchExecuteStatement"
        Parameters = {
          WorkgroupName = aws_redshiftserverless_workgroup.main.workgroup_name
          Database      = aws_redshiftserverless_namespace.main.db_name
          SecretArn     = aws_redshiftserverless_namespace.main.admin_password_secret_arn
          Sqls          = local.v2_reload_sql
        }
        ResultPath = "$.redshift"
        Catch      = local.v2_on_error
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
        Catch      = local.v2_on_error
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
          Subject     = "Bank pipeline v2: succeeded"
          "Message.$" = "States.Format('The {} load finished successfully. Execution: {}', $.load_type, $$.Execution.Name)"
        }
        End = true
      }
      "Notify failure" = {
        Type     = "Task"
        Resource = "arn:aws:states:::sns:publish"
        Parameters = {
          TopicArn    = aws_sns_topic.alerts.arn
          Subject     = "Bank pipeline v2: FAILED"
          "Message.$" = "States.JsonToString($)"
        }
        Next = "Pipeline failed"
      }
      "Pipeline failed" = {
        Type  = "Fail"
        Error = "PipelineFailed"
        Cause = "A step of the v2 pipeline failed - see the email or the execution history"
      }
    })
  })

  depends_on = [aws_iam_role_policy.pipeline_v2, aws_iam_role_policy.pipeline_emr]
}
