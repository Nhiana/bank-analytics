# Own Athena workgroup (the shared 'primary' workgroup is used by everyone in the account)
resource "aws_athena_workgroup" "main" {
  name          = "${local.prefix}-wg"
  force_destroy = true # allow terraform destroy even with saved query history

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 1073741824 # cost guard: max 1 GB scanned per query

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
