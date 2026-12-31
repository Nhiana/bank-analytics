# ======================= v2: read access for QuickSight (enable_quicksight = true) =======================
# The QuickSight role is shared by the whole account, so it is NOT changed here. Instead, MY bucket and MY key
# say what that role may read (bucket policy in v2_storage.tf, key policy below).

locals {
  quicksight_count = var.enable_quicksight ? 1 : 0
  quicksight_role  = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/service-role/aws-quicksight-service-role-v0"

  quicksight_bucket_statements = !var.enable_quicksight ? [] : [
    {
      Sid       = "QuickSightReadsGoldAndStream"
      Effect    = "Allow"
      Principal = { AWS = local.quicksight_role }
      Action    = ["s3:GetObject"]
      Resource  = [for folder in ["gold", "stream/raw_transactions", "athena-results"] : "${aws_s3_bucket.v2.arn}/${folder}/*"]
    },
    {
      Sid       = "QuickSightWritesQueryResults"
      Effect    = "Allow"
      Principal = { AWS = local.quicksight_role }
      Action    = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
      Resource  = ["${aws_s3_bucket.v2.arn}/athena-results/*"]
    },
    {
      Sid       = "QuickSightListsBucket"
      Effect    = "Allow"
      Principal = { AWS = local.quicksight_role }
      Action    = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
      Resource  = [aws_s3_bucket.v2.arn]
    }
  ]
}

resource "aws_kms_key_policy" "v2" {
  count  = local.quicksight_count
  key_id = aws_kms_key.v2.key_id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { # the AWS default: access is managed with IAM roles, as before
        Sid       = "AccountManagesKey"
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action    = "kms:*"
        Resource  = "*"
      },
      {
        Sid       = "QuickSightUsesKey"
        Effect    = "Allow"
        Principal = { AWS = local.quicksight_role }
        Action    = ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
        Resource  = "*"
      }
    ]
  })
}

# Own Athena workgroup: QuickSight results go to the encrypted v2 bucket, with a cost limit per query
resource "aws_athena_workgroup" "quicksight" {
  count         = local.quicksight_count
  name          = "${local.prefix}-quicksight"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration = true
    bytes_scanned_cutoff_per_query  = 1073741824 # 1 GB

    result_configuration {
      output_location = "s3://${aws_s3_bucket.v2.bucket}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_KMS"
        kms_key_arn       = aws_kms_key.v2.arn
      }
    }
  }
}
