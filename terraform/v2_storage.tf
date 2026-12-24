# ======================= v2: storage layer, encryption, control table =======================
# New files only (v2_*.tf). Nothing from v1 is changed: v2 has its own bucket, role, jobs and pipeline.

locals {
  v2_bucket = "${local.prefix}-lakehouse-${data.aws_caller_identity.current.account_id}"
}

# ---------------- KMS: our own encryption key, new key material every year ----------------
resource "aws_kms_key" "v2" {
  description             = "Encrypts the v2 data lake of ${local.prefix}"
  enable_key_rotation     = true
  deletion_window_in_days = 7
}

resource "aws_kms_alias" "v2" {
  name          = "alias/${local.prefix}-lakehouse"
  target_key_id = aws_kms_key.v2.key_id
}

# ---------------- S3: bronze/ silver/ gold/ quarantine/ audit/ ----------------
resource "aws_s3_bucket" "v2" {
  bucket        = local.v2_bucket
  force_destroy = true # training project: terraform destroy may delete the files too
}

resource "aws_s3_bucket_server_side_encryption_configuration" "v2" {
  bucket = aws_s3_bucket.v2.id
  rule {
    bucket_key_enabled = true # fewer KMS calls = cheaper
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.v2.arn
    }
  }
}

resource "aws_s3_bucket_public_access_block" "v2" {
  bucket                  = aws_s3_bucket.v2.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "v2" {
  bucket = aws_s3_bucket.v2.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "v2" {
  bucket     = aws_s3_bucket.v2.id
  depends_on = [aws_s3_bucket_versioning.v2]

  rule {
    id     = "delete-old-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = 14
    }
  }

  rule {
    id     = "delete-staging"
    status = "Enabled"
    filter {
      prefix = "_staging/"
    }
    expiration {
      days = 7
    }
  }

  rule {
    id     = "delete-scale-test"
    status = "Enabled"
    filter {
      prefix = "scale_test/"
    }
    expiration {
      days = 3
    }
  }
}

# Refuse every request that is not encrypted in transit (HTTPS only)
resource "aws_s3_bucket_policy" "v2" {
  bucket     = aws_s3_bucket.v2.id
  depends_on = [aws_s3_bucket_public_access_block.v2]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "HttpsOnly"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.v2.arn, "${aws_s3_bucket.v2.arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
}

# ---------------- Secrets Manager: salt for hashing the birth numbers ----------------
data "aws_secretsmanager_random_password" "salt" {
  password_length     = 40
  exclude_punctuation = true
}

resource "aws_secretsmanager_secret" "salt" {
  name                    = "${local.prefix}-pii-salt"
  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "salt" {
  secret_id     = aws_secretsmanager_secret.salt.id
  secret_string = data.aws_secretsmanager_random_password.salt.random_password

  lifecycle {
    ignore_changes = [secret_string] # created once; a new salt would change every hash
  }
}

# ---------------- DynamoDB: run history + watermark of every job ----------------
resource "aws_dynamodb_table" "control" {
  name         = "${local.prefix}-pipeline-control"
  billing_mode = "PAY_PER_REQUEST" # no cost while idle
  hash_key     = "job_name"
  range_key    = "run_id"

  attribute {
    name = "job_name"
    type = "S"
  }

  attribute {
    name = "run_id"
    type = "S"
  }

  point_in_time_recovery {
    enabled = true
  }
}

output "v2_bucket" {
  value = aws_s3_bucket.v2.bucket
}
