# ---------------- Data lake bucket (created earlier with the AWS CLI -> imported) ----------------
resource "aws_s3_bucket" "lake" {
  bucket = var.bucket_name
}

# Encrypt every object at rest (AES-256)
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# The bucket must never be public (it holds PII in bronze)
resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
