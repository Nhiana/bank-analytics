# ======================= Glue role (created in the Console -> imported) =======================
resource "aws_iam_role" "glue" {
  name = "${var.owner}-bank-glue-role"

  # Trusted entity = AWS service Glue (Glue runs inside AWS)
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })

  lifecycle {
    ignore_changes = [description] # keep the Console's default description
  }
}

# AWS managed policy: Glue basics (logs, catalog, aws-glue-* buckets)
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# Least privilege: Glue may only read/write OUR bucket
resource "aws_iam_role_policy" "glue_bucket" {
  name = "${var.owner}-bank-bucket-access"
  role = aws_iam_role.glue.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${aws_s3_bucket.lake.arn}/*"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = aws_s3_bucket.lake.arn
      }
    ]
  })
}

# ============== GitHub Actions deploy role (created in the Console -> imported) ==============
# The GitHub OIDC provider is SHARED by the whole training account:
# we only read it (data source), Terraform never changes or deletes it.
data "aws_iam_openid_connect_provider" "github" {
  url = "https://token.actions.githubusercontent.com"
}

resource "aws_iam_role" "github_deploy" {
  name = "${var.owner}-github-glue-deploy"

  # Trusted entity = web identity: only our repo + master branch may use this role
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = data.aws_iam_openid_connect_provider.github.arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = { "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com" }
        StringLike   = { "token.actions.githubusercontent.com:sub" = var.github_oidc_subject }
      }
    }]
  })

  lifecycle {
    ignore_changes = [description]
  }
}

# CD may only upload Glue scripts into glue-scripts/ of our bucket
resource "aws_iam_role_policy" "github_deploy" {
  name = "${var.owner}-deploy-glue-scripts"
  role = aws_iam_role.github_deploy.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = "s3:PutObject"
        Resource = "${aws_s3_bucket.lake.arn}/glue-scripts/*"
      },
      {
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = aws_s3_bucket.lake.arn
        Condition = { StringLike = { "s3:prefix" = ["glue-scripts/", "glue-scripts/*"] } }
      }
    ]
  })
}
