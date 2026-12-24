# ======================= v2: source database + DMS (enable_dms = true) =======================
# RDS PostgreSQL -> DMS (full load, then CDC = every change) -> S3 landing/ -> Lambda -> S3 bronze/ -> pipeline starts
# Costs money every hour (database + replication instance): switch off after the demo.

locals {
  dms_count = var.enable_dms ? 1 : 0
}

# ---------------- Password: created once, stored in Secrets Manager ----------------
data "aws_secretsmanager_random_password" "source_db" {
  count               = local.dms_count
  password_length     = 30
  exclude_punctuation = true
}

resource "aws_secretsmanager_secret" "source_db" {
  count                   = local.dms_count
  name                    = "${local.prefix}-source-db"
  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "source_db" {
  count         = local.dms_count
  secret_id     = aws_secretsmanager_secret.source_db[0].id
  secret_string = data.aws_secretsmanager_random_password.source_db[0].random_password

  lifecycle {
    ignore_changes = [secret_string]
  }
}

# ---------------- Firewalls ----------------
resource "aws_security_group" "dms" {
  count       = local.dms_count
  name        = "${local.prefix}-v2-dms-sg"
  description = "DMS replication instance: no incoming traffic"
  vpc_id      = data.aws_vpc.default.id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "source_db" {
  count       = local.dms_count
  name        = "${local.prefix}-v2-source-db-sg"
  description = "PostgreSQL only from my laptop and from DMS"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description = "My laptop"
    from_port   = 5432
    to_port     = 5432
    protocol    = "tcp"
    cidr_blocks = [var.my_ip_cidr]
  }

  ingress {
    description     = "DMS"
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [aws_security_group.dms[0].id]
  }
}

# ---------------- RDS PostgreSQL: the bank's source system ----------------
resource "aws_db_parameter_group" "source_db" {
  count  = local.dms_count
  name   = "${local.prefix}-v2-postgres16"
  family = "postgres16"

  parameter { # PostgreSQL writes every change in a form DMS can read
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }
}

resource "aws_db_instance" "source_db" {
  count                  = local.dms_count
  identifier             = "${local.prefix}-source-db"
  engine                 = "postgres"
  engine_version         = "16"
  instance_class         = "db.t4g.micro"
  allocated_storage      = 20
  storage_type           = "gp3"
  storage_encrypted      = true
  kms_key_id             = aws_kms_key.v2.arn
  db_name                = "bank_source"
  username               = "bank_admin"
  password               = aws_secretsmanager_secret_version.source_db[0].secret_string
  parameter_group_name   = aws_db_parameter_group.source_db[0].name
  vpc_security_group_ids = [aws_security_group.source_db[0].id]
  publicly_accessible    = true # my laptop fills the table; the firewall lets only my IP in
  skip_final_snapshot    = true
  apply_immediately      = true
}

# ---------------- DMS ----------------
resource "aws_iam_role" "dms_s3" {
  count = local.dms_count
  name  = "${local.prefix}-v2-dms-s3-role"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "dms.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy" "dms_s3" {
  count = local.dms_count
  name  = "${local.prefix}-v2-dms-s3-access"
  role  = aws_iam_role.dms_s3[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:PutObject", "s3:DeleteObject", "s3:PutObjectTagging"], Resource = "${aws_s3_bucket.v2.arn}/landing/dms/*" },
      { Effect = "Allow", Action = ["s3:ListBucket", "s3:GetBucketLocation"], Resource = aws_s3_bucket.v2.arn },
      { Effect = "Allow", Action = ["kms:Encrypt", "kms:Decrypt", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:DescribeKey"], Resource = aws_kms_key.v2.arn }
    ]
  })
}

# Needs the role "dms-vpc-role". That name is fixed by AWS and shared by the whole account,
# so it is NOT managed here: terraform destroy must never delete it for the others.
resource "aws_dms_replication_subnet_group" "main" {
  count                                = local.dms_count
  replication_subnet_group_id          = "${local.prefix}-v2-dms-subnets"
  replication_subnet_group_description = "Default VPC subnets for ${local.prefix}"
  subnet_ids                           = data.aws_subnets.default.ids
}

resource "aws_dms_replication_instance" "main" {
  count                       = local.dms_count
  replication_instance_id     = "${local.prefix}-dms"
  replication_instance_class  = "dms.t3.small"
  allocated_storage           = 20
  kms_key_arn                 = aws_kms_key.v2.arn
  publicly_accessible         = true # way out to S3 without a NAT gateway; the firewall lets nothing in
  replication_subnet_group_id = aws_dms_replication_subnet_group.main[0].id
  vpc_security_group_ids      = [aws_security_group.dms[0].id]
  apply_immediately           = true
}

resource "aws_dms_endpoint" "source" {
  count         = local.dms_count
  endpoint_id   = "${local.prefix}-source-postgres"
  endpoint_type = "source"
  engine_name   = "postgres"
  server_name   = aws_db_instance.source_db[0].address
  port          = 5432
  database_name = aws_db_instance.source_db[0].db_name
  username      = aws_db_instance.source_db[0].username
  password      = aws_secretsmanager_secret_version.source_db[0].secret_string
  ssl_mode      = "require"
}

resource "aws_dms_s3_endpoint" "target" {
  count                             = local.dms_count
  endpoint_id                       = "${local.prefix}-target-landing"
  endpoint_type                     = "target"
  bucket_name                       = aws_s3_bucket.v2.bucket
  bucket_folder                     = "landing/dms"
  service_access_role_arn           = aws_iam_role.dms_s3[0].arn
  data_format                       = "csv"
  csv_delimiter                     = ";"
  add_column_name                   = true # header line
  include_op_for_full_load          = true # operation column also in the full load
  cdc_max_batch_interval            = 60   # a file with the changes at most every 60 seconds
  encryption_mode                   = "SSE_KMS"
  server_side_encryption_kms_key_id = aws_kms_key.v2.arn
  depends_on                        = [aws_iam_role_policy.dms_s3]
}

# Started by hand in the console, after the table was filled (guide, Step 17c)
resource "aws_dms_replication_task" "customers" {
  count                    = local.dms_count
  replication_task_id      = "${local.prefix}-customers"
  migration_type           = "full-load-and-cdc"
  replication_instance_arn = aws_dms_replication_instance.main[0].replication_instance_arn
  source_endpoint_arn      = aws_dms_endpoint.source[0].endpoint_arn
  target_endpoint_arn      = aws_dms_s3_endpoint.target[0].endpoint_arn

  table_mappings = jsonencode({
    rules = [{
      "rule-type"      = "selection"
      "rule-id"        = "1"
      "rule-name"      = "customers"
      "object-locator" = { "schema-name" = "core_banking", "table-name" = "client" }
      "rule-action"    = "include"
    }]
  })

  replication_task_settings = jsonencode({
    FullLoadSettings = { TargetTablePrepMode = "DO_NOTHING" }
  })

  lifecycle {
    ignore_changes = [replication_task_settings] # AWS adds many defaults
  }
}

# ---------------- Lambda: landing -> bronze ----------------
data "archive_file" "dms_to_bronze" {
  type        = "zip"
  source_file = "${path.module}/../lambda/v2_dms_to_bronze.py"
  output_path = "${path.module}/build/v2_dms_to_bronze.zip"
}

resource "aws_iam_role" "dms_to_bronze" {
  count = local.dms_count
  name  = "${local.prefix}-v2-dms-to-bronze-role"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "lambda.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_cloudwatch_log_group" "dms_to_bronze" {
  count             = local.dms_count
  name              = "/aws/lambda/${local.prefix}-v2-dms-to-bronze"
  retention_in_days = 7
}

resource "aws_iam_role_policy" "dms_to_bronze" {
  count = local.dms_count
  name  = "${local.prefix}-v2-dms-to-bronze-access"
  role  = aws_iam_role.dms_to_bronze[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:GetObject"], Resource = "${aws_s3_bucket.v2.arn}/landing/dms/*" },
      { Effect = "Allow", Action = ["s3:PutObject"], Resource = ["${aws_s3_bucket.v2.arn}/bronze/client/*", "${aws_s3_bucket.v2.arn}/bronze/_ready/*"] },
      { Effect = "Allow", Action = ["kms:Decrypt", "kms:GenerateDataKey"], Resource = aws_kms_key.v2.arn },
      { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.dms_to_bronze[0].arn}:*" }
    ]
  })
}

resource "aws_lambda_function" "dms_to_bronze" {
  count            = local.dms_count
  function_name    = "${local.prefix}-v2-dms-to-bronze"
  description      = "DMS files (full load and changes) -> bronze layout"
  role             = aws_iam_role.dms_to_bronze[0].arn
  runtime          = "python3.12"
  handler          = "v2_dms_to_bronze.handler"
  filename         = data.archive_file.dms_to_bronze.output_path
  source_code_hash = data.archive_file.dms_to_bronze.output_base64sha256
  timeout          = 60
  memory_size      = 256
  depends_on       = [aws_cloudwatch_log_group.dms_to_bronze]
}

resource "aws_cloudwatch_event_rule" "dms_file" {
  count       = local.dms_count
  name        = "${local.prefix}-v2-dms-file"
  description = "DMS wrote a file into the landing zone"
  event_pattern = jsonencode({
    source      = ["aws.s3"]
    detail-type = ["Object Created"]
    detail = {
      bucket = { name = [aws_s3_bucket.v2.bucket] }
      object = { key = [{ prefix = "landing/dms/core_banking/client/" }] }
    }
  })
}

resource "aws_cloudwatch_event_target" "dms_file" {
  count = local.dms_count
  rule  = aws_cloudwatch_event_rule.dms_file[0].name
  arn   = aws_lambda_function.dms_to_bronze[0].arn
}

resource "aws_lambda_permission" "dms_file" {
  count         = local.dms_count
  statement_id  = "AllowEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.dms_to_bronze[0].function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.dms_file[0].arn
}

output "source_db_host" {
  value = var.enable_dms ? aws_db_instance.source_db[0].address : "disabled"
}
