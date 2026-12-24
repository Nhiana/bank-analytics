# ======================= v2: API container on ECS Fargate =======================
# Docker image -> ECR (image store) -> ECS Fargate (runs it, no servers to manage)

locals {
  api_name = "${local.prefix}-api"
  api_environment = {
    AWS_DEFAULT_REGION = var.region
    REDSHIFT_WORKGROUP = aws_redshiftserverless_workgroup.main.workgroup_name
    REDSHIFT_DB        = aws_redshiftserverless_namespace.main.db_name
    ALERTS_TABLE       = aws_dynamodb_table.alerts.name
    CONTROL_TABLE      = aws_dynamodb_table.control.name
  }
}

resource "aws_ecr_repository" "api" {
  name         = local.api_name
  force_delete = true

  image_scanning_configuration {
    scan_on_push = true # AWS looks for known vulnerabilities in the image
  }
}

# ---------------- Role of the application: used by the ECS task AND by the EKS pod ----------------
resource "aws_iam_role" "api" {
  name = "${local.prefix}-v2-api-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole" },
      { Effect = "Allow", Principal = { Service = "pods.eks.amazonaws.com" }, Action = ["sts:AssumeRole", "sts:TagSession"] }
    ]
  })
}

# Read only: run queries in Redshift (tables are granted in SQL) and read two DynamoDB tables
resource "aws_iam_role_policy" "api" {
  name = "${local.prefix}-v2-api-access"
  role = aws_iam_role.api.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["redshift-data:ExecuteStatement", "redshift-serverless:GetCredentials"]
        Resource = aws_redshiftserverless_workgroup.main.arn
      },
      {
        Effect    = "Allow"
        Action    = ["redshift-data:DescribeStatement", "redshift-data:GetStatementResult"]
        Resource  = "*"
        Condition = { StringEquals = { "redshift-data:statement-owner-iam-userid" = "$${aws:userid}" } } # only its own queries
      },
      {
        Effect   = "Allow"
        Action   = ["dynamodb:Query"]
        Resource = [aws_dynamodb_table.alerts.arn, "${aws_dynamodb_table.alerts.arn}/index/by_rule", aws_dynamodb_table.control.arn]
      },
      { Effect = "Allow", Action = ["kms:Decrypt"], Resource = aws_kms_key.v2.arn }
    ]
  })
}

# ---------------- Role of ECS itself: pull the image, write the logs ----------------
resource "aws_iam_role" "ecs_execution" {
  name = "${local.prefix}-v2-ecs-execution-role"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy_attachment" "ecs_execution" {
  role       = aws_iam_role.ecs_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# ---------------- Cluster, task, service ----------------
resource "aws_cloudwatch_log_group" "api" {
  name              = "/ecs/${local.api_name}"
  retention_in_days = 7
}

resource "aws_security_group" "api" {
  name        = "${local.prefix}-v2-api-sg"
  description = "API access only from the project owner IP"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description = "API from my laptop"
    from_port   = 5000
    to_port     = 5000
    protocol    = "tcp"
    cidr_blocks = [var.my_ip_cidr]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_ecs_cluster" "main" {
  name = "${local.prefix}-ecs"
}

resource "aws_ecs_task_definition" "api" {
  family                   = local.api_name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 256
  memory                   = 512
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.api.arn

  container_definitions = jsonencode([{
    name         = "api"
    image        = "${aws_ecr_repository.api.repository_url}:v2"
    essential    = true
    portMappings = [{ containerPort = 5000, protocol = "tcp" }]
    environment  = [for k, v in local.api_environment : { name = k, value = v }]
    healthCheck = {
      command     = ["CMD", "python", "-c", "import urllib.request as u; u.urlopen('http://127.0.0.1:5000/health', timeout=3)"]
      interval    = 30
      timeout     = 5
      retries     = 3
      startPeriod = 20
    }
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.api.name
        "awslogs-region"        = var.region
        "awslogs-stream-prefix" = "api"
      }
    }
  }])
}

resource "aws_ecs_service" "api" {
  name            = local.api_name
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.api.arn
  desired_count   = var.enable_ecs ? 1 : 0
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = data.aws_subnets.default.ids
    security_groups  = [aws_security_group.api.id]
    assign_public_ip = true # needed to pull the image and to open the API; protected by the security group
  }

  deployment_circuit_breaker {
    enable   = true # a broken image is not restarted forever
    rollback = false
  }
}

output "ecr_repository" {
  value = aws_ecr_repository.api.repository_url
}
