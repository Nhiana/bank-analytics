# Terraform + AWS provider settings
terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.80, < 7.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = ">= 2.4"
    }
  }
}

provider "aws" {
  region = var.region

  # Every resource Terraform creates or manages gets these tags automatically
  default_tags {
    tags = {
      Owner     = var.owner
      Project   = var.project
      ManagedBy = "terraform"
    }
  }
}

# Who am I? (gives us the AWS account id without hard-coding it)
data "aws_caller_identity" "current" {}
