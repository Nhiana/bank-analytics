variable "region" {
  description = "AWS region"
  type        = string
  default     = "eu-west-2"
}

variable "owner" {
  description = "Owner name, used as prefix for every resource (shared training account)"
  type        = string
  default     = "priyanka"
}

variable "project" {
  type    = string
  default = "bank-analytics"
}

variable "bucket_name" {
  description = "Data lake bucket (bronze / silver / gold / scripts / state)"
  type        = string
  default     = "bank-analytics-priyanka"
}

variable "github_oidc_subject" {
  description = "Exact 'sub' claim GitHub Actions sends (found with the debug step): owner@id/repo@id + branch"
  type        = string
  default     = "repo:Nhiana@147710171/bank-analytics@1500786392:ref:refs/heads/master"
}

# One naming prefix for every resource: priyanka-bank-...
locals {
  prefix = "${var.owner}-bank"
}

variable "my_ip_cidr" {
  description = "My laptop's public IP + /32 (only this IP may connect to Redshift). Set in terraform.tfvars, not in Git."
  type        = string
}

variable "enable_streaming" {
  description = "Kinesis costs money every hour: set false to remove the stream overnight"
  type        = bool
  default     = true
}

variable "alert_email" {
  description = "Email address for alerts (set in terraform.tfvars, not in Git)"
  type        = string
}
