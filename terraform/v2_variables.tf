# ======================= v2: on/off switches (set them in terraform.tfvars) =======================

variable "enable_ecs" {
  description = "Run the API container on ECS Fargate. Switch on only AFTER the image was pushed to ECR"
  type        = bool
  default     = false
}

variable "enable_eks" {
  description = "Create the EKS cluster for the Kubernetes demo. Costs money every hour: switch off directly after the demo"
  type        = bool
  default     = false
}

variable "enable_emr" {
  description = "Optional: EMR Serverless job for the customer marts (run sql/redshift/v2/04_customer_marts.sql first)"
  type        = bool
  default     = false
}

variable "enable_dms" {
  description = "Source database (RDS) + DMS with CDC. Needs enable_bigdata = true. Costs money every hour: switch off after the demo"
  type        = bool
  default     = false

  validation {
    condition     = !var.enable_dms || var.enable_bigdata
    error_message = "enable_dms needs enable_bigdata = true (EventBridge starts the pipeline)."
  }
}

variable "enable_bigdata" {
  description = "Extras: Data Firehose, EventBridge automatic start, CloudWatch dashboard. Switch on after the basic pipeline works"
  type        = bool
  default     = false
}

variable "enable_quicksight" {
  description = "Lets the shared QuickSight role read the gold layer of my bucket (dashboard/quicksight_deploy.py)"
  type        = bool
  default     = false
}
