# Remote state: Terraform's record of what it manages is stored in S3, not only on this laptop.
# use_lockfile = a lock file in S3 stops two "terraform apply" runs at the same time.
terraform {
  backend "s3" {
    bucket       = "bank-analytics-priyanka"
    key          = "tfstate/bank-analytics.tfstate"
    region       = "eu-west-2"
    encrypt      = true
    use_lockfile = true
  }
}
