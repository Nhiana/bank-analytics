output "silver_database" { value = aws_glue_catalog_database.silver.name }
output "silver_crawler" { value = aws_glue_crawler.silver.name }
output "athena_workgroup" { value = aws_athena_workgroup.main.name }
output "glue_role_arn" { value = aws_iam_role.glue.arn }
output "gold_job" { value = aws_glue_job.gold.name }
output "gold_database" { value = aws_glue_catalog_database.gold.name }
output "gold_crawler" { value = aws_glue_crawler.gold.name }
