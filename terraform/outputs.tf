output "silver_database" { value = aws_glue_catalog_database.silver.name }
output "silver_crawler" { value = aws_glue_crawler.silver.name }
output "athena_workgroup" { value = aws_athena_workgroup.main.name }
output "glue_role_arn" { value = aws_iam_role.glue.arn }
