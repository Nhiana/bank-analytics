# Resources that were first created in the AWS Console / CLI are IMPORTED:
# Terraform takes them under its control without re-creating them.
import {
  to = aws_s3_bucket.lake
  id = "bank-analytics-priyanka"
}
import {
  to = aws_s3_bucket_server_side_encryption_configuration.lake
  id = "bank-analytics-priyanka"
}
import {
  to = aws_s3_bucket_public_access_block.lake
  id = "bank-analytics-priyanka"
}
import {
  to = aws_iam_role.glue
  id = "priyanka-bank-glue-role"
}
import {
  to = aws_iam_role_policy_attachment.glue_service
  id = "priyanka-bank-glue-role/arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}
import {
  to = aws_iam_role_policy.glue_bucket
  id = "priyanka-bank-glue-role:priyanka-bank-bucket-access"
}
import {
  to = aws_iam_role.github_deploy
  id = "priyanka-github-glue-deploy"
}
import {
  to = aws_iam_role_policy.github_deploy
  id = "priyanka-github-glue-deploy:priyanka-deploy-glue-scripts"
}
import {
  to = aws_glue_job.silver
  id = "priyanka-silver-clean"
}
