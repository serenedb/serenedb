output "webhook_endpoint" {
  value     = aws_lambda_function_url.github.function_url
  sensitive = true
}

output "store_bucket" {
  value     = aws_s3_bucket.store.bucket
  sensitive = true
}

output "github_store_role_arn" {
  value     = aws_iam_role.github_store.arn
  sensitive = true
}
