output "lake_bucket" {
  description = "S3 lake bucket name."
  value       = aws_s3_bucket.lake.id
}

output "gdelt_ingest_arn" {
  description = "ARN of the GDELT ingest Lambda."
  value       = aws_lambda_function.gdelt_ingest.arn
}

output "rss_ingest_arn" {
  description = "ARN of the RSS ingest Lambda."
  value       = aws_lambda_function.rss_ingest.arn
}
