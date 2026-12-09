output "raw_bucket" {
  value       = aws_s3_bucket.raw.bucket
  description = "Upload newline-delimited JSON events under raw/events/."
}

output "aws_region" {
  value       = var.aws_region
  description = "Set AWS_DEFAULT_REGION to this region before using the AWS CLI."
}

output "curated_bucket" {
  value       = aws_s3_bucket.curated.bucket
  description = "Iceberg table warehouse and metadata."
}

output "quarantine_bucket" {
  value       = aws_s3_bucket.quarantine.bucket
  description = "Invalid or conflicting source events."
}

output "glue_job_name" {
  value = aws_glue_job.lakehouse.name
}

output "glue_database" {
  value = aws_glue_catalog_database.lake.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.lakehouse.name
}

output "query_results_bucket" {
  value = aws_s3_bucket.athena_results.bucket
}

output "quarantine_crawler_name" {
  value = aws_glue_crawler.quarantine.name
}
