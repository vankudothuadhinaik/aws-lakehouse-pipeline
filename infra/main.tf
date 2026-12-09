terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.75.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

locals {
  bucket_prefix = "${var.project_name}-${data.aws_caller_identity.current.account_id}-${var.aws_region}"
  tags = {
    Project   = var.project_name
    ManagedBy = "Terraform"
  }
}

resource "aws_s3_bucket" "raw" {
  bucket = "${local.bucket_prefix}-raw"
  tags   = local.tags
}

resource "aws_s3_bucket" "curated" {
  bucket = "${local.bucket_prefix}-curated"
  tags   = local.tags
}

resource "aws_s3_bucket" "quarantine" {
  bucket = "${local.bucket_prefix}-quarantine"
  tags   = local.tags
}

resource "aws_s3_bucket" "athena_results" {
  bucket = "${local.bucket_prefix}-queries"
  tags   = local.tags
}

resource "aws_s3_bucket_public_access_block" "all" {
  for_each                = { raw = aws_s3_bucket.raw.id, curated = aws_s3_bucket.curated.id, quarantine = aws_s3_bucket.quarantine.id, queries = aws_s3_bucket.athena_results.id }
  bucket                  = each.value
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "all" {
  for_each = { raw = aws_s3_bucket.raw.id, curated = aws_s3_bucket.curated.id, quarantine = aws_s3_bucket.quarantine.id, queries = aws_s3_bucket.athena_results.id }
  bucket   = each.value
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "query_results" {
  bucket = aws_s3_bucket.athena_results.id
  rule {
    id     = "expire-query-results"
    status = "Enabled"
    filter { prefix = "" }
    expiration { days = 30 }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "raw_temporary" {
  bucket = aws_s3_bucket.raw.id
  rule {
    id     = "expire-glue-temporary-files"
    status = "Enabled"
    filter { prefix = "temporary/" }
    expiration { days = 7 }
  }
  rule {
    id     = "expire-spark-ui-logs"
    status = "Enabled"
    filter { prefix = "spark-ui/" }
    expiration { days = 7 }
  }
}

resource "aws_s3_object" "glue_script" {
  bucket = aws_s3_bucket.raw.id
  key    = "scripts/glue_job.py"
  source = "${path.module}/../scripts/glue_job.py"
  etag   = filemd5("${path.module}/../scripts/glue_job.py")
}

data "aws_iam_policy_document" "glue_assume_role" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "${var.project_name}-glue"
  assume_role_policy = data.aws_iam_policy_document.glue_assume_role.json
  tags               = local.tags
}

data "aws_iam_policy_document" "glue_runtime" {
  statement {
    sid     = "ReadInputsAndCatalogScript"
    actions = ["s3:GetObject"]
    resources = [
      "${aws_s3_bucket.raw.arn}/raw/events/*",
      "${aws_s3_bucket.raw.arn}/scripts/glue_job.py",
      "${aws_s3_bucket.raw.arn}/temporary/*",
      "${aws_s3_bucket.raw.arn}/spark-ui/*",
      "${aws_s3_bucket.curated.arn}/*",
      "${aws_s3_bucket.quarantine.arn}/*",
    ]
  }

  statement {
    sid     = "WriteAndReplaceOutputs"
    actions = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:DeleteObject"]
    resources = [
      "${aws_s3_bucket.curated.arn}/*",
      "${aws_s3_bucket.quarantine.arn}/*",
      "${aws_s3_bucket.raw.arn}/temporary/*",
      "${aws_s3_bucket.raw.arn}/spark-ui/*",
    ]
  }

  statement {
    sid       = "ListPipelineBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.raw.arn, aws_s3_bucket.curated.arn, aws_s3_bucket.quarantine.arn]
  }

  statement {
    sid       = "WriteGlueLogs"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["arn:aws:logs:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:log-group:/aws-glue/*"]
  }

  statement {
    sid       = "UseProjectCatalog"
    actions   = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:GetPartition", "glue:GetPartitions", "glue:CreateTable", "glue:UpdateTable", "glue:CreatePartition", "glue:BatchCreatePartition", "glue:UpdatePartition", "glue:BatchGetPartition"]
    resources = ["arn:aws:glue:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:catalog", "arn:aws:glue:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:database/${aws_glue_catalog_database.lake.name}", "arn:aws:glue:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:table/${aws_glue_catalog_database.lake.name}/*"]
  }
}

resource "aws_iam_role_policy" "glue_runtime" {
  name   = "${var.project_name}-runtime"
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_runtime.json
}

resource "aws_glue_catalog_database" "lake" {
  name = "${replace(var.project_name, "-", "_")}_lake"
}

resource "aws_glue_job" "lakehouse" {
  name              = "${var.project_name}-full-rebuild"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = var.glue_version
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 30
  max_retries       = 0
  description       = "Rebuilds curated Iceberg tables from the raw JSON event prefix."

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.raw.bucket}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--RAW_S3_URI"                       = "s3://${aws_s3_bucket.raw.bucket}/raw/events/"
    "--QUARANTINE_S3_URI"                = "s3://${aws_s3_bucket.quarantine.bucket}/invalid/"
    "--CATALOG_DATABASE"                 = aws_glue_catalog_database.lake.name
    "--TempDir"                          = "s3://${aws_s3_bucket.raw.bucket}/temporary/"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-glue-datacatalog"          = "true"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.raw.bucket}/spark-ui/"
    "--datalake-formats"                 = "iceberg"
    "--conf"                             = "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.warehouse=s3://${aws_s3_bucket.curated.bucket}/lake/ --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO"
  }

  execution_property { max_concurrent_runs = 1 }
  tags       = local.tags
  depends_on = [aws_iam_role_policy.glue_runtime]
}

resource "aws_glue_crawler" "quarantine" {
  name          = "${var.project_name}-quarantine-crawler"
  database_name = aws_glue_catalog_database.lake.name
  role          = aws_iam_role.glue.arn
  s3_target { path = "s3://${aws_s3_bucket.quarantine.bucket}/invalid/" }
  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "DEPRECATE_IN_DATABASE"
  }
  tags = local.tags
}

resource "aws_athena_workgroup" "lakehouse" {
  name = "${var.project_name}-queries"
  configuration {
    enforce_workgroup_configuration = true
    result_configuration {
      output_location = "s3://${aws_s3_bucket.athena_results.bucket}/results/"
      encryption_configuration { encryption_option = "SSE_S3" }
    }
  }
  tags = local.tags
}
