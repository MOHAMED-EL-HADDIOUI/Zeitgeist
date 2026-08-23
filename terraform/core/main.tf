# Core infrastructure skeleton: S3 lake, IAM, Lambda ingesters, EventBridge
# Scheduler. Written and validated locally - NOT applied (no credentials).
#
# The Lambda functions are thin handlers over the `zeitgeist` package; the
# deployment package is assembled in CI (pip install --target into a zip), so
# `ingest_package_path` points at a CI artifact and is absent during validate.

locals {
  lake_bucket = "${var.name_prefix}-lake-${data.aws_caller_identity.current.account_id}"
}

data "aws_caller_identity" "current" {}

# --- S3 data lake -------------------------------------------------------------

resource "aws_s3_bucket" "lake" {
  bucket = local.lake_bucket
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket = aws_s3_bucket.lake.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  # Old versions pile up on every rewrite; keep them cheap.
  rule {
    id     = "expire-old-versions"
    status = "Enabled"

    noncurrent_version_expiration {
      noncurrent_days = 30
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  # Bronze grows one small parquet per source per 15-min grid tick; tier aged
  # partitions down so storage cost stays flat against the budget constraint.
  rule {
    id     = "tier-bronze-to-ia"
    status = "Enabled"

    filter {
      prefix = "bronze/"
    }

    transition {
      days          = 90
      storage_class = "STANDARD_IA"
    }
  }
}

# --- IAM for the ingest Lambdas -----------------------------------------------

data "aws_iam_policy_document" "lambda_assume_role" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "ingest" {
  name               = "${var.name_prefix}-ingest-lambda"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume_role.json
}

data "aws_iam_policy_document" "ingest" {
  statement {
    sid = "LakeWrite"
    actions = [
      "s3:PutObject",
      "s3:GetObject",
      "s3:ListBucket",
      "s3:DeleteObject",
    ]
    resources = [
      aws_s3_bucket.lake.arn,
      "${aws_s3_bucket.lake.arn}/*",
    ]
  }

  statement {
    sid = "LambdaLogging"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "ingest" {
  name   = "${var.name_prefix}-ingest-lake"
  role   = aws_iam_role.ingest.id
  policy = data.aws_iam_policy_document.ingest.json
}

# --- Encryption for Lambda environment variables --------------------------------

resource "aws_kms_key" "lambda_environment" {
  description             = "Encrypts ${var.name_prefix} Lambda environment variables"
  deletion_window_in_days = 30
  enable_key_rotation     = true
}

resource "aws_kms_alias" "lambda_environment" {
  name          = "alias/${var.name_prefix}-lambda-environment"
  target_key_id = aws_kms_key.lambda_environment.key_id
}

# --- Lambda ingesters ----------------------------------------------------------
#
# Package is built in CI (see Makefile) - `filename` references the artifact
# path, so plan/apply fail naturally if it is absent; the lifecycle
# precondition below turns that failure into an actionable message.
# source_code_hash drives redeploy detection and is only computed when the
# package exists.

resource "aws_lambda_function" "gdelt_ingest" {
  function_name = "${var.name_prefix}-gdelt-ingest"
  role          = aws_iam_role.ingest.arn
  runtime       = "python3.12"
  handler       = "functions.gdelt_ingest.handler"
  timeout       = 300
  memory_size   = 512

  filename         = var.ingest_package_path
  source_code_hash = fileexists(var.ingest_package_path) ? filebase64sha256(var.ingest_package_path) : "placeholder"
  kms_key_arn      = aws_kms_key.lambda_environment.arn

  tracing_config {
    mode = "Active"
  }

  environment {
    variables = {
      ZEITGEIST_LAKE_BACKEND = "s3"
      ZEITGEIST_S3_BUCKET    = aws_s3_bucket.lake.id
      ZEITGEIST_DATA_DIR     = "/tmp"
    }
  }

  lifecycle {
    precondition {
      condition     = fileexists(var.ingest_package_path)
      error_message = "Lambda deployment package not found at '${var.ingest_package_path}'. Build it first with `make lambda-package`."
    }
  }
}

resource "aws_lambda_function" "rss_ingest" {
  function_name = "${var.name_prefix}-rss-ingest"
  role          = aws_iam_role.ingest.arn
  runtime       = "python3.12"
  handler       = "functions.rss_ingest.handler"
  timeout       = 300
  memory_size   = 512

  filename         = var.ingest_package_path
  source_code_hash = fileexists(var.ingest_package_path) ? filebase64sha256(var.ingest_package_path) : "placeholder"
  kms_key_arn      = aws_kms_key.lambda_environment.arn

  tracing_config {
    mode = "Active"
  }

  environment {
    variables = {
      ZEITGEIST_LAKE_BACKEND = "s3"
      ZEITGEIST_S3_BUCKET    = aws_s3_bucket.lake.id
      ZEITGEIST_DATA_DIR     = "/tmp"
    }
  }

  lifecycle {
    precondition {
      condition     = fileexists(var.ingest_package_path)
      error_message = "Lambda deployment package not found at '${var.ingest_package_path}'. Build it first with `make lambda-package`."
    }
  }
}

# --- EventBridge Scheduler -----------------------------------------------------

# Dead-letter queue for ingest invocations the scheduler gives up on: without
# it, a failed grid tick after retries vanishes silently (the checkpoint
# catches up on the next success, but the gap should be observable).
resource "aws_sqs_queue" "scheduler_dlq" {
  name                              = "${var.name_prefix}-scheduler-dlq"
  message_retention_seconds         = 1209600 # 14 days
  sqs_managed_sse_enabled           = true
}

data "aws_iam_policy_document" "scheduler_assume_role" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "scheduler_invoke" {
  statement {
    actions = ["lambda:InvokeFunction"]
    resources = [
      aws_lambda_function.gdelt_ingest.arn,
      aws_lambda_function.rss_ingest.arn,
    ]
  }

  statement {
    sid       = "DlqWrite"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.scheduler_dlq.arn]
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "${var.name_prefix}-ingest-scheduler"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume_role.json
}

resource "aws_iam_role_policy" "scheduler_invoke" {
  name   = "${var.name_prefix}-scheduler-invoke"
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler_invoke.json
}

resource "aws_scheduler_schedule" "gdelt_ingest" {
  name                = "${var.name_prefix}-gdelt-ingest"
  schedule_expression = format("rate(%d minutes)", var.gdelt_schedule_minutes)
  state               = "ENABLED"

  flexible_time_window {
    mode = "OFF"
  }

  # Scheduler does not retry failed invocations by default; without this a
  # transient Lambda failure silently drops that grid tick (the checkpoint
  # catches up on the next success, but retries shrink the gap). Ticks that
  # exhaust retries land in the DLQ instead of vanishing.
  target {
    arn      = aws_lambda_function.gdelt_ingest.arn
    role_arn = aws_iam_role.scheduler.arn

    retry_policy {
      maximum_retry_attempts       = 2
      maximum_event_age_in_seconds = 3600
    }

    dead_letter_config {
      arn = aws_sqs_queue.scheduler_dlq.arn
    }
  }
}

resource "aws_scheduler_schedule" "rss_ingest" {
  name                = "${var.name_prefix}-rss-ingest"
  schedule_expression = format("rate(%d minutes)", var.rss_schedule_minutes)
  state               = "ENABLED"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.rss_ingest.arn
    role_arn = aws_iam_role.scheduler.arn

    retry_policy {
      maximum_retry_attempts       = 2
      maximum_event_age_in_seconds = 3600
    }

    dead_letter_config {
      arn = aws_sqs_queue.scheduler_dlq.arn
    }
  }
}
