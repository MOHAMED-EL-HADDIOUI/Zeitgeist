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

# --- Lambda ingesters ----------------------------------------------------------
#
# Package is built in CI (see Makefile) - `file(...)` would fail here because
# the zip does not exist yet, so we reference it via filename only and let
# plan/apply resolve it once the artifact exists.

resource "aws_lambda_function" "gdelt_ingest" {
  function_name = "${var.name_prefix}-gdelt-ingest"
  role          = aws_iam_role.ingest.arn
  runtime       = "python3.12"
  handler       = "functions.gdelt_ingest.handler"
  timeout       = 300
  memory_size   = 512

  filename         = var.ingest_package_path
  source_code_hash = fileexists(var.ingest_package_path) ? filebase64sha256(var.ingest_package_path) : "placeholder"

  environment {
    variables = {
      ZEITGEIST_LAKE_BACKEND = "s3"
      ZEITGEIST_S3_BUCKET    = aws_s3_bucket.lake.id
      ZEITGEIST_DATA_DIR     = "/tmp"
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

  environment {
    variables = {
      ZEITGEIST_LAKE_BACKEND = "s3"
      ZEITGEIST_S3_BUCKET    = aws_s3_bucket.lake.id
      ZEITGEIST_DATA_DIR     = "/tmp"
    }
  }
}

# --- EventBridge Scheduler -----------------------------------------------------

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

  target {
    arn      = aws_lambda_function.gdelt_ingest.arn
    role_arn = aws_iam_role.scheduler.arn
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
  }
}
