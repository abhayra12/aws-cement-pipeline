# S3 Data Lake Configuration

locals {
  s3_buckets = {
    raw        = "${var.s3_bucket_prefix}-raw-zone-${data.aws_caller_identity.current.account_id}"
    staging    = "${var.s3_bucket_prefix}-staging-zone-${data.aws_caller_identity.current.account_id}"
    curated    = "${var.s3_bucket_prefix}-curated-zone-${data.aws_caller_identity.current.account_id}"
    quarantine = "${var.s3_bucket_prefix}-quarantine-zone-${data.aws_caller_identity.current.account_id}"
    scripts    = "${var.s3_bucket_prefix}-scripts-${data.aws_caller_identity.current.account_id}"
  }
}

data "aws_caller_identity" "current" {}

#------------------------------------------------------------------------------
# Raw Zone Bucket
#------------------------------------------------------------------------------
resource "aws_s3_bucket" "raw" {
  bucket        = local.s3_buckets.raw
  force_destroy = var.environment != "prod"

  tags = {
    Name = "Raw Zone"
    Zone = "raw"
  }
}

resource "aws_s3_bucket_versioning" "raw" {
  count  = var.enable_s3_versioning ? 1 : 0
  bucket = aws_s3_bucket.raw.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id

  rule {
    id     = "transition-to-ia"
    status = "Enabled"

    transition {
      days          = var.s3_lifecycle_days
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = var.s3_lifecycle_days * 3
      storage_class = "GLACIER"
    }

    expiration {
      days = 365
    }
  }
}

resource "aws_s3_bucket_notification" "raw" {
  bucket = aws_s3_bucket.raw.id

  lambda_function {
    lambda_function_arn = aws_lambda_function.pipeline_trigger.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "sensor_readings/"
  }

  depends_on = [aws_lambda_permission.s3_invoke]
}

#------------------------------------------------------------------------------
# Staging Zone Bucket
#------------------------------------------------------------------------------
resource "aws_s3_bucket" "staging" {
  bucket        = local.s3_buckets.staging
  force_destroy = var.environment != "prod"

  tags = {
    Name = "Staging Zone"
    Zone = "staging"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "staging" {
  bucket = aws_s3_bucket.staging.id

  rule {
    id     = "cleanup-staging"
    status = "Enabled"

    expiration {
      days = 30
    }
  }
}

#------------------------------------------------------------------------------
# Curated Zone Bucket
#------------------------------------------------------------------------------
resource "aws_s3_bucket" "curated" {
  bucket        = local.s3_buckets.curated
  force_destroy = var.environment != "prod"

  tags = {
    Name = "Curated Zone"
    Zone = "curated"
  }
}

resource "aws_s3_bucket_versioning" "curated" {
  count  = var.enable_s3_versioning ? 1 : 0
  bucket = aws_s3_bucket.curated.id

  versioning_configuration {
    status = "Enabled"
  }
}

#------------------------------------------------------------------------------
# Quarantine Zone Bucket
#------------------------------------------------------------------------------
resource "aws_s3_bucket" "quarantine" {
  bucket        = local.s3_buckets.quarantine
  force_destroy = var.environment != "prod"

  tags = {
    Name = "Quarantine Zone"
    Zone = "quarantine"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "quarantine" {
  bucket = aws_s3_bucket.quarantine.id

  rule {
    id     = "cleanup-quarantine"
    status = "Enabled"

    expiration {
      days = 90
    }
  }
}

#------------------------------------------------------------------------------
# Scripts Bucket
#------------------------------------------------------------------------------
resource "aws_s3_bucket" "scripts" {
  bucket        = local.s3_buckets.scripts
  force_destroy = var.environment != "prod"

  tags = {
    Name = "Scripts"
    Zone = "scripts"
  }
}

# Upload Glue scripts
resource "aws_s3_object" "glue_scripts" {
  for_each = fileset("${path.module}/../glue_scripts", "*.py")

  bucket = aws_s3_bucket.scripts.id
  key    = "glue/${each.value}"
  source = "${path.module}/../glue_scripts/${each.value}"
  etag   = filemd5("${path.module}/../glue_scripts/${each.value}")
}

#------------------------------------------------------------------------------
# Block Public Access
#------------------------------------------------------------------------------
resource "aws_s3_bucket_public_access_block" "all_buckets" {
  for_each = {
    raw        = aws_s3_bucket.raw.id
    staging    = aws_s3_bucket.staging.id
    curated    = aws_s3_bucket.curated.id
    quarantine = aws_s3_bucket.quarantine.id
    scripts    = aws_s3_bucket.scripts.id
  }

  bucket = each.value

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

#------------------------------------------------------------------------------
# Server-Side Encryption
#------------------------------------------------------------------------------
resource "aws_s3_bucket_server_side_encryption_configuration" "all_buckets" {
  for_each = {
    raw        = aws_s3_bucket.raw.id
    staging    = aws_s3_bucket.staging.id
    curated    = aws_s3_bucket.curated.id
    quarantine = aws_s3_bucket.quarantine.id
    scripts    = aws_s3_bucket.scripts.id
  }

  bucket = each.value

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}
