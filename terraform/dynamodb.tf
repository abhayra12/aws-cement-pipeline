# DynamoDB Tables

#------------------------------------------------------------------------------
# Circuit Breaker State Table
#------------------------------------------------------------------------------
resource "aws_dynamodb_table" "circuit_breaker" {
  name         = "${var.project_name}-circuit-breaker"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "job_name"

  attribute {
    name = "job_name"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  tags = {
    Name = "Circuit Breaker State"
  }
}

#------------------------------------------------------------------------------
# Job Tracker Table
#------------------------------------------------------------------------------
resource "aws_dynamodb_table" "job_tracker" {
  name         = "${var.project_name}-job-tracker"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "job_run_id"
  range_key    = "timestamp"

  attribute {
    name = "job_run_id"
    type = "S"
  }

  attribute {
    name = "timestamp"
    type = "S"
  }

  attribute {
    name = "job_name"
    type = "S"
  }

  attribute {
    name = "status"
    type = "S"
  }

  global_secondary_index {
    name            = "job-name-index"
    hash_key        = "job_name"
    range_key       = "timestamp"
    projection_type = "ALL"
  }

  global_secondary_index {
    name            = "status-index"
    hash_key        = "status"
    range_key       = "timestamp"
    projection_type = "KEYS_ONLY"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  tags = {
    Name = "Job Tracker"
  }
}

#------------------------------------------------------------------------------
# Pipeline Metrics Table
#------------------------------------------------------------------------------
resource "aws_dynamodb_table" "pipeline_metrics" {
  name         = "${var.project_name}-pipeline-metrics"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "metric_type"
  range_key    = "timestamp"

  attribute {
    name = "metric_type"
    type = "S"
  }

  attribute {
    name = "timestamp"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  tags = {
    Name = "Pipeline Metrics"
  }
}
