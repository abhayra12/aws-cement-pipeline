# Lambda Functions

#------------------------------------------------------------------------------
# Lambda Layer for Common Dependencies
#------------------------------------------------------------------------------
data "archive_file" "lambda_layer" {
  type        = "zip"
  source_dir  = "${path.module}/../lambda_layer"
  output_path = "${path.module}/files/lambda_layer.zip"
}

resource "aws_lambda_layer_version" "common_layer" {
  filename            = data.archive_file.lambda_layer.output_path
  layer_name          = "${var.project_name}-common-layer"
  compatible_runtimes = ["python3.11", "python3.12"]
  source_code_hash    = data.archive_file.lambda_layer.output_base64sha256
  description         = "Common dependencies for cement plant pipeline"
}

#------------------------------------------------------------------------------
# Self-Healing Orchestrator Lambda
#------------------------------------------------------------------------------
data "archive_file" "self_healing_orchestrator" {
  type        = "zip"
  source_file = "${path.module}/../lambda_functions/self_healing_orchestrator.py"
  output_path = "${path.module}/files/self_healing_orchestrator.zip"
}

resource "aws_lambda_function" "self_healing_orchestrator" {
  filename         = data.archive_file.self_healing_orchestrator.output_path
  function_name    = "${var.project_name}-self-healing-orchestrator"
  role             = aws_iam_role.lambda_execution_role.arn
  handler          = "self_healing_orchestrator.lambda_handler"
  source_code_hash = data.archive_file.self_healing_orchestrator.output_base64sha256
  runtime          = "python3.11"
  timeout          = 300
  memory_size      = var.lambda_memory_size

  layers = [aws_lambda_layer_version.common_layer.arn]

  environment {
    variables = {
      CIRCUIT_BREAKER_TABLE = aws_dynamodb_table.circuit_breaker.name
      JOB_TRACKER_TABLE     = aws_dynamodb_table.job_tracker.name
      SNS_TOPIC_ARN         = aws_sns_topic.pipeline_alerts.arn
      DEAD_LETTER_QUEUE_URL = aws_sqs_queue.dead_letter_queue.url
      RAW_BUCKET            = aws_s3_bucket.raw.id
      QUARANTINE_BUCKET     = aws_s3_bucket.quarantine.id
      ENVIRONMENT           = var.environment
    }
  }

  vpc_config {
    subnet_ids         = aws_subnet.private[*].id
    security_group_ids = [aws_security_group.lambda.id]
  }

  dead_letter_config {
    target_arn = aws_sqs_queue.dead_letter_queue.arn
  }

  tags = {
    Name = "Self-Healing Orchestrator"
  }
}

#------------------------------------------------------------------------------
# Pipeline Trigger Lambda
#------------------------------------------------------------------------------
data "archive_file" "pipeline_trigger" {
  type        = "zip"
  source_file = "${path.module}/../lambda_functions/pipeline_trigger.py"
  output_path = "${path.module}/files/pipeline_trigger.zip"
}

resource "aws_lambda_function" "pipeline_trigger" {
  filename         = data.archive_file.pipeline_trigger.output_path
  function_name    = "${var.project_name}-pipeline-trigger"
  role             = aws_iam_role.lambda_execution_role.arn
  handler          = "pipeline_trigger.lambda_handler"
  source_code_hash = data.archive_file.pipeline_trigger.output_base64sha256
  runtime          = "python3.11"
  timeout          = 60
  memory_size      = 256

  layers = [aws_lambda_layer_version.common_layer.arn]

  environment {
    variables = {
      GLUE_WORKFLOW_NAME           = aws_glue_workflow.cement_pipeline.name
      SCHEMA_VALIDATION_JOB        = aws_glue_job.schema_validation.name
      JOB_TRACKER_TABLE            = aws_dynamodb_table.job_tracker.name
      SELF_HEALING_LAMBDA          = aws_lambda_function.self_healing_orchestrator.function_name
      MIN_BATCH_SIZE               = "100"
      MAX_WAIT_SECONDS             = "300"
      ENVIRONMENT                  = var.environment
    }
  }

  reserved_concurrent_executions = 5

  tags = {
    Name = "Pipeline Trigger"
  }
}

#------------------------------------------------------------------------------
# S3 Trigger Permission
#------------------------------------------------------------------------------
resource "aws_lambda_permission" "s3_invoke" {
  statement_id  = "AllowS3Invoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.pipeline_trigger.function_name
  principal     = "s3.amazonaws.com"
  source_arn    = aws_s3_bucket.raw.arn
}

#------------------------------------------------------------------------------
# EventBridge Rules for Scheduled Operations
#------------------------------------------------------------------------------
resource "aws_cloudwatch_event_rule" "health_check" {
  name                = "${var.project_name}-health-check"
  description         = "Periodic health check for pipeline components"
  schedule_expression = "rate(5 minutes)"

  tags = {
    Name = "Pipeline Health Check"
  }
}

resource "aws_cloudwatch_event_target" "health_check_lambda" {
  rule      = aws_cloudwatch_event_rule.health_check.name
  target_id = "self-healing-orchestrator"
  arn       = aws_lambda_function.self_healing_orchestrator.arn

  input = jsonencode({
    action = "health_check"
    source = "scheduled"
  })
}

resource "aws_lambda_permission" "eventbridge_invoke_orchestrator" {
  statement_id  = "AllowEventBridgeInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.self_healing_orchestrator.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.health_check.arn
}

#------------------------------------------------------------------------------
# Batch Flush Rule
#------------------------------------------------------------------------------
resource "aws_cloudwatch_event_rule" "batch_flush" {
  name                = "${var.project_name}-batch-flush"
  description         = "Flush pending batches if not triggered by S3 events"
  schedule_expression = "rate(5 minutes)"

  tags = {
    Name = "Batch Flush"
  }
}

resource "aws_cloudwatch_event_target" "batch_flush_lambda" {
  rule      = aws_cloudwatch_event_rule.batch_flush.name
  target_id = "pipeline-trigger"
  arn       = aws_lambda_function.pipeline_trigger.arn

  input = jsonencode({
    action = "flush_batch"
    source = "scheduled"
  })
}

resource "aws_lambda_permission" "eventbridge_invoke_trigger" {
  statement_id  = "AllowEventBridgeInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.pipeline_trigger.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.batch_flush.arn
}

#------------------------------------------------------------------------------
# Glue Job Failure Handler
#------------------------------------------------------------------------------
resource "aws_cloudwatch_event_rule" "glue_job_failure" {
  name        = "${var.project_name}-glue-job-failure"
  description = "Trigger self-healing on Glue job failures"

  event_pattern = jsonencode({
    source      = ["aws.glue"]
    detail-type = ["Glue Job State Change"]
    detail = {
      state = ["FAILED", "TIMEOUT", "ERROR"]
      jobName = [
        aws_glue_job.schema_validation.name,
        aws_glue_job.data_quality.name,
        aws_glue_job.anomaly_detection.name,
        aws_glue_job.transform_load.name
      ]
    }
  })

  tags = {
    Name = "Glue Job Failure Handler"
  }
}

resource "aws_cloudwatch_event_target" "glue_failure_lambda" {
  rule      = aws_cloudwatch_event_rule.glue_job_failure.name
  target_id = "self-healing-orchestrator"
  arn       = aws_lambda_function.self_healing_orchestrator.arn
}

resource "aws_lambda_permission" "glue_failure_invoke" {
  statement_id  = "AllowGlueFailureInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.self_healing_orchestrator.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.glue_job_failure.arn
}
