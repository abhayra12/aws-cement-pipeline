# CloudWatch Monitoring Resources

#------------------------------------------------------------------------------
# CloudWatch Dashboard
#------------------------------------------------------------------------------
resource "aws_cloudwatch_dashboard" "cement_pipeline" {
  dashboard_name = "${var.project_name}-dashboard"

  dashboard_body = jsonencode({
    widgets = [
      # Row 1: Pipeline Overview
      {
        type   = "text"
        x      = 0
        y      = 0
        width  = 24
        height = 1
        properties = {
          markdown = "# 🏭 Cement Plant Data Pipeline Dashboard"
        }
      },
      # Row 2: Glue Jobs
      {
        type   = "metric"
        x      = 0
        y      = 1
        width  = 12
        height = 6
        properties = {
          title   = "Glue Job Runs"
          region  = var.aws_region
          metrics = [
            ["AWS/Glue", "glue.driver.aggregate.recordsRead", "JobName", aws_glue_job.schema_validation.name, { label = "Schema Validation" }],
            ["...", aws_glue_job.data_quality.name, { label = "Data Quality" }],
            ["...", aws_glue_job.anomaly_detection.name, { label = "Anomaly Detection" }],
            ["...", aws_glue_job.transform_load.name, { label = "Transform Load" }]
          ]
          period = 300
          stat   = "Sum"
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 1
        width  = 12
        height = 6
        properties = {
          title   = "Glue Job Errors"
          region  = var.aws_region
          metrics = [
            ["AWS/Glue", "glue.driver.aggregate.numFailedTasks", "JobName", aws_glue_job.schema_validation.name, { label = "Schema Validation" }],
            ["...", aws_glue_job.data_quality.name, { label = "Data Quality" }],
            ["...", aws_glue_job.anomaly_detection.name, { label = "Anomaly Detection" }],
            ["...", aws_glue_job.transform_load.name, { label = "Transform Load" }]
          ]
          period = 300
          stat   = "Sum"
        }
      },
      # Row 3: S3 Metrics
      {
        type   = "metric"
        x      = 0
        y      = 7
        width  = 8
        height = 6
        properties = {
          title   = "S3 Raw Zone Objects"
          region  = var.aws_region
          metrics = [
            ["AWS/S3", "NumberOfObjects", "BucketName", aws_s3_bucket.raw.id, "StorageType", "AllStorageTypes"]
          ]
          period = 86400
          stat   = "Average"
        }
      },
      {
        type   = "metric"
        x      = 8
        y      = 7
        width  = 8
        height = 6
        properties = {
          title   = "S3 Quarantine Objects"
          region  = var.aws_region
          metrics = [
            ["AWS/S3", "NumberOfObjects", "BucketName", aws_s3_bucket.quarantine.id, "StorageType", "AllStorageTypes"]
          ]
          period = 86400
          stat   = "Average"
        }
      },
      {
        type   = "metric"
        x      = 16
        y      = 7
        width  = 8
        height = 6
        properties = {
          title   = "Dead Letter Queue Depth"
          region  = var.aws_region
          metrics = [
            ["AWS/SQS", "ApproximateNumberOfMessagesVisible", "QueueName", aws_sqs_queue.dead_letter_queue.name]
          ]
          period = 60
          stat   = "Average"
        }
      },
      # Row 4: Lambda Metrics
      {
        type   = "metric"
        x      = 0
        y      = 13
        width  = 12
        height = 6
        properties = {
          title   = "Lambda Invocations"
          region  = var.aws_region
          metrics = [
            ["AWS/Lambda", "Invocations", "FunctionName", aws_lambda_function.self_healing_orchestrator.function_name, { label = "Self-Healing Orchestrator" }],
            ["...", aws_lambda_function.pipeline_trigger.function_name, { label = "Pipeline Trigger" }]
          ]
          period = 60
          stat   = "Sum"
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 13
        width  = 12
        height = 6
        properties = {
          title   = "Lambda Errors"
          region  = var.aws_region
          metrics = [
            ["AWS/Lambda", "Errors", "FunctionName", aws_lambda_function.self_healing_orchestrator.function_name, { label = "Self-Healing Orchestrator" }],
            ["...", aws_lambda_function.pipeline_trigger.function_name, { label = "Pipeline Trigger" }]
          ]
          period = 60
          stat   = "Sum"
        }
      },
      # Row 5: EC2 (Kafka) Metrics
      {
        type   = "metric"
        x      = 0
        y      = 19
        width  = 8
        height = 6
        properties = {
          title   = "Kafka EC2 CPU"
          region  = var.aws_region
          metrics = [
            ["AWS/EC2", "CPUUtilization", "InstanceId", aws_instance.kafka.id]
          ]
          period = 60
          stat   = "Average"
        }
      },
      {
        type   = "metric"
        x      = 8
        y      = 19
        width  = 8
        height = 6
        properties = {
          title   = "Kafka EC2 Network In"
          region  = var.aws_region
          metrics = [
            ["AWS/EC2", "NetworkIn", "InstanceId", aws_instance.kafka.id]
          ]
          period = 60
          stat   = "Average"
        }
      },
      {
        type   = "metric"
        x      = 16
        y      = 19
        width  = 8
        height = 6
        properties = {
          title   = "Kafka EC2 Network Out"
          region  = var.aws_region
          metrics = [
            ["AWS/EC2", "NetworkOut", "InstanceId", aws_instance.kafka.id]
          ]
          period = 60
          stat   = "Average"
        }
      }
    ]
  })
}

#------------------------------------------------------------------------------
# CloudWatch Alarms
#------------------------------------------------------------------------------

# Glue Job Failure Alarm
resource "aws_cloudwatch_metric_alarm" "glue_job_failures" {
  for_each = {
    schema_validation = aws_glue_job.schema_validation.name
    data_quality      = aws_glue_job.data_quality.name
    anomaly_detection = aws_glue_job.anomaly_detection.name
    transform_load    = aws_glue_job.transform_load.name
  }

  alarm_name          = "${var.project_name}-${each.key}-failure"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "glue.driver.aggregate.numFailedTasks"
  namespace           = "AWS/Glue"
  period              = 300
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Glue job ${each.value} has failed tasks"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    JobName = each.value
  }
}

# Lambda Error Alarms
resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  for_each = {
    self_healing = aws_lambda_function.self_healing_orchestrator.function_name
    trigger      = aws_lambda_function.pipeline_trigger.function_name
  }

  alarm_name          = "${var.project_name}-lambda-${each.key}-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "Errors"
  namespace           = "AWS/Lambda"
  period              = 60
  statistic           = "Sum"
  threshold           = 3
  alarm_description   = "Lambda function ${each.value} error rate is high"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    FunctionName = each.value
  }
}

# Pipeline Latency Alarm (custom metric)
resource "aws_cloudwatch_metric_alarm" "pipeline_latency" {
  alarm_name          = "${var.project_name}-pipeline-latency"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "PipelineLatencySeconds"
  namespace           = "CementPlant/Pipeline"
  period              = 300
  statistic           = "Average"
  threshold           = 1800  # 30 minutes
  alarm_description   = "Pipeline end-to-end latency exceeds threshold"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
  treat_missing_data  = "notBreaching"
}

# Circuit Breaker Open Alarm
resource "aws_cloudwatch_metric_alarm" "circuit_breaker_open" {
  alarm_name          = "${var.project_name}-circuit-breaker-open"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "CircuitBreakerOpen"
  namespace           = "CementPlant/Pipeline"
  period              = 60
  statistic           = "Maximum"
  threshold           = 0
  alarm_description   = "Circuit breaker has been triggered"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
  treat_missing_data  = "notBreaching"
}

#------------------------------------------------------------------------------
# CloudWatch Log Groups
#------------------------------------------------------------------------------
resource "aws_cloudwatch_log_group" "lambda_self_healing" {
  name              = "/aws/lambda/${aws_lambda_function.self_healing_orchestrator.function_name}"
  retention_in_days = 30

  tags = {
    Name = "Self-Healing Orchestrator Logs"
  }
}

resource "aws_cloudwatch_log_group" "lambda_trigger" {
  name              = "/aws/lambda/${aws_lambda_function.pipeline_trigger.function_name}"
  retention_in_days = 30

  tags = {
    Name = "Pipeline Trigger Logs"
  }
}

resource "aws_cloudwatch_log_group" "glue_jobs" {
  name              = "/aws-glue/jobs/${var.project_name}"
  retention_in_days = 30

  tags = {
    Name = "Glue Jobs Logs"
  }
}

#------------------------------------------------------------------------------
# Log Metric Filters
#------------------------------------------------------------------------------
resource "aws_cloudwatch_log_metric_filter" "error_count" {
  name           = "${var.project_name}-error-count"
  pattern        = "ERROR"
  log_group_name = aws_cloudwatch_log_group.lambda_self_healing.name

  metric_transformation {
    name          = "ErrorCount"
    namespace     = "CementPlant/Pipeline"
    value         = "1"
    default_value = "0"
  }
}

resource "aws_cloudwatch_log_metric_filter" "circuit_breaker_triggered" {
  name           = "${var.project_name}-circuit-breaker-triggered"
  pattern        = "\"circuit breaker\" \"OPEN\""
  log_group_name = aws_cloudwatch_log_group.lambda_self_healing.name

  metric_transformation {
    name          = "CircuitBreakerOpen"
    namespace     = "CementPlant/Pipeline"
    value         = "1"
    default_value = "0"
  }
}
