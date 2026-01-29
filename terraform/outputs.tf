# Terraform Outputs

#------------------------------------------------------------------------------
# VPC Outputs
#------------------------------------------------------------------------------
output "vpc_id" {
  description = "ID of the VPC"
  value       = aws_vpc.main.id
}

output "public_subnet_ids" {
  description = "IDs of public subnets"
  value       = aws_subnet.public[*].id
}

output "private_subnet_ids" {
  description = "IDs of private subnets"
  value       = aws_subnet.private[*].id
}

#------------------------------------------------------------------------------
# S3 Bucket Outputs
#------------------------------------------------------------------------------
output "s3_raw_bucket" {
  description = "Raw zone S3 bucket name"
  value       = aws_s3_bucket.raw.id
}

output "s3_staging_bucket" {
  description = "Staging zone S3 bucket name"
  value       = aws_s3_bucket.staging.id
}

output "s3_curated_bucket" {
  description = "Curated zone S3 bucket name"
  value       = aws_s3_bucket.curated.id
}

output "s3_quarantine_bucket" {
  description = "Quarantine zone S3 bucket name"
  value       = aws_s3_bucket.quarantine.id
}

output "s3_scripts_bucket" {
  description = "Scripts S3 bucket name"
  value       = aws_s3_bucket.scripts.id
}

#------------------------------------------------------------------------------
# Kafka EC2 Outputs
#------------------------------------------------------------------------------
output "kafka_instance_id" {
  description = "Kafka EC2 instance ID"
  value       = aws_instance.kafka.id
}

output "kafka_private_ip" {
  description = "Kafka EC2 private IP"
  value       = aws_instance.kafka.private_ip
}

output "kafka_public_ip" {
  description = "Kafka EC2 public IP"
  value       = aws_instance.kafka.public_ip
}

output "kafka_elastic_ip" {
  description = "Kafka Elastic IP (if assigned)"
  value       = var.assign_elastic_ip ? aws_eip.kafka[0].public_ip : null
}

output "kafka_bootstrap_servers" {
  description = "Kafka bootstrap servers endpoint"
  value       = "${var.assign_elastic_ip ? aws_eip.kafka[0].public_ip : aws_instance.kafka.public_ip}:9093"
}

output "kafka_ui_url" {
  description = "Kafka UI URL"
  value       = "http://${var.assign_elastic_ip ? aws_eip.kafka[0].public_ip : aws_instance.kafka.public_ip}:8080"
}

#------------------------------------------------------------------------------
# Glue Outputs
#------------------------------------------------------------------------------
output "glue_database_name" {
  description = "Glue Catalog database name"
  value       = aws_glue_catalog_database.cement_plant.name
}

output "glue_workflow_name" {
  description = "Glue workflow name"
  value       = aws_glue_workflow.cement_pipeline.name
}

output "glue_job_names" {
  description = "Names of all Glue jobs"
  value = {
    schema_validation = aws_glue_job.schema_validation.name
    data_quality      = aws_glue_job.data_quality.name
    anomaly_detection = aws_glue_job.anomaly_detection.name
    transform_load    = aws_glue_job.transform_load.name
  }
}

#------------------------------------------------------------------------------
# Lambda Outputs
#------------------------------------------------------------------------------
output "lambda_self_healing_arn" {
  description = "Self-healing orchestrator Lambda ARN"
  value       = aws_lambda_function.self_healing_orchestrator.arn
}

output "lambda_trigger_arn" {
  description = "Pipeline trigger Lambda ARN"
  value       = aws_lambda_function.pipeline_trigger.arn
}

#------------------------------------------------------------------------------
# DynamoDB Outputs
#------------------------------------------------------------------------------
output "dynamodb_circuit_breaker_table" {
  description = "Circuit breaker DynamoDB table name"
  value       = aws_dynamodb_table.circuit_breaker.name
}

output "dynamodb_job_tracker_table" {
  description = "Job tracker DynamoDB table name"
  value       = aws_dynamodb_table.job_tracker.name
}

#------------------------------------------------------------------------------
# Redshift Outputs
#------------------------------------------------------------------------------
output "redshift_namespace_name" {
  description = "Redshift Serverless namespace name"
  value       = var.enable_redshift ? aws_redshiftserverless_namespace.main[0].namespace_name : null
}

output "redshift_workgroup_name" {
  description = "Redshift Serverless workgroup name"
  value       = var.enable_redshift ? aws_redshiftserverless_workgroup.main[0].workgroup_name : null
}

output "redshift_endpoint" {
  description = "Redshift Serverless endpoint"
  value       = var.enable_redshift ? aws_redshiftserverless_workgroup.main[0].endpoint[0].address : null
  sensitive   = true
}

#------------------------------------------------------------------------------
# SNS/SQS Outputs
#------------------------------------------------------------------------------
output "sns_alerts_topic_arn" {
  description = "SNS topic ARN for pipeline alerts"
  value       = aws_sns_topic.pipeline_alerts.arn
}

output "sqs_dlq_url" {
  description = "SQS Dead Letter Queue URL"
  value       = aws_sqs_queue.dead_letter_queue.url
}

#------------------------------------------------------------------------------
# Monitoring Outputs
#------------------------------------------------------------------------------
output "cloudwatch_dashboard_url" {
  description = "CloudWatch dashboard URL"
  value       = "https://${var.aws_region}.console.aws.amazon.com/cloudwatch/home?region=${var.aws_region}#dashboards:name=${aws_cloudwatch_dashboard.cement_pipeline.dashboard_name}"
}

#------------------------------------------------------------------------------
# IAM Role Outputs
#------------------------------------------------------------------------------
output "glue_service_role_arn" {
  description = "Glue service IAM role ARN"
  value       = aws_iam_role.glue_service_role.arn
}

output "lambda_execution_role_arn" {
  description = "Lambda execution IAM role ARN"
  value       = aws_iam_role.lambda_execution_role.arn
}

output "redshift_serverless_role_arn" {
  description = "Redshift Serverless IAM role ARN"
  value       = aws_iam_role.redshift_serverless_role.arn
}

#------------------------------------------------------------------------------
# Connection Information
#------------------------------------------------------------------------------
output "connection_info" {
  description = "Connection information summary"
  value = <<-EOT
    ============================================
    Cement Plant Pipeline - Connection Info
    ============================================
    
    Kafka:
    - Bootstrap Servers: ${var.assign_elastic_ip ? aws_eip.kafka[0].public_ip : aws_instance.kafka.public_ip}:9093
    - Kafka UI: http://${var.assign_elastic_ip ? aws_eip.kafka[0].public_ip : aws_instance.kafka.public_ip}:8080
    - SSH: ssh -i <key.pem> ec2-user@${var.assign_elastic_ip ? aws_eip.kafka[0].public_ip : aws_instance.kafka.public_ip}
    
    S3 Data Lake:
    - Raw: s3://${aws_s3_bucket.raw.id}/
    - Staging: s3://${aws_s3_bucket.staging.id}/
    - Curated: s3://${aws_s3_bucket.curated.id}/
    - Quarantine: s3://${aws_s3_bucket.quarantine.id}/
    
    Glue:
    - Database: ${aws_glue_catalog_database.cement_plant.name}
    - Workflow: ${aws_glue_workflow.cement_pipeline.name}
    
    Monitoring:
    - Dashboard: ${var.aws_region}.console.aws.amazon.com/cloudwatch/home?region=${var.aws_region}#dashboards:name=${aws_cloudwatch_dashboard.cement_pipeline.dashboard_name}
    
    ${var.enable_redshift ? "Redshift:\n    - Endpoint: ${aws_redshiftserverless_workgroup.main[0].endpoint[0].address}\n    - Port: ${aws_redshiftserverless_workgroup.main[0].endpoint[0].port}\n    - Database: ${var.redshift_database_name}" : "Redshift: Disabled"}
    ============================================
  EOT
}
