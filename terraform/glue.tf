# AWS Glue Resources

#------------------------------------------------------------------------------
# Glue Catalog Database
#------------------------------------------------------------------------------
resource "aws_glue_catalog_database" "cement_plant" {
  name        = "${replace(var.project_name, "-", "_")}_db"
  description = "Cement Plant Data Lake Catalog"
}

#------------------------------------------------------------------------------
# Glue Connection for Redshift
#------------------------------------------------------------------------------
resource "aws_glue_connection" "redshift" {
  count = var.enable_redshift ? 1 : 0

  name            = "${var.project_name}-redshift-connection"
  connection_type = "JDBC"

  connection_properties = {
    JDBC_CONNECTION_URL = "jdbc:redshift://${aws_redshiftserverless_workgroup.main[0].endpoint[0].address}:${aws_redshiftserverless_workgroup.main[0].endpoint[0].port}/${var.redshift_database_name}"
    USERNAME            = var.redshift_admin_username
    PASSWORD            = var.redshift_admin_password
  }

  physical_connection_requirements {
    availability_zone      = data.aws_availability_zones.available.names[0]
    security_group_id_list = [aws_security_group.redshift.id]
    subnet_id              = aws_subnet.private[0].id
  }
}

#------------------------------------------------------------------------------
# Schema Validation Job
#------------------------------------------------------------------------------
resource "aws_glue_job" "schema_validation" {
  name         = "${var.project_name}-schema-validation"
  role_arn     = aws_iam_role.glue_service_role.arn
  glue_version = "4.0"

  command {
    script_location = "s3://${aws_s3_bucket.scripts.id}/glue/schema_validation_job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.scripts.id}/spark-logs/"
    "--RAW_BUCKET"                       = aws_s3_bucket.raw.id
    "--STAGING_BUCKET"                   = aws_s3_bucket.staging.id
    "--QUARANTINE_BUCKET"                = aws_s3_bucket.quarantine.id
    "--GLUE_DATABASE"                    = aws_glue_catalog_database.cement_plant.name
  }

  execution_property {
    max_concurrent_runs = 2
  }

  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  timeout           = 30

  tags = {
    Name = "Schema Validation Job"
  }
}

#------------------------------------------------------------------------------
# Data Quality Job
#------------------------------------------------------------------------------
resource "aws_glue_job" "data_quality" {
  name         = "${var.project_name}-data-quality"
  role_arn     = aws_iam_role.glue_service_role.arn
  glue_version = "4.0"

  command {
    script_location = "s3://${aws_s3_bucket.scripts.id}/glue/data_quality_job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--STAGING_BUCKET"                   = aws_s3_bucket.staging.id
    "--CURATED_BUCKET"                   = aws_s3_bucket.curated.id
    "--QUARANTINE_BUCKET"                = aws_s3_bucket.quarantine.id
    "--GLUE_DATABASE"                    = aws_glue_catalog_database.cement_plant.name
    "--SNS_TOPIC_ARN"                    = aws_sns_topic.pipeline_alerts.arn
  }

  execution_property {
    max_concurrent_runs = 2
  }

  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  timeout           = 45

  tags = {
    Name = "Data Quality Job"
  }
}

#------------------------------------------------------------------------------
# Anomaly Detection Job
#------------------------------------------------------------------------------
resource "aws_glue_job" "anomaly_detection" {
  name         = "${var.project_name}-anomaly-detection"
  role_arn     = aws_iam_role.glue_service_role.arn
  glue_version = "4.0"

  command {
    script_location = "s3://${aws_s3_bucket.scripts.id}/glue/anomaly_detection_job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-disable"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--STAGING_BUCKET"                   = aws_s3_bucket.staging.id
    "--CURATED_BUCKET"                   = aws_s3_bucket.curated.id
    "--GLUE_DATABASE"                    = aws_glue_catalog_database.cement_plant.name
    "--SNS_TOPIC_ARN"                    = aws_sns_topic.pipeline_alerts.arn
    "--ANOMALY_THRESHOLD"                = "3.0"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  timeout           = 30

  tags = {
    Name = "Anomaly Detection Job"
  }
}

#------------------------------------------------------------------------------
# Transform and Load Job
#------------------------------------------------------------------------------
resource "aws_glue_job" "transform_load" {
  name         = "${var.project_name}-transform-load"
  role_arn     = aws_iam_role.glue_service_role.arn
  glue_version = "4.0"

  command {
    script_location = "s3://${aws_s3_bucket.scripts.id}/glue/transform_load_job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--STAGING_BUCKET"                   = aws_s3_bucket.staging.id
    "--CURATED_BUCKET"                   = aws_s3_bucket.curated.id
    "--GLUE_DATABASE"                    = aws_glue_catalog_database.cement_plant.name
    "--REDSHIFT_CONNECTION"              = var.enable_redshift ? aws_glue_connection.redshift[0].name : ""
    "--REDSHIFT_DATABASE"                = var.redshift_database_name
    "--REDSHIFT_SCHEMA"                  = "analytics"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  timeout           = 60

  connections = var.enable_redshift ? [aws_glue_connection.redshift[0].name] : []

  tags = {
    Name = "Transform and Load Job"
  }
}

#------------------------------------------------------------------------------
# Glue Workflow
#------------------------------------------------------------------------------
resource "aws_glue_workflow" "cement_pipeline" {
  name        = "${var.project_name}-pipeline-workflow"
  description = "Cement Plant Data Pipeline Workflow"

  tags = {
    Name = "Pipeline Workflow"
  }
}

#------------------------------------------------------------------------------
# Glue Triggers
#------------------------------------------------------------------------------
resource "aws_glue_trigger" "start_schema_validation" {
  name          = "${var.project_name}-start-schema-validation"
  type          = "ON_DEMAND"
  workflow_name = aws_glue_workflow.cement_pipeline.name

  actions {
    job_name = aws_glue_job.schema_validation.name
  }
}

resource "aws_glue_trigger" "after_schema_validation" {
  name          = "${var.project_name}-after-schema-validation"
  type          = "CONDITIONAL"
  workflow_name = aws_glue_workflow.cement_pipeline.name

  predicate {
    conditions {
      job_name = aws_glue_job.schema_validation.name
      state    = "SUCCEEDED"
    }
  }

  actions {
    job_name = aws_glue_job.data_quality.name
  }
}

resource "aws_glue_trigger" "after_data_quality" {
  name          = "${var.project_name}-after-data-quality"
  type          = "CONDITIONAL"
  workflow_name = aws_glue_workflow.cement_pipeline.name

  predicate {
    conditions {
      job_name = aws_glue_job.data_quality.name
      state    = "SUCCEEDED"
    }
  }

  actions {
    job_name = aws_glue_job.anomaly_detection.name
  }

  actions {
    job_name = aws_glue_job.transform_load.name
  }
}

#------------------------------------------------------------------------------
# Glue Crawlers
#------------------------------------------------------------------------------
resource "aws_glue_crawler" "raw_zone" {
  name          = "${var.project_name}-raw-crawler"
  role          = aws_iam_role.glue_service_role.arn
  database_name = aws_glue_catalog_database.cement_plant.name

  s3_target {
    path = "s3://${aws_s3_bucket.raw.id}/sensor_readings/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  schedule = "cron(0 */6 * * ? *)"

  tags = {
    Name = "Raw Zone Crawler"
  }
}

resource "aws_glue_crawler" "curated_zone" {
  name          = "${var.project_name}-curated-crawler"
  role          = aws_iam_role.glue_service_role.arn
  database_name = aws_glue_catalog_database.cement_plant.name

  s3_target {
    path = "s3://${aws_s3_bucket.curated.id}/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  schedule = "cron(0 */6 * * ? *)"

  tags = {
    Name = "Curated Zone Crawler"
  }
}
