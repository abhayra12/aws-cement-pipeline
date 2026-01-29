# Redshift Serverless

#------------------------------------------------------------------------------
# Redshift Serverless Namespace
#------------------------------------------------------------------------------
resource "aws_redshiftserverless_namespace" "main" {
  count = var.enable_redshift ? 1 : 0

  namespace_name      = "${var.project_name}-namespace"
  db_name             = var.redshift_database_name
  admin_username      = var.redshift_admin_username
  admin_user_password = var.redshift_admin_password
  iam_roles           = [aws_iam_role.redshift_serverless_role.arn]

  log_exports = ["userlog", "connectionlog", "useractivitylog"]

  tags = {
    Name = "Cement Plant Namespace"
  }
}

#------------------------------------------------------------------------------
# Redshift Serverless Workgroup
#------------------------------------------------------------------------------
resource "aws_redshiftserverless_workgroup" "main" {
  count = var.enable_redshift ? 1 : 0

  namespace_name = aws_redshiftserverless_namespace.main[0].namespace_name
  workgroup_name = "${var.project_name}-workgroup"

  base_capacity = var.redshift_base_rpu

  security_group_ids = [aws_security_group.redshift.id]
  subnet_ids         = aws_subnet.private[*].id

  publicly_accessible = false

  config_parameter {
    parameter_key   = "enable_case_sensitive_identifier"
    parameter_value = "true"
  }

  config_parameter {
    parameter_key   = "auto_mv"
    parameter_value = "true"
  }

  tags = {
    Name = "Cement Plant Workgroup"
  }
}

#------------------------------------------------------------------------------
# Redshift Serverless Usage Limits
#------------------------------------------------------------------------------
resource "aws_redshiftserverless_usage_limit" "compute" {
  count = var.enable_redshift ? 1 : 0

  resource_arn  = aws_redshiftserverless_workgroup.main[0].arn
  usage_type    = "serverless-compute"
  amount        = 1000
  period        = "monthly"
  breach_action = "log"
}
