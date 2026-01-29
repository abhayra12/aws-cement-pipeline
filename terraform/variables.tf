# Variables for Cement Plant Pipeline

variable "aws_region" {
  description = "AWS region for deployment"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "project_name" {
  description = "Project name prefix for resources"
  type        = string
  default     = "cement-plant"
}

# VPC Configuration
variable "vpc_cidr" {
  description = "CIDR block for VPC"
  type        = string
  default     = "10.0.0.0/16"
}

variable "availability_zones" {
  description = "Availability zones"
  type        = list(string)
  default     = ["us-east-1a", "us-east-1b", "us-east-1c"]
}

# EC2 Configuration (for Kafka)
variable "kafka_instance_type" {
  description = "EC2 instance type for Kafka"
  type        = string
  default     = "t2.micro"  # Free tier eligible
}

variable "kafka_key_name" {
  description = "EC2 key pair name for Kafka instance"
  type        = string
  default     = "cement-plant-kafka-key"
}

variable "create_key_pair" {
  description = "Whether to create a new key pair"
  type        = bool
  default     = true
}

# S3 Configuration
variable "s3_bucket_prefix" {
  description = "Prefix for S3 bucket names"
  type        = string
  default     = "cement-plant"
}

variable "enable_s3_versioning" {
  description = "Enable versioning on S3 buckets"
  type        = bool
  default     = false  # Disable to save costs in dev
}

# Glue Configuration
variable "glue_worker_type" {
  description = "Glue worker type"
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Number of Glue workers"
  type        = number
  default     = 2
}

# Redshift Configuration
variable "enable_redshift" {
  description = "Whether to create Redshift Serverless (costs money)"
  type        = bool
  default     = false
}

variable "redshift_base_capacity" {
  description = "Redshift Serverless base capacity in RPUs"
  type        = number
  default     = 8
}

variable "redshift_admin_username" {
  description = "Redshift admin username"
  type        = string
  default     = "admin"
}

variable "redshift_admin_password" {
  description = "Redshift admin password"
  type        = string
  sensitive   = true
  default     = "CementPlant123!"  # Change in production!
}

# Lambda Configuration
variable "lambda_memory_size" {
  description = "Lambda memory size in MB"
  type        = number
  default     = 256
}

variable "lambda_timeout" {
  description = "Lambda timeout in seconds"
  type        = number
  default     = 300
}

# Monitoring
variable "alert_email" {
  description = "Email address for alerts"
  type        = string
  default     = ""
}

variable "enable_detailed_monitoring" {
  description = "Enable detailed CloudWatch monitoring"
  type        = bool
  default     = false  # Costs extra
}

# Cost Control
variable "enable_nat_gateway" {
  description = "Enable NAT Gateway (costs ~$32/month)"
  type        = bool
  default     = false  # Use NAT Instance or VPC Endpoints instead
}

variable "s3_lifecycle_days" {
  description = "Days before transitioning to cheaper storage"
  type        = number
  default     = 30
}
