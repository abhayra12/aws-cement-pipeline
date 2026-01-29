# Cement Plant Data Pipeline - Terraform Configuration
#
# This Terraform configuration deploys the complete cement plant
# data pipeline infrastructure on AWS.
#
# Features:
# - EC2 with Kafka (Docker)
# - S3 Data Lake (Raw, Staging, Curated, Quarantine)
# - AWS Glue ETL Jobs
# - Lambda Functions
# - Redshift Serverless
# - CloudWatch Monitoring
# - IAM Roles and Policies
#
# Usage:
#   terraform init
#   terraform plan
#   terraform apply

terraform {
  required_version = ">= 1.5.0"
  
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  
  # Uncomment for remote state
  # backend "s3" {
  #   bucket = "cement-plant-terraform-state"
  #   key    = "pipeline/terraform.tfstate"
  #   region = "us-east-1"
  # }
}

provider "aws" {
  region = var.aws_region
  
  default_tags {
    tags = {
      Project     = "CementPlantPipeline"
      Environment = var.environment
      ManagedBy   = "Terraform"
    }
  }
}
