# Terraform Deployment Guide

This guide walks you through deploying the Cement Plant Data Pipeline using Terraform.

## Prerequisites

1. **Terraform** (v1.5+) installed
2. **AWS CLI** configured with credentials
3. **Git** for version control
4. AWS account with sufficient permissions

## Quick Start

### 1. Clone and Navigate

```bash
cd cement_plant_pipeline/terraform
```

### 2. Configure Variables

```bash
# Copy example variables file
cp terraform.tfvars.example terraform.tfvars

# Edit with your values
notepad terraform.tfvars  # Windows
# or
nano terraform.tfvars     # Linux/Mac
```

### 3. Key Variables to Configure

| Variable | Description | Default |
|----------|-------------|---------|
| `aws_region` | AWS region | us-east-1 |
| `project_name` | Project name prefix | cement-plant |
| `kafka_instance_type` | EC2 type for Kafka | t2.micro (free tier) |
| `enable_redshift` | Create Redshift Serverless | false |
| `alert_email` | Email for alerts | "" |

### 4. Initialize and Deploy

```bash
# Initialize Terraform
terraform init

# Preview changes
terraform plan

# Apply (creates resources)
terraform apply
```

### 5. Get Outputs

```bash
# View all outputs
terraform output

# Get specific values
terraform output kafka_bootstrap_servers
terraform output kafka_ui_url
terraform output connection_info
```

## Deployment Options

### Option A: Minimal (Free Tier Friendly)

```hcl
# terraform.tfvars
kafka_instance_type = "t2.micro"
enable_redshift     = false
assign_elastic_ip   = false
glue_number_of_workers = 2
```

**Estimated Cost**: ~$5-15/month (mostly Glue job runs)

### Option B: Development Environment

```hcl
# terraform.tfvars
kafka_instance_type = "t3.small"
enable_redshift     = true
assign_elastic_ip   = true
glue_number_of_workers = 3
alert_email         = "your-email@example.com"
```

**Estimated Cost**: ~$50-100/month

### Option C: Production-Like

```hcl
# terraform.tfvars
kafka_instance_type    = "t3.medium"
enable_redshift        = true
redshift_base_rpu      = 32
assign_elastic_ip      = true
enable_s3_versioning   = true
glue_number_of_workers = 5
glue_worker_type       = "G.2X"
```

**Estimated Cost**: ~$200-500/month

## Post-Deployment Steps

### 1. Verify Kafka is Running

```bash
# Get Kafka UI URL
KAFKA_UI=$(terraform output -raw kafka_ui_url)
echo "Open in browser: $KAFKA_UI"

# SSH to Kafka instance (if key pair configured)
KAFKA_IP=$(terraform output -raw kafka_public_ip)
ssh -i your-key.pem ec2-user@$KAFKA_IP
```

### 2. Start Data Producers

```bash
# On your local machine or EC2
cd ../data_producers

# Install dependencies
pip install -r requirements.txt

# Configure Kafka bootstrap servers
export KAFKA_BOOTSTRAP_SERVERS=$(terraform output -raw kafka_bootstrap_servers)

# Run producers
python run_all_producers.py
```

### 3. Verify Data Flow

```bash
# Check S3 raw zone
aws s3 ls s3://$(terraform output -raw s3_raw_bucket)/sensor_readings/

# Check Glue workflow status
aws glue get-workflow-runs --name $(terraform output -raw glue_workflow_name)

# View CloudWatch dashboard
terraform output cloudwatch_dashboard_url
```

### 4. Run Glue Workflow

```bash
# Start the pipeline workflow
aws glue start-workflow-run --name $(terraform output -raw glue_workflow_name)

# Or run individual jobs
aws glue start-job-run --job-name $(terraform output -json glue_job_names | jq -r '.schema_validation')
```

## Infrastructure Details

### Created Resources

| Resource | Count | Description |
|----------|-------|-------------|
| VPC | 1 | Isolated network |
| Subnets | 4 | 2 public, 2 private |
| EC2 Instance | 1 | Kafka (Docker-based) |
| S3 Buckets | 5 | Data lake zones + scripts |
| Glue Jobs | 4 | ETL pipeline |
| Lambda Functions | 2 | Orchestration |
| DynamoDB Tables | 3 | State management |
| CloudWatch | 1 | Dashboard + alarms |
| SNS Topic | 1 | Alerts |
| SQS Queue | 1 | Dead letter queue |
| Redshift | 0-1 | Optional data warehouse |

### Security Groups

| Name | Inbound | Purpose |
|------|---------|---------|
| kafka-sg | 9092, 9093, 8080, 22 | Kafka access |
| lambda-sg | Egress only | Lambda in VPC |
| redshift-sg | 5439 from Lambda | Redshift access |

### IAM Roles

| Role | Service | Permissions |
|------|---------|-------------|
| glue-service-role | Glue | S3, CloudWatch, Glue catalog |
| lambda-execution-role | Lambda | S3, Glue, DynamoDB, SNS, SQS |
| redshift-serverless-role | Redshift | S3 read, Glue catalog |
| kafka-ec2-role | EC2 | S3, CloudWatch, SSM |

## Managing Infrastructure

### Update Configuration

```bash
# Modify terraform.tfvars, then:
terraform plan
terraform apply
```

### Scale Resources

```bash
# Example: Scale Glue workers
# Update glue_number_of_workers in terraform.tfvars
terraform apply -target=aws_glue_job.schema_validation
```

### View State

```bash
# List all resources
terraform state list

# Show specific resource
terraform state show aws_instance.kafka
```

### Destroy Infrastructure

```bash
# Destroy all resources (CAUTION!)
terraform destroy

# Destroy specific resource
terraform destroy -target=aws_instance.kafka
```

## Troubleshooting

### Kafka Not Starting

1. SSH to EC2 instance
2. Check Docker status:
   ```bash
   sudo systemctl status docker
   docker ps -a
   docker logs kafka
   ```
3. Check memory:
   ```bash
   free -h
   swapon --show
   ```

### Terraform State Issues

```bash
# Refresh state
terraform refresh

# Import existing resource
terraform import aws_s3_bucket.raw bucket-name

# Remove from state (doesn't delete resource)
terraform state rm aws_s3_bucket.raw
```

### Permission Errors

1. Check AWS credentials:
   ```bash
   aws sts get-caller-identity
   ```
2. Verify IAM permissions for Terraform user
3. Check resource policies

## Cost Optimization Tips

1. **Stop Kafka EC2** when not in use:
   ```bash
   aws ec2 stop-instances --instance-ids $(terraform output -raw kafka_instance_id)
   ```

2. **Use Glue Flex** execution class (already configured)

3. **Set lifecycle rules** for S3 (already configured)

4. **Disable Redshift** if not needed:
   ```hcl
   enable_redshift = false
   ```

5. **Schedule Glue crawlers** during off-peak hours

## Next Steps

1. **Configure monitoring alerts** - Add email to `alert_email`
2. **Set up CI/CD** - Use GitHub Actions with Terraform
3. **Enable remote state** - Use S3 + DynamoDB backend
4. **Add more environments** - Create dev/staging/prod workspaces

## Remote State Configuration (Recommended)

For team collaboration, use remote state:

```hcl
# backend.tf
terraform {
  backend "s3" {
    bucket         = "your-terraform-state-bucket"
    key            = "cement-plant/terraform.tfstate"
    region         = "us-east-1"
    dynamodb_table = "terraform-locks"
    encrypt        = true
  }
}
```

Create the backend resources first:

```bash
# Create S3 bucket for state
aws s3 mb s3://your-terraform-state-bucket

# Create DynamoDB table for locks
aws dynamodb create-table \
  --table-name terraform-locks \
  --attribute-definitions AttributeName=LockID,AttributeType=S \
  --key-schema AttributeName=LockID,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST
```

Then reinitialize:

```bash
terraform init -migrate-state
```
