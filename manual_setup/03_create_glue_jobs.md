# Step 3: Create Glue ETL Jobs

This guide covers creating and configuring AWS Glue ETL jobs for the cement plant pipeline.

## Prerequisites
- AWS account with Glue access
- S3 buckets created (from Step 2)
- IAM role for Glue with S3 access

---

## 3.1 Create IAM Role for Glue

### Console Steps

1. **Go to IAM Console**
   - Navigate to: IAM → Roles → Create Role

2. **Select Trusted Entity**
   - Choose: AWS Service
   - Use case: Glue

3. **Attach Policies**
   ```
   - AWSGlueServiceRole
   - AmazonS3FullAccess (or scoped policy)
   - CloudWatchLogsFullAccess
   ```

4. **Name the Role**
   ```
   Role Name: cement-plant-glue-role
   Description: IAM role for Cement Plant Glue ETL jobs
   ```

### Custom S3 Policy (Recommended)
```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:PutObject",
                "s3:DeleteObject",
                "s3:ListBucket"
            ],
            "Resource": [
                "arn:aws:s3:::cement-plant-*",
                "arn:aws:s3:::cement-plant-*/*"
            ]
        }
    ]
}
```

---

## 3.2 Upload Glue Scripts to S3

```bash
# Create scripts folder in S3
aws s3 mb s3://cement-plant-scripts/

# Upload all Glue scripts
aws s3 cp glue_scripts/schema_validation_job.py s3://cement-plant-scripts/glue/
aws s3 cp glue_scripts/data_quality_job.py s3://cement-plant-scripts/glue/
aws s3 cp glue_scripts/anomaly_detection_job.py s3://cement-plant-scripts/glue/
aws s3 cp glue_scripts/transform_load_job.py s3://cement-plant-scripts/glue/
```

---

## 3.3 Create Glue Jobs

### Job 1: Schema Validation

**Console Steps:**
1. Go to AWS Glue → ETL Jobs → Create Job
2. Choose: Spark script editor
3. Configure:

```
Job Name: cement-plant-schema-validation
IAM Role: cement-plant-glue-role
Type: Spark
Glue Version: Glue 4.0
Language: Python 3
Script Location: s3://cement-plant-scripts/glue/schema_validation_job.py

Worker Type: G.1X
Number of Workers: 2
Job Timeout: 60 minutes
```

**Job Parameters:**
```
--source_path = s3://cement-plant-raw-zone/
--staging_path = s3://cement-plant-staging-zone/validated/
--quarantine_path = s3://cement-plant-quarantine-zone/
--data_type = sensor_reading
```

---

### Job 2: Data Quality (Self-Healing)

```
Job Name: cement-plant-data-quality
IAM Role: cement-plant-glue-role
Type: Spark
Glue Version: Glue 4.0
Script Location: s3://cement-plant-scripts/glue/data_quality_job.py

Worker Type: G.1X
Number of Workers: 2
Job Timeout: 60 minutes
```

**Job Parameters:**
```
--source_path = s3://cement-plant-staging-zone/validated/
--output_path = s3://cement-plant-staging-zone/quality-assured/
--quarantine_path = s3://cement-plant-quarantine-zone/
--data_type = sensor_reading
```

---

### Job 3: Anomaly Detection

```
Job Name: cement-plant-anomaly-detection
IAM Role: cement-plant-glue-role
Type: Spark
Glue Version: Glue 4.0
Script Location: s3://cement-plant-scripts/glue/anomaly_detection_job.py

Worker Type: G.2X (more memory for ML)
Number of Workers: 4
Job Timeout: 120 minutes
```

**Job Parameters:**
```
--source_path = s3://cement-plant-staging-zone/quality-assured/
--output_path = s3://cement-plant-curated-zone/sensor_readings/
--alerts_path = s3://cement-plant-curated-zone/alerts/
```

---

### Job 4: Transform and Load

```
Job Name: cement-plant-transform-load
IAM Role: cement-plant-glue-role
Type: Spark
Glue Version: Glue 4.0
Script Location: s3://cement-plant-scripts/glue/transform_load_job.py

Worker Type: G.1X
Number of Workers: 2
Job Timeout: 60 minutes
```

**Job Parameters:**
```
--source_path = s3://cement-plant-curated-zone/sensor_readings/
--redshift_connection = cement-plant-redshift
--redshift_database = cement_plant
--redshift_schema = analytics
--data_type = sensor_reading
```

---

## 3.4 Create Glue Workflow

### Console Steps

1. **Go to Workflows**
   - AWS Glue → ETL → Workflows → Add Workflow

2. **Configure Workflow**
   ```
   Name: cement-plant-etl-workflow
   Description: End-to-end ETL for cement plant data
   ```

3. **Add Triggers**

   **Trigger 1: Start (S3 Event or Schedule)**
   ```
   Name: start-trigger
   Type: On-demand (or Scheduled)
   ```

   **Trigger 2: After Schema Validation**
   ```
   Name: after-validation
   Type: Conditional
   Watch: cement-plant-schema-validation
   Condition: SUCCEEDED
   Action: Start cement-plant-data-quality
   ```

   **Trigger 3: After Data Quality**
   ```
   Name: after-quality
   Type: Conditional
   Watch: cement-plant-data-quality
   Condition: SUCCEEDED
   Action: Start cement-plant-anomaly-detection
   ```

   **Trigger 4: After Anomaly Detection**
   ```
   Name: after-anomaly
   Type: Conditional
   Watch: cement-plant-anomaly-detection
   Condition: SUCCEEDED
   Action: Start cement-plant-transform-load
   ```

---

## 3.5 Create Glue Catalog Database

```bash
aws glue create-database --database-input '{
    "Name": "cement_plant_db",
    "Description": "Cement plant data lake database"
}'
```

### Create Crawlers

**Raw Data Crawler:**
```
Name: cement-plant-raw-crawler
Role: cement-plant-glue-role
Database: cement_plant_db
S3 Path: s3://cement-plant-raw-zone/
Schedule: Run on demand (or hourly)
```

**Curated Data Crawler:**
```
Name: cement-plant-curated-crawler
Role: cement-plant-glue-role
Database: cement_plant_db
S3 Path: s3://cement-plant-curated-zone/
Schedule: Run after ETL workflow
```

---

## 3.6 Testing Glue Jobs

### Manual Test Run

```bash
# Start schema validation job
aws glue start-job-run \
    --job-name cement-plant-schema-validation \
    --arguments '{
        "--source_path": "s3://cement-plant-raw-zone/test/",
        "--staging_path": "s3://cement-plant-staging-zone/test/",
        "--quarantine_path": "s3://cement-plant-quarantine-zone/test/",
        "--data_type": "sensor_reading"
    }'
```

### Monitor Job Run

```bash
# Check job run status
aws glue get-job-runs --job-name cement-plant-schema-validation

# Get specific run details
aws glue get-job-run \
    --job-name cement-plant-schema-validation \
    --run-id jr_xxxxx
```

---

## 3.7 CloudWatch Metrics

Glue automatically publishes metrics. Create dashboard for:

- `glue.driver.aggregate.bytesRead`
- `glue.driver.aggregate.recordsRead`
- `glue.driver.aggregate.elapsedTime`
- `glue.ALL.jvm.heap.usage`

### Create Alarm for Job Failures

```bash
aws cloudwatch put-metric-alarm \
    --alarm-name cement-plant-glue-job-failure \
    --alarm-description "Alert when Glue job fails" \
    --metric-name "glue.driver.aggregate.numFailedTasks" \
    --namespace "AWS/Glue" \
    --statistic Sum \
    --period 300 \
    --threshold 1 \
    --comparison-operator GreaterThanOrEqualToThreshold \
    --evaluation-periods 1 \
    --alarm-actions arn:aws:sns:us-east-1:ACCOUNT:alerts
```

---

## 3.8 Cost Optimization Tips

1. **Right-size Workers**
   - Start with G.1X (4 vCPU, 16 GB)
   - Monitor memory usage
   - Use G.2X only for memory-intensive jobs

2. **Enable Auto-scaling**
   - Set min/max workers
   - Let Glue scale based on workload

3. **Use Job Bookmarks**
   - Avoid reprocessing same data
   - Enable for incremental processing

4. **Flex Execution**
   - Enable for non-urgent jobs
   - Up to 35% cost savings

```
aws glue start-job-run \
    --job-name cement-plant-data-quality \
    --execution-class FLEX
```

---

## Next Steps
- [Step 4: Create Lambda Functions](04_create_lambda_functions.md)
