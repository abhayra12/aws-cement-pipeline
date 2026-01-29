# Step 4: Create Lambda Functions

This guide covers creating Lambda functions for Kafka consumption, pipeline orchestration, and self-healing.

## Prerequisites
- AWS account with Lambda access
- S3 buckets created
- VPC configured (for Kafka access)

---

## 4.1 Create Lambda Execution Role

### Console Steps

1. **Go to IAM Console**
   - Navigate: IAM → Roles → Create Role

2. **Configure Role**
   ```
   Trusted Entity: AWS Service
   Use Case: Lambda
   ```

3. **Attach Policies**
   ```
   - AWSLambdaBasicExecutionRole
   - AWSLambdaVPCAccessExecutionRole
   - AmazonS3FullAccess
   - AWSGlueConsoleFullAccess (or scoped)
   - CloudWatchFullAccess
   - AmazonSQSFullAccess
   - AmazonSNSFullAccess
   - AmazonDynamoDBFullAccess
   ```

4. **Name the Role**
   ```
   Role Name: cement-plant-lambda-role
   ```

### Custom Policy for Glue Jobs
```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "glue:StartJobRun",
                "glue:GetJobRun",
                "glue:GetJobRuns",
                "glue:BatchStopJobRun"
            ],
            "Resource": "arn:aws:glue:*:*:job/cement-plant-*"
        }
    ]
}
```

---

## 4.2 Create Kafka Consumer Lambda

### Package Dependencies

```bash
# Create deployment package
cd lambda_functions
mkdir package
pip install kafka-python -t package/
cd package
zip -r ../kafka_consumer.zip .
cd ..
zip kafka_consumer.zip lambda_kafka_consumer.py
```

### Create Lambda Function

**Console Steps:**
1. Go to Lambda → Create Function
2. Configure:

```
Function Name: cement-plant-kafka-consumer
Runtime: Python 3.11
Architecture: x86_64
Execution Role: cement-plant-lambda-role

Handler: lambda_kafka_consumer.lambda_handler
Memory: 256 MB
Timeout: 5 minutes
```

### Environment Variables
```
RAW_BUCKET = cement-plant-raw-zone
QUARANTINE_BUCKET = cement-plant-quarantine-zone
DLQ_URL = https://sqs.us-east-1.amazonaws.com/ACCOUNT/cement-plant-dlq
ENVIRONMENT = dev
```

### VPC Configuration
To access EC2-based Kafka:
```
VPC: Your VPC
Subnets: Private subnets where Kafka is accessible
Security Group: Allow outbound to Kafka port (9093)
```

---

## 4.3 Configure Kafka Event Source

### For Self-Managed Kafka (on EC2)

```bash
aws lambda create-event-source-mapping \
    --function-name cement-plant-kafka-consumer \
    --batch-size 100 \
    --maximum-batching-window-in-seconds 5 \
    --self-managed-event-source '{
        "Endpoints": {
            "KAFKA_BOOTSTRAP_SERVERS": ["10.0.1.50:9093"]
        }
    }' \
    --topics cement.sensors.readings \
    --source-access-configurations '[
        {"Type": "VPC_SUBNET", "URI": "subnet-xxx"},
        {"Type": "VPC_SECURITY_GROUP", "URI": "sg-xxx"}
    ]'
```

### Alternative: Use EventBridge Pipes
For more control, use EventBridge Pipes to connect Kafka → Lambda.

---

## 4.4 Create Pipeline Trigger Lambda

### Create Function

```
Function Name: cement-plant-pipeline-trigger
Runtime: Python 3.11
Handler: pipeline_trigger.lambda_handler
Memory: 128 MB
Timeout: 30 seconds
```

### Upload Code
```bash
cd lambda_functions
zip pipeline_trigger.zip pipeline_trigger.py
aws lambda update-function-code \
    --function-name cement-plant-pipeline-trigger \
    --zip-file fileb://pipeline_trigger.zip
```

### Environment Variables
```
ENVIRONMENT = dev
JOB_TRACKING_TABLE = pipeline-job-tracking
MIN_BATCH_SIZE = 100
MAX_WAIT_MINUTES = 5
```

### S3 Event Trigger

1. Go to S3 → cement-plant-raw-zone
2. Properties → Event notifications → Create
3. Configure:
   ```
   Name: trigger-pipeline
   Event types: s3:ObjectCreated:*
   Prefix: sensor_readings/
   Destination: Lambda function
   Function: cement-plant-pipeline-trigger
   ```

---

## 4.5 Create Self-Healing Orchestrator Lambda

### Create Function

```
Function Name: cement-plant-self-healing
Runtime: Python 3.11
Handler: self_healing_orchestrator.lambda_handler
Memory: 256 MB
Timeout: 5 minutes
```

### Upload Code
```bash
cd lambda_functions
zip self_healing.zip self_healing_orchestrator.py
aws lambda update-function-code \
    --function-name cement-plant-self-healing \
    --zip-file fileb://self_healing.zip
```

### Environment Variables
```
ENVIRONMENT = dev
SNS_TOPIC_ARN = arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts
CIRCUIT_BREAKER_TABLE = pipeline-circuit-breaker
MAX_RETRIES = 3
CIRCUIT_BREAKER_THRESHOLD = 5
CIRCUIT_BREAKER_TIMEOUT_MINUTES = 30
```

---

## 4.6 Create DynamoDB Tables

### Circuit Breaker Table

```bash
aws dynamodb create-table \
    --table-name pipeline-circuit-breaker \
    --attribute-definitions \
        AttributeName=component_name,AttributeType=S \
    --key-schema \
        AttributeName=component_name,KeyType=HASH \
    --billing-mode PAY_PER_REQUEST
```

### Job Tracking Table

```bash
aws dynamodb create-table \
    --table-name pipeline-job-tracking \
    --attribute-definitions \
        AttributeName=zone,AttributeType=S \
    --key-schema \
        AttributeName=zone,KeyType=HASH \
    --billing-mode PAY_PER_REQUEST
```

---

## 4.7 Create EventBridge Rules

### Glue Job State Change Rule

```bash
aws events put-rule \
    --name cement-plant-glue-state-change \
    --description "Trigger self-healing on Glue job failures" \
    --event-pattern '{
        "source": ["aws.glue"],
        "detail-type": ["Glue Job State Change"],
        "detail": {
            "jobName": [{"prefix": "cement-plant-"}],
            "state": ["FAILED", "TIMEOUT", "ERROR"]
        }
    }'

aws events put-targets \
    --rule cement-plant-glue-state-change \
    --targets '[{
        "Id": "self-healing",
        "Arn": "arn:aws:lambda:us-east-1:ACCOUNT:function:cement-plant-self-healing"
    }]'
```

### Scheduled Flush Rule

```bash
aws events put-rule \
    --name cement-plant-scheduled-flush \
    --description "Flush pending files every 5 minutes" \
    --schedule-expression "rate(5 minutes)"

aws events put-targets \
    --rule cement-plant-scheduled-flush \
    --targets '[{
        "Id": "pipeline-trigger",
        "Arn": "arn:aws:lambda:us-east-1:ACCOUNT:function:cement-plant-pipeline-trigger",
        "Input": "{\"action\": \"scheduled_flush\"}"
    }]'
```

---

## 4.8 Create SQS Dead Letter Queue

```bash
# Create DLQ
aws sqs create-queue \
    --queue-name cement-plant-dlq \
    --attributes '{
        "MessageRetentionPeriod": "1209600",
        "VisibilityTimeout": "300"
    }'

# Create redrive policy alarm
aws cloudwatch put-metric-alarm \
    --alarm-name cement-plant-dlq-messages \
    --metric-name ApproximateNumberOfMessagesVisible \
    --namespace AWS/SQS \
    --statistic Sum \
    --period 300 \
    --threshold 10 \
    --comparison-operator GreaterThanThreshold \
    --dimensions Name=QueueName,Value=cement-plant-dlq \
    --evaluation-periods 1 \
    --alarm-actions arn:aws:sns:us-east-1:ACCOUNT:alerts
```

---

## 4.9 Create SNS Topic for Alerts

```bash
# Create topic
aws sns create-topic --name cement-plant-alerts

# Subscribe email
aws sns subscribe \
    --topic-arn arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts \
    --protocol email \
    --notification-endpoint your-email@example.com
```

---

## 4.10 Testing Lambda Functions

### Test Kafka Consumer
```bash
# Invoke with test event
aws lambda invoke \
    --function-name cement-plant-kafka-consumer \
    --payload file://test_events/kafka_event.json \
    --cli-binary-format raw-in-base64-out \
    response.json

cat response.json
```

### Test Pipeline Trigger
```bash
# Invoke with S3 event
aws lambda invoke \
    --function-name cement-plant-pipeline-trigger \
    --payload file://test_events/s3_event.json \
    --cli-binary-format raw-in-base64-out \
    response.json
```

### Test Self-Healing
```bash
# Invoke with Glue failure event
aws lambda invoke \
    --function-name cement-plant-self-healing \
    --payload file://test_events/glue_failure.json \
    --cli-binary-format raw-in-base64-out \
    response.json
```

---

## 4.11 Lambda Layers (Optional)

Create a layer for shared dependencies:

```bash
# Create layer
mkdir -p python
pip install kafka-python boto3 -t python/
zip -r lambda_layer.zip python

aws lambda publish-layer-version \
    --layer-name cement-plant-common \
    --zip-file fileb://lambda_layer.zip \
    --compatible-runtimes python3.11
```

---

## Cost Optimization

1. **Right-size Memory**
   - Start with 128 MB
   - Use AWS Lambda Power Tuning

2. **Use Provisioned Concurrency** (for consistent latency)
   ```bash
   aws lambda put-provisioned-concurrency-config \
       --function-name cement-plant-kafka-consumer \
       --qualifier prod \
       --provisioned-concurrent-executions 5
   ```

3. **ARM Architecture**
   - 20% cheaper
   - Use for new functions

---

## Next Steps
- [Step 5: Create Redshift Serverless](05_create_redshift.md)
