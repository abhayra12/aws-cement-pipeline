# Step 6: Create CloudWatch Monitoring & Alerting

This guide covers setting up comprehensive monitoring and alerting for the cement plant data pipeline.

## Prerequisites
- All pipeline components deployed
- SNS topic for alerts
- CloudWatch access

---

## 6.1 Create CloudWatch Dashboard

### Console Steps

1. **Go to CloudWatch → Dashboards → Create Dashboard**
   ```
   Dashboard Name: cement-plant-pipeline-dashboard
   ```

2. **Add Widgets**

### Dashboard JSON Template

```json
{
    "widgets": [
        {
            "type": "metric",
            "x": 0,
            "y": 0,
            "width": 12,
            "height": 6,
            "properties": {
                "title": "Kafka Consumer - Messages Processed",
                "metrics": [
                    ["CementPlant/KafkaConsumer", "RecordsProcessed", {"stat": "Sum"}],
                    ["CementPlant/KafkaConsumer", "RecordsQuarantined", {"stat": "Sum"}]
                ],
                "period": 300,
                "region": "us-east-1"
            }
        },
        {
            "type": "metric",
            "x": 12,
            "y": 0,
            "width": 12,
            "height": 6,
            "properties": {
                "title": "Data Quality Metrics",
                "metrics": [
                    ["CementPlant/DataQuality", "QualityPassRate", {"stat": "Average"}],
                    ["CementPlant/DataQuality", "RecordsPassed", {"stat": "Sum"}],
                    ["CementPlant/DataQuality", "RecordsFailed", {"stat": "Sum"}]
                ],
                "period": 300,
                "region": "us-east-1"
            }
        },
        {
            "type": "metric",
            "x": 0,
            "y": 6,
            "width": 12,
            "height": 6,
            "properties": {
                "title": "Anomaly Detection",
                "metrics": [
                    ["CementPlant/AnomalyDetection", "AnomaliesDetected", {"stat": "Sum"}],
                    ["CementPlant/AnomalyDetection", "CriticalAnomalies", {"stat": "Sum"}],
                    ["CementPlant/AnomalyDetection", "AnomalyRate", {"stat": "Average"}]
                ],
                "period": 300,
                "region": "us-east-1"
            }
        },
        {
            "type": "metric",
            "x": 12,
            "y": 6,
            "width": 12,
            "height": 6,
            "properties": {
                "title": "Self-Healing Actions",
                "metrics": [
                    ["CementPlant/SelfHealing", "RemediationAttempts", {"stat": "Sum"}]
                ],
                "period": 300,
                "region": "us-east-1"
            }
        },
        {
            "type": "metric",
            "x": 0,
            "y": 12,
            "width": 8,
            "height": 6,
            "properties": {
                "title": "Glue Jobs - Execution Time",
                "metrics": [
                    ["AWS/Glue", "glue.driver.aggregate.elapsedTime", "JobName", "cement-plant-schema-validation"],
                    ["AWS/Glue", "glue.driver.aggregate.elapsedTime", "JobName", "cement-plant-data-quality"],
                    ["AWS/Glue", "glue.driver.aggregate.elapsedTime", "JobName", "cement-plant-anomaly-detection"]
                ],
                "period": 3600,
                "region": "us-east-1",
                "stat": "Average"
            }
        },
        {
            "type": "metric",
            "x": 8,
            "y": 12,
            "width": 8,
            "height": 6,
            "properties": {
                "title": "Lambda Invocations",
                "metrics": [
                    ["AWS/Lambda", "Invocations", "FunctionName", "cement-plant-kafka-consumer"],
                    ["AWS/Lambda", "Invocations", "FunctionName", "cement-plant-pipeline-trigger"],
                    ["AWS/Lambda", "Invocations", "FunctionName", "cement-plant-self-healing"]
                ],
                "period": 300,
                "region": "us-east-1",
                "stat": "Sum"
            }
        },
        {
            "type": "metric",
            "x": 16,
            "y": 12,
            "width": 8,
            "height": 6,
            "properties": {
                "title": "Lambda Errors",
                "metrics": [
                    ["AWS/Lambda", "Errors", "FunctionName", "cement-plant-kafka-consumer"],
                    ["AWS/Lambda", "Errors", "FunctionName", "cement-plant-pipeline-trigger"],
                    ["AWS/Lambda", "Errors", "FunctionName", "cement-plant-self-healing"]
                ],
                "period": 300,
                "region": "us-east-1",
                "stat": "Sum"
            }
        },
        {
            "type": "metric",
            "x": 0,
            "y": 18,
            "width": 12,
            "height": 6,
            "properties": {
                "title": "S3 - Requests",
                "metrics": [
                    ["AWS/S3", "AllRequests", "BucketName", "cement-plant-raw-zone"],
                    ["AWS/S3", "AllRequests", "BucketName", "cement-plant-staging-zone"],
                    ["AWS/S3", "AllRequests", "BucketName", "cement-plant-curated-zone"]
                ],
                "period": 3600,
                "region": "us-east-1",
                "stat": "Sum"
            }
        },
        {
            "type": "metric",
            "x": 12,
            "y": 18,
            "width": 12,
            "height": 6,
            "properties": {
                "title": "Redshift Serverless - Compute",
                "metrics": [
                    ["AWS/Redshift-Serverless", "ComputeCapacity", "Workgroup", "cement-plant-workgroup"],
                    ["AWS/Redshift-Serverless", "DatabaseConnections", "Workgroup", "cement-plant-workgroup"]
                ],
                "period": 300,
                "region": "us-east-1",
                "stat": "Average"
            }
        }
    ]
}
```

### CLI to Create Dashboard

```bash
aws cloudwatch put-dashboard \
    --dashboard-name cement-plant-pipeline-dashboard \
    --dashboard-body file://dashboard.json
```

---

## 6.2 Create CloudWatch Alarms

### Critical Alarms

#### 1. Glue Job Failure

```bash
aws cloudwatch put-metric-alarm \
    --alarm-name cement-plant-glue-job-failed \
    --alarm-description "Critical: Glue ETL job failed" \
    --metric-name "glue.driver.aggregate.numFailedTasks" \
    --namespace "AWS/Glue" \
    --statistic Sum \
    --period 300 \
    --threshold 1 \
    --comparison-operator GreaterThanOrEqualToThreshold \
    --evaluation-periods 1 \
    --alarm-actions arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts \
    --dimensions Name=JobName,Value=cement-plant-schema-validation \
    --treat-missing-data notBreaching
```

#### 2. High Data Quality Failures

```bash
aws cloudwatch put-metric-alarm \
    --alarm-name cement-plant-quality-failure-rate \
    --alarm-description "Warning: Data quality failure rate above threshold" \
    --metric-name "QualityPassRate" \
    --namespace "CementPlant/DataQuality" \
    --statistic Average \
    --period 900 \
    --threshold 90 \
    --comparison-operator LessThanThreshold \
    --evaluation-periods 2 \
    --alarm-actions arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts
```

#### 3. Anomaly Spike

```bash
aws cloudwatch put-metric-alarm \
    --alarm-name cement-plant-anomaly-spike \
    --alarm-description "Critical: Unusual number of anomalies detected" \
    --metric-name "CriticalAnomalies" \
    --namespace "CementPlant/AnomalyDetection" \
    --statistic Sum \
    --period 300 \
    --threshold 50 \
    --comparison-operator GreaterThanThreshold \
    --evaluation-periods 1 \
    --alarm-actions arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts
```

#### 4. Lambda Errors

```bash
aws cloudwatch put-metric-alarm \
    --alarm-name cement-plant-lambda-errors \
    --alarm-description "Warning: Lambda function errors detected" \
    --metric-name Errors \
    --namespace AWS/Lambda \
    --statistic Sum \
    --period 300 \
    --threshold 5 \
    --comparison-operator GreaterThanThreshold \
    --evaluation-periods 2 \
    --alarm-actions arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts \
    --dimensions Name=FunctionName,Value=cement-plant-kafka-consumer
```

#### 5. DLQ Messages

```bash
aws cloudwatch put-metric-alarm \
    --alarm-name cement-plant-dlq-messages \
    --alarm-description "Warning: Messages in Dead Letter Queue" \
    --metric-name ApproximateNumberOfMessagesVisible \
    --namespace AWS/SQS \
    --statistic Sum \
    --period 300 \
    --threshold 10 \
    --comparison-operator GreaterThanThreshold \
    --evaluation-periods 1 \
    --alarm-actions arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts \
    --dimensions Name=QueueName,Value=cement-plant-dlq
```

#### 6. Redshift High Compute

```bash
aws cloudwatch put-metric-alarm \
    --alarm-name cement-plant-redshift-high-compute \
    --alarm-description "Warning: Redshift compute usage high" \
    --metric-name ComputeCapacity \
    --namespace AWS/Redshift-Serverless \
    --statistic Average \
    --period 300 \
    --threshold 400 \
    --comparison-operator GreaterThanThreshold \
    --evaluation-periods 3 \
    --alarm-actions arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts \
    --dimensions Name=Workgroup,Value=cement-plant-workgroup
```

---

## 6.3 Create Log Groups and Log Insights

### Create Log Groups

```bash
# Lambda logs are created automatically, but you can set retention
aws logs put-retention-policy \
    --log-group-name /aws/lambda/cement-plant-kafka-consumer \
    --retention-in-days 30

aws logs put-retention-policy \
    --log-group-name /aws/lambda/cement-plant-self-healing \
    --retention-in-days 30
```

### Useful Log Insights Queries

#### Find Errors in Lambda

```sql
fields @timestamp, @message
| filter @message like /ERROR|Exception|Failed/
| sort @timestamp desc
| limit 50
```

#### Anomaly Detection Summary

```sql
fields @timestamp, @message
| filter @message like /Anomalies Detected|Critical/
| parse @message "Anomalies Detected: *" as anomaly_count
| stats sum(anomaly_count) as total_anomalies by bin(1h)
```

#### Data Quality Metrics

```sql
fields @timestamp, @message
| filter @message like /Quality Check Results/
| parse @message "Passed: * (" as passed_count
| parse @message "Failed: * (" as failed_count
| stats avg(passed_count) as avg_passed, avg(failed_count) as avg_failed by bin(1h)
```

#### Self-Healing Actions

```sql
fields @timestamp, @message
| filter @message like /Remediation|Circuit/
| sort @timestamp desc
| limit 100
```

---

## 6.4 Create CloudWatch Anomaly Detection

Use ML-powered anomaly detection for dynamic thresholds:

```bash
aws cloudwatch put-anomaly-detector \
    --namespace "CementPlant/DataQuality" \
    --metric-name "QualityPassRate" \
    --stat "Average" \
    --configuration '{
        "ExcludedTimeRanges": []
    }'
```

### Create Alarm Based on Anomaly Detection

```bash
aws cloudwatch put-metric-alarm \
    --alarm-name cement-plant-quality-anomaly \
    --alarm-description "Quality pass rate anomaly detected" \
    --metrics '[
        {
            "Id": "m1",
            "MetricStat": {
                "Metric": {
                    "Namespace": "CementPlant/DataQuality",
                    "MetricName": "QualityPassRate"
                },
                "Period": 300,
                "Stat": "Average"
            }
        },
        {
            "Id": "ad1",
            "Expression": "ANOMALY_DETECTION_BAND(m1, 2)"
        }
    ]' \
    --threshold-metric-id ad1 \
    --comparison-operator LessThanLowerOrGreaterThanUpperThreshold \
    --evaluation-periods 2 \
    --alarm-actions arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts
```

---

## 6.5 Create Composite Alarms

Combine multiple alarms for better signal:

```bash
aws cloudwatch put-composite-alarm \
    --alarm-name cement-plant-pipeline-health \
    --alarm-description "Overall pipeline health indicator" \
    --alarm-rule 'ALARM(cement-plant-glue-job-failed) OR ALARM(cement-plant-quality-failure-rate) OR ALARM(cement-plant-anomaly-spike)' \
    --alarm-actions arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts
```

---

## 6.6 Set Up SNS Notifications

### Create SNS Topic

```bash
aws sns create-topic --name cement-plant-alerts
```

### Subscribe Endpoints

```bash
# Email subscription
aws sns subscribe \
    --topic-arn arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts \
    --protocol email \
    --notification-endpoint ops-team@company.com

# SMS subscription (for critical alerts)
aws sns subscribe \
    --topic-arn arn:aws:sns:us-east-1:ACCOUNT:cement-plant-critical \
    --protocol sms \
    --notification-endpoint +1234567890

# Lambda subscription (for automated response)
aws sns subscribe \
    --topic-arn arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts \
    --protocol lambda \
    --notification-endpoint arn:aws:lambda:us-east-1:ACCOUNT:function:cement-plant-self-healing
```

### Message Filtering

```bash
aws sns set-subscription-attributes \
    --subscription-arn arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts:xxx \
    --attribute-name FilterPolicy \
    --attribute-value '{"severity": ["CRITICAL"]}'
```

---

## 6.7 Create EventBridge Rules for Monitoring

### Pipeline State Change Notifications

```bash
aws events put-rule \
    --name cement-plant-glue-state-change \
    --description "Notify on Glue job state changes" \
    --event-pattern '{
        "source": ["aws.glue"],
        "detail-type": ["Glue Job State Change"],
        "detail": {
            "jobName": [{"prefix": "cement-plant-"}]
        }
    }'

aws events put-targets \
    --rule cement-plant-glue-state-change \
    --targets '[{
        "Id": "sns",
        "Arn": "arn:aws:sns:us-east-1:ACCOUNT:cement-plant-alerts"
    }]'
```

---

## 6.8 Cost Monitoring

### Create Cost Anomaly Monitor

1. Go to AWS Cost Explorer → Cost Anomaly Detection
2. Create Monitor:
   ```
   Monitor Type: AWS Service
   Services: All AWS services (or specific)
   Alert Threshold: 20% above expected
   ```

### Budget Alert

```bash
aws budgets create-budget \
    --account-id ACCOUNT \
    --budget '{
        "BudgetName": "cement-plant-monthly",
        "BudgetLimit": {
            "Amount": "100",
            "Unit": "USD"
        },
        "TimeUnit": "MONTHLY",
        "BudgetType": "COST"
    }' \
    --notifications-with-subscribers '[{
        "Notification": {
            "NotificationType": "ACTUAL",
            "ComparisonOperator": "GREATER_THAN",
            "Threshold": 80,
            "ThresholdType": "PERCENTAGE"
        },
        "Subscribers": [{
            "SubscriptionType": "EMAIL",
            "Address": "finance@company.com"
        }]
    }]'
```

---

## 6.9 Monitoring Best Practices

1. **Use Appropriate Periods**
   - Real-time metrics: 1 minute
   - Trend analysis: 5-15 minutes
   - Cost metrics: 1 hour or daily

2. **Set Meaningful Thresholds**
   - Base on historical data
   - Use anomaly detection for dynamic thresholds

3. **Avoid Alert Fatigue**
   - Use composite alarms
   - Implement severity levels
   - Set appropriate evaluation periods

4. **Document Runbooks**
   - Link runbooks to alarms
   - Include troubleshooting steps

5. **Regular Review**
   - Review alerts monthly
   - Adjust thresholds based on trends

---

## 6.10 Sample Runbook Links

Add runbook links to alarm descriptions:

```bash
aws cloudwatch put-metric-alarm \
    --alarm-name cement-plant-glue-job-failed \
    --alarm-description "Glue job failed. Runbook: https://wiki.company.com/runbooks/glue-failure" \
    ...
```

---

## Summary

You now have comprehensive monitoring for:
- ✅ Kafka consumer performance
- ✅ Data quality metrics
- ✅ Anomaly detection rates
- ✅ Self-healing actions
- ✅ Glue job execution
- ✅ Lambda health
- ✅ Redshift compute
- ✅ Cost monitoring

---

## Next Steps

The manual setup is complete! You can now:
1. Run the data producers to generate test data
2. Verify data flows through the pipeline
3. Check the dashboard for metrics
4. Test alerting by triggering failures

For infrastructure-as-code deployment, see:
- [Terraform Configuration](../terraform/)
