"""
Lambda Kafka Consumer
=====================
AWS Lambda function that consumes messages from Kafka topics
and writes to S3 raw zone with schema validation.

This Lambda is triggered by Amazon MSK or self-managed Kafka.
For self-managed Kafka on EC2, use Lambda Event Source Mapping.

Features:
- Batch processing of Kafka messages
- Schema validation with quarantine for bad records
- Partitioned S3 writes (year/month/day/hour)
- Dead letter queue for failed processing
- CloudWatch metrics
"""

import json
import base64
import boto3
import os
from datetime import datetime
from typing import Dict, List, Any, Tuple
from dataclasses import dataclass

# Initialize AWS clients
s3_client = boto3.client('s3')
cloudwatch = boto3.client('cloudwatch')
sqs = boto3.client('sqs')

# Environment variables
RAW_BUCKET = os.environ.get('RAW_BUCKET', 'cement-plant-raw-zone')
QUARANTINE_BUCKET = os.environ.get('QUARANTINE_BUCKET', 'cement-plant-quarantine-zone')
DLQ_URL = os.environ.get('DLQ_URL', '')
ENVIRONMENT = os.environ.get('ENVIRONMENT', 'dev')


@dataclass
class ProcessingResult:
    """Result of processing a batch of records."""
    success_count: int
    quarantine_count: int
    error_count: int
    errors: List[str]


class SchemaValidator:
    """Validates incoming records against expected schemas."""
    
    # Required fields for each topic type
    SCHEMAS = {
        "sensor_reading": {
            "required": ["reading_id", "sensor_id", "equipment_id", "reading_timestamp", "value", "unit"],
            "optional": ["quality_flag", "is_anomaly", "anomaly_type"],
            "types": {
                "reading_id": str,
                "sensor_id": str,
                "equipment_id": str,
                "reading_timestamp": str,
                "value": (int, float),
                "unit": str,
            }
        },
        "quality_test": {
            "required": ["test_id", "batch_id", "test_type", "sample_id", "test_timestamp", "overall_status"],
            "optional": ["parameters", "out_of_spec_params"],
            "types": {
                "test_id": str,
                "batch_id": str,
                "test_type": str,
                "sample_id": str,
                "test_timestamp": str,
                "overall_status": str,
            }
        },
        "alert": {
            "required": ["alert_id", "alert_type", "severity", "timestamp", "message"],
            "optional": ["equipment_id", "sensor_id", "anomaly_type"],
            "types": {
                "alert_id": str,
                "alert_type": str,
                "severity": str,
                "timestamp": str,
                "message": str,
            }
        }
    }
    
    @classmethod
    def detect_schema_type(cls, topic: str) -> str:
        """Detect schema type based on topic name."""
        if "alert" in topic.lower():
            return "alert"
        elif "quality" in topic.lower():
            return "quality_test"
        else:
            return "sensor_reading"
    
    @classmethod
    def validate(cls, record: Dict, schema_type: str) -> Tuple[bool, List[str]]:
        """
        Validate a record against its schema.
        Returns (is_valid, list of errors)
        """
        errors = []
        schema = cls.SCHEMAS.get(schema_type)
        
        if not schema:
            return True, []  # Unknown schema, pass through
        
        # Check required fields
        for field in schema["required"]:
            if field not in record:
                errors.append(f"Missing required field: {field}")
            elif record[field] is None:
                errors.append(f"Null value for required field: {field}")
        
        # Check field types
        for field, expected_type in schema["types"].items():
            if field in record and record[field] is not None:
                if not isinstance(record[field], expected_type):
                    errors.append(
                        f"Invalid type for {field}: expected {expected_type}, "
                        f"got {type(record[field])}"
                    )
        
        # Additional validations
        if "reading_timestamp" in record:
            try:
                datetime.fromisoformat(record["reading_timestamp"].replace("Z", "+00:00"))
            except (ValueError, AttributeError):
                errors.append(f"Invalid timestamp format: {record.get('reading_timestamp')}")
        
        if "value" in record:
            if isinstance(record["value"], (int, float)):
                if record["value"] < -1e10 or record["value"] > 1e10:
                    errors.append(f"Value out of reasonable range: {record['value']}")
        
        return len(errors) == 0, errors


class S3Writer:
    """Handles writing records to S3 with proper partitioning."""
    
    @staticmethod
    def get_partition_path(timestamp: str, topic: str) -> str:
        """Generate S3 partition path from timestamp."""
        try:
            dt = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            dt = datetime.utcnow()
        
        return f"{topic}/year={dt.year}/month={dt.month:02d}/day={dt.day:02d}/hour={dt.hour:02d}"
    
    @staticmethod
    def write_batch(bucket: str, records: List[Dict], topic: str, prefix: str = "") -> str:
        """Write a batch of records to S3."""
        if not records:
            return ""
        
        # Get timestamp from first record for partitioning
        first_record = records[0]
        timestamp = first_record.get("reading_timestamp") or first_record.get("test_timestamp") or first_record.get("timestamp")
        
        partition_path = S3Writer.get_partition_path(timestamp, topic)
        
        # Generate unique filename
        batch_id = datetime.utcnow().strftime("%Y%m%d%H%M%S%f")
        filename = f"{batch_id}.json"
        
        key = f"{prefix}/{partition_path}/{filename}" if prefix else f"{partition_path}/{filename}"
        
        # Write as newline-delimited JSON
        body = "\n".join(json.dumps(record) for record in records)
        
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=body.encode('utf-8'),
            ContentType='application/json',
            Metadata={
                'record_count': str(len(records)),
                'topic': topic,
                'processed_at': datetime.utcnow().isoformat()
            }
        )
        
        return f"s3://{bucket}/{key}"


class MetricsPublisher:
    """Publishes custom metrics to CloudWatch."""
    
    @staticmethod
    def publish(namespace: str, metrics: Dict[str, int]):
        """Publish metrics to CloudWatch."""
        metric_data = []
        
        for name, value in metrics.items():
            metric_data.append({
                'MetricName': name,
                'Value': value,
                'Unit': 'Count',
                'Dimensions': [
                    {'Name': 'Environment', 'Value': ENVIRONMENT}
                ]
            })
        
        if metric_data:
            cloudwatch.put_metric_data(
                Namespace=namespace,
                MetricData=metric_data
            )


def send_to_dlq(record: Dict, error: str):
    """Send failed record to Dead Letter Queue."""
    if not DLQ_URL:
        return
    
    try:
        message = {
            'record': record,
            'error': error,
            'timestamp': datetime.utcnow().isoformat()
        }
        sqs.send_message(
            QueueUrl=DLQ_URL,
            MessageBody=json.dumps(message)
        )
    except Exception as e:
        print(f"Failed to send to DLQ: {e}")


def process_kafka_records(event: Dict) -> ProcessingResult:
    """Process a batch of Kafka records."""
    valid_records = {}  # Grouped by topic
    quarantine_records = []
    errors = []
    
    # Process each Kafka event record
    for topic_partition, records in event.get('records', {}).items():
        topic = topic_partition.rsplit('-', 1)[0]  # Remove partition suffix
        schema_type = SchemaValidator.detect_schema_type(topic)
        
        for record in records:
            try:
                # Decode Kafka message value
                value = base64.b64decode(record['value']).decode('utf-8')
                data = json.loads(value)
                
                # Add Kafka metadata
                data['_kafka_topic'] = topic
                data['_kafka_partition'] = record.get('partition')
                data['_kafka_offset'] = record.get('offset')
                data['_processed_at'] = datetime.utcnow().isoformat()
                
                # Validate schema
                is_valid, validation_errors = SchemaValidator.validate(data, schema_type)
                
                if is_valid:
                    if topic not in valid_records:
                        valid_records[topic] = []
                    valid_records[topic].append(data)
                else:
                    data['_validation_errors'] = validation_errors
                    quarantine_records.append(data)
                    
            except json.JSONDecodeError as e:
                error_msg = f"JSON decode error: {e}"
                errors.append(error_msg)
                send_to_dlq({'raw': record['value']}, error_msg)
            except Exception as e:
                error_msg = f"Processing error: {e}"
                errors.append(error_msg)
                send_to_dlq(record, error_msg)
    
    # Write valid records to raw zone
    success_count = 0
    for topic, records in valid_records.items():
        if records:
            s3_path = S3Writer.write_batch(RAW_BUCKET, records, topic)
            print(f"Wrote {len(records)} records to {s3_path}")
            success_count += len(records)
    
    # Write quarantine records
    if quarantine_records:
        s3_path = S3Writer.write_batch(QUARANTINE_BUCKET, quarantine_records, "schema_failures")
        print(f"Quarantined {len(quarantine_records)} records to {s3_path}")
    
    return ProcessingResult(
        success_count=success_count,
        quarantine_count=len(quarantine_records),
        error_count=len(errors),
        errors=errors
    )


def lambda_handler(event: Dict, context) -> Dict[str, Any]:
    """
    AWS Lambda handler for Kafka events.
    
    Triggered by MSK Event Source Mapping or Self-Managed Kafka.
    """
    print(f"Received event with {sum(len(r) for r in event.get('records', {}).values())} records")
    
    try:
        result = process_kafka_records(event)
        
        # Publish metrics
        MetricsPublisher.publish('CementPlant/KafkaConsumer', {
            'RecordsProcessed': result.success_count,
            'RecordsQuarantined': result.quarantine_count,
            'ProcessingErrors': result.error_count
        })
        
        response = {
            'statusCode': 200,
            'body': {
                'success_count': result.success_count,
                'quarantine_count': result.quarantine_count,
                'error_count': result.error_count
            }
        }
        
        if result.errors:
            response['body']['errors'] = result.errors[:10]  # Limit error list
        
        print(f"Processing complete: {result.success_count} success, "
              f"{result.quarantine_count} quarantined, {result.error_count} errors")
        
        return response
        
    except Exception as e:
        print(f"Lambda handler error: {e}")
        raise


# For local testing
if __name__ == "__main__":
    # Sample test event
    test_event = {
        "records": {
            "cement.sensors.readings-0": [
                {
                    "topic": "cement.sensors.readings",
                    "partition": 0,
                    "offset": 1,
                    "timestamp": 1699999999999,
                    "value": base64.b64encode(json.dumps({
                        "reading_id": "test-001",
                        "sensor_id": "KILN-001-TEMP-ZONE1",
                        "equipment_id": "KILN-001",
                        "reading_timestamp": datetime.utcnow().isoformat(),
                        "value": 1450.5,
                        "unit": "°C",
                        "quality_flag": "GOOD",
                        "is_anomaly": False
                    }).encode()).decode()
                }
            ]
        }
    }
    
    # Test locally (need AWS credentials configured)
    # result = lambda_handler(test_event, None)
    # print(json.dumps(result, indent=2))
