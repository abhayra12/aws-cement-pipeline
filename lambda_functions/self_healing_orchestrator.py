"""
Self-Healing Orchestrator Lambda
================================
Monitors pipeline health and triggers automatic remediation.
Implements circuit breaker patterns and automatic recovery.

Features:
- Monitors CloudWatch alarms
- Triggers remediation workflows
- Circuit breaker for repeated failures
- Slack/SNS notifications
- Automatic Glue job retries
"""

import json
import boto3
import os
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
from dataclasses import dataclass
from enum import Enum

# AWS clients
glue_client = boto3.client('glue')
s3_client = boto3.client('s3')
cloudwatch = boto3.client('cloudwatch')
sns = boto3.client('sns')
dynamodb = boto3.resource('dynamodb')
sfn = boto3.client('stepfunctions')

# Environment variables
ENVIRONMENT = os.environ.get('ENVIRONMENT', 'dev')
SNS_TOPIC_ARN = os.environ.get('SNS_TOPIC_ARN', '')
CIRCUIT_BREAKER_TABLE = os.environ.get('CIRCUIT_BREAKER_TABLE', 'pipeline-circuit-breaker')
MAX_RETRIES = int(os.environ.get('MAX_RETRIES', '3'))
CIRCUIT_BREAKER_THRESHOLD = int(os.environ.get('CIRCUIT_BREAKER_THRESHOLD', '5'))
CIRCUIT_BREAKER_TIMEOUT_MINUTES = int(os.environ.get('CIRCUIT_BREAKER_TIMEOUT_MINUTES', '30'))


class FailureType(Enum):
    """Types of pipeline failures."""
    GLUE_JOB_FAILED = "glue_job_failed"
    DATA_QUALITY_THRESHOLD = "data_quality_threshold"
    S3_ACCESS_ERROR = "s3_access_error"
    KAFKA_LAG_HIGH = "kafka_lag_high"
    SCHEMA_VALIDATION_FAILURE = "schema_validation_failure"
    ANOMALY_SPIKE = "anomaly_spike"


class CircuitState(Enum):
    """Circuit breaker states."""
    CLOSED = "closed"      # Normal operation
    OPEN = "open"          # Failures exceeded threshold, blocking
    HALF_OPEN = "half_open"  # Testing if service recovered


@dataclass
class PipelineEvent:
    """Represents a pipeline event/failure."""
    event_type: str
    source: str
    timestamp: str
    details: Dict[str, Any]
    severity: str  # INFO, WARNING, CRITICAL


class CircuitBreaker:
    """Implements circuit breaker pattern for pipeline components."""
    
    def __init__(self, component_name: str):
        self.component_name = component_name
        self.table = dynamodb.Table(CIRCUIT_BREAKER_TABLE)
    
    def get_state(self) -> Dict:
        """Get current circuit state."""
        try:
            response = self.table.get_item(
                Key={'component_name': self.component_name}
            )
            return response.get('Item', {
                'state': CircuitState.CLOSED.value,
                'failure_count': 0,
                'last_failure': None,
                'last_success': None
            })
        except Exception as e:
            print(f"Error getting circuit state: {e}")
            return {'state': CircuitState.CLOSED.value, 'failure_count': 0}
    
    def record_failure(self) -> CircuitState:
        """Record a failure and update circuit state."""
        current = self.get_state()
        failure_count = current.get('failure_count', 0) + 1
        
        new_state = CircuitState.CLOSED
        if failure_count >= CIRCUIT_BREAKER_THRESHOLD:
            new_state = CircuitState.OPEN
        
        self.table.put_item(
            Item={
                'component_name': self.component_name,
                'state': new_state.value,
                'failure_count': failure_count,
                'last_failure': datetime.utcnow().isoformat(),
                'last_success': current.get('last_success'),
                'opened_at': datetime.utcnow().isoformat() if new_state == CircuitState.OPEN else current.get('opened_at')
            }
        )
        
        return new_state
    
    def record_success(self):
        """Record a success and reset circuit."""
        self.table.put_item(
            Item={
                'component_name': self.component_name,
                'state': CircuitState.CLOSED.value,
                'failure_count': 0,
                'last_failure': None,
                'last_success': datetime.utcnow().isoformat()
            }
        )
    
    def should_allow_request(self) -> bool:
        """Check if request should be allowed."""
        current = self.get_state()
        state = CircuitState(current.get('state', 'closed'))
        
        if state == CircuitState.CLOSED:
            return True
        
        if state == CircuitState.OPEN:
            # Check if timeout has passed
            opened_at = current.get('opened_at')
            if opened_at:
                opened_time = datetime.fromisoformat(opened_at)
                if datetime.utcnow() - opened_time > timedelta(minutes=CIRCUIT_BREAKER_TIMEOUT_MINUTES):
                    # Transition to half-open
                    self.table.update_item(
                        Key={'component_name': self.component_name},
                        UpdateExpression='SET #state = :state',
                        ExpressionAttributeNames={'#state': 'state'},
                        ExpressionAttributeValues={':state': CircuitState.HALF_OPEN.value}
                    )
                    return True
            return False
        
        # Half-open: allow one request
        return True


class RemediationEngine:
    """Handles automatic remediation of pipeline failures."""
    
    REMEDIATION_STRATEGIES = {
        FailureType.GLUE_JOB_FAILED: "retry_glue_job",
        FailureType.DATA_QUALITY_THRESHOLD: "trigger_reprocessing",
        FailureType.S3_ACCESS_ERROR: "check_permissions",
        FailureType.KAFKA_LAG_HIGH: "scale_consumers",
        FailureType.SCHEMA_VALIDATION_FAILURE: "quarantine_and_alert",
        FailureType.ANOMALY_SPIKE: "trigger_investigation",
    }
    
    def __init__(self):
        self.actions_taken = []
    
    def remediate(self, event: PipelineEvent) -> Dict[str, Any]:
        """Execute remediation for an event."""
        failure_type = self._classify_failure(event)
        strategy = self.REMEDIATION_STRATEGIES.get(failure_type)
        
        if not strategy:
            return {"status": "no_remediation", "reason": "Unknown failure type"}
        
        # Check circuit breaker
        circuit = CircuitBreaker(event.source)
        if not circuit.should_allow_request():
            return {
                "status": "circuit_open",
                "reason": f"Circuit breaker open for {event.source}"
            }
        
        # Execute remediation
        remediation_method = getattr(self, strategy, None)
        if remediation_method:
            try:
                result = remediation_method(event)
                if result.get("success"):
                    circuit.record_success()
                else:
                    circuit.record_failure()
                return result
            except Exception as e:
                circuit.record_failure()
                return {"status": "error", "error": str(e)}
        
        return {"status": "no_handler", "strategy": strategy}
    
    def _classify_failure(self, event: PipelineEvent) -> Optional[FailureType]:
        """Classify the failure type from event."""
        event_type = event.event_type.lower()
        
        if "glue" in event_type and "failed" in event_type:
            return FailureType.GLUE_JOB_FAILED
        elif "quality" in event_type:
            return FailureType.DATA_QUALITY_THRESHOLD
        elif "s3" in event_type or "access" in event_type:
            return FailureType.S3_ACCESS_ERROR
        elif "kafka" in event_type or "lag" in event_type:
            return FailureType.KAFKA_LAG_HIGH
        elif "schema" in event_type or "validation" in event_type:
            return FailureType.SCHEMA_VALIDATION_FAILURE
        elif "anomaly" in event_type:
            return FailureType.ANOMALY_SPIKE
        
        return None
    
    def retry_glue_job(self, event: PipelineEvent) -> Dict:
        """Retry a failed Glue job."""
        job_name = event.details.get("job_name")
        job_run_id = event.details.get("job_run_id")
        
        if not job_name:
            return {"success": False, "reason": "No job name provided"}
        
        # Get original job run details
        try:
            run_details = glue_client.get_job_run(
                JobName=job_name,
                RunId=job_run_id
            )
            original_args = run_details['JobRun'].get('Arguments', {})
        except Exception as e:
            original_args = {}
        
        # Start new run
        try:
            response = glue_client.start_job_run(
                JobName=job_name,
                Arguments=original_args
            )
            
            return {
                "success": True,
                "action": "retry_glue_job",
                "new_run_id": response['JobRunId'],
                "job_name": job_name
            }
        except Exception as e:
            return {"success": False, "error": str(e)}
    
    def trigger_reprocessing(self, event: PipelineEvent) -> Dict:
        """Trigger reprocessing of failed data."""
        source_path = event.details.get("source_path")
        
        if not source_path:
            return {"success": False, "reason": "No source path"}
        
        # Start data quality job with reprocessing flag
        try:
            response = glue_client.start_job_run(
                JobName="cement-plant-data-quality-job",
                Arguments={
                    "--source_path": source_path,
                    "--reprocess": "true",
                    "--quarantine_path": "s3://cement-plant-quarantine-zone/reprocess/"
                }
            )
            
            return {
                "success": True,
                "action": "trigger_reprocessing",
                "run_id": response['JobRunId']
            }
        except Exception as e:
            return {"success": False, "error": str(e)}
    
    def quarantine_and_alert(self, event: PipelineEvent) -> Dict:
        """Quarantine bad data and send alert."""
        # Data is already quarantined by validation job
        # Just send alert
        self._send_alert(
            subject=f"[{ENVIRONMENT.upper()}] Schema Validation Failure",
            message=json.dumps(event.details, indent=2),
            severity=event.severity
        )
        
        return {
            "success": True,
            "action": "quarantine_and_alert",
            "alert_sent": True
        }
    
    def trigger_investigation(self, event: PipelineEvent) -> Dict:
        """Trigger anomaly investigation workflow."""
        # Could trigger Step Functions workflow for investigation
        self._send_alert(
            subject=f"[{ENVIRONMENT.upper()}] Anomaly Investigation Required",
            message=f"High anomaly rate detected.\n\nDetails:\n{json.dumps(event.details, indent=2)}",
            severity="WARNING"
        )
        
        return {
            "success": True,
            "action": "trigger_investigation",
            "alert_sent": True
        }
    
    def scale_consumers(self, event: PipelineEvent) -> Dict:
        """Scale Kafka consumers (placeholder for actual scaling logic)."""
        # In a real implementation, this might:
        # - Update Lambda concurrency
        # - Scale ECS tasks
        # - Adjust EMR cluster size
        
        return {
            "success": True,
            "action": "scale_consumers",
            "note": "Manual scaling required for EC2-based Kafka"
        }
    
    def check_permissions(self, event: PipelineEvent) -> Dict:
        """Check S3 permissions (diagnostic action)."""
        bucket = event.details.get("bucket")
        
        # This is a diagnostic action - just alerts
        self._send_alert(
            subject=f"[{ENVIRONMENT.upper()}] S3 Access Error",
            message=f"S3 access error detected for bucket: {bucket}\n\nCheck IAM permissions.",
            severity="CRITICAL"
        )
        
        return {
            "success": True,
            "action": "check_permissions",
            "alert_sent": True
        }
    
    def _send_alert(self, subject: str, message: str, severity: str):
        """Send alert via SNS."""
        if SNS_TOPIC_ARN:
            try:
                sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject,
                    Message=message,
                    MessageAttributes={
                        'severity': {
                            'DataType': 'String',
                            'StringValue': severity
                        }
                    }
                )
            except Exception as e:
                print(f"Failed to send SNS alert: {e}")


def parse_cloudwatch_event(event: Dict) -> PipelineEvent:
    """Parse CloudWatch Event into PipelineEvent."""
    detail = event.get('detail', {})
    source = event.get('source', 'unknown')
    
    # Handle different event sources
    if source == 'aws.glue':
        return PipelineEvent(
            event_type=detail.get('state', 'unknown'),
            source=detail.get('jobName', 'unknown'),
            timestamp=event.get('time', datetime.utcnow().isoformat()),
            details={
                'job_name': detail.get('jobName'),
                'job_run_id': detail.get('jobRunId'),
                'state': detail.get('state'),
                'message': detail.get('message')
            },
            severity='CRITICAL' if detail.get('state') == 'FAILED' else 'INFO'
        )
    
    elif 'alarm' in source.lower() or event.get('detail-type') == 'CloudWatch Alarm State Change':
        return PipelineEvent(
            event_type='cloudwatch_alarm',
            source=detail.get('alarmName', 'unknown'),
            timestamp=event.get('time', datetime.utcnow().isoformat()),
            details={
                'alarm_name': detail.get('alarmName'),
                'state': detail.get('state', {}).get('value'),
                'reason': detail.get('state', {}).get('reason')
            },
            severity='CRITICAL' if detail.get('state', {}).get('value') == 'ALARM' else 'INFO'
        )
    
    # Generic event
    return PipelineEvent(
        event_type=event.get('detail-type', 'unknown'),
        source=source,
        timestamp=event.get('time', datetime.utcnow().isoformat()),
        details=detail,
        severity='WARNING'
    )


def lambda_handler(event: Dict, context) -> Dict:
    """
    Lambda handler for self-healing orchestration.
    
    Triggered by:
    - CloudWatch Events (Glue job state changes)
    - CloudWatch Alarms
    - EventBridge rules
    - Step Functions
    """
    print(f"Received event: {json.dumps(event)}")
    
    try:
        # Parse event
        pipeline_event = parse_cloudwatch_event(event)
        
        print(f"Parsed event: {pipeline_event}")
        
        # Skip if not a failure
        if pipeline_event.severity == 'INFO':
            return {
                'statusCode': 200,
                'body': {'status': 'skipped', 'reason': 'Not a failure event'}
            }
        
        # Execute remediation
        engine = RemediationEngine()
        result = engine.remediate(pipeline_event)
        
        print(f"Remediation result: {result}")
        
        # Log to CloudWatch
        cloudwatch.put_metric_data(
            Namespace='CementPlant/SelfHealing',
            MetricData=[
                {
                    'MetricName': 'RemediationAttempts',
                    'Value': 1,
                    'Unit': 'Count',
                    'Dimensions': [
                        {'Name': 'Source', 'Value': pipeline_event.source},
                        {'Name': 'Status', 'Value': result.get('status', 'unknown')}
                    ]
                }
            ]
        )
        
        return {
            'statusCode': 200,
            'body': result
        }
        
    except Exception as e:
        print(f"Error in self-healing handler: {e}")
        return {
            'statusCode': 500,
            'body': {'error': str(e)}
        }


# For local testing
if __name__ == "__main__":
    # Test Glue job failure event
    test_event = {
        "version": "0",
        "id": "test-event-id",
        "detail-type": "Glue Job State Change",
        "source": "aws.glue",
        "time": datetime.utcnow().isoformat(),
        "detail": {
            "jobName": "cement-plant-data-quality-job",
            "jobRunId": "jr_test123",
            "state": "FAILED",
            "message": "Job failed due to OOM"
        }
    }
    
    result = lambda_handler(test_event, None)
    print(json.dumps(result, indent=2))
