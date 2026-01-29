"""
Pipeline Trigger Lambda
=======================
Triggers Glue ETL jobs based on S3 events.
Implements batch accumulation and deduplication.

Features:
- Batch multiple S3 events before triggering
- Deduplication of job runs
- Job dependency management
- Rate limiting
"""

import json
import boto3
import os
import hashlib
from datetime import datetime, timedelta
from typing import Dict, List, Any

# AWS clients
glue_client = boto3.client('glue')
s3_client = boto3.client('s3')
dynamodb = boto3.resource('dynamodb')

# Environment variables
ENVIRONMENT = os.environ.get('ENVIRONMENT', 'dev')
JOB_TRACKING_TABLE = os.environ.get('JOB_TRACKING_TABLE', 'pipeline-job-tracking')
MIN_BATCH_SIZE = int(os.environ.get('MIN_BATCH_SIZE', '100'))
MAX_WAIT_MINUTES = int(os.environ.get('MAX_WAIT_MINUTES', '5'))

# Job configurations
JOB_CONFIGS = {
    "raw": {
        "job_name": f"cement-plant-schema-validation-{ENVIRONMENT}",
        "next_job": "staging",
        "arguments": {
            "--data_type": "sensor_reading"
        }
    },
    "staging": {
        "job_name": f"cement-plant-data-quality-{ENVIRONMENT}",
        "next_job": "curated",
        "arguments": {
            "--data_type": "sensor_reading"
        }
    },
    "curated": {
        "job_name": f"cement-plant-anomaly-detection-{ENVIRONMENT}",
        "next_job": "redshift",
        "arguments": {}
    },
    "redshift": {
        "job_name": f"cement-plant-transform-load-{ENVIRONMENT}",
        "next_job": None,
        "arguments": {
            "--data_type": "sensor_reading"
        }
    }
}


class JobTracker:
    """Tracks job runs to prevent duplicates."""
    
    def __init__(self):
        self.table = dynamodb.Table(JOB_TRACKING_TABLE)
    
    def get_pending_files(self, zone: str) -> List[str]:
        """Get list of pending files for a zone."""
        try:
            response = self.table.get_item(
                Key={'zone': zone}
            )
            item = response.get('Item', {})
            return item.get('pending_files', [])
        except Exception as e:
            print(f"Error getting pending files: {e}")
            return []
    
    def add_pending_file(self, zone: str, file_path: str):
        """Add a file to pending list."""
        try:
            self.table.update_item(
                Key={'zone': zone},
                UpdateExpression='SET pending_files = list_append(if_not_exists(pending_files, :empty), :file), last_updated = :now',
                ExpressionAttributeValues={
                    ':empty': [],
                    ':file': [file_path],
                    ':now': datetime.utcnow().isoformat()
                }
            )
        except Exception as e:
            print(f"Error adding pending file: {e}")
    
    def clear_pending_files(self, zone: str):
        """Clear pending files after job triggered."""
        try:
            self.table.update_item(
                Key={'zone': zone},
                UpdateExpression='SET pending_files = :empty, last_cleared = :now',
                ExpressionAttributeValues={
                    ':empty': [],
                    ':now': datetime.utcnow().isoformat()
                }
            )
        except Exception as e:
            print(f"Error clearing pending files: {e}")
    
    def should_trigger_job(self, zone: str) -> tuple[bool, str]:
        """Determine if job should be triggered."""
        try:
            response = self.table.get_item(
                Key={'zone': zone}
            )
            item = response.get('Item', {})
            
            pending_files = item.get('pending_files', [])
            last_updated = item.get('last_updated')
            
            # Check batch size
            if len(pending_files) >= MIN_BATCH_SIZE:
                return True, "batch_size_reached"
            
            # Check time since last update
            if last_updated:
                last_time = datetime.fromisoformat(last_updated)
                if datetime.utcnow() - last_time > timedelta(minutes=MAX_WAIT_MINUTES):
                    if len(pending_files) > 0:
                        return True, "timeout_reached"
            
            return False, "waiting"
            
        except Exception as e:
            print(f"Error checking trigger condition: {e}")
            return False, "error"
    
    def is_job_running(self, job_name: str) -> bool:
        """Check if a job is currently running."""
        try:
            response = glue_client.get_job_runs(
                JobName=job_name,
                MaxResults=1
            )
            
            if response.get('JobRuns'):
                latest_run = response['JobRuns'][0]
                if latest_run['JobRunState'] in ['RUNNING', 'STARTING', 'WAITING']:
                    return True
            
            return False
            
        except Exception as e:
            print(f"Error checking job status: {e}")
            return False


def extract_zone_from_path(s3_path: str) -> str:
    """Extract zone from S3 path."""
    path_lower = s3_path.lower()
    
    if 'raw' in path_lower:
        return 'raw'
    elif 'staging' in path_lower:
        return 'staging'
    elif 'curated' in path_lower:
        return 'curated'
    else:
        return 'unknown'


def generate_batch_id(files: List[str]) -> str:
    """Generate unique batch ID from files."""
    content = '|'.join(sorted(files))
    return hashlib.md5(content.encode()).hexdigest()[:12]


def trigger_glue_job(zone: str, pending_files: List[str]) -> Dict:
    """Trigger appropriate Glue job for zone."""
    config = JOB_CONFIGS.get(zone)
    
    if not config:
        return {"triggered": False, "reason": f"No job configured for zone: {zone}"}
    
    job_name = config['job_name']
    
    # Check if job is already running
    tracker = JobTracker()
    if tracker.is_job_running(job_name):
        return {"triggered": False, "reason": "Job already running"}
    
    # Determine source path
    # Use the common prefix of all pending files
    if pending_files:
        # Extract bucket and find common prefix
        first_file = pending_files[0]
        parts = first_file.replace("s3://", "").split("/")
        bucket = parts[0]
        
        # Find common path components
        all_parts = [f.replace("s3://", "").split("/") for f in pending_files]
        common_parts = []
        for i in range(len(parts)):
            values = set(p[i] if i < len(p) else None for p in all_parts)
            if len(values) == 1 and None not in values:
                common_parts.append(parts[i])
            else:
                break
        
        source_path = f"s3://{'/'.join(common_parts)}/"
    else:
        source_path = f"s3://cement-plant-{zone}-zone/"
    
    # Build job arguments
    arguments = {
        '--source_path': source_path,
        '--staging_path': f"s3://cement-plant-staging-zone/{zone}_output/",
        '--quarantine_path': 's3://cement-plant-quarantine-zone/',
        '--output_path': f"s3://cement-plant-curated-zone/{zone}_output/",
        '--batch_id': generate_batch_id(pending_files),
        **config['arguments']
    }
    
    try:
        response = glue_client.start_job_run(
            JobName=job_name,
            Arguments=arguments
        )
        
        return {
            "triggered": True,
            "job_name": job_name,
            "run_id": response['JobRunId'],
            "source_path": source_path,
            "files_processed": len(pending_files)
        }
        
    except Exception as e:
        return {"triggered": False, "error": str(e)}


def process_s3_event(record: Dict) -> Dict:
    """Process a single S3 event record."""
    bucket = record['s3']['bucket']['name']
    key = record['s3']['object']['key']
    s3_path = f"s3://{bucket}/{key}"
    
    # Determine zone
    zone = extract_zone_from_path(s3_path)
    
    if zone == 'unknown':
        return {"processed": False, "reason": "Unknown zone", "path": s3_path}
    
    # Add to pending files
    tracker = JobTracker()
    tracker.add_pending_file(zone, s3_path)
    
    # Check if we should trigger
    should_trigger, reason = tracker.should_trigger_job(zone)
    
    if should_trigger:
        pending_files = tracker.get_pending_files(zone)
        result = trigger_glue_job(zone, pending_files)
        
        if result.get("triggered"):
            tracker.clear_pending_files(zone)
        
        return {
            "processed": True,
            "zone": zone,
            "trigger_reason": reason,
            "job_result": result
        }
    
    return {
        "processed": True,
        "zone": zone,
        "status": "queued",
        "reason": reason
    }


def lambda_handler(event: Dict, context) -> Dict:
    """
    Lambda handler for S3 event processing.
    
    Triggered by:
    - S3 Event Notifications
    - EventBridge rules for S3 events
    """
    print(f"Received event with {len(event.get('Records', []))} records")
    
    results = []
    
    for record in event.get('Records', []):
        try:
            # Handle S3 events
            if 's3' in record:
                result = process_s3_event(record)
                results.append(result)
            
            # Handle EventBridge wrapped events
            elif record.get('source') == 'aws.s3':
                # Convert EventBridge format to S3 format
                s3_record = {
                    's3': {
                        'bucket': {'name': record['detail']['bucket']['name']},
                        'object': {'key': record['detail']['object']['key']}
                    }
                }
                result = process_s3_event(s3_record)
                results.append(result)
                
        except Exception as e:
            results.append({
                "processed": False,
                "error": str(e),
                "record": str(record)[:200]
            })
    
    # Summary
    triggered_count = sum(1 for r in results if r.get('job_result', {}).get('triggered'))
    queued_count = sum(1 for r in results if r.get('status') == 'queued')
    error_count = sum(1 for r in results if 'error' in r)
    
    return {
        'statusCode': 200,
        'body': {
            'total_records': len(results),
            'jobs_triggered': triggered_count,
            'files_queued': queued_count,
            'errors': error_count,
            'results': results[:10]  # Limit response size
        }
    }


# For testing with scheduled trigger (flush pending files)
def scheduled_flush_handler(event: Dict, context) -> Dict:
    """Handler for scheduled flush of pending files."""
    tracker = JobTracker()
    results = []
    
    for zone in ['raw', 'staging', 'curated']:
        pending_files = tracker.get_pending_files(zone)
        
        if pending_files:
            result = trigger_glue_job(zone, pending_files)
            if result.get("triggered"):
                tracker.clear_pending_files(zone)
            results.append({
                "zone": zone,
                "files_count": len(pending_files),
                "result": result
            })
    
    return {
        'statusCode': 200,
        'body': results
    }
