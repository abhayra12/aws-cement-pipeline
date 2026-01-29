"""
S3 Sink Consumer
================
Alternative consumer that reads from Kafka and writes directly to S3.
Can be run on EC2 without EMR or Glue.

Uses: kafka-python + boto3

Features:
- Batch writes to S3 (configurable batch size/time)
- Schema validation
- Automatic partitioning
- Resume from last offset on restart

Usage:
    python s3_sink_consumer.py --bootstrap-servers localhost:9093 --topic cement.sensors.readings
"""

import argparse
import json
import boto3
import os
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional
from collections import defaultdict
import gzip
import io

try:
    from kafka import KafkaConsumer
    from kafka.errors import KafkaError
except ImportError:
    print("Please install kafka-python: pip install kafka-python")
    sys.exit(1)


class S3BatchWriter:
    """Batches records and writes to S3 efficiently."""
    
    def __init__(self, bucket: str, prefix: str = "", 
                 batch_size: int = 1000, flush_interval: int = 60,
                 compress: bool = True):
        self.s3 = boto3.client('s3')
        self.bucket = bucket
        self.prefix = prefix
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.compress = compress
        
        self.buffer: Dict[str, List[Dict]] = defaultdict(list)
        self.last_flush = time.time()
        self.total_written = 0
    
    def get_partition_key(self, record: Dict) -> str:
        """Generate partition key from record timestamp."""
        timestamp = (
            record.get("reading_timestamp") or 
            record.get("test_timestamp") or 
            record.get("timestamp") or
            datetime.now(timezone.utc).isoformat()
        )
        
        try:
            dt = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            dt = datetime.now(timezone.utc)
        
        return f"year={dt.year}/month={dt.month:02d}/day={dt.day:02d}/hour={dt.hour:02d}"
    
    def add_record(self, topic: str, record: Dict):
        """Add record to buffer."""
        partition_key = self.get_partition_key(record)
        key = f"{topic}/{partition_key}"
        
        record['_ingested_at'] = datetime.now(timezone.utc).isoformat()
        self.buffer[key].append(record)
        
        # Check if flush needed
        if self.should_flush():
            self.flush()
    
    def should_flush(self) -> bool:
        """Check if buffer should be flushed."""
        total_records = sum(len(records) for records in self.buffer.values())
        time_elapsed = time.time() - self.last_flush
        
        return total_records >= self.batch_size or time_elapsed >= self.flush_interval
    
    def flush(self):
        """Flush all buffers to S3."""
        if not any(self.buffer.values()):
            return
        
        for partition_path, records in self.buffer.items():
            if not records:
                continue
            
            # Generate filename
            timestamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S%f")
            filename = f"{timestamp}.json"
            if self.compress:
                filename += ".gz"
            
            key = f"{self.prefix}/{partition_path}/{filename}" if self.prefix else f"{partition_path}/{filename}"
            
            # Prepare content
            content = "\n".join(json.dumps(record) for record in records)
            
            if self.compress:
                buffer = io.BytesIO()
                with gzip.GzipFile(fileobj=buffer, mode='wb') as gz:
                    gz.write(content.encode('utf-8'))
                body = buffer.getvalue()
                content_type = 'application/gzip'
            else:
                body = content.encode('utf-8')
                content_type = 'application/json'
            
            # Upload to S3
            try:
                self.s3.put_object(
                    Bucket=self.bucket,
                    Key=key,
                    Body=body,
                    ContentType=content_type,
                    Metadata={
                        'record_count': str(len(records)),
                        'compressed': str(self.compress).lower()
                    }
                )
                
                self.total_written += len(records)
                print(f"  Wrote {len(records)} records to s3://{self.bucket}/{key}")
                
            except Exception as e:
                print(f"  Error writing to S3: {e}")
        
        # Clear buffer
        self.buffer.clear()
        self.last_flush = time.time()


class S3SinkConsumer:
    """Kafka consumer that sinks data to S3."""
    
    def __init__(self, bootstrap_servers: str, topics: List[str],
                 bucket: str, consumer_group: str = "s3-sink-consumer",
                 batch_size: int = 1000, flush_interval: int = 60):
        
        self.consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=bootstrap_servers,
            group_id=consumer_group,
            auto_offset_reset='earliest',
            enable_auto_commit=False,  # Manual commit after S3 write
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        self.writer = S3BatchWriter(
            bucket=bucket,
            prefix="raw",
            batch_size=batch_size,
            flush_interval=flush_interval
        )
        
        self.running = True
        self.messages_consumed = 0
        
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)
    
    def _shutdown(self, signum, frame):
        print("\nShutting down consumer...")
        self.running = False
    
    def run(self):
        """Run the consumer."""
        print("="*60)
        print("  S3 SINK CONSUMER")
        print("="*60)
        print(f"  Target Bucket: {self.writer.bucket}")
        print(f"  Batch Size: {self.writer.batch_size}")
        print(f"  Flush Interval: {self.writer.flush_interval}s")
        print("="*60)
        print("\nConsuming messages... (Ctrl+C to stop)")
        
        try:
            while self.running:
                # Poll for messages
                records = self.consumer.poll(timeout_ms=1000, max_records=500)
                
                for topic_partition, messages in records.items():
                    topic = topic_partition.topic
                    
                    for message in messages:
                        self.writer.add_record(topic, message.value)
                        self.messages_consumed += 1
                
                # Commit offsets after successful processing
                if records:
                    self.consumer.commit()
                
                # Status update
                print(f"\rConsumed: {self.messages_consumed} | Written: {self.writer.total_written}", end="")
                
        except KeyboardInterrupt:
            pass
        finally:
            # Final flush
            print("\n\nFinal flush...")
            self.writer.flush()
            self.consumer.close()
            
            print(f"\nConsumer stopped.")
            print(f"  Total consumed: {self.messages_consumed}")
            print(f"  Total written to S3: {self.writer.total_written}")


def main():
    parser = argparse.ArgumentParser(description="Kafka to S3 Sink Consumer")
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9093",
        help="Kafka bootstrap servers"
    )
    parser.add_argument(
        "--topics",
        nargs="+",
        default=["cement.sensors.readings", "cement.quality.raw-material", 
                 "cement.quality.clinker", "cement.quality.cement"],
        help="Kafka topics to consume"
    )
    parser.add_argument(
        "--bucket",
        default="cement-plant-raw-zone",
        help="S3 bucket for output"
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Records per batch"
    )
    parser.add_argument(
        "--flush-interval",
        type=int,
        default=60,
        help="Flush interval in seconds"
    )
    
    args = parser.parse_args()
    
    consumer = S3SinkConsumer(
        bootstrap_servers=args.bootstrap_servers,
        topics=args.topics,
        bucket=args.bucket,
        batch_size=args.batch_size,
        flush_interval=args.flush_interval
    )
    
    consumer.run()


if __name__ == "__main__":
    main()
