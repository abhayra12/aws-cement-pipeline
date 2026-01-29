"""
All-in-One Data Producer
========================
Runs all cement plant data producers simultaneously.
Produces sensor data and quality test data to Kafka.

Usage:
    python run_all_producers.py --bootstrap-servers localhost:9093 --duration 3600
"""

import argparse
import signal
import sys
import time
import threading
from datetime import datetime
from typing import Optional

try:
    from kafka import KafkaProducer
    from kafka.admin import KafkaAdminClient
    from kafka.errors import KafkaError, NoBrokersAvailable
except ImportError:
    print("Please install kafka-python: pip install kafka-python")
    sys.exit(1)

from kiln_sensor_producer import KilnSensorProducer
from crusher_sensor_producer import CrusherSensorProducer
from quality_producer import QualityProducer


class ProducerOrchestrator:
    """Orchestrates all producers to run concurrently."""
    
    def __init__(self, bootstrap_servers: str, inject_anomalies: bool = True):
        self.bootstrap_servers = bootstrap_servers
        self.inject_anomalies = inject_anomalies
        self.running = True
        self.threads = []
        self.producers = []
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)
    
    def _shutdown(self, signum, frame):
        print("\n\n" + "="*50)
        print("Shutting down all producers...")
        print("="*50)
        self.running = False
        
        # Stop all producers
        for producer in self.producers:
            producer.running = False
    
    def check_kafka_connection(self) -> bool:
        """Verify Kafka is accessible."""
        print(f"Checking Kafka connection at {self.bootstrap_servers}...")
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=self.bootstrap_servers,
                client_id='connection-check'
            )
            topics = admin.list_topics()
            print(f"✅ Connected to Kafka. Found {len(topics)} topics.")
            admin.close()
            return True
        except NoBrokersAvailable:
            print(f"❌ Cannot connect to Kafka at {self.bootstrap_servers}")
            print("   Make sure Kafka is running and accessible.")
            return False
        except Exception as e:
            print(f"❌ Error connecting to Kafka: {e}")
            return False
    
    def run_producer(self, producer, name: str, duration: Optional[int]):
        """Run a single producer in a thread."""
        try:
            print(f"  Starting {name}...")
            producer.run(duration_seconds=duration)
        except Exception as e:
            print(f"\n❌ Error in {name}: {e}")
    
    def run(self, duration_seconds: Optional[int] = None):
        """Run all producers."""
        print("="*60)
        print("  CEMENT PLANT DATA PRODUCER ORCHESTRATOR")
        print("="*60)
        print(f"  Bootstrap Servers: {self.bootstrap_servers}")
        print(f"  Anomaly Injection: {'Enabled' if self.inject_anomalies else 'Disabled'}")
        print(f"  Duration: {duration_seconds or 'Indefinite'} seconds")
        print("="*60)
        print()
        
        # Check Kafka connection first
        if not self.check_kafka_connection():
            print("\nExiting due to connection failure.")
            return
        
        print()
        print("Initializing producers...")
        
        # Create producers
        try:
            kiln_producer = KilnSensorProducer(
                self.bootstrap_servers, 
                self.inject_anomalies
            )
            crusher_producer = CrusherSensorProducer(
                self.bootstrap_servers, 
                self.inject_anomalies
            )
            quality_producer = QualityProducer(
                self.bootstrap_servers, 
                self.inject_anomalies
            )
            
            self.producers = [kiln_producer, crusher_producer, quality_producer]
            
        except Exception as e:
            print(f"❌ Error initializing producers: {e}")
            return
        
        print()
        print("Starting data generation...")
        print("-" * 60)
        
        # Create and start threads
        self.threads = [
            threading.Thread(
                target=self.run_producer, 
                args=(kiln_producer, "Kiln Sensor Producer", duration_seconds),
                name="kiln-producer"
            ),
            threading.Thread(
                target=self.run_producer, 
                args=(crusher_producer, "Crusher Sensor Producer", duration_seconds),
                name="crusher-producer"
            ),
            threading.Thread(
                target=self.run_producer, 
                args=(quality_producer, "Quality Lab Producer", duration_seconds),
                name="quality-producer"
            ),
        ]
        
        start_time = time.time()
        
        for thread in self.threads:
            thread.start()
        
        # Monitor progress
        try:
            while self.running:
                if duration_seconds and (time.time() - start_time) >= duration_seconds:
                    break
                
                # Check if all threads are still alive
                alive_count = sum(1 for t in self.threads if t.is_alive())
                if alive_count == 0:
                    break
                
                time.sleep(1)
        
        except KeyboardInterrupt:
            pass
        
        finally:
            # Signal all producers to stop
            for producer in self.producers:
                producer.running = False
            
            # Wait for threads to complete
            for thread in self.threads:
                thread.join(timeout=5)
            
            # Print summary
            print()
            print("="*60)
            print("  PRODUCTION SUMMARY")
            print("="*60)
            
            total_messages = 0
            total_errors = 0
            
            for name, producer in zip(
                ["Kiln Sensors", "Crusher Sensors", "Quality Lab"],
                self.producers
            ):
                print(f"  {name}:")
                print(f"    Messages sent: {producer.messages_sent}")
                print(f"    Errors: {producer.errors}")
                total_messages += producer.messages_sent
                total_errors += producer.errors
            
            print("-" * 60)
            print(f"  TOTAL MESSAGES: {total_messages}")
            print(f"  TOTAL ERRORS: {total_errors}")
            elapsed = time.time() - start_time
            print(f"  RUNTIME: {elapsed:.1f} seconds")
            print(f"  THROUGHPUT: {total_messages/elapsed:.1f} messages/second")
            print("="*60)


def main():
    parser = argparse.ArgumentParser(
        description="Run all Cement Plant Data Producers",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
    # Run indefinitely
    python run_all_producers.py --bootstrap-servers localhost:9093
    
    # Run for 1 hour
    python run_all_producers.py --duration 3600
    
    # Run without anomalies (clean data only)
    python run_all_producers.py --no-anomalies
        """
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9093",
        help="Kafka bootstrap servers (default: localhost:9093)"
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=None,
        help="Duration in seconds (default: run indefinitely)"
    )
    parser.add_argument(
        "--no-anomalies",
        action="store_true",
        help="Disable anomaly injection"
    )
    
    args = parser.parse_args()
    
    orchestrator = ProducerOrchestrator(
        bootstrap_servers=args.bootstrap_servers,
        inject_anomalies=not args.no_anomalies
    )
    
    orchestrator.run(duration_seconds=args.duration)


if __name__ == "__main__":
    main()
