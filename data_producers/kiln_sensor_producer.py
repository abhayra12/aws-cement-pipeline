"""
Kiln Sensor Data Producer
=========================
Simulates sensor readings from cement plant rotary kilns.
Produces data to Kafka topics for downstream processing.

Sensors simulated:
- Temperature readings (4 zones + shell)
- Rotation speed (RPM)
- Drive current
- Fuel flow rate
- Pressure readings

Usage:
    python kiln_sensor_producer.py --bootstrap-servers localhost:9093 --duration 3600
"""

import argparse
import json
import random
import time
import signal
import sys
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional
from dataclasses import dataclass, asdict
import uuid

# Kafka producer
try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError
except ImportError:
    print("Please install kafka-python: pip install kafka-python")
    sys.exit(1)

from config import (
    TOPICS, KILN_SENSORS, EQUIPMENT, ANOMALY_SETTINGS, PRODUCER_SETTINGS
)


@dataclass
class SensorReading:
    """Represents a single sensor reading."""
    reading_id: str
    sensor_id: str
    equipment_id: str
    equipment_name: str
    sensor_type: str
    reading_timestamp: str
    value: float
    unit: str
    quality_flag: str  # GOOD, SUSPECT, BAD
    is_anomaly: bool
    anomaly_type: Optional[str]
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
    
    def to_json(self) -> str:
        return json.dumps(self.to_dict())


class AnomalyInjector:
    """Injects anomalies into sensor readings for testing."""
    
    def __init__(self, probability: float = 0.02):
        self.probability = probability
        self.drift_state: Dict[str, float] = {}
        self.flatline_state: Dict[str, float] = {}
    
    def should_inject(self) -> bool:
        return random.random() < self.probability
    
    def inject(self, sensor_id: str, normal_value: float, 
               sensor_config: Dict) -> tuple[float, str, str]:
        """
        Inject an anomaly into the reading.
        Returns: (value, quality_flag, anomaly_type)
        """
        anomaly_type = random.choice(ANOMALY_SETTINGS["types"])
        
        if anomaly_type == "spike":
            # Sudden high value (20-50% above max threshold)
            max_val = sensor_config.get("max", normal_value * 1.5)
            value = max_val * random.uniform(1.2, 1.5)
            return value, "BAD", "spike"
        
        elif anomaly_type == "drop":
            # Sudden low value (20-50% below min threshold)
            min_val = sensor_config.get("min", normal_value * 0.5)
            value = min_val * random.uniform(0.5, 0.8)
            return value, "BAD", "drop"
        
        elif anomaly_type == "drift":
            # Gradual drift from normal
            if sensor_id not in self.drift_state:
                self.drift_state[sensor_id] = 0
            self.drift_state[sensor_id] += random.uniform(0.01, 0.03)
            drift_factor = 1 + self.drift_state[sensor_id]
            value = normal_value * drift_factor
            quality = "SUSPECT" if drift_factor < 1.1 else "BAD"
            return value, quality, "drift"
        
        elif anomaly_type == "flatline":
            # Sensor stuck at one value
            if sensor_id not in self.flatline_state:
                self.flatline_state[sensor_id] = normal_value
            return self.flatline_state[sensor_id], "SUSPECT", "flatline"
        
        elif anomaly_type == "noise":
            # Excessive noise
            noise = sensor_config.get("normal_std", 1) * random.uniform(3, 5)
            value = normal_value + random.choice([-1, 1]) * noise
            return value, "SUSPECT", "noise"
        
        return normal_value, "GOOD", None


class KilnSensorProducer:
    """Produces kiln sensor data to Kafka."""
    
    def __init__(self, bootstrap_servers: str, inject_anomalies: bool = True):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',
            retries=3,
            batch_size=16384,
            linger_ms=100,
        )
        
        self.anomaly_injector = AnomalyInjector(
            ANOMALY_SETTINGS["probability"]
        ) if inject_anomalies else None
        
        self.running = True
        self.messages_sent = 0
        self.errors = 0
        
        # Setup graceful shutdown
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)
    
    def _shutdown(self, signum, frame):
        print("\nShutting down producer...")
        self.running = False
    
    def generate_reading(self, equipment_id: str, sensor_name: str,
                         sensor_config: Dict) -> SensorReading:
        """Generate a single sensor reading."""
        
        # Generate normal value
        mean = sensor_config["normal_mean"]
        std = sensor_config["normal_std"]
        normal_value = random.gauss(mean, std)
        
        # Clamp to reasonable bounds
        min_val = sensor_config.get("min", mean - 4*std)
        max_val = sensor_config.get("max", mean + 4*std)
        normal_value = max(min_val, min(max_val, normal_value))
        
        # Check for anomaly injection
        value = normal_value
        quality_flag = "GOOD"
        is_anomaly = False
        anomaly_type = None
        
        sensor_id = f"{equipment_id}-{sensor_name.upper().replace('_', '-')}"
        
        if self.anomaly_injector and self.anomaly_injector.should_inject():
            value, quality_flag, anomaly_type = self.anomaly_injector.inject(
                sensor_id, normal_value, sensor_config
            )
            is_anomaly = True
        
        # Get equipment name
        equipment_name = next(
            (eq["name"] for eq in EQUIPMENT["kilns"] if eq["id"] == equipment_id),
            equipment_id
        )
        
        return SensorReading(
            reading_id=str(uuid.uuid4()),
            sensor_id=sensor_id,
            equipment_id=equipment_id,
            equipment_name=equipment_name,
            sensor_type=sensor_name,
            reading_timestamp=datetime.now(timezone.utc).isoformat(),
            value=round(value, 3),
            unit=sensor_config["unit"],
            quality_flag=quality_flag,
            is_anomaly=is_anomaly,
            anomaly_type=anomaly_type,
        )
    
    def generate_batch(self, equipment_id: str) -> List[SensorReading]:
        """Generate a batch of readings for all sensors on equipment."""
        readings = []
        sensors = KILN_SENSORS.get(equipment_id, {})
        
        for sensor_name, sensor_config in sensors.items():
            reading = self.generate_reading(equipment_id, sensor_name, sensor_config)
            readings.append(reading)
        
        return readings
    
    def send_reading(self, reading: SensorReading) -> bool:
        """Send a single reading to Kafka."""
        try:
            # Send to main sensor topic (partitioned by equipment_id)
            future = self.producer.send(
                TOPICS["sensor_readings"],
                key=reading.equipment_id,
                value=reading.to_dict()
            )
            
            # Also send to kiln-specific topic
            self.producer.send(
                TOPICS["kiln_sensors"],
                key=reading.equipment_id,
                value=reading.to_dict()
            )
            
            # If anomaly, also send to alerts topic
            if reading.is_anomaly:
                alert = {
                    "alert_id": str(uuid.uuid4()),
                    "alert_type": "SENSOR_ANOMALY",
                    "severity": "CRITICAL" if reading.quality_flag == "BAD" else "WARNING",
                    "equipment_id": reading.equipment_id,
                    "sensor_id": reading.sensor_id,
                    "anomaly_type": reading.anomaly_type,
                    "value": reading.value,
                    "unit": reading.unit,
                    "timestamp": reading.reading_timestamp,
                    "message": f"Anomaly detected: {reading.anomaly_type} on {reading.sensor_id}"
                }
                self.producer.send(
                    TOPICS["equipment_alerts"],
                    key=reading.equipment_id,
                    value=alert
                )
            
            self.messages_sent += 1
            return True
            
        except KafkaError as e:
            print(f"Error sending message: {e}")
            self.errors += 1
            return False
    
    def run(self, duration_seconds: Optional[int] = None):
        """Run the producer."""
        settings = PRODUCER_SETTINGS["kiln"]
        interval = settings["interval_seconds"]
        
        start_time = time.time()
        equipment_ids = [eq["id"] for eq in EQUIPMENT["kilns"]]
        
        print(f"Starting Kiln Sensor Producer")
        print(f"  Equipment: {equipment_ids}")
        print(f"  Interval: {interval} seconds")
        print(f"  Duration: {duration_seconds or 'indefinite'} seconds")
        print(f"  Anomaly injection: {'enabled' if self.anomaly_injector else 'disabled'}")
        print("-" * 50)
        
        try:
            while self.running:
                if duration_seconds and (time.time() - start_time) >= duration_seconds:
                    break
                
                for equipment_id in equipment_ids:
                    readings = self.generate_batch(equipment_id)
                    
                    for reading in readings:
                        self.send_reading(reading)
                        
                        if reading.is_anomaly:
                            print(f"⚠️  ANOMALY: {reading.sensor_id} = {reading.value} {reading.unit} ({reading.anomaly_type})")
                
                # Flush and show stats periodically
                self.producer.flush()
                
                elapsed = time.time() - start_time
                print(f"\r[{elapsed:.0f}s] Messages sent: {self.messages_sent}, Errors: {self.errors}", end="")
                
                time.sleep(interval)
        
        finally:
            print(f"\n\nProducer stopped.")
            print(f"  Total messages sent: {self.messages_sent}")
            print(f"  Total errors: {self.errors}")
            self.producer.close()


def main():
    parser = argparse.ArgumentParser(description="Kiln Sensor Data Producer")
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
    
    producer = KilnSensorProducer(
        bootstrap_servers=args.bootstrap_servers,
        inject_anomalies=not args.no_anomalies
    )
    
    producer.run(duration_seconds=args.duration)


if __name__ == "__main__":
    main()
