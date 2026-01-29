"""
Crusher Sensor Data Producer
============================
Simulates sensor readings from cement plant crushers.
Produces data to Kafka topics for downstream processing.

Sensors simulated:
- Motor current
- Vibration (bearing, housing)
- Throughput rate
- Particle size
- Power consumption

Usage:
    python crusher_sensor_producer.py --bootstrap-servers localhost:9093 --duration 3600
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

try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError
except ImportError:
    print("Please install kafka-python: pip install kafka-python")
    sys.exit(1)

from config import (
    TOPICS, CRUSHER_SENSORS, EQUIPMENT, ANOMALY_SETTINGS, PRODUCER_SETTINGS
)


@dataclass
class CrusherReading:
    """Represents a crusher sensor reading."""
    reading_id: str
    sensor_id: str
    equipment_id: str
    equipment_name: str
    equipment_type: str  # jaw_crusher, hammer_crusher, etc.
    sensor_type: str
    reading_timestamp: str
    value: float
    unit: str
    quality_flag: str
    is_anomaly: bool
    anomaly_type: Optional[str]
    operating_mode: str  # RUNNING, IDLE, MAINTENANCE
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
    
    def to_json(self) -> str:
        return json.dumps(self.to_dict())


class CrusherStateManager:
    """Manages crusher operating states."""
    
    STATES = ["RUNNING", "RUNNING", "RUNNING", "RUNNING", "IDLE", "MAINTENANCE"]
    
    def __init__(self):
        self.equipment_states: Dict[str, str] = {}
        self.state_duration: Dict[str, int] = {}
    
    def get_state(self, equipment_id: str) -> str:
        if equipment_id not in self.equipment_states:
            self.equipment_states[equipment_id] = "RUNNING"
            self.state_duration[equipment_id] = random.randint(60, 300)
        
        self.state_duration[equipment_id] -= 1
        
        if self.state_duration[equipment_id] <= 0:
            # Transition to new state
            if self.equipment_states[equipment_id] == "RUNNING":
                new_state = random.choices(
                    ["RUNNING", "IDLE", "MAINTENANCE"],
                    weights=[0.7, 0.2, 0.1]
                )[0]
            else:
                new_state = "RUNNING"
            
            self.equipment_states[equipment_id] = new_state
            self.state_duration[equipment_id] = random.randint(30, 180)
        
        return self.equipment_states[equipment_id]


class AnomalyInjector:
    """Injects anomalies for crusher sensors."""
    
    CRUSHER_SPECIFIC_ANOMALIES = [
        "high_vibration",
        "bearing_failure",
        "motor_overload",
        "throughput_drop",
        "particle_size_variance"
    ]
    
    def __init__(self, probability: float = 0.02):
        self.probability = probability
    
    def should_inject(self, sensor_type: str) -> bool:
        # Higher probability for vibration sensors (early failure indicators)
        if "vibration" in sensor_type.lower():
            return random.random() < self.probability * 1.5
        return random.random() < self.probability
    
    def inject(self, sensor_type: str, normal_value: float,
               sensor_config: Dict) -> tuple[float, str, str]:
        """Inject crusher-specific anomaly."""
        
        if "vibration" in sensor_type.lower():
            # Vibration spikes indicate bearing issues
            value = normal_value * random.uniform(2.5, 4.0)
            return value, "BAD", "high_vibration"
        
        elif "motor_current" in sensor_type.lower():
            # Motor overload
            value = sensor_config.get("max", normal_value * 1.3) * random.uniform(1.1, 1.3)
            return value, "BAD", "motor_overload"
        
        elif "throughput" in sensor_type.lower():
            # Throughput drop (material blockage)
            value = normal_value * random.uniform(0.3, 0.6)
            return value, "SUSPECT", "throughput_drop"
        
        elif "particle_size" in sensor_type.lower():
            # Particle size variance (wear on crusher plates)
            value = normal_value * random.uniform(1.3, 1.8)
            return value, "SUSPECT", "particle_size_variance"
        
        else:
            # Generic spike
            value = normal_value * random.uniform(1.5, 2.0)
            return value, "BAD", "spike"


class CrusherSensorProducer:
    """Produces crusher sensor data to Kafka."""
    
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
        
        self.state_manager = CrusherStateManager()
        self.anomaly_injector = AnomalyInjector(
            ANOMALY_SETTINGS["probability"]
        ) if inject_anomalies else None
        
        self.running = True
        self.messages_sent = 0
        self.errors = 0
        
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)
    
    def _shutdown(self, signum, frame):
        print("\nShutting down crusher producer...")
        self.running = False
    
    def generate_reading(self, equipment_id: str, equipment_type: str,
                         sensor_name: str, sensor_config: Dict,
                         operating_mode: str) -> CrusherReading:
        """Generate a single crusher sensor reading."""
        
        # Adjust values based on operating mode
        if operating_mode == "RUNNING":
            mean = sensor_config["normal_mean"]
            std = sensor_config["normal_std"]
        elif operating_mode == "IDLE":
            # Reduced values when idle
            mean = sensor_config["normal_mean"] * 0.1
            std = sensor_config["normal_std"] * 0.5
        else:  # MAINTENANCE
            mean = 0
            std = sensor_config["normal_std"] * 0.1
        
        normal_value = random.gauss(mean, std)
        normal_value = max(0, normal_value)  # Can't be negative
        
        # Check for anomaly
        value = normal_value
        quality_flag = "GOOD"
        is_anomaly = False
        anomaly_type = None
        
        sensor_id = f"{equipment_id}-{sensor_name.upper().replace('_', '-')}"
        
        if (operating_mode == "RUNNING" and self.anomaly_injector and 
            self.anomaly_injector.should_inject(sensor_name)):
            value, quality_flag, anomaly_type = self.anomaly_injector.inject(
                sensor_name, normal_value, sensor_config
            )
            is_anomaly = True
        
        # Get equipment name
        equipment_name = next(
            (eq["name"] for eq in EQUIPMENT["crushers"] if eq["id"] == equipment_id),
            equipment_id
        )
        
        return CrusherReading(
            reading_id=str(uuid.uuid4()),
            sensor_id=sensor_id,
            equipment_id=equipment_id,
            equipment_name=equipment_name,
            equipment_type=equipment_type,
            sensor_type=sensor_name,
            reading_timestamp=datetime.now(timezone.utc).isoformat(),
            value=round(value, 3),
            unit=sensor_config["unit"],
            quality_flag=quality_flag,
            is_anomaly=is_anomaly,
            anomaly_type=anomaly_type,
            operating_mode=operating_mode,
        )
    
    def generate_batch(self, equipment_id: str, equipment_type: str) -> List[CrusherReading]:
        """Generate batch of readings for all crusher sensors."""
        readings = []
        operating_mode = self.state_manager.get_state(equipment_id)
        sensors = CRUSHER_SENSORS.get(equipment_id, {})
        
        for sensor_name, sensor_config in sensors.items():
            reading = self.generate_reading(
                equipment_id, equipment_type, sensor_name, 
                sensor_config, operating_mode
            )
            readings.append(reading)
        
        return readings
    
    def send_reading(self, reading: CrusherReading) -> bool:
        """Send reading to Kafka topics."""
        try:
            # Main sensor topic
            self.producer.send(
                TOPICS["sensor_readings"],
                key=reading.equipment_id,
                value=reading.to_dict()
            )
            
            # Crusher-specific topic
            self.producer.send(
                TOPICS["crusher_sensors"],
                key=reading.equipment_id,
                value=reading.to_dict()
            )
            
            # Alerts for anomalies
            if reading.is_anomaly:
                alert = {
                    "alert_id": str(uuid.uuid4()),
                    "alert_type": "CRUSHER_ANOMALY",
                    "severity": "CRITICAL" if reading.quality_flag == "BAD" else "WARNING",
                    "equipment_id": reading.equipment_id,
                    "equipment_type": reading.equipment_type,
                    "sensor_id": reading.sensor_id,
                    "anomaly_type": reading.anomaly_type,
                    "value": reading.value,
                    "unit": reading.unit,
                    "operating_mode": reading.operating_mode,
                    "timestamp": reading.reading_timestamp,
                    "message": f"Crusher anomaly: {reading.anomaly_type} detected on {reading.equipment_name}"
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
        """Run the crusher producer."""
        settings = PRODUCER_SETTINGS["crusher"]
        interval = settings["interval_seconds"]
        
        start_time = time.time()
        equipment_list = [(eq["id"], eq["type"]) for eq in EQUIPMENT["crushers"]]
        
        print(f"Starting Crusher Sensor Producer")
        print(f"  Equipment: {[eq['name'] for eq in EQUIPMENT['crushers']]}")
        print(f"  Interval: {interval} seconds")
        print(f"  Duration: {duration_seconds or 'indefinite'} seconds")
        print("-" * 50)
        
        try:
            while self.running:
                if duration_seconds and (time.time() - start_time) >= duration_seconds:
                    break
                
                for equipment_id, equipment_type in equipment_list:
                    readings = self.generate_batch(equipment_id, equipment_type)
                    
                    for reading in readings:
                        self.send_reading(reading)
                        
                        if reading.is_anomaly:
                            print(f"\n⚠️  ANOMALY: {reading.sensor_id} = {reading.value:.2f} {reading.unit} ({reading.anomaly_type})")
                
                self.producer.flush()
                
                elapsed = time.time() - start_time
                print(f"\r[{elapsed:.0f}s] Messages: {self.messages_sent}, Errors: {self.errors}", end="")
                
                time.sleep(interval)
        
        finally:
            print(f"\n\nCrusher Producer stopped.")
            print(f"  Total messages: {self.messages_sent}")
            print(f"  Total errors: {self.errors}")
            self.producer.close()


def main():
    parser = argparse.ArgumentParser(description="Crusher Sensor Data Producer")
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
    
    producer = CrusherSensorProducer(
        bootstrap_servers=args.bootstrap_servers,
        inject_anomalies=not args.no_anomalies
    )
    
    producer.run(duration_seconds=args.duration)


if __name__ == "__main__":
    main()
