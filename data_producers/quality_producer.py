"""
Quality Lab Data Producer
=========================
Simulates quality test data from cement plant laboratory.
Produces quality control readings to Kafka topics.

Quality tests simulated:
- Raw material analysis (limestone, clay, iron ore)
- Clinker quality (free lime, C3S, C2S, C3A, C4AF)
- Cement strength tests (1-day, 3-day, 7-day, 28-day)
- Fineness (Blaine)
- Setting time (initial, final)

Usage:
    python quality_producer.py --bootstrap-servers localhost:9093 --duration 3600
"""

import argparse
import json
import random
import time
import signal
import sys
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, List, Optional
from dataclasses import dataclass, asdict, field
import uuid
from enum import Enum

try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError
except ImportError:
    print("Please install kafka-python: pip install kafka-python")
    sys.exit(1)

from config import (
    TOPICS, QUALITY_SPECS, EQUIPMENT, ANOMALY_SETTINGS, PRODUCER_SETTINGS
)


class TestType(Enum):
    RAW_MATERIAL = "raw_material"
    CLINKER = "clinker"
    CEMENT = "cement"


@dataclass
class QualityTest:
    """Represents a quality test result."""
    test_id: str
    batch_id: str
    test_type: str
    sample_id: str
    sample_location: str
    collection_timestamp: str
    test_timestamp: str
    parameters: Dict[str, Any]
    overall_status: str  # PASS, FAIL, MARGINAL
    out_of_spec_params: List[str]
    technician_id: str
    lab_id: str
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
    
    def to_json(self) -> str:
        return json.dumps(self.to_dict())


@dataclass
class RawMaterialTest(QualityTest):
    """Raw material quality test."""
    material_type: str = ""  # limestone, clay, iron_ore
    supplier_id: str = ""
    moisture_content: float = 0.0


@dataclass
class ClinkerTest(QualityTest):
    """Clinker quality test."""
    kiln_id: str = ""
    cooling_rate: float = 0.0
    burning_zone_temp: float = 0.0


@dataclass
class CementTest(QualityTest):
    """Cement quality test."""
    cement_type: str = ""  # OPC, PPC, PSC
    grinding_mill_id: str = ""
    gypsum_content: float = 0.0


class QualityDataGenerator:
    """Generates realistic quality test data."""
    
    RAW_MATERIALS = [
        {"type": "limestone", "location": "Quarry-A", "supplier": "SUP-001"},
        {"type": "clay", "location": "Quarry-B", "supplier": "SUP-002"},
        {"type": "iron_ore", "location": "Storage-Yard", "supplier": "SUP-003"},
    ]
    
    CEMENT_TYPES = ["OPC-43", "OPC-53", "PPC", "PSC"]
    
    TECHNICIANS = ["TECH-001", "TECH-002", "TECH-003", "TECH-004"]
    LABS = ["LAB-MAIN", "LAB-QC"]
    
    def __init__(self):
        self.batch_counter = 0
        self.sample_counter = 0
    
    def generate_batch_id(self) -> str:
        self.batch_counter += 1
        date_str = datetime.now().strftime("%Y%m%d")
        return f"BATCH-{date_str}-{self.batch_counter:04d}"
    
    def generate_sample_id(self, test_type: str) -> str:
        self.sample_counter += 1
        return f"SAMPLE-{test_type[:3].upper()}-{self.sample_counter:06d}"
    
    def generate_raw_material_test(self, inject_anomaly: bool = False) -> RawMaterialTest:
        """Generate raw material quality test."""
        material = random.choice(self.RAW_MATERIALS)
        specs = QUALITY_SPECS["raw_material"][material["type"]]
        
        # Generate parameters
        parameters = {}
        out_of_spec = []
        
        for param, spec in specs.items():
            mean = (spec["min"] + spec["max"]) / 2
            std = (spec["max"] - spec["min"]) / 6  # 3-sigma within spec
            
            value = random.gauss(mean, std)
            
            # Inject anomaly
            if inject_anomaly and random.random() < 0.3:
                if random.random() < 0.5:
                    value = spec["min"] - abs(random.gauss(0, std))
                else:
                    value = spec["max"] + abs(random.gauss(0, std))
            
            value = round(value, 2)
            parameters[param] = {
                "value": value,
                "unit": spec["unit"],
                "min_spec": spec["min"],
                "max_spec": spec["max"],
                "in_spec": spec["min"] <= value <= spec["max"]
            }
            
            if not parameters[param]["in_spec"]:
                out_of_spec.append(param)
        
        # Overall status
        if len(out_of_spec) == 0:
            status = "PASS"
        elif len(out_of_spec) <= 1:
            status = "MARGINAL"
        else:
            status = "FAIL"
        
        now = datetime.now(timezone.utc)
        
        return RawMaterialTest(
            test_id=str(uuid.uuid4()),
            batch_id=self.generate_batch_id(),
            test_type=TestType.RAW_MATERIAL.value,
            sample_id=self.generate_sample_id("raw"),
            sample_location=material["location"],
            collection_timestamp=(now - timedelta(minutes=random.randint(10, 60))).isoformat(),
            test_timestamp=now.isoformat(),
            parameters=parameters,
            overall_status=status,
            out_of_spec_params=out_of_spec,
            technician_id=random.choice(self.TECHNICIANS),
            lab_id=random.choice(self.LABS),
            material_type=material["type"],
            supplier_id=material["supplier"],
            moisture_content=round(random.uniform(1.0, 5.0), 2)
        )
    
    def generate_clinker_test(self, inject_anomaly: bool = False) -> ClinkerTest:
        """Generate clinker quality test."""
        specs = QUALITY_SPECS["clinker"]
        kiln = random.choice(EQUIPMENT["kilns"])
        
        parameters = {}
        out_of_spec = []
        
        for param, spec in specs.items():
            mean = (spec["min"] + spec["max"]) / 2
            std = (spec["max"] - spec["min"]) / 6
            
            value = random.gauss(mean, std)
            
            if inject_anomaly and random.random() < 0.3:
                value = value * random.choice([0.7, 1.3])
            
            value = round(value, 2)
            parameters[param] = {
                "value": value,
                "unit": spec["unit"],
                "min_spec": spec["min"],
                "max_spec": spec["max"],
                "in_spec": spec["min"] <= value <= spec["max"]
            }
            
            if not parameters[param]["in_spec"]:
                out_of_spec.append(param)
        
        if len(out_of_spec) == 0:
            status = "PASS"
        elif len(out_of_spec) <= 2:
            status = "MARGINAL"
        else:
            status = "FAIL"
        
        now = datetime.now(timezone.utc)
        
        return ClinkerTest(
            test_id=str(uuid.uuid4()),
            batch_id=self.generate_batch_id(),
            test_type=TestType.CLINKER.value,
            sample_id=self.generate_sample_id("clk"),
            sample_location="Clinker-Cooler-Outlet",
            collection_timestamp=(now - timedelta(minutes=random.randint(15, 45))).isoformat(),
            test_timestamp=now.isoformat(),
            parameters=parameters,
            overall_status=status,
            out_of_spec_params=out_of_spec,
            technician_id=random.choice(self.TECHNICIANS),
            lab_id=random.choice(self.LABS),
            kiln_id=kiln["id"],
            cooling_rate=round(random.uniform(50, 80), 1),  # °C/min
            burning_zone_temp=round(random.uniform(1400, 1500), 0)  # °C
        )
    
    def generate_cement_test(self, inject_anomaly: bool = False) -> CementTest:
        """Generate cement quality test."""
        cement_type = random.choice(self.CEMENT_TYPES)
        specs = QUALITY_SPECS["cement"]
        
        parameters = {}
        out_of_spec = []
        
        for param, spec in specs.items():
            mean = (spec["min"] + spec["max"]) / 2
            std = (spec["max"] - spec["min"]) / 6
            
            value = random.gauss(mean, std)
            
            if inject_anomaly and random.random() < 0.3:
                value = value * random.choice([0.75, 1.25])
            
            value = round(value, 2)
            parameters[param] = {
                "value": value,
                "unit": spec["unit"],
                "min_spec": spec["min"],
                "max_spec": spec["max"],
                "in_spec": spec["min"] <= value <= spec["max"]
            }
            
            if not parameters[param]["in_spec"]:
                out_of_spec.append(param)
        
        if len(out_of_spec) == 0:
            status = "PASS"
        elif len(out_of_spec) <= 1:
            status = "MARGINAL"
        else:
            status = "FAIL"
        
        now = datetime.now(timezone.utc)
        
        return CementTest(
            test_id=str(uuid.uuid4()),
            batch_id=self.generate_batch_id(),
            test_type=TestType.CEMENT.value,
            sample_id=self.generate_sample_id("cem"),
            sample_location="Cement-Mill-Outlet",
            collection_timestamp=(now - timedelta(minutes=random.randint(30, 120))).isoformat(),
            test_timestamp=now.isoformat(),
            parameters=parameters,
            overall_status=status,
            out_of_spec_params=out_of_spec,
            technician_id=random.choice(self.TECHNICIANS),
            lab_id=random.choice(self.LABS),
            cement_type=cement_type,
            grinding_mill_id="MILL-001",
            gypsum_content=round(random.uniform(3.0, 5.0), 2)
        )


class QualityProducer:
    """Produces quality test data to Kafka."""
    
    def __init__(self, bootstrap_servers: str, inject_anomalies: bool = True):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',
            retries=3,
        )
        
        self.generator = QualityDataGenerator()
        self.inject_anomalies = inject_anomalies
        self.anomaly_probability = ANOMALY_SETTINGS["probability"]
        
        self.running = True
        self.messages_sent = 0
        self.errors = 0
        
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)
    
    def _shutdown(self, signum, frame):
        print("\nShutting down quality producer...")
        self.running = False
    
    def should_inject_anomaly(self) -> bool:
        return self.inject_anomalies and random.random() < self.anomaly_probability
    
    def send_test(self, test: QualityTest, topic: str) -> bool:
        """Send quality test to Kafka."""
        try:
            # Main quality topic
            self.producer.send(
                topic,
                key=test.batch_id,
                value=test.to_dict()
            )
            
            # If failed or marginal, send alert
            if test.overall_status in ["FAIL", "MARGINAL"]:
                severity = "CRITICAL" if test.overall_status == "FAIL" else "WARNING"
                alert = {
                    "alert_id": str(uuid.uuid4()),
                    "alert_type": "QUALITY_ISSUE",
                    "severity": severity,
                    "test_id": test.test_id,
                    "test_type": test.test_type,
                    "batch_id": test.batch_id,
                    "sample_id": test.sample_id,
                    "overall_status": test.overall_status,
                    "out_of_spec_params": test.out_of_spec_params,
                    "timestamp": test.test_timestamp,
                    "message": f"Quality {test.overall_status}: {len(test.out_of_spec_params)} parameters out of spec"
                }
                self.producer.send(
                    TOPICS["equipment_alerts"],
                    key=test.batch_id,
                    value=alert
                )
            
            self.messages_sent += 1
            return True
            
        except KafkaError as e:
            print(f"Error sending message: {e}")
            self.errors += 1
            return False
    
    def run(self, duration_seconds: Optional[int] = None):
        """Run the quality producer."""
        settings = PRODUCER_SETTINGS["quality"]
        interval = settings["interval_seconds"]
        
        start_time = time.time()
        
        print(f"Starting Quality Lab Data Producer")
        print(f"  Test types: Raw Material, Clinker, Cement")
        print(f"  Interval: {interval} seconds")
        print(f"  Duration: {duration_seconds or 'indefinite'} seconds")
        print(f"  Anomaly injection: {'enabled' if self.inject_anomalies else 'disabled'}")
        print("-" * 50)
        
        test_cycle = 0
        
        try:
            while self.running:
                if duration_seconds and (time.time() - start_time) >= duration_seconds:
                    break
                
                test_cycle += 1
                inject_anomaly = self.should_inject_anomaly()
                
                # Generate different test types in rotation
                test_type = test_cycle % 3
                
                if test_type == 0:
                    test = self.generator.generate_raw_material_test(inject_anomaly)
                    topic = TOPICS["raw_material_quality"]
                    test_name = f"Raw Material ({test.material_type})"
                elif test_type == 1:
                    test = self.generator.generate_clinker_test(inject_anomaly)
                    topic = TOPICS["clinker_quality"]
                    test_name = f"Clinker (Kiln: {test.kiln_id})"
                else:
                    test = self.generator.generate_cement_test(inject_anomaly)
                    topic = TOPICS["cement_quality"]
                    test_name = f"Cement ({test.cement_type})"
                
                self.send_test(test, topic)
                
                # Print status
                status_icon = "✅" if test.overall_status == "PASS" else ("⚠️" if test.overall_status == "MARGINAL" else "❌")
                elapsed = time.time() - start_time
                
                print(f"\r[{elapsed:.0f}s] {status_icon} {test_name}: {test.overall_status} | Messages: {self.messages_sent}", end="")
                
                if test.overall_status != "PASS":
                    print(f" | Out of spec: {test.out_of_spec_params}")
                
                self.producer.flush()
                time.sleep(interval)
        
        finally:
            print(f"\n\nQuality Producer stopped.")
            print(f"  Total tests sent: {self.messages_sent}")
            print(f"  Total errors: {self.errors}")
            self.producer.close()


def main():
    parser = argparse.ArgumentParser(description="Quality Lab Data Producer")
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
    
    producer = QualityProducer(
        bootstrap_servers=args.bootstrap_servers,
        inject_anomalies=not args.no_anomalies
    )
    
    producer.run(duration_seconds=args.duration)


if __name__ == "__main__":
    main()
