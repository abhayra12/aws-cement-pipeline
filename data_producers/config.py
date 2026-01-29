"""
Cement Plant Data Producer Configuration
=========================================
Configuration settings for Kafka producers simulating cement plant sensors.
"""

import os
from dataclasses import dataclass
from typing import Dict, List, Optional


@dataclass
class KafkaConfig:
    """Kafka connection configuration."""
    bootstrap_servers: str
    security_protocol: str = "PLAINTEXT"
    acks: str = "all"
    retries: int = 3
    batch_size: int = 16384
    linger_ms: int = 100
    buffer_memory: int = 33554432  # 32MB
    
    @classmethod
    def from_env(cls) -> "KafkaConfig":
        """Create config from environment variables."""
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093"),
            security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
        )


# ============================================================================
# KAFKA TOPICS
# ============================================================================

TOPICS = {
    "sensor_readings": "cement.sensors.readings",
    "kiln_sensors": "cement.sensors.kiln",
    "crusher_sensors": "cement.sensors.crusher",
    "conveyor_sensors": "cement.sensors.conveyor",
    "mill_sensors": "cement.sensors.mill",
    "quality_tests": "cement.quality.tests",
    "energy_consumption": "cement.energy.consumption",
    "equipment_alerts": "cement.alerts.equipment",
    "dlq_sensors": "cement.dlq.sensors",
}


# ============================================================================
# EQUIPMENT DEFINITIONS
# ============================================================================

EQUIPMENT = {
    "kilns": [
        {"id": "KILN-001", "name": "Rotary Kiln 1", "location": "Line 1"},
        {"id": "KILN-002", "name": "Rotary Kiln 2", "location": "Line 2"},
    ],
    "crushers": [
        {"id": "CRUSH-001", "name": "Primary Crusher", "location": "Quarry"},
        {"id": "CRUSH-002", "name": "Secondary Crusher", "location": "Quarry"},
    ],
    "conveyors": [
        {"id": "CONV-001", "name": "Limestone Conveyor", "location": "Quarry-Plant"},
        {"id": "CONV-002", "name": "Clinker Conveyor", "location": "Kiln-Silo"},
        {"id": "CONV-003", "name": "Raw Material Conveyor", "location": "Crusher-Silo"},
    ],
    "mills": [
        {"id": "MILL-001", "name": "Raw Mill 1", "location": "Grinding"},
        {"id": "MILL-002", "name": "Cement Mill 1", "location": "Grinding"},
    ],
}


# ============================================================================
# SENSOR CONFIGURATIONS
# ============================================================================

KILN_SENSORS = {
    "KILN-001": {
        "zone1_temperature": {"unit": "°C", "min": 800, "max": 950, "normal_mean": 880, "normal_std": 15},
        "zone2_temperature": {"unit": "°C", "min": 950, "max": 1100, "normal_mean": 1020, "normal_std": 20},
        "zone3_temperature": {"unit": "°C", "min": 1350, "max": 1500, "normal_mean": 1425, "normal_std": 25},
        "zone4_temperature": {"unit": "°C", "min": 900, "max": 1100, "normal_mean": 1000, "normal_std": 30},
        "shell_temperature": {"unit": "°C", "min": 200, "max": 380, "normal_mean": 290, "normal_std": 25},
        "rotation_speed": {"unit": "RPM", "min": 2.5, "max": 4.5, "normal_mean": 3.5, "normal_std": 0.3},
        "kiln_drive_current": {"unit": "A", "min": 200, "max": 400, "normal_mean": 300, "normal_std": 30},
        "fuel_flow_rate": {"unit": "m³/h", "min": 100, "max": 250, "normal_mean": 175, "normal_std": 20},
        "inlet_pressure": {"unit": "mbar", "min": -50, "max": 0, "normal_mean": -25, "normal_std": 8},
        "outlet_pressure": {"unit": "mbar", "min": -10, "max": 5, "normal_mean": -3, "normal_std": 3},
    },
    "KILN-002": {
        "zone1_temperature": {"unit": "°C", "min": 800, "max": 950, "normal_mean": 875, "normal_std": 15},
        "zone2_temperature": {"unit": "°C", "min": 950, "max": 1100, "normal_mean": 1015, "normal_std": 20},
        "zone3_temperature": {"unit": "°C", "min": 1350, "max": 1500, "normal_mean": 1430, "normal_std": 25},
        "zone4_temperature": {"unit": "°C", "min": 900, "max": 1100, "normal_mean": 995, "normal_std": 30},
        "shell_temperature": {"unit": "°C", "min": 200, "max": 380, "normal_mean": 285, "normal_std": 25},
        "rotation_speed": {"unit": "RPM", "min": 2.5, "max": 4.5, "normal_mean": 3.4, "normal_std": 0.3},
        "kiln_drive_current": {"unit": "A", "min": 200, "max": 400, "normal_mean": 295, "normal_std": 30},
        "fuel_flow_rate": {"unit": "m³/h", "min": 100, "max": 250, "normal_mean": 170, "normal_std": 20},
        "inlet_pressure": {"unit": "mbar", "min": -50, "max": 0, "normal_mean": -23, "normal_std": 8},
        "outlet_pressure": {"unit": "mbar", "min": -10, "max": 5, "normal_mean": -4, "normal_std": 3},
    },
}

CRUSHER_SENSORS = {
    "CRUSH-001": {
        "bearing_vibration_de": {"unit": "mm/s", "min": 0, "max": 7, "normal_mean": 2.5, "normal_std": 0.8},
        "bearing_vibration_nde": {"unit": "mm/s", "min": 0, "max": 7, "normal_mean": 2.3, "normal_std": 0.7},
        "motor_current": {"unit": "A", "min": 100, "max": 280, "normal_mean": 180, "normal_std": 30},
        "motor_power": {"unit": "kW", "min": 50, "max": 200, "normal_mean": 130, "normal_std": 25},
        "feed_rate": {"unit": "TPH", "min": 100, "max": 400, "normal_mean": 280, "normal_std": 40},
        "crusher_gap": {"unit": "mm", "min": 80, "max": 150, "normal_mean": 110, "normal_std": 10},
        "oil_temperature": {"unit": "°C", "min": 30, "max": 65, "normal_mean": 48, "normal_std": 5},
        "oil_pressure": {"unit": "PSI", "min": 20, "max": 50, "normal_mean": 35, "normal_std": 5},
    },
    "CRUSH-002": {
        "bearing_vibration_de": {"unit": "mm/s", "min": 0, "max": 7, "normal_mean": 2.2, "normal_std": 0.7},
        "bearing_vibration_nde": {"unit": "mm/s", "min": 0, "max": 7, "normal_mean": 2.1, "normal_std": 0.6},
        "motor_current": {"unit": "A", "min": 80, "max": 220, "normal_mean": 150, "normal_std": 25},
        "motor_power": {"unit": "kW", "min": 40, "max": 160, "normal_mean": 100, "normal_std": 20},
        "feed_rate": {"unit": "TPH", "min": 80, "max": 350, "normal_mean": 220, "normal_std": 35},
        "crusher_gap": {"unit": "mm", "min": 40, "max": 80, "normal_mean": 55, "normal_std": 8},
        "oil_temperature": {"unit": "°C", "min": 30, "max": 65, "normal_mean": 45, "normal_std": 5},
        "oil_pressure": {"unit": "PSI", "min": 20, "max": 50, "normal_mean": 33, "normal_std": 5},
    },
}

CONVEYOR_SENSORS = {
    "CONV-001": {
        "belt_speed": {"unit": "m/s", "min": 1.5, "max": 3.0, "normal_mean": 2.2, "normal_std": 0.2},
        "material_load": {"unit": "TPH", "min": 0, "max": 500, "normal_mean": 280, "normal_std": 50},
        "belt_tension": {"unit": "kN", "min": 10, "max": 30, "normal_mean": 20, "normal_std": 3},
        "motor_current": {"unit": "A", "min": 20, "max": 80, "normal_mean": 45, "normal_std": 10},
        "motor_temperature": {"unit": "°C", "min": 30, "max": 75, "normal_mean": 55, "normal_std": 8},
        "drive_pulley_temp": {"unit": "°C", "min": 25, "max": 60, "normal_mean": 42, "normal_std": 6},
    },
    "CONV-002": {
        "belt_speed": {"unit": "m/s", "min": 1.0, "max": 2.5, "normal_mean": 1.8, "normal_std": 0.2},
        "material_load": {"unit": "TPH", "min": 0, "max": 300, "normal_mean": 180, "normal_std": 40},
        "belt_tension": {"unit": "kN", "min": 8, "max": 25, "normal_mean": 16, "normal_std": 2.5},
        "motor_current": {"unit": "A", "min": 15, "max": 60, "normal_mean": 35, "normal_std": 8},
        "motor_temperature": {"unit": "°C", "min": 30, "max": 75, "normal_mean": 52, "normal_std": 7},
        "drive_pulley_temp": {"unit": "°C", "min": 25, "max": 60, "normal_mean": 40, "normal_std": 5},
    },
}


# ============================================================================
# QUALITY TEST SPECIFICATIONS
# ============================================================================

CEMENT_QUALITY_SPECS = {
    "OPC_43": {
        "fineness_blaine": {"min": 2250, "max": 3500, "target": 2800},
        "setting_time_initial": {"min": 30, "max": None, "target": 45},
        "setting_time_final": {"min": None, "max": 600, "target": 300},
        "compressive_3day": {"min": 23, "max": None, "target": 28},
        "compressive_7day": {"min": 33, "max": None, "target": 38},
        "compressive_28day": {"min": 43, "max": None, "target": 50},
        "soundness": {"min": None, "max": 10, "target": 2},
    },
    "OPC_53": {
        "fineness_blaine": {"min": 2250, "max": 3500, "target": 3000},
        "setting_time_initial": {"min": 30, "max": None, "target": 40},
        "setting_time_final": {"min": None, "max": 600, "target": 280},
        "compressive_3day": {"min": 27, "max": None, "target": 32},
        "compressive_7day": {"min": 37, "max": None, "target": 42},
        "compressive_28day": {"min": 53, "max": None, "target": 58},
        "soundness": {"min": None, "max": 10, "target": 2},
    },
    "PPC": {
        "fineness_blaine": {"min": 3000, "max": 4000, "target": 3400},
        "setting_time_initial": {"min": 30, "max": None, "target": 60},
        "setting_time_final": {"min": None, "max": 600, "target": 360},
        "compressive_3day": {"min": 16, "max": None, "target": 20},
        "compressive_7day": {"min": 22, "max": None, "target": 28},
        "compressive_28day": {"min": 33, "max": None, "target": 40},
        "soundness": {"min": None, "max": 10, "target": 2},
    },
}


# ============================================================================
# ANOMALY INJECTION SETTINGS
# ============================================================================

ANOMALY_SETTINGS = {
    "probability": 0.02,  # 2% chance of anomaly per reading
    "types": [
        "spike",      # Sudden high value
        "drop",       # Sudden low value
        "drift",      # Gradual change
        "flatline",   # Sensor stuck at one value
        "noise",      # Excessive noise
    ],
}


# ============================================================================
# PRODUCER SETTINGS
# ============================================================================

PRODUCER_SETTINGS = {
    "kiln": {
        "interval_seconds": 5,
        "batch_size": 10,
    },
    "crusher": {
        "interval_seconds": 10,
        "batch_size": 8,
    },
    "conveyor": {
        "interval_seconds": 10,
        "batch_size": 6,
    },
    "quality": {
        "interval_seconds": 3600,  # Once per hour
        "batch_size": 1,
    },
    "energy": {
        "interval_seconds": 60,
        "batch_size": 8,
    },
}
