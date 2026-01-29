-- ============================================================================
-- CEMENT MANUFACTURING PLANT - DATA SCHEMA
-- ============================================================================
-- This schema represents the source data structure for sensor readings,
-- quality metrics, and production data from a cement manufacturing plant.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- EQUIPMENT MASTER DATA
-- ----------------------------------------------------------------------------

-- Equipment registry
CREATE TABLE equipment (
    equipment_id        VARCHAR(50) PRIMARY KEY,
    equipment_name      VARCHAR(100) NOT NULL,
    equipment_type      VARCHAR(50) NOT NULL,  -- 'KILN', 'CRUSHER', 'CONVEYOR', 'MILL', 'COOLER'
    location            VARCHAR(100),
    manufacturer        VARCHAR(100),
    model_number        VARCHAR(50),
    installation_date   DATE,
    last_maintenance    TIMESTAMP,
    status              VARCHAR(20) DEFAULT 'ACTIVE',  -- 'ACTIVE', 'MAINTENANCE', 'OFFLINE'
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Equipment sensor configuration
CREATE TABLE sensor_config (
    sensor_id           VARCHAR(50) PRIMARY KEY,
    equipment_id        VARCHAR(50) REFERENCES equipment(equipment_id),
    sensor_type         VARCHAR(50) NOT NULL,  -- 'TEMPERATURE', 'PRESSURE', 'VIBRATION', 'FLOW', 'SPEED', 'CURRENT'
    sensor_name         VARCHAR(100) NOT NULL,
    unit_of_measure     VARCHAR(20) NOT NULL,  -- '°C', 'PSI', 'mm/s', 'm³/h', 'RPM', 'A'
    min_threshold       DECIMAL(10,3),         -- Alert if below
    max_threshold       DECIMAL(10,3),         -- Alert if above
    critical_min        DECIMAL(10,3),         -- Critical alert threshold
    critical_max        DECIMAL(10,3),
    sampling_interval   INT DEFAULT 10,        -- Seconds between readings
    is_active           BOOLEAN DEFAULT TRUE,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ----------------------------------------------------------------------------
-- SENSOR READINGS (Primary streaming data)
-- ----------------------------------------------------------------------------

-- Real-time sensor data (this is what Kafka will stream)
CREATE TABLE sensor_readings (
    reading_id          BIGINT AUTO_INCREMENT PRIMARY KEY,
    sensor_id           VARCHAR(50) NOT NULL,
    equipment_id        VARCHAR(50) NOT NULL,
    reading_timestamp   TIMESTAMP NOT NULL,
    value               DECIMAL(15,5) NOT NULL,
    unit                VARCHAR(20),
    quality_flag        VARCHAR(10) DEFAULT 'GOOD',  -- 'GOOD', 'SUSPECT', 'BAD'
    is_anomaly          BOOLEAN DEFAULT FALSE,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    INDEX idx_sensor_time (sensor_id, reading_timestamp),
    INDEX idx_equipment_time (equipment_id, reading_timestamp)
);

-- Kiln-specific readings (combined view for analytics)
CREATE TABLE kiln_readings (
    reading_id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    equipment_id            VARCHAR(50) NOT NULL,
    reading_timestamp       TIMESTAMP NOT NULL,
    
    -- Temperature zones (°C)
    zone1_temperature       DECIMAL(6,2),  -- Preheater
    zone2_temperature       DECIMAL(6,2),  -- Calciner
    zone3_temperature       DECIMAL(6,2),  -- Burning zone
    zone4_temperature       DECIMAL(6,2),  -- Cooling zone
    shell_temperature       DECIMAL(6,2),
    
    -- Operational parameters
    rotation_speed          DECIMAL(5,2),  -- RPM
    kiln_drive_current      DECIMAL(6,2),  -- Amperes
    fuel_flow_rate          DECIMAL(8,2),  -- m³/h or kg/h
    primary_air_flow        DECIMAL(8,2),  -- m³/h
    secondary_air_flow      DECIMAL(8,2),  -- m³/h
    
    -- Pressure readings (mbar)
    inlet_pressure          DECIMAL(8,3),
    outlet_pressure         DECIMAL(8,3),
    
    -- Calculated metrics
    thermal_efficiency      DECIMAL(5,2),  -- %
    
    ingestion_timestamp     TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_kiln_time (equipment_id, reading_timestamp)
);

-- Crusher readings
CREATE TABLE crusher_readings (
    reading_id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    equipment_id            VARCHAR(50) NOT NULL,
    reading_timestamp       TIMESTAMP NOT NULL,
    
    -- Vibration (mm/s RMS)
    bearing_vibration_de    DECIMAL(6,3),  -- Drive end
    bearing_vibration_nde   DECIMAL(6,3),  -- Non-drive end
    motor_vibration         DECIMAL(6,3),
    
    -- Electrical
    motor_current           DECIMAL(6,2),  -- Amperes
    motor_power             DECIMAL(8,2),  -- kW
    
    -- Operational
    feed_rate               DECIMAL(8,2),  -- TPH (tons per hour)
    output_rate             DECIMAL(8,2),  -- TPH
    crusher_gap             DECIMAL(5,2),  -- mm
    
    -- Oil system
    oil_temperature         DECIMAL(5,2),  -- °C
    oil_pressure            DECIMAL(6,2),  -- PSI
    
    ingestion_timestamp     TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_crusher_time (equipment_id, reading_timestamp)
);

-- Conveyor readings
CREATE TABLE conveyor_readings (
    reading_id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    equipment_id            VARCHAR(50) NOT NULL,
    reading_timestamp       TIMESTAMP NOT NULL,
    
    -- Speed and load
    belt_speed              DECIMAL(6,2),  -- m/s
    material_load           DECIMAL(8,2),  -- TPH
    belt_tension            DECIMAL(8,2),  -- kN
    
    -- Motor
    motor_current           DECIMAL(6,2),  -- Amperes
    motor_temperature       DECIMAL(5,2),  -- °C
    
    -- Pulley
    drive_pulley_temp       DECIMAL(5,2),  -- °C
    tail_pulley_temp        DECIMAL(5,2),  -- °C
    
    -- Belt health
    belt_wear_index         DECIMAL(5,2),  -- 0-100%
    misalignment_flag       BOOLEAN DEFAULT FALSE,
    
    ingestion_timestamp     TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_conveyor_time (equipment_id, reading_timestamp)
);

-- ----------------------------------------------------------------------------
-- QUALITY LAB DATA
-- ----------------------------------------------------------------------------

-- Raw material quality
CREATE TABLE raw_material_quality (
    sample_id           VARCHAR(50) PRIMARY KEY,
    material_type       VARCHAR(50) NOT NULL,  -- 'LIMESTONE', 'CLAY', 'SAND', 'IRON_ORite'
    sample_timestamp    TIMESTAMP NOT NULL,
    batch_id            VARCHAR(50),
    
    -- Chemical composition (%)
    calcium_oxide       DECIMAL(5,2),  -- CaO
    silicon_dioxide     DECIMAL(5,2),  -- SiO2
    aluminum_oxide      DECIMAL(5,2),  -- Al2O3
    iron_oxide          DECIMAL(5,2),  -- Fe2O3
    magnesium_oxide     DECIMAL(5,2),  -- MgO
    sulfur_trioxide     DECIMAL(5,2),  -- SO3
    loss_on_ignition    DECIMAL(5,2),  -- LOI
    
    -- Physical properties
    moisture_content    DECIMAL(5,2),  -- %
    fineness            DECIMAL(8,2),  -- Blaine cm²/g
    
    test_result         VARCHAR(20) DEFAULT 'PASS',  -- 'PASS', 'FAIL', 'MARGINAL'
    tested_by           VARCHAR(100),
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Clinker quality
CREATE TABLE clinker_quality (
    sample_id           VARCHAR(50) PRIMARY KEY,
    kiln_id             VARCHAR(50),
    sample_timestamp    TIMESTAMP NOT NULL,
    batch_id            VARCHAR(50),
    
    -- Chemical composition (%)
    free_lime           DECIMAL(5,2),  -- Target < 1.5%
    calcium_oxide       DECIMAL(5,2),
    silicon_dioxide     DECIMAL(5,2),
    aluminum_oxide      DECIMAL(5,2),
    iron_oxide          DECIMAL(5,2),
    
    -- Moduli
    lime_saturation_factor  DECIMAL(5,3),  -- LSF
    silica_modulus          DECIMAL(5,3),  -- SM
    alumina_modulus         DECIMAL(5,3),  -- AM
    
    -- Physical properties
    litre_weight        DECIMAL(6,2),  -- g/l (1100-1300)
    
    test_result         VARCHAR(20) DEFAULT 'PASS',
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Final cement quality
CREATE TABLE cement_quality (
    sample_id               VARCHAR(50) PRIMARY KEY,
    cement_type             VARCHAR(50) NOT NULL,  -- 'OPC', 'PPC', 'PSC'
    grade                   VARCHAR(20) NOT NULL,  -- '33', '43', '53'
    sample_timestamp        TIMESTAMP NOT NULL,
    batch_id                VARCHAR(50),
    silo_id                 VARCHAR(50),
    
    -- Chemical composition (%)
    calcium_oxide           DECIMAL(5,2),
    silicon_dioxide         DECIMAL(5,2),
    aluminum_oxide          DECIMAL(5,2),
    iron_oxide              DECIMAL(5,2),
    magnesium_oxide         DECIMAL(5,2),
    sulfur_trioxide         DECIMAL(5,2),
    loss_on_ignition        DECIMAL(5,2),
    insoluble_residue       DECIMAL(5,2),
    
    -- Physical properties
    fineness_blaine         DECIMAL(8,2),  -- cm²/g (2800-3200 for OPC 43)
    fineness_retained_45    DECIMAL(5,2),  -- % retained on 45μm sieve
    setting_time_initial    INT,           -- minutes (min 30)
    setting_time_final      INT,           -- minutes (max 600)
    soundness               DECIMAL(5,2),  -- mm (max 10)
    
    -- Strength tests (MPa)
    compressive_1day        DECIMAL(5,2),
    compressive_3day        DECIMAL(5,2),  -- Min 23 for OPC 43
    compressive_7day        DECIMAL(5,2),  -- Min 33 for OPC 43
    compressive_28day       DECIMAL(5,2),  -- Min 43 for OPC 43
    
    test_result             VARCHAR(20) DEFAULT 'PASS',
    tested_by               VARCHAR(100),
    approved_by             VARCHAR(100),
    created_at              TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ----------------------------------------------------------------------------
-- ENERGY CONSUMPTION
-- ----------------------------------------------------------------------------

CREATE TABLE energy_consumption (
    reading_id          BIGINT AUTO_INCREMENT PRIMARY KEY,
    meter_id            VARCHAR(50) NOT NULL,
    equipment_id        VARCHAR(50),
    reading_timestamp   TIMESTAMP NOT NULL,
    
    -- Power readings
    active_power        DECIMAL(10,2),  -- kW
    reactive_power      DECIMAL(10,2),  -- kVAR
    apparent_power      DECIMAL(10,2),  -- kVA
    power_factor        DECIMAL(4,3),   -- 0-1
    
    -- Energy readings
    energy_consumed     DECIMAL(12,2),  -- kWh (cumulative)
    
    -- Voltage/Current
    voltage_l1          DECIMAL(6,2),
    voltage_l2          DECIMAL(6,2),
    voltage_l3          DECIMAL(6,2),
    current_l1          DECIMAL(8,2),
    current_l2          DECIMAL(8,2),
    current_l3          DECIMAL(8,2),
    
    -- Calculated
    specific_energy     DECIMAL(8,3),   -- kWh/ton
    
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_energy_time (equipment_id, reading_timestamp)
);

-- ----------------------------------------------------------------------------
-- PRODUCTION DATA
-- ----------------------------------------------------------------------------

CREATE TABLE production_batch (
    batch_id            VARCHAR(50) PRIMARY KEY,
    production_line     VARCHAR(50) NOT NULL,
    cement_type         VARCHAR(50) NOT NULL,
    grade               VARCHAR(20) NOT NULL,
    
    -- Timing
    start_time          TIMESTAMP NOT NULL,
    end_time            TIMESTAMP,
    
    -- Quantities
    target_quantity     DECIMAL(10,2),  -- Tons
    actual_quantity     DECIMAL(10,2),  -- Tons
    
    -- Raw materials consumed
    clinker_consumed    DECIMAL(10,2),  -- Tons
    gypsum_consumed     DECIMAL(10,2),  -- Tons
    flyash_consumed     DECIMAL(10,2),  -- Tons (for PPC)
    slag_consumed       DECIMAL(10,2),  -- Tons (for PSC)
    
    -- Energy
    total_energy        DECIMAL(12,2),  -- kWh
    specific_energy     DECIMAL(8,3),   -- kWh/ton
    
    -- Quality
    quality_sample_id   VARCHAR(50),
    quality_status      VARCHAR(20),
    
    status              VARCHAR(20) DEFAULT 'IN_PROGRESS',  -- 'IN_PROGRESS', 'COMPLETED', 'REJECTED'
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ----------------------------------------------------------------------------
-- EQUIPMENT ALERTS & EVENTS
-- ----------------------------------------------------------------------------

CREATE TABLE equipment_alerts (
    alert_id            BIGINT AUTO_INCREMENT PRIMARY KEY,
    equipment_id        VARCHAR(50) NOT NULL,
    sensor_id           VARCHAR(50),
    alert_timestamp     TIMESTAMP NOT NULL,
    
    alert_type          VARCHAR(50) NOT NULL,  -- 'THRESHOLD', 'ANOMALY', 'MAINTENANCE', 'FAILURE'
    severity            VARCHAR(20) NOT NULL,  -- 'INFO', 'WARNING', 'CRITICAL'
    
    parameter_name      VARCHAR(100),
    current_value       DECIMAL(15,5),
    threshold_value     DECIMAL(15,5),
    
    message             TEXT,
    acknowledged        BOOLEAN DEFAULT FALSE,
    acknowledged_by     VARCHAR(100),
    acknowledged_at     TIMESTAMP,
    resolved            BOOLEAN DEFAULT FALSE,
    resolved_at         TIMESTAMP,
    
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_alert_equipment (equipment_id, alert_timestamp),
    INDEX idx_alert_severity (severity, alert_timestamp)
);

-- ----------------------------------------------------------------------------
-- CDC METADATA TABLE (for incremental processing)
-- ----------------------------------------------------------------------------

CREATE TABLE cdc_metadata (
    table_name          VARCHAR(100) PRIMARY KEY,
    last_processed_id   BIGINT,
    last_processed_time TIMESTAMP,
    last_run_status     VARCHAR(20),
    records_processed   BIGINT,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ----------------------------------------------------------------------------
-- SAMPLE DATA INSERTS
-- ----------------------------------------------------------------------------

-- Insert sample equipment
INSERT INTO equipment (equipment_id, equipment_name, equipment_type, location, status) VALUES
('KILN-001', 'Rotary Kiln 1', 'KILN', 'Production Line 1', 'ACTIVE'),
('KILN-002', 'Rotary Kiln 2', 'KILN', 'Production Line 2', 'ACTIVE'),
('CRUSH-001', 'Primary Crusher', 'CRUSHER', 'Limestone Quarry', 'ACTIVE'),
('CRUSH-002', 'Secondary Crusher', 'CRUSHER', 'Limestone Quarry', 'ACTIVE'),
('CONV-001', 'Limestone Conveyor', 'CONVEYOR', 'Quarry to Plant', 'ACTIVE'),
('CONV-002', 'Clinker Conveyor', 'CONVEYOR', 'Kiln to Silo', 'ACTIVE'),
('MILL-001', 'Cement Mill 1', 'MILL', 'Grinding Section', 'ACTIVE'),
('COOL-001', 'Grate Cooler 1', 'COOLER', 'After Kiln 1', 'ACTIVE');

-- Insert sample sensor configurations
INSERT INTO sensor_config (sensor_id, equipment_id, sensor_type, sensor_name, unit_of_measure, min_threshold, max_threshold, critical_max) VALUES
('KILN-001-TEMP-Z3', 'KILN-001', 'TEMPERATURE', 'Burning Zone Temperature', '°C', 1350, 1500, 1550),
('KILN-001-TEMP-SHELL', 'KILN-001', 'TEMPERATURE', 'Shell Temperature', '°C', 200, 350, 400),
('KILN-001-RPM', 'KILN-001', 'SPEED', 'Kiln Rotation Speed', 'RPM', 2.5, 4.5, 5.0),
('KILN-001-CURR', 'KILN-001', 'CURRENT', 'Kiln Drive Current', 'A', 200, 400, 450),
('CRUSH-001-VIB-DE', 'CRUSH-001', 'VIBRATION', 'Bearing Vibration DE', 'mm/s', 0, 4.5, 7.0),
('CRUSH-001-CURR', 'CRUSH-001', 'CURRENT', 'Motor Current', 'A', 100, 250, 300),
('CONV-001-SPEED', 'CONV-001', 'SPEED', 'Belt Speed', 'm/s', 1.5, 3.0, 3.5),
('CONV-001-LOAD', 'CONV-001', 'FLOW', 'Material Load', 'TPH', 0, 500, 600);
