# Step 5: Create Redshift Serverless

This guide covers setting up Amazon Redshift Serverless for the cement plant analytics data warehouse.

## Prerequisites
- AWS account with Redshift access
- VPC with private subnets
- S3 buckets created

---

## 5.1 Create Redshift Serverless Namespace

### Console Steps

1. **Go to Redshift Console**
   - Navigate: Amazon Redshift → Serverless → Create workgroup

2. **Create Namespace**
   ```
   Namespace Name: cement-plant-namespace
   Database Name: cement_plant
   Admin Username: admin
   Admin Password: <strong-password>
   ```

3. **Customize Settings**
   ```
   Encryption: AWS owned key (or your KMS key)
   Audit Logging: Enable
   Log Export: useractivitylog, userlog, connectionlog
   ```

### CLI Method
```bash
aws redshift-serverless create-namespace \
    --namespace-name cement-plant-namespace \
    --db-name cement_plant \
    --admin-username admin \
    --admin-user-password '<StrongPassword123!>' \
    --iam-roles arn:aws:iam::ACCOUNT:role/cement-plant-redshift-role
```

---

## 5.2 Create Redshift Serverless Workgroup

### Console Steps

1. **Configure Workgroup**
   ```
   Workgroup Name: cement-plant-workgroup
   Namespace: cement-plant-namespace
   Base Capacity: 8 RPU (minimum, can scale to 512)
   ```

2. **Network Settings**
   ```
   VPC: Your VPC
   Subnets: Private subnets (at least 3 AZs recommended)
   Security Group: cement-plant-redshift-sg
   Public Accessible: No (for production)
   ```

3. **Enhanced VPC Routing**
   - Enable for S3 access through VPC

### CLI Method
```bash
aws redshift-serverless create-workgroup \
    --workgroup-name cement-plant-workgroup \
    --namespace-name cement-plant-namespace \
    --base-capacity 8 \
    --subnet-ids subnet-xxx subnet-yyy subnet-zzz \
    --security-group-ids sg-xxx \
    --publicly-accessible false \
    --enhanced-vpc-routing true
```

---

## 5.3 Create Security Group

```bash
# Create security group
aws ec2 create-security-group \
    --group-name cement-plant-redshift-sg \
    --description "Security group for Redshift Serverless" \
    --vpc-id vpc-xxx

# Allow Redshift port from VPC CIDR
aws ec2 authorize-security-group-ingress \
    --group-id sg-xxx \
    --protocol tcp \
    --port 5439 \
    --cidr 10.0.0.0/16
```

---

## 5.4 Create IAM Role for Redshift

### Trust Policy
```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {
                "Service": "redshift.amazonaws.com"
            },
            "Action": "sts:AssumeRole"
        }
    ]
}
```

### Permissions Policy
```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:GetBucketLocation",
                "s3:ListBucket"
            ],
            "Resource": [
                "arn:aws:s3:::cement-plant-*",
                "arn:aws:s3:::cement-plant-*/*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "glue:GetDatabase",
                "glue:GetDatabases",
                "glue:GetTable",
                "glue:GetTables",
                "glue:GetPartition",
                "glue:GetPartitions"
            ],
            "Resource": "*"
        }
    ]
}
```

---

## 5.5 Create Database Schema

Connect to Redshift and run the following SQL:

```sql
-- Create schemas
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS reporting;

-- Set search path
SET search_path TO analytics;
```

### Create Tables

```sql
-- Dimension: Equipment
CREATE TABLE analytics.dim_equipment (
    equipment_key VARCHAR(32) PRIMARY KEY,
    equipment_id VARCHAR(50) NOT NULL,
    equipment_name VARCHAR(100),
    equipment_type VARCHAR(50),
    plant_location VARCHAR(100),
    installation_date DATE,
    effective_from TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    effective_to TIMESTAMP,
    is_current BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)
DISTSTYLE KEY
DISTKEY (equipment_id)
SORTKEY (equipment_id);

-- Dimension: Sensor
CREATE TABLE analytics.dim_sensor (
    sensor_key VARCHAR(32) PRIMARY KEY,
    sensor_id VARCHAR(100) NOT NULL,
    equipment_id VARCHAR(50),
    sensor_type VARCHAR(50),
    unit VARCHAR(20),
    min_threshold DECIMAL(15,3),
    max_threshold DECIMAL(15,3),
    effective_from TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    effective_to TIMESTAMP,
    is_current BOOLEAN DEFAULT TRUE
)
DISTSTYLE KEY
DISTKEY (sensor_id)
SORTKEY (sensor_id);

-- Dimension: Date
CREATE TABLE analytics.dim_date (
    date_id DATE PRIMARY KEY,
    year INT,
    month INT,
    day INT,
    quarter INT,
    week_of_year INT,
    day_of_week INT,
    day_name VARCHAR(10),
    month_name VARCHAR(10),
    is_weekend BOOLEAN,
    is_holiday BOOLEAN DEFAULT FALSE
)
DISTSTYLE ALL
SORTKEY (date_id);

-- Fact: Sensor Readings
CREATE TABLE analytics.fact_sensor_readings (
    reading_key VARCHAR(32) PRIMARY KEY,
    reading_id VARCHAR(50),
    sensor_key VARCHAR(32) REFERENCES dim_sensor(sensor_key),
    equipment_key VARCHAR(32) REFERENCES dim_equipment(equipment_key),
    date_id DATE REFERENCES dim_date(date_id),
    hour_id INT,
    reading_timestamp TIMESTAMP,
    value DECIMAL(15,3),
    unit VARCHAR(20),
    quality_flag VARCHAR(20),
    is_producer_anomaly BOOLEAN,
    detected_anomaly BOOLEAN,
    anomaly_severity VARCHAR(20),
    quality_score DECIMAL(5,2),
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)
DISTSTYLE KEY
DISTKEY (equipment_key)
SORTKEY (reading_timestamp);

-- Fact: Quality Tests
CREATE TABLE analytics.fact_quality_tests (
    test_key VARCHAR(32) PRIMARY KEY,
    test_id VARCHAR(50),
    batch_id VARCHAR(50),
    test_type VARCHAR(50),
    sample_id VARCHAR(50),
    date_id DATE REFERENCES dim_date(date_id),
    test_timestamp TIMESTAMP,
    overall_status VARCHAR(20),
    out_of_spec_params VARCHAR(500),
    technician_id VARCHAR(50),
    lab_id VARCHAR(50),
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)
DISTSTYLE EVEN
SORTKEY (test_timestamp);

-- Aggregation: Hourly Sensor Stats
CREATE TABLE analytics.agg_sensor_readings_hourly (
    sensor_id VARCHAR(100),
    equipment_id VARCHAR(50),
    date_id DATE,
    hour_id INT,
    reading_count INT,
    avg_value DECIMAL(15,3),
    min_value DECIMAL(15,3),
    max_value DECIMAL(15,3),
    anomaly_count INT,
    bad_quality_count INT,
    unit VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (sensor_id, date_id, hour_id)
)
DISTSTYLE KEY
DISTKEY (sensor_id)
SORTKEY (date_id, hour_id);

-- Aggregation: Daily Equipment Health
CREATE TABLE analytics.agg_equipment_daily (
    equipment_id VARCHAR(50),
    date_id DATE,
    total_readings INT,
    active_sensors INT,
    anomaly_count INT,
    critical_anomaly_count INT,
    avg_quality_score DECIMAL(5,2),
    health_score VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (equipment_id, date_id)
)
DISTSTYLE KEY
DISTKEY (equipment_id)
SORTKEY (date_id);

-- Aggregation: Daily Quality Summary
CREATE TABLE analytics.agg_quality_daily (
    test_type VARCHAR(50),
    date_id DATE,
    total_tests INT,
    pass_count INT,
    fail_count INT,
    marginal_count INT,
    pass_rate DECIMAL(5,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (test_type, date_id)
)
DISTSTYLE ALL
SORTKEY (date_id);
```

---

## 5.6 Create External Schema (Spectrum)

Query S3 data directly using Redshift Spectrum:

```sql
CREATE EXTERNAL SCHEMA spectrum_raw
FROM DATA CATALOG
DATABASE 'cement_plant_db'
IAM_ROLE 'arn:aws:iam::ACCOUNT:role/cement-plant-redshift-role'
CREATE EXTERNAL DATABASE IF NOT EXISTS;
```

---

## 5.7 Create Materialized Views

```sql
-- Real-time equipment health view
CREATE MATERIALIZED VIEW analytics.mv_equipment_health_current AS
SELECT 
    e.equipment_id,
    e.equipment_name,
    e.equipment_type,
    COUNT(*) as readings_24h,
    SUM(CASE WHEN f.detected_anomaly THEN 1 ELSE 0 END) as anomalies_24h,
    AVG(f.value) as avg_value,
    MAX(f.reading_timestamp) as last_reading,
    CASE 
        WHEN SUM(CASE WHEN f.anomaly_severity = 'CRITICAL' THEN 1 ELSE 0 END) > 0 THEN 'CRITICAL'
        WHEN SUM(CASE WHEN f.detected_anomaly THEN 1 ELSE 0 END) > COUNT(*) * 0.1 THEN 'WARNING'
        ELSE 'HEALTHY'
    END as health_status
FROM analytics.fact_sensor_readings f
JOIN analytics.dim_equipment e ON f.equipment_key = e.equipment_key
WHERE f.reading_timestamp >= DATEADD(hour, -24, CURRENT_TIMESTAMP)
GROUP BY e.equipment_id, e.equipment_name, e.equipment_type;

-- Refresh periodically
-- Can be auto-refreshed or manually refreshed
REFRESH MATERIALIZED VIEW analytics.mv_equipment_health_current;
```

---

## 5.8 Create Users and Grants

```sql
-- Create analyst user
CREATE USER analyst PASSWORD 'AnalystPass123!';
GRANT USAGE ON SCHEMA analytics TO analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO analyst;

-- Create ETL user
CREATE USER etl_user PASSWORD 'EtlPass123!';
GRANT USAGE ON SCHEMA analytics, staging, raw TO etl_user;
GRANT ALL ON ALL TABLES IN SCHEMA analytics TO etl_user;
GRANT ALL ON ALL TABLES IN SCHEMA staging TO etl_user;

-- Create reporting user (read-only)
CREATE USER reporting PASSWORD 'ReportPass123!';
GRANT USAGE ON SCHEMA analytics, reporting TO reporting;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO reporting;
GRANT SELECT ON ALL TABLES IN SCHEMA reporting TO reporting;
```

---

## 5.9 Optimize Performance

### Analyze Tables
```sql
ANALYZE analytics.fact_sensor_readings;
ANALYZE analytics.dim_equipment;
ANALYZE analytics.dim_sensor;
```

### Vacuum Tables
```sql
VACUUM FULL analytics.fact_sensor_readings;
```

### Create Column Compression
```sql
ALTER TABLE analytics.fact_sensor_readings 
ALTER COLUMN value ENCODE zstd;
```

---

## 5.10 Create Glue Connection

For Glue to write to Redshift:

```bash
aws glue create-connection \
    --connection-input '{
        "Name": "cement-plant-redshift",
        "ConnectionType": "JDBC",
        "ConnectionProperties": {
            "JDBC_CONNECTION_URL": "jdbc:redshift://workgroup.ACCOUNT.us-east-1.redshift-serverless.amazonaws.com:5439/cement_plant",
            "USERNAME": "etl_user",
            "PASSWORD": "EtlPass123!"
        },
        "PhysicalConnectionRequirements": {
            "SubnetId": "subnet-xxx",
            "SecurityGroupIdList": ["sg-xxx"],
            "AvailabilityZone": "us-east-1a"
        }
    }'
```

---

## 5.11 Monitoring

### CloudWatch Metrics

Monitor these Serverless metrics:
- `ComputeCapacity` - RPUs in use
- `ComputeSeconds` - Compute usage
- `DatabaseConnections` - Active connections
- `QueriesSucceeded` / `QueriesFailed`

### Create Alarm

```bash
aws cloudwatch put-metric-alarm \
    --alarm-name redshift-high-compute \
    --metric-name ComputeCapacity \
    --namespace AWS/Redshift-Serverless \
    --statistic Average \
    --period 300 \
    --threshold 400 \
    --comparison-operator GreaterThanThreshold \
    --dimensions Name=Workgroup,Value=cement-plant-workgroup \
    --evaluation-periods 3 \
    --alarm-actions arn:aws:sns:us-east-1:ACCOUNT:alerts
```

---

## 5.12 Cost Control

1. **Set Usage Limits**
   ```sql
   -- In Redshift console or:
   -- Set max RPU hours per day
   ```

2. **Schedule Workgroup**
   - Create EventBridge rule to pause during off-hours
   
3. **Monitor Query Performance**
   ```sql
   SELECT 
       query,
       elapsed / 1000000 as seconds,
       rows,
       bytes
   FROM stl_query
   WHERE userid > 1
   ORDER BY elapsed DESC
   LIMIT 20;
   ```

---

## Free Tier Note

**Redshift Serverless Free Trial:**
- $300 credits
- Valid for 3 months
- 90 days from first usage

For ongoing free usage, consider:
- Using Athena for ad-hoc queries (S3-based, pay per query)
- Using small dc2.large Reserved Instance (lowest cost option)

---

## Next Steps
- [Step 6: Create CloudWatch Monitoring](06_create_monitoring.md)
