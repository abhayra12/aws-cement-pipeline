# Cement Manufacturing Plant - Self-Healing Data Pipeline

## 🏭 Project Overview

Build a **real-time, self-healing data pipeline** for a cement manufacturing plant that:
- Ingests sensor data via **Apache Kafka** (running on Docker/EC2)
- Processes streaming data with schema validation and quality checks
- Stores data in a **Data Lake** (S3) and **Data Warehouse** (Redshift)
- Monitors equipment health and production metrics in real-time

> **📚 Learning Project**: Demonstrates AWS data services + Kafka integration with production-grade patterns.

---

## 📊 Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          CEMENT PLANT - DATA SOURCES                         │
├─────────────┬─────────────┬─────────────┬─────────────┬─────────────────────┤
│   Kiln      │   Crusher   │   Conveyor  │   Quality   │   Energy            │
│   Sensors   │   Sensors   │   Sensors   │   Lab Data  │   Meters            │
└──────┬──────┴──────┬──────┴──────┬──────┴──────┬──────┴──────────┬──────────┘
       │             │             │             │                 │
       └─────────────┴──────┬──────┴─────────────┴─────────────────┘
                            ▼
                ┌─────────────────────┐
                │   Data Producer     │
                │   (Python Scripts)  │
                └──────────┬──────────┘
                           ▼
        ┌─────────────────────────────────────┐
        │         Apache Kafka                │
        │      (Docker on EC2 - Free Tier)    │
        │  Topics: sensors, quality, energy   │
        └──────────────────┬──────────────────┘
                           │
           ┌───────────────┼───────────────┐
           ▼               ▼               ▼
┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐
│ Lambda Consumer │ │ Spark Streaming │ │ Kafka Connect   │
│ (Real-time)     │ │ (EMR/Glue)      │ │ (S3 Sink)       │
└────────┬────────┘ └────────┬────────┘ └────────┬────────┘
         │                   │                   │
         └───────────────────┼───────────────────┘
                             ▼
                   ┌─────────────────────┐
                   │     Amazon S3       │
                   │   Data Lake Zones   │
                   ├─────────────────────┤
                   │ • Raw (Landing)     │
                   │ • Staging (Clean)   │
                   │ • Quarantine (Bad)  │
                   │ • Curated (Ready)   │
                   └──────────┬──────────┘
                              │
                   ┌──────────┴──────────┐
                   ▼                     ▼
        ┌─────────────────┐   ┌─────────────────┐
        │   AWS Glue      │   │   Amazon        │
        │   ETL Jobs      │   │   Athena        │
        │ • Schema Valid  │   │   (Ad-hoc)      │
        │ • Data Quality  │   └─────────────────┘
        │ • Transform     │
        └────────┬────────┘
                 ▼
        ┌─────────────────┐
        │   Amazon        │
        │   Redshift      │
        │   Serverless    │
        └────────┬────────┘
                 ▼
        ┌─────────────────┐
        │   QuickSight    │
        │   Dashboard     │
        │ • Production KPIs│
        │ • Equipment Health│
        │ • Quality Trends │
        └─────────────────┘
```

---

## 🏭 Cement Plant Data Model

### Data Sources

| Source | Description | Frequency | Volume |
|--------|-------------|-----------|--------|
| **Kiln Sensors** | Temperature, rotation, fuel consumption | Every 5 sec | ~17K/day |
| **Crusher Sensors** | Vibration, power, throughput | Every 10 sec | ~8.6K/day |
| **Conveyor Sensors** | Speed, load, motor current | Every 10 sec | ~8.6K/day |
| **Quality Lab** | Strength tests, chemical composition | Per batch | ~50/day |
| **Energy Meters** | Power consumption by equipment | Every 1 min | ~1.4K/day |

### Kafka Topics

```
cement-plant/
├── sensor-readings      # All sensor data (partitioned by equipment)
├── quality-metrics      # Lab test results
├── energy-consumption   # Power meter readings
├── equipment-alerts     # Real-time anomaly alerts
└── production-events    # Batch start/end events
```

---

## 🔧 Self-Healing Features

| Feature | Problem Solved | Implementation |
|---------|---------------|----------------|
| **Schema Validation** | Corrupt/missing sensor fields | Glue validates against expected schema |
| **Data Quality Rules** | Out-of-range readings | DQDL rules for valid ranges |
| **Anomaly Detection** | Equipment failures | Statistical bounds on sensor values |
| **Dead Letter Queue** | Processing failures | SQS captures failed events |
| **Auto-Retry** | Transient failures | Lambda/Glue retry mechanisms |
| **Quarantine** | Bad data isolation | S3 quarantine bucket |
| **Alerting** | Proactive notification | SNS + CloudWatch alarms |
| **Checkpointing** | Resume after failure | Kafka offsets + Glue bookmarks |

---

## 📁 Project Structure

```
cement_plant_pipeline/
├── README.md                           # This file
│
├── kafka_setup/                        # Kafka on EC2/Docker
│   ├── docker-compose.yml              # Kafka + Zookeeper containers
│   ├── setup_kafka_ec2.md              # EC2 setup guide
│   └── create_topics.sh                # Topic creation script
│
├── data_producers/                     # Simulate sensor data
│   ├── requirements.txt
│   ├── kiln_sensor_producer.py         # Kiln temperature/rotation
│   ├── crusher_sensor_producer.py      # Crusher vibration/power
│   ├── quality_producer.py             # Lab test results
│   └── config.py                       # Kafka connection config
│
├── kafka_consumers/                    # Consume and write to S3
│   ├── lambda_consumer/
│   │   └── handler.py                  # Lambda Kafka trigger
│   └── spark_streaming/
│       └── stream_to_s3.py             # Spark Structured Streaming
│
├── sql/
│   └── cement_plant_schema.sql         # Source data schema
│
├── glue_scripts/                       # ETL jobs
│   ├── schema_validation.py
│   ├── data_quality_check.py
│   ├── anomaly_detection.py            # Equipment health
│   └── transform_and_load.py
│
├── data_quality/
│   └── sensor_dq_rules.json            # DQ rules for sensor data
│
├── manual_setup/                       # Step-by-step guides
│   ├── 01_setup_kafka_ec2.md
│   ├── 02_create_s3_buckets.md
│   ├── 03_create_kafka_consumers.md
│   ├── 04_create_glue_jobs.md
│   ├── 05_create_redshift.md
│   └── 06_create_monitoring.md
│
└── terraform/                          # IaC
    ├── main.tf
    ├── variables.tf
    ├── modules/
    │   ├── kafka_ec2/
    │   ├── s3_data_lake/
    │   ├── glue_etl/
    │   └── redshift/
    └── terraform.tfvars.example
```

---

## 🚀 Quick Start

### Option 1: Manual Setup
1. [Setup Kafka on EC2](manual_setup/01_setup_kafka_ec2.md)
2. [Create S3 Data Lake](manual_setup/02_create_s3_buckets.md)
3. [Deploy Kafka Consumers](manual_setup/03_create_kafka_consumers.md)
4. [Create Glue ETL Jobs](manual_setup/04_create_glue_jobs.md)
5. [Setup Redshift](manual_setup/05_create_redshift.md)
6. [Configure Monitoring](manual_setup/06_create_monitoring.md)

### Option 2: Terraform
```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with your values
terraform init
terraform apply
```

---

## 💰 Cost Estimation (Dev/Learning)

| Service | Configuration | Monthly Cost |
|---------|--------------|--------------|
| EC2 (Kafka) | t2.micro (Free Tier) | $0 |
| S3 | ~50 GB | $1.15 |
| Lambda | Free Tier | $0 |
| Glue | 2 DPU, 2 hr/day | ~$26 |
| Redshift Serverless | 8 RPU, 1 hr/day | ~$90 |
| CloudWatch | Basic | ~$3 |
| **Total** | | **~$120/month** |

💡 **Cost Tip**: Use t2.micro (free tier) for Kafka. Delete Redshift when not in use.

---

## 📚 Prerequisites

- AWS Account (Free Tier eligible)
- AWS CLI configured
- Docker knowledge (for Kafka)
- Python 3.10+
- Terraform 1.5+ (optional)

---

## 🎓 Learning Objectives

After completing this project, you will understand:

1. **Apache Kafka** - Producers, consumers, topics, partitions
2. **Real-time Streaming** - Spark Structured Streaming patterns
3. **Data Lake Architecture** - Zone-based data organization
4. **Schema Management** - Validation and evolution
5. **Data Quality** - DQDL rules and enforcement
6. **Self-Healing Pipelines** - Error handling, retries, DLQ
7. **Infrastructure as Code** - Terraform for AWS resources
8. **Monitoring** - CloudWatch dashboards and alerting
