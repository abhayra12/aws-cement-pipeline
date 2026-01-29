# Step 2: Create S3 Data Lake Buckets
# ====================================

This guide covers setting up the S3 data lake with zone-based architecture
for the cement plant sensor and quality data.

---

## 2.1 Data Lake Architecture

```
S3 Data Lake
├── Raw Zone (Landing)
│   ├── sensors/          # Raw sensor readings from Kafka
│   ├── quality/          # Raw quality test data
│   ├── energy/           # Raw energy meter data
│   └── events/           # Equipment events
│
├── Staging Zone (Cleaned)
│   ├── sensors/          # Schema-validated sensor data
│   ├── quality/
│   ├── energy/
│   └── aggregated/       # Pre-aggregated metrics
│
├── Quarantine Zone
│   ├── schema_errors/    # Records with schema issues
│   ├── dq_failures/      # Records failing quality rules
│   └── anomalies/        # Detected anomalies for review
│
└── Curated Zone (Analytics-Ready)
    ├── kiln_metrics/     # Processed kiln data (Parquet)
    ├── crusher_metrics/
    ├── quality_metrics/
    ├── energy_metrics/
    └── equipment_health/ # Aggregated health scores
```

---

## 2.2 Create S3 Buckets

### Via Console:

1. Go to **S3 Console** → **Create bucket**
2. Create each bucket with these settings:

| Bucket Name | Purpose | Versioning | Encryption |
|-------------|---------|------------|------------|
| `cement-plant-raw-ACCOUNT_ID` | Landing zone | Enabled | SSE-S3 |
| `cement-plant-staging-ACCOUNT_ID` | Cleaned data | Disabled | SSE-S3 |
| `cement-plant-quarantine-ACCOUNT_ID` | Bad records | Enabled | SSE-S3 |
| `cement-plant-curated-ACCOUNT_ID` | Analytics | Disabled | SSE-S3 |
| `cement-plant-scripts-ACCOUNT_ID` | Glue scripts | Enabled | SSE-S3 |

3. For each bucket:
   - **Block Public Access:** Enable all blocks
   - **Tags:** Project=cement-plant-pipeline, Environment=dev

### Via CLI:
```bash
# Set your account ID
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REGION="us-east-1"

# Create buckets
for ZONE in raw staging quarantine curated scripts; do
    aws s3api create-bucket \
        --bucket cement-plant-$ZONE-$ACCOUNT_ID \
        --region $REGION
    
    # Enable encryption
    aws s3api put-bucket-encryption \
        --bucket cement-plant-$ZONE-$ACCOUNT_ID \
        --server-side-encryption-configuration '{
            "Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]
        }'
    
    # Block public access
    aws s3api put-public-access-block \
        --bucket cement-plant-$ZONE-$ACCOUNT_ID \
        --public-access-block-configuration '{
            "BlockPublicAcls": true,
            "IgnorePublicAcls": true,
            "BlockPublicPolicy": true,
            "RestrictPublicBuckets": true
        }'
    
    echo "Created: cement-plant-$ZONE-$ACCOUNT_ID"
done

# Enable versioning on raw and quarantine
for ZONE in raw quarantine scripts; do
    aws s3api put-bucket-versioning \
        --bucket cement-plant-$ZONE-$ACCOUNT_ID \
        --versioning-configuration Status=Enabled
done
```

---

## 2.3 Create Folder Structure

### Via CLI:
```bash
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

# Raw zone folders
for FOLDER in sensors/kiln sensors/crusher sensors/conveyor sensors/mill quality/raw-material quality/clinker quality/cement energy events; do
    aws s3api put-object \
        --bucket cement-plant-raw-$ACCOUNT_ID \
        --key "$FOLDER/"
done

# Staging zone folders
for FOLDER in sensors quality energy aggregated/hourly aggregated/daily; do
    aws s3api put-object \
        --bucket cement-plant-staging-$ACCOUNT_ID \
        --key "$FOLDER/"
done

# Quarantine folders
for FOLDER in schema_errors dq_failures anomalies; do
    aws s3api put-object \
        --bucket cement-plant-quarantine-$ACCOUNT_ID \
        --key "$FOLDER/"
done

# Curated zone folders
for FOLDER in kiln_metrics crusher_metrics conveyor_metrics quality_metrics energy_metrics equipment_health production_kpis; do
    aws s3api put-object \
        --bucket cement-plant-curated-$ACCOUNT_ID \
        --key "$FOLDER/"
done

# Scripts folders
for FOLDER in glue-scripts lambda-code spark-jobs temp; do
    aws s3api put-object \
        --bucket cement-plant-scripts-$ACCOUNT_ID \
        --key "$FOLDER/"
done

echo "Folder structure created!"
```

---

## 2.4 Configure Lifecycle Rules

### Raw Zone - Move to Glacier after 30 days:
```bash
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

aws s3api put-bucket-lifecycle-configuration \
    --bucket cement-plant-raw-$ACCOUNT_ID \
    --lifecycle-configuration '{
        "Rules": [
            {
                "ID": "archive-old-raw-data",
                "Status": "Enabled",
                "Filter": {"Prefix": ""},
                "Transitions": [
                    {"Days": 30, "StorageClass": "GLACIER"}
                ],
                "Expiration": {"Days": 365}
            }
        ]
    }'
```

### Quarantine Zone - Delete after 90 days:
```bash
aws s3api put-bucket-lifecycle-configuration \
    --bucket cement-plant-quarantine-$ACCOUNT_ID \
    --lifecycle-configuration '{
        "Rules": [
            {
                "ID": "delete-old-quarantine",
                "Status": "Enabled",
                "Filter": {"Prefix": ""},
                "Expiration": {"Days": 90}
            }
        ]
    }'
```

### Curated Zone - Intelligent Tiering:
```bash
aws s3api put-bucket-lifecycle-configuration \
    --bucket cement-plant-curated-$ACCOUNT_ID \
    --lifecycle-configuration '{
        "Rules": [
            {
                "ID": "intelligent-tiering",
                "Status": "Enabled",
                "Filter": {"Prefix": ""},
                "Transitions": [
                    {"Days": 0, "StorageClass": "INTELLIGENT_TIERING"}
                ]
            }
        ]
    }'
```

---

## 2.5 Configure S3 Event Notifications (for Lambda triggers)

### Via Console:
1. Go to **S3 Console** → `cement-plant-raw-ACCOUNT_ID`
2. Click **Properties** → **Event notifications**
3. **Create event notification**:
   - **Name:** `sensor-data-arrival`
   - **Prefix:** `sensors/`
   - **Suffix:** `.json` or `.parquet`
   - **Events:** `s3:ObjectCreated:*`
   - **Destination:** Lambda function (create later)

### Via CLI (will configure after Lambda is created):
```bash
# This will be configured in Step 3 after Lambda is created
echo "S3 event notifications will be configured after Lambda deployment"
```

---

## 2.6 Create IAM Policy for S3 Access

### Create policy for Glue/Lambda access:
```bash
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

cat > cement-plant-s3-policy.json << EOF
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid": "ReadFromRaw",
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:ListBucket"
            ],
            "Resource": [
                "arn:aws:s3:::cement-plant-raw-$ACCOUNT_ID",
                "arn:aws:s3:::cement-plant-raw-$ACCOUNT_ID/*"
            ]
        },
        {
            "Sid": "WriteToStaging",
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:PutObject",
                "s3:DeleteObject",
                "s3:ListBucket"
            ],
            "Resource": [
                "arn:aws:s3:::cement-plant-staging-$ACCOUNT_ID",
                "arn:aws:s3:::cement-plant-staging-$ACCOUNT_ID/*"
            ]
        },
        {
            "Sid": "WriteToQuarantine",
            "Effect": "Allow",
            "Action": [
                "s3:PutObject"
            ],
            "Resource": [
                "arn:aws:s3:::cement-plant-quarantine-$ACCOUNT_ID/*"
            ]
        },
        {
            "Sid": "WriteToCurated",
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:PutObject",
                "s3:DeleteObject",
                "s3:ListBucket"
            ],
            "Resource": [
                "arn:aws:s3:::cement-plant-curated-$ACCOUNT_ID",
                "arn:aws:s3:::cement-plant-curated-$ACCOUNT_ID/*"
            ]
        },
        {
            "Sid": "AccessScripts",
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:PutObject",
                "s3:ListBucket"
            ],
            "Resource": [
                "arn:aws:s3:::cement-plant-scripts-$ACCOUNT_ID",
                "arn:aws:s3:::cement-plant-scripts-$ACCOUNT_ID/*"
            ]
        }
    ]
}
EOF

aws iam create-policy \
    --policy-name cement-plant-s3-access \
    --policy-document file://cement-plant-s3-policy.json

rm cement-plant-s3-policy.json
```

---

## 2.7 Upload Sample Data (Optional)

### Create sample sensor data file:
```bash
cat > sample_kiln_data.json << 'EOF'
{"sensor_id": "KILN-001-TEMP-Z3", "equipment_id": "KILN-001", "reading_timestamp": "2024-01-15T10:00:00Z", "value": 1425.5, "unit": "°C", "quality_flag": "GOOD"}
{"sensor_id": "KILN-001-TEMP-Z3", "equipment_id": "KILN-001", "reading_timestamp": "2024-01-15T10:00:05Z", "value": 1426.2, "unit": "°C", "quality_flag": "GOOD"}
{"sensor_id": "KILN-001-TEMP-Z3", "equipment_id": "KILN-001", "reading_timestamp": "2024-01-15T10:00:10Z", "value": 1424.8, "unit": "°C", "quality_flag": "GOOD"}
{"sensor_id": "KILN-001-RPM", "equipment_id": "KILN-001", "reading_timestamp": "2024-01-15T10:00:00Z", "value": 3.5, "unit": "RPM", "quality_flag": "GOOD"}
{"sensor_id": "KILN-001-RPM", "equipment_id": "KILN-001", "reading_timestamp": "2024-01-15T10:00:05Z", "value": 3.5, "unit": "RPM", "quality_flag": "GOOD"}
EOF

# Upload to S3
aws s3 cp sample_kiln_data.json s3://cement-plant-raw-$ACCOUNT_ID/sensors/kiln/2024/01/15/10/

rm sample_kiln_data.json
```

---

## Verification

```bash
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

# List buckets
aws s3 ls | grep cement-plant

# List folders in raw bucket
aws s3 ls s3://cement-plant-raw-$ACCOUNT_ID/ --recursive | head -20

# Check lifecycle rules
aws s3api get-bucket-lifecycle-configuration \
    --bucket cement-plant-raw-$ACCOUNT_ID

# Verify encryption
aws s3api get-bucket-encryption \
    --bucket cement-plant-raw-$ACCOUNT_ID
```

---

## S3 Bucket Summary

| Zone | Purpose | Retention | Storage Class |
|------|---------|-----------|---------------|
| **Raw** | Landing from Kafka | 30 days → Glacier | Standard → Glacier |
| **Staging** | Cleaned data | Indefinite | Standard |
| **Quarantine** | Bad records | 90 days | Standard |
| **Curated** | Analytics-ready | Indefinite | Intelligent Tiering |
| **Scripts** | Glue/Lambda code | Versioned | Standard |

---

**Next:** [03_create_kafka_consumers.md](03_create_kafka_consumers.md)
