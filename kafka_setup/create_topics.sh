#!/bin/bash
# ============================================================================
# CREATE KAFKA TOPICS - Cement Plant Pipeline
# ============================================================================
# Run this script after Kafka is running to create all required topics
# Usage: ./create_topics.sh [bootstrap-server]
# ============================================================================

BOOTSTRAP_SERVER=${1:-localhost:9093}

echo "=============================================="
echo "Creating Kafka Topics for Cement Plant Pipeline"
echo "Bootstrap Server: $BOOTSTRAP_SERVER"
echo "=============================================="

# Function to create topic with error handling
create_topic() {
    local topic_name=$1
    local partitions=$2
    local retention_ms=$3
    local description=$4
    
    echo ""
    echo "Creating topic: $topic_name"
    echo "  Partitions: $partitions"
    echo "  Retention: $((retention_ms / 3600000)) hours"
    echo "  Description: $description"
    
    docker exec kafka kafka-topics --create \
        --bootstrap-server kafka:9092 \
        --topic "$topic_name" \
        --partitions "$partitions" \
        --replication-factor 1 \
        --config retention.ms="$retention_ms" \
        --config cleanup.policy=delete \
        --if-not-exists
    
    if [ $? -eq 0 ]; then
        echo "  ✓ Topic created successfully"
    else
        echo "  ✗ Failed to create topic (may already exist)"
    fi
}

# ----------------------------------------------------------------------------
# SENSOR DATA TOPICS
# ----------------------------------------------------------------------------

# Main sensor readings topic - partitioned by equipment type
create_topic "cement.sensors.readings" 6 86400000 \
    "All sensor readings from plant equipment"

# Equipment-specific topics (for focused processing)
create_topic "cement.sensors.kiln" 3 86400000 \
    "Kiln temperature, rotation, fuel readings"

create_topic "cement.sensors.crusher" 3 86400000 \
    "Crusher vibration, power, throughput readings"

create_topic "cement.sensors.conveyor" 2 86400000 \
    "Conveyor speed, load, motor readings"

create_topic "cement.sensors.mill" 2 86400000 \
    "Cement mill sensor readings"

# ----------------------------------------------------------------------------
# QUALITY DATA TOPICS
# ----------------------------------------------------------------------------

create_topic "cement.quality.raw-material" 2 604800000 \
    "Raw material quality test results (7 days retention)"

create_topic "cement.quality.clinker" 2 604800000 \
    "Clinker quality test results"

create_topic "cement.quality.cement" 2 604800000 \
    "Final cement quality test results"

# ----------------------------------------------------------------------------
# OPERATIONAL TOPICS
# ----------------------------------------------------------------------------

create_topic "cement.energy.consumption" 3 86400000 \
    "Energy meter readings"

create_topic "cement.production.batches" 2 604800000 \
    "Production batch events (start, progress, complete)"

# ----------------------------------------------------------------------------
# ALERT & EVENT TOPICS
# ----------------------------------------------------------------------------

create_topic "cement.alerts.equipment" 2 604800000 \
    "Equipment alerts and anomalies"

create_topic "cement.alerts.quality" 2 604800000 \
    "Quality threshold breaches"

create_topic "cement.events.maintenance" 2 2592000000 \
    "Maintenance events (30 days retention)"

# ----------------------------------------------------------------------------
# DEAD LETTER TOPICS (for failed processing)
# ----------------------------------------------------------------------------

create_topic "cement.dlq.sensors" 1 604800000 \
    "Dead letter queue for failed sensor messages"

create_topic "cement.dlq.quality" 1 604800000 \
    "Dead letter queue for failed quality messages"

# ----------------------------------------------------------------------------
# LIST ALL TOPICS
# ----------------------------------------------------------------------------

echo ""
echo "=============================================="
echo "All Topics Created. Listing topics..."
echo "=============================================="

docker exec kafka kafka-topics --list --bootstrap-server kafka:9092 | grep cement

echo ""
echo "=============================================="
echo "Topic Details:"
echo "=============================================="

docker exec kafka kafka-topics --describe --bootstrap-server kafka:9092 --topic cement.sensors.readings

echo ""
echo "Done! Kafka topics are ready for the cement plant pipeline."
