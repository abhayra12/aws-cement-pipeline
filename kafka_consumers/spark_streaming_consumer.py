"""
Spark Streaming Kafka Consumer
==============================
PySpark Structured Streaming job that consumes from Kafka topics,
performs real-time anomaly detection, and writes to S3 and Redshift.

Run on EMR or AWS Glue Streaming.

Features:
- Real-time sensor data processing
- Moving average anomaly detection
- Micro-batch writes to S3 (Parquet)
- Alert generation for critical anomalies
- Watermarking for late data handling

Usage:
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \\
        spark_streaming_consumer.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_timestamp, window, avg, stddev,
    when, lit, current_timestamp, explode, struct, to_json,
    year, month, dayofmonth, hour
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, 
    BooleanType, TimestampType, IntegerType
)
import os

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9093')
KAFKA_TOPICS = os.environ.get('KAFKA_TOPICS', 'cement.sensors.readings')
S3_OUTPUT_PATH = os.environ.get('S3_OUTPUT_PATH', 's3://cement-plant-staging-zone/streaming/')
S3_CHECKPOINT_PATH = os.environ.get('S3_CHECKPOINT_PATH', 's3://cement-plant-staging-zone/checkpoints/')
PROCESSING_TIME = os.environ.get('PROCESSING_TIME', '30 seconds')

# Sensor reading schema
SENSOR_SCHEMA = StructType([
    StructField("reading_id", StringType(), True),
    StructField("sensor_id", StringType(), True),
    StructField("equipment_id", StringType(), True),
    StructField("equipment_name", StringType(), True),
    StructField("sensor_type", StringType(), True),
    StructField("reading_timestamp", StringType(), True),
    StructField("value", DoubleType(), True),
    StructField("unit", StringType(), True),
    StructField("quality_flag", StringType(), True),
    StructField("is_anomaly", BooleanType(), True),
    StructField("anomaly_type", StringType(), True),
])

# Quality test schema
QUALITY_SCHEMA = StructType([
    StructField("test_id", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("test_type", StringType(), True),
    StructField("sample_id", StringType(), True),
    StructField("sample_location", StringType(), True),
    StructField("collection_timestamp", StringType(), True),
    StructField("test_timestamp", StringType(), True),
    StructField("overall_status", StringType(), True),
    StructField("technician_id", StringType(), True),
    StructField("lab_id", StringType(), True),
])


def create_spark_session() -> SparkSession:
    """Create and configure Spark session."""
    return SparkSession.builder \
        .appName("CementPlant-StreamingConsumer") \
        .config("spark.sql.streaming.checkpointLocation", S3_CHECKPOINT_PATH) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.streaming.schemaInference", "true") \
        .config("spark.streaming.stopGracefullyOnShutdown", "true") \
        .getOrCreate()


def read_kafka_stream(spark: SparkSession, topics: str):
    """Create Kafka source stream."""
    return spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", topics) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .option("maxOffsetsPerTrigger", 10000) \
        .load()


def parse_sensor_readings(kafka_df):
    """Parse sensor readings from Kafka messages."""
    return kafka_df \
        .select(
            col("key").cast("string").alias("kafka_key"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
            from_json(col("value").cast("string"), SENSOR_SCHEMA).alias("data")
        ) \
        .select(
            "kafka_key", "topic", "partition", "offset", "kafka_timestamp",
            "data.*"
        ) \
        .withColumn(
            "event_timestamp",
            to_timestamp(col("reading_timestamp"))
        )


def calculate_moving_stats(sensor_df):
    """Calculate moving average and std dev for anomaly detection."""
    # Apply watermark for late data (5 minutes)
    watermarked = sensor_df \
        .withWatermark("event_timestamp", "5 minutes")
    
    # Calculate windowed statistics per sensor
    windowed_stats = watermarked \
        .groupBy(
            col("sensor_id"),
            col("equipment_id"),
            window("event_timestamp", "5 minutes", "1 minute")
        ) \
        .agg(
            avg("value").alias("avg_value"),
            stddev("value").alias("stddev_value"),
            count("*").alias("reading_count")
        )
    
    return windowed_stats


def detect_anomalies(sensor_df, stats_df):
    """Detect anomalies using Z-score method."""
    # Join current readings with rolling stats
    # For each new reading, check if it's outside 3 standard deviations
    
    return sensor_df \
        .withColumn(
            "z_score_anomaly",
            when(
                (col("value") > col("avg_value") + 3 * col("stddev_value")) |
                (col("value") < col("avg_value") - 3 * col("stddev_value")),
                lit(True)
            ).otherwise(lit(False))
        ) \
        .withColumn(
            "anomaly_severity",
            when(
                (col("value") > col("avg_value") + 5 * col("stddev_value")) |
                (col("value") < col("avg_value") - 5 * col("stddev_value")),
                lit("CRITICAL")
            ).when(
                (col("value") > col("avg_value") + 3 * col("stddev_value")) |
                (col("value") < col("avg_value") - 3 * col("stddev_value")),
                lit("WARNING")
            ).otherwise(lit("NORMAL"))
        )


def add_partitioning_columns(df):
    """Add partitioning columns for efficient S3 writes."""
    return df \
        .withColumn("year", year(col("event_timestamp"))) \
        .withColumn("month", month(col("event_timestamp"))) \
        .withColumn("day", dayofmonth(col("event_timestamp"))) \
        .withColumn("hour", hour(col("event_timestamp"))) \
        .withColumn("processed_at", current_timestamp())


def write_to_s3_parquet(df, output_path: str, checkpoint_path: str, query_name: str):
    """Write streaming data to S3 in Parquet format."""
    return df \
        .writeStream \
        .queryName(query_name) \
        .format("parquet") \
        .option("path", output_path) \
        .option("checkpointLocation", checkpoint_path) \
        .partitionBy("year", "month", "day", "hour") \
        .trigger(processingTime=PROCESSING_TIME) \
        .start()


def write_alerts_to_console(alerts_df):
    """Write critical alerts to console (for debugging)."""
    return alerts_df \
        .filter(col("anomaly_severity") == "CRITICAL") \
        .writeStream \
        .queryName("critical-alerts-console") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime="10 seconds") \
        .start()


def write_to_kafka_alerts(df, topic: str):
    """Write alerts back to Kafka alerts topic."""
    alert_df = df \
        .filter(col("is_anomaly") == True) \
        .select(
            col("equipment_id").alias("key"),
            to_json(struct(
                lit("STREAMING_ANOMALY").alias("alert_type"),
                col("sensor_id"),
                col("equipment_id"),
                col("value"),
                col("unit"),
                col("anomaly_type"),
                col("anomaly_severity"),
                current_timestamp().alias("detected_at")
            )).alias("value")
        )
    
    return alert_df \
        .writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("topic", topic) \
        .option("checkpointLocation", f"{S3_CHECKPOINT_PATH}alerts/") \
        .trigger(processingTime="10 seconds") \
        .start()


def process_sensor_stream():
    """Main processing logic for sensor data stream."""
    print("="*60)
    print("  CEMENT PLANT SPARK STREAMING CONSUMER")
    print("="*60)
    print(f"  Kafka Servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"  Topics: {KAFKA_TOPICS}")
    print(f"  Output Path: {S3_OUTPUT_PATH}")
    print(f"  Processing Time: {PROCESSING_TIME}")
    print("="*60)
    
    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        # Read from Kafka
        kafka_df = read_kafka_stream(spark, KAFKA_TOPICS)
        
        # Parse sensor readings
        sensor_df = parse_sensor_readings(kafka_df)
        
        # Add partitioning columns
        partitioned_df = add_partitioning_columns(sensor_df)
        
        # Write raw sensor data to S3
        raw_query = write_to_s3_parquet(
            partitioned_df,
            f"{S3_OUTPUT_PATH}sensor_readings/",
            f"{S3_CHECKPOINT_PATH}sensor_readings/",
            "sensor-readings-to-s3"
        )
        
        # Write anomalies to separate location
        anomalies_df = partitioned_df.filter(col("is_anomaly") == True)
        anomaly_query = write_to_s3_parquet(
            anomalies_df,
            f"{S3_OUTPUT_PATH}anomalies/",
            f"{S3_CHECKPOINT_PATH}anomalies/",
            "anomalies-to-s3"
        )
        
        # For debugging: print critical alerts to console
        # alert_console = write_alerts_to_console(partitioned_df)
        
        print("\nStreaming queries started. Waiting for termination...")
        
        # Wait for all queries
        spark.streams.awaitAnyTermination()
        
    except KeyboardInterrupt:
        print("\nReceived interrupt signal. Stopping...")
    except Exception as e:
        print(f"\nError in streaming job: {e}")
        raise
    finally:
        spark.stop()
        print("Spark session stopped.")


def process_quality_stream():
    """Process quality test data stream."""
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        # Read quality topics
        kafka_df = read_kafka_stream(spark, "cement.quality.*")
        
        # Parse quality data
        quality_df = kafka_df \
            .select(
                col("topic"),
                col("timestamp").alias("kafka_timestamp"),
                from_json(col("value").cast("string"), QUALITY_SCHEMA).alias("data")
            ) \
            .select("topic", "kafka_timestamp", "data.*") \
            .withColumn("event_timestamp", to_timestamp(col("test_timestamp")))
        
        # Add partitioning
        partitioned_df = add_partitioning_columns(quality_df)
        
        # Write to S3
        quality_query = write_to_s3_parquet(
            partitioned_df,
            f"{S3_OUTPUT_PATH}quality_tests/",
            f"{S3_CHECKPOINT_PATH}quality_tests/",
            "quality-tests-to-s3"
        )
        
        # Write failures to separate path
        failures_df = partitioned_df.filter(col("overall_status") == "FAIL")
        failures_query = write_to_s3_parquet(
            failures_df,
            f"{S3_OUTPUT_PATH}quality_failures/",
            f"{S3_CHECKPOINT_PATH}quality_failures/",
            "quality-failures-to-s3"
        )
        
        spark.streams.awaitAnyTermination()
        
    finally:
        spark.stop()


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "quality":
        process_quality_stream()
    else:
        process_sensor_stream()
