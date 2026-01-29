"""
AWS Glue ETL - Anomaly Detection Job
====================================
Detects anomalies in sensor data using statistical methods.
Implements multiple detection algorithms for different scenarios.

Features:
- Z-score based detection
- Moving average deviation
- Interquartile Range (IQR) method
- Seasonal decomposition (for time-series patterns)
- Alert generation for critical anomalies

Job Parameters:
- --source_path: S3 path to quality-assured sensor data
- --output_path: S3 path for enriched data with anomaly flags
- --alerts_path: S3 path for anomaly alerts
"""

import sys
import json
import boto3
from datetime import datetime, timedelta
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import (
    col, when, lit, current_timestamp, lag, lead,
    avg, stddev, min as spark_min, max as spark_max,
    abs as spark_abs, percentile_approx, count,
    row_number, expr, to_timestamp, unix_timestamp,
    round as spark_round, struct, to_json
)
from pyspark.sql.types import DoubleType, StringType
from pyspark.sql.window import Window

# Initialize
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

# Get parameters
args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'source_path',
    'output_path',
    'alerts_path'
])

job.init(args['JOB_NAME'], args)

SOURCE_PATH = args['source_path']
OUTPUT_PATH = args['output_path']
ALERTS_PATH = args['alerts_path']


class AnomalyDetector:
    """Multi-method anomaly detection engine."""
    
    # Thresholds for different equipment types
    THRESHOLDS = {
        "kiln": {
            "z_score_threshold": 3.0,
            "iqr_multiplier": 1.5,
            "rate_of_change_threshold": 0.15,  # 15% change between readings
        },
        "crusher": {
            "z_score_threshold": 2.5,
            "iqr_multiplier": 1.5,
            "rate_of_change_threshold": 0.20,
        },
        "conveyor": {
            "z_score_threshold": 3.0,
            "iqr_multiplier": 2.0,
            "rate_of_change_threshold": 0.10,
        },
        "default": {
            "z_score_threshold": 3.0,
            "iqr_multiplier": 1.5,
            "rate_of_change_threshold": 0.15,
        }
    }
    
    def __init__(self, df):
        self.df = df
        self.alerts = []
    
    def detect_zscore_anomalies(self):
        """Detect anomalies using Z-score method."""
        print("  Running Z-score anomaly detection...")
        
        # Calculate rolling mean and stddev per sensor
        window_spec = Window.partitionBy("sensor_id").orderBy("event_timestamp").rowsBetween(-100, -1)
        
        self.df = self.df.withColumn(
            "_rolling_mean",
            avg("value").over(window_spec)
        ).withColumn(
            "_rolling_std",
            stddev("value").over(window_spec)
        )
        
        # Calculate Z-score
        self.df = self.df.withColumn(
            "_z_score",
            when(
                col("_rolling_std").isNotNull() & (col("_rolling_std") > 0),
                spark_abs(col("value") - col("_rolling_mean")) / col("_rolling_std")
            ).otherwise(lit(0))
        )
        
        # Determine threshold based on equipment type
        self.df = self.df.withColumn(
            "_z_threshold",
            when(col("equipment_id").contains("KILN"), lit(3.0))
            .when(col("equipment_id").contains("CRUSH"), lit(2.5))
            .when(col("equipment_id").contains("CONV"), lit(3.0))
            .otherwise(lit(3.0))
        )
        
        # Flag anomalies
        self.df = self.df.withColumn(
            "_anomaly_zscore",
            when(col("_z_score") > col("_z_threshold"), lit(True))
            .otherwise(lit(False))
        )
        
        return self
    
    def detect_iqr_anomalies(self):
        """Detect anomalies using IQR method."""
        print("  Running IQR anomaly detection...")
        
        # Calculate IQR per sensor
        iqr_stats = self.df.groupBy("sensor_id").agg(
            percentile_approx("value", 0.25).alias("q1"),
            percentile_approx("value", 0.75).alias("q3")
        ).withColumn(
            "iqr",
            col("q3") - col("q1")
        ).withColumn(
            "lower_bound",
            col("q1") - 1.5 * col("iqr")
        ).withColumn(
            "upper_bound",
            col("q3") + 1.5 * col("iqr")
        )
        
        # Join and detect
        self.df = self.df.join(
            iqr_stats.select("sensor_id", "lower_bound", "upper_bound"),
            "sensor_id",
            "left"
        )
        
        self.df = self.df.withColumn(
            "_anomaly_iqr",
            when(
                (col("value") < col("lower_bound")) | (col("value") > col("upper_bound")),
                lit(True)
            ).otherwise(lit(False))
        )
        
        return self
    
    def detect_rate_of_change_anomalies(self):
        """Detect sudden changes between consecutive readings."""
        print("  Running rate-of-change anomaly detection...")
        
        # Get previous value
        window_spec = Window.partitionBy("sensor_id").orderBy("event_timestamp")
        
        self.df = self.df.withColumn(
            "_prev_value",
            lag("value", 1).over(window_spec)
        ).withColumn(
            "_next_value",
            lead("value", 1).over(window_spec)
        )
        
        # Calculate rate of change
        self.df = self.df.withColumn(
            "_rate_of_change",
            when(
                col("_prev_value").isNotNull() & (col("_prev_value") != 0),
                spark_abs(col("value") - col("_prev_value")) / spark_abs(col("_prev_value"))
            ).otherwise(lit(0))
        )
        
        # Flag sudden changes (>20% change)
        self.df = self.df.withColumn(
            "_anomaly_roc",
            when(col("_rate_of_change") > 0.20, lit(True))
            .otherwise(lit(False))
        )
        
        return self
    
    def detect_flatline(self):
        """Detect stuck/flatline sensors."""
        print("  Running flatline detection...")
        
        # Check if value equals previous N readings
        window_spec = Window.partitionBy("sensor_id").orderBy("event_timestamp")
        
        self.df = self.df.withColumn(
            "_is_flatline",
            when(
                (col("value") == lag("value", 1).over(window_spec)) &
                (col("value") == lag("value", 2).over(window_spec)) &
                (col("value") == lag("value", 3).over(window_spec)) &
                (col("value") == lag("value", 4).over(window_spec)) &
                (col("value") == lag("value", 5).over(window_spec)),
                lit(True)
            ).otherwise(lit(False))
        )
        
        return self
    
    def calculate_anomaly_severity(self):
        """Calculate overall anomaly severity."""
        print("  Calculating anomaly severity...")
        
        # Count how many methods flagged the point
        self.df = self.df.withColumn(
            "_anomaly_methods_count",
            (col("_anomaly_zscore").cast("int") +
             col("_anomaly_iqr").cast("int") +
             col("_anomaly_roc").cast("int") +
             col("_is_flatline").cast("int"))
        )
        
        # Determine if it's an anomaly and severity
        self.df = self.df.withColumn(
            "detected_anomaly",
            when(col("_anomaly_methods_count") >= 1, lit(True))
            .otherwise(lit(False))
        )
        
        self.df = self.df.withColumn(
            "anomaly_severity",
            when(col("_anomaly_methods_count") >= 3, lit("CRITICAL"))
            .when(col("_anomaly_methods_count") == 2, lit("HIGH"))
            .when(col("_anomaly_methods_count") == 1, lit("MEDIUM"))
            .otherwise(lit("NORMAL"))
        )
        
        # Determine detection method
        self.df = self.df.withColumn(
            "detection_method",
            when(col("_anomaly_zscore") & col("_anomaly_iqr") & col("_anomaly_roc"), lit("MULTI"))
            .when(col("_anomaly_zscore"), lit("Z_SCORE"))
            .when(col("_anomaly_iqr"), lit("IQR"))
            .when(col("_anomaly_roc"), lit("RATE_OF_CHANGE"))
            .when(col("_is_flatline"), lit("FLATLINE"))
            .otherwise(lit(None))
        )
        
        return self
    
    def generate_alerts(self):
        """Generate alert records for significant anomalies."""
        print("  Generating anomaly alerts...")
        
        alerts_df = self.df.filter(
            col("anomaly_severity").isin(["CRITICAL", "HIGH"])
        ).select(
            lit(None).alias("alert_id"),  # Will be generated
            lit("ANOMALY_DETECTED").alias("alert_type"),
            col("anomaly_severity").alias("severity"),
            col("equipment_id"),
            col("sensor_id"),
            col("sensor_type"),
            col("value"),
            col("unit"),
            col("_z_score").alias("z_score"),
            col("_rate_of_change").alias("rate_of_change"),
            col("detection_method"),
            col("event_timestamp").alias("anomaly_timestamp"),
            current_timestamp().alias("alert_generated_at")
        )
        
        # Add alert ID
        window_spec = Window.orderBy("anomaly_timestamp")
        alerts_df = alerts_df.withColumn(
            "alert_id",
            expr("uuid()")
        )
        
        self.alerts_df = alerts_df
        return self
    
    def cleanup_columns(self):
        """Remove intermediate calculation columns."""
        columns_to_drop = [
            "_rolling_mean", "_rolling_std", "_z_score", "_z_threshold",
            "_prev_value", "_next_value", "_rate_of_change",
            "lower_bound", "upper_bound",
            "_anomaly_zscore", "_anomaly_iqr", "_anomaly_roc",
            "_anomaly_methods_count"
        ]
        
        for col_name in columns_to_drop:
            if col_name in self.df.columns:
                self.df = self.df.drop(col_name)
        
        return self
    
    def get_result(self):
        return self.df
    
    def get_alerts(self):
        return self.alerts_df


def run_anomaly_detection():
    """Main anomaly detection logic."""
    print("="*60)
    print("  ANOMALY DETECTION JOB")
    print("="*60)
    print(f"  Source: {SOURCE_PATH}")
    print(f"  Output: {OUTPUT_PATH}")
    print("="*60)
    
    # Read source data
    try:
        source_dyf = glueContext.create_dynamic_frame.from_options(
            connection_type="s3",
            connection_options={"paths": [SOURCE_PATH]},
            format="parquet"
        )
        
        if source_dyf.count() == 0:
            print("No records found")
            job.commit()
            return
        
        df = source_dyf.toDF()
        total_records = df.count()
        print(f"  Records to process: {total_records}")
        
    except Exception as e:
        print(f"Error reading source: {e}")
        raise
    
    # Ensure timestamp column exists
    if "event_timestamp" not in df.columns and "reading_timestamp" in df.columns:
        df = df.withColumn("event_timestamp", to_timestamp(col("reading_timestamp")))
    
    # Run anomaly detection
    print("\nRunning Anomaly Detection...")
    detector = AnomalyDetector(df)
    
    detector.detect_zscore_anomalies() \
            .detect_iqr_anomalies() \
            .detect_rate_of_change_anomalies() \
            .detect_flatline() \
            .calculate_anomaly_severity() \
            .generate_alerts() \
            .cleanup_columns()
    
    result_df = detector.get_result()
    alerts_df = detector.get_alerts()
    
    # Add processing metadata
    result_df = result_df.withColumn("_anomaly_detected_at", current_timestamp())
    
    # Statistics
    anomaly_count = result_df.filter(col("detected_anomaly") == True).count()
    critical_count = result_df.filter(col("anomaly_severity") == "CRITICAL").count()
    
    print(f"\n  Detection Results:")
    print(f"    Total Records: {total_records}")
    print(f"    Anomalies Detected: {anomaly_count}")
    print(f"    Critical Anomalies: {critical_count}")
    print(f"    Anomaly Rate: {(anomaly_count/total_records*100):.2f}%")
    
    # Write enriched data
    result_dyf = DynamicFrame.fromDF(result_df, glueContext, "result")
    
    glueContext.write_dynamic_frame.from_options(
        frame=result_dyf,
        connection_type="s3",
        connection_options={
            "path": OUTPUT_PATH,
            "partitionKeys": ["year", "month", "day"] if "year" in result_df.columns else []
        },
        format="parquet"
    )
    print(f"  Wrote {total_records} enriched records to {OUTPUT_PATH}")
    
    # Write alerts
    if alerts_df.count() > 0:
        alerts_dyf = DynamicFrame.fromDF(alerts_df, glueContext, "alerts")
        
        glueContext.write_dynamic_frame.from_options(
            frame=alerts_dyf,
            connection_type="s3",
            connection_options={"path": ALERTS_PATH},
            format="json"
        )
        print(f"  Generated {alerts_df.count()} alerts to {ALERTS_PATH}")
    
    # Publish metrics
    try:
        cloudwatch = boto3.client('cloudwatch')
        cloudwatch.put_metric_data(
            Namespace='CementPlant/AnomalyDetection',
            MetricData=[
                {'MetricName': 'AnomaliesDetected', 'Value': anomaly_count, 'Unit': 'Count'},
                {'MetricName': 'CriticalAnomalies', 'Value': critical_count, 'Unit': 'Count'},
                {'MetricName': 'AnomalyRate', 'Value': anomaly_count/total_records*100, 'Unit': 'Percent'},
            ]
        )
    except Exception as e:
        print(f"Warning: Failed to publish metrics: {e}")
    
    print("\nAnomaly Detection Complete!")


if __name__ == "__main__":
    run_anomaly_detection()
    job.commit()
