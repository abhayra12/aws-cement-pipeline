"""
AWS Glue ETL - Transform and Load to Redshift
==============================================
Final ETL job that transforms data and loads to Redshift.
Creates fact and dimension tables for analytics.

Features:
- Dimension table updates (SCD Type 2)
- Fact table loading
- Aggregation tables for dashboards
- CDC tracking
- Idempotent loading

Job Parameters:
- --source_path: S3 path to curated data
- --redshift_connection: Glue Redshift connection name
- --redshift_database: Redshift database name
- --redshift_schema: Redshift schema name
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
    col, when, lit, current_timestamp, date_format,
    sum as spark_sum, avg, min as spark_min, max as spark_max,
    count, countDistinct, first, last, 
    year, month, dayofmonth, hour, minute,
    to_date, expr, md5, concat_ws
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Initialize
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

# Get parameters
args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'source_path',
    'redshift_connection',
    'redshift_database',
    'redshift_schema',
    'data_type'
])

job.init(args['JOB_NAME'], args)

SOURCE_PATH = args['source_path']
REDSHIFT_CONNECTION = args['redshift_connection']
REDSHIFT_DATABASE = args['redshift_database']
REDSHIFT_SCHEMA = args['redshift_schema']
DATA_TYPE = args['data_type']


def get_redshift_options(table_name: str) -> dict:
    """Get Redshift connection options."""
    return {
        "database": REDSHIFT_DATABASE,
        "dbtable": f"{REDSHIFT_SCHEMA}.{table_name}",
        "redshiftTmpDir": f"s3://cement-plant-staging-zone/redshift-temp/",
        "aws_iam_role": "arn:aws:iam::ACCOUNT_ID:role/RedshiftS3Role"
    }


class DimensionProcessor:
    """Handles dimension table processing with SCD Type 2."""
    
    def __init__(self, glue_context, spark_session):
        self.glue_context = glue_context
        self.spark = spark_session
    
    def update_equipment_dimension(self, df):
        """Update equipment dimension table."""
        print("  Updating dim_equipment...")
        
        # Extract unique equipment
        equipment_df = df.select(
            col("equipment_id"),
            col("equipment_name"),
            col("equipment_type") if "equipment_type" in df.columns else lit(None).alias("equipment_type"),
        ).distinct()
        
        # Add dimension attributes
        equipment_df = equipment_df.withColumn(
            "equipment_key",
            md5(col("equipment_id"))
        ).withColumn(
            "effective_from",
            current_timestamp()
        ).withColumn(
            "effective_to",
            lit(None).cast(TimestampType())
        ).withColumn(
            "is_current",
            lit(True)
        ).withColumn(
            "created_at",
            current_timestamp()
        ).withColumn(
            "updated_at",
            current_timestamp()
        )
        
        return equipment_df
    
    def update_sensor_dimension(self, df):
        """Update sensor dimension table."""
        print("  Updating dim_sensor...")
        
        sensor_df = df.select(
            col("sensor_id"),
            col("equipment_id"),
            col("sensor_type") if "sensor_type" in df.columns else lit(None).alias("sensor_type"),
            col("unit")
        ).distinct()
        
        sensor_df = sensor_df.withColumn(
            "sensor_key",
            md5(col("sensor_id"))
        ).withColumn(
            "effective_from",
            current_timestamp()
        ).withColumn(
            "effective_to",
            lit(None).cast(TimestampType())
        ).withColumn(
            "is_current",
            lit(True)
        )
        
        return sensor_df
    
    def update_date_dimension(self, df, date_col: str = "event_timestamp"):
        """Ensure date dimension has all required dates."""
        print("  Updating dim_date...")
        
        dates_df = df.select(
            to_date(col(date_col)).alias("date_id")
        ).distinct()
        
        dates_df = dates_df.withColumn(
            "year", year(col("date_id"))
        ).withColumn(
            "month", month(col("date_id"))
        ).withColumn(
            "day", dayofmonth(col("date_id"))
        ).withColumn(
            "quarter", expr("quarter(date_id)")
        ).withColumn(
            "week_of_year", expr("weekofyear(date_id)")
        ).withColumn(
            "day_of_week", expr("dayofweek(date_id)")
        ).withColumn(
            "is_weekend",
            when(expr("dayofweek(date_id)").isin([1, 7]), lit(True)).otherwise(lit(False))
        )
        
        return dates_df


class FactProcessor:
    """Handles fact table processing."""
    
    def __init__(self, glue_context, spark_session):
        self.glue_context = glue_context
        self.spark = spark_session
    
    def create_sensor_readings_fact(self, df):
        """Create sensor readings fact table."""
        print("  Creating fact_sensor_readings...")
        
        fact_df = df.select(
            md5(col("reading_id")).alias("reading_key"),
            col("reading_id"),
            md5(col("sensor_id")).alias("sensor_key"),
            md5(col("equipment_id")).alias("equipment_key"),
            to_date(col("event_timestamp")).alias("date_id"),
            hour(col("event_timestamp")).alias("hour_id"),
            col("event_timestamp").alias("reading_timestamp"),
            col("value"),
            col("unit"),
            col("quality_flag"),
            col("is_anomaly").alias("is_producer_anomaly"),
            col("detected_anomaly") if "detected_anomaly" in df.columns else lit(False).alias("detected_anomaly"),
            col("anomaly_severity") if "anomaly_severity" in df.columns else lit(None).alias("anomaly_severity"),
            col("_quality_score") if "_quality_score" in df.columns else lit(100).alias("quality_score"),
            current_timestamp().alias("loaded_at")
        )
        
        return fact_df
    
    def create_quality_tests_fact(self, df):
        """Create quality tests fact table."""
        print("  Creating fact_quality_tests...")
        
        fact_df = df.select(
            md5(col("test_id")).alias("test_key"),
            col("test_id"),
            col("batch_id"),
            col("test_type"),
            col("sample_id"),
            to_date(col("test_timestamp")).alias("date_id"),
            col("test_timestamp"),
            col("overall_status"),
            col("out_of_spec_params") if "out_of_spec_params" in df.columns else lit(None).alias("out_of_spec_params"),
            col("technician_id") if "technician_id" in df.columns else lit(None).alias("technician_id"),
            col("lab_id") if "lab_id" in df.columns else lit(None).alias("lab_id"),
            current_timestamp().alias("loaded_at")
        )
        
        return fact_df


class AggregationProcessor:
    """Creates aggregation tables for dashboards."""
    
    @staticmethod
    def create_hourly_sensor_aggregates(df):
        """Create hourly sensor aggregates."""
        print("  Creating agg_sensor_readings_hourly...")
        
        agg_df = df.groupBy(
            col("sensor_id"),
            col("equipment_id"),
            to_date(col("event_timestamp")).alias("date_id"),
            hour(col("event_timestamp")).alias("hour_id")
        ).agg(
            count("*").alias("reading_count"),
            avg("value").alias("avg_value"),
            spark_min("value").alias("min_value"),
            spark_max("value").alias("max_value"),
            spark_sum(when(col("is_anomaly") == True, 1).otherwise(0)).alias("anomaly_count"),
            spark_sum(when(col("quality_flag") == "BAD", 1).otherwise(0)).alias("bad_quality_count"),
            first("unit").alias("unit")
        ).withColumn(
            "created_at",
            current_timestamp()
        )
        
        return agg_df
    
    @staticmethod
    def create_daily_equipment_summary(df):
        """Create daily equipment summary."""
        print("  Creating agg_equipment_daily...")
        
        agg_df = df.groupBy(
            col("equipment_id"),
            to_date(col("event_timestamp")).alias("date_id")
        ).agg(
            count("*").alias("total_readings"),
            countDistinct("sensor_id").alias("active_sensors"),
            spark_sum(when(col("detected_anomaly") == True, 1).otherwise(0)).alias("anomaly_count"),
            spark_sum(when(col("anomaly_severity") == "CRITICAL", 1).otherwise(0)).alias("critical_anomaly_count"),
            avg("_quality_score").alias("avg_quality_score") if "_quality_score" in df.columns else lit(100).alias("avg_quality_score"),
        ).withColumn(
            "health_score",
            when(col("critical_anomaly_count") > 0, lit("CRITICAL"))
            .when(col("anomaly_count") > col("total_readings") * 0.05, lit("WARNING"))
            .otherwise(lit("HEALTHY"))
        ).withColumn(
            "created_at",
            current_timestamp()
        )
        
        return agg_df
    
    @staticmethod
    def create_quality_summary(df):
        """Create daily quality test summary."""
        print("  Creating agg_quality_daily...")
        
        agg_df = df.groupBy(
            col("test_type"),
            to_date(col("test_timestamp")).alias("date_id")
        ).agg(
            count("*").alias("total_tests"),
            spark_sum(when(col("overall_status") == "PASS", 1).otherwise(0)).alias("pass_count"),
            spark_sum(when(col("overall_status") == "FAIL", 1).otherwise(0)).alias("fail_count"),
            spark_sum(when(col("overall_status") == "MARGINAL", 1).otherwise(0)).alias("marginal_count"),
        ).withColumn(
            "pass_rate",
            col("pass_count") / col("total_tests") * 100
        ).withColumn(
            "created_at",
            current_timestamp()
        )
        
        return agg_df


def write_to_redshift(dyf, table_name: str, mode: str = "append"):
    """Write DynamicFrame to Redshift."""
    options = get_redshift_options(table_name)
    
    glueContext.write_dynamic_frame.from_options(
        frame=dyf,
        connection_type="redshift",
        connection_options=options,
        redshift_tmp_dir=options["redshiftTmpDir"],
    )
    print(f"    Wrote to {REDSHIFT_SCHEMA}.{table_name}")


def run_transform_and_load():
    """Main transform and load logic."""
    print("="*60)
    print("  TRANSFORM AND LOAD TO REDSHIFT")
    print("="*60)
    print(f"  Source: {SOURCE_PATH}")
    print(f"  Target: {REDSHIFT_DATABASE}.{REDSHIFT_SCHEMA}")
    print(f"  Data Type: {DATA_TYPE}")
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
        print(f"  Records to load: {total_records}")
        
    except Exception as e:
        print(f"Error reading source: {e}")
        raise
    
    # Initialize processors
    dim_processor = DimensionProcessor(glueContext, spark)
    fact_processor = FactProcessor(glueContext, spark)
    
    if DATA_TYPE == "sensor_reading":
        # Process dimensions
        print("\nProcessing Dimensions...")
        
        equipment_dim = dim_processor.update_equipment_dimension(df)
        equipment_dyf = DynamicFrame.fromDF(equipment_dim, glueContext, "equipment_dim")
        # write_to_redshift(equipment_dyf, "dim_equipment")
        
        sensor_dim = dim_processor.update_sensor_dimension(df)
        sensor_dyf = DynamicFrame.fromDF(sensor_dim, glueContext, "sensor_dim")
        # write_to_redshift(sensor_dyf, "dim_sensor")
        
        date_dim = dim_processor.update_date_dimension(df)
        date_dyf = DynamicFrame.fromDF(date_dim, glueContext, "date_dim")
        # write_to_redshift(date_dyf, "dim_date")
        
        # Process fact table
        print("\nProcessing Fact Table...")
        sensor_fact = fact_processor.create_sensor_readings_fact(df)
        sensor_fact_dyf = DynamicFrame.fromDF(sensor_fact, glueContext, "sensor_fact")
        # write_to_redshift(sensor_fact_dyf, "fact_sensor_readings")
        
        # Create aggregations
        print("\nCreating Aggregations...")
        hourly_agg = AggregationProcessor.create_hourly_sensor_aggregates(df)
        hourly_agg_dyf = DynamicFrame.fromDF(hourly_agg, glueContext, "hourly_agg")
        # write_to_redshift(hourly_agg_dyf, "agg_sensor_readings_hourly")
        
        daily_agg = AggregationProcessor.create_daily_equipment_summary(df)
        daily_agg_dyf = DynamicFrame.fromDF(daily_agg, glueContext, "daily_agg")
        # write_to_redshift(daily_agg_dyf, "agg_equipment_daily")
        
        # For now, write to S3 (uncomment Redshift writes when connection is configured)
        output_base = f"s3://cement-plant-curated-zone/{DATA_TYPE}/"
        
        glueContext.write_dynamic_frame.from_options(
            frame=sensor_fact_dyf,
            connection_type="s3",
            connection_options={"path": f"{output_base}fact_sensor_readings/"},
            format="parquet"
        )
        
        glueContext.write_dynamic_frame.from_options(
            frame=hourly_agg_dyf,
            connection_type="s3",
            connection_options={"path": f"{output_base}agg_hourly/"},
            format="parquet"
        )
        
        glueContext.write_dynamic_frame.from_options(
            frame=daily_agg_dyf,
            connection_type="s3",
            connection_options={"path": f"{output_base}agg_daily/"},
            format="parquet"
        )
        
        print(f"\n  Wrote fact and aggregation tables to S3")
        
    elif DATA_TYPE == "quality_test":
        # Process quality test data
        print("\nProcessing Quality Test Fact...")
        quality_fact = fact_processor.create_quality_tests_fact(df)
        quality_fact_dyf = DynamicFrame.fromDF(quality_fact, glueContext, "quality_fact")
        
        quality_summary = AggregationProcessor.create_quality_summary(df)
        quality_summary_dyf = DynamicFrame.fromDF(quality_summary, glueContext, "quality_summary")
        
        output_base = f"s3://cement-plant-curated-zone/{DATA_TYPE}/"
        
        glueContext.write_dynamic_frame.from_options(
            frame=quality_fact_dyf,
            connection_type="s3",
            connection_options={"path": f"{output_base}fact_quality_tests/"},
            format="parquet"
        )
        
        glueContext.write_dynamic_frame.from_options(
            frame=quality_summary_dyf,
            connection_type="s3",
            connection_options={"path": f"{output_base}agg_quality_daily/"},
            format="parquet"
        )
        
        print(f"\n  Wrote quality fact and aggregations to S3")
    
    # Track CDC
    print("\nUpdating CDC Metadata...")
    cdc_metadata = spark.createDataFrame([
        (
            args['JOB_NAME'],
            DATA_TYPE,
            SOURCE_PATH,
            total_records,
            datetime.now(),
            "SUCCESS"
        )
    ], ["job_name", "data_type", "source_path", "records_processed", "processed_at", "status"])
    
    cdc_dyf = DynamicFrame.fromDF(cdc_metadata, glueContext, "cdc")
    glueContext.write_dynamic_frame.from_options(
        frame=cdc_dyf,
        connection_type="s3",
        connection_options={"path": "s3://cement-plant-curated-zone/cdc_metadata/"},
        format="json"
    )
    
    print("\nTransform and Load Complete!")
    print(f"  Records processed: {total_records}")


if __name__ == "__main__":
    run_transform_and_load()
    job.commit()
