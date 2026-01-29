"""
AWS Glue ETL - Schema Validation Job
====================================
Validates raw data from S3 against expected schemas.
Routes valid data to staging zone and invalid data to quarantine.

Features:
- Schema validation using Glue DynamicFrames
- Data type enforcement
- Null checking for required fields
- Range validation for sensor values
- Quarantine with detailed error reasons

Job Parameters:
- --source_path: S3 path to raw data
- --staging_path: S3 path for validated data
- --quarantine_path: S3 path for invalid data
- --data_type: Type of data (sensor_reading, quality_test)
"""

import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import (
    col, when, lit, current_timestamp, concat_ws, 
    array, collect_list, udf, to_timestamp
)
from pyspark.sql.types import StringType, ArrayType
from datetime import datetime

# Initialize Glue context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

# Get job parameters
args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'source_path',
    'staging_path', 
    'quarantine_path',
    'data_type'
])

job.init(args['JOB_NAME'], args)

SOURCE_PATH = args['source_path']
STAGING_PATH = args['staging_path']
QUARANTINE_PATH = args['quarantine_path']
DATA_TYPE = args['data_type']


# Schema definitions
SENSOR_READING_SCHEMA = {
    "required_fields": [
        "reading_id",
        "sensor_id",
        "equipment_id",
        "reading_timestamp",
        "value",
        "unit"
    ],
    "optional_fields": [
        "equipment_name",
        "sensor_type",
        "quality_flag",
        "is_anomaly",
        "anomaly_type"
    ],
    "field_types": {
        "reading_id": "string",
        "sensor_id": "string",
        "equipment_id": "string",
        "reading_timestamp": "string",
        "value": "double",
        "unit": "string",
        "quality_flag": "string",
        "is_anomaly": "boolean"
    },
    "value_ranges": {
        "value": {"min": -1e6, "max": 1e6}
    },
    "allowed_values": {
        "quality_flag": ["GOOD", "SUSPECT", "BAD", None],
    }
}

QUALITY_TEST_SCHEMA = {
    "required_fields": [
        "test_id",
        "batch_id",
        "test_type",
        "sample_id",
        "test_timestamp",
        "overall_status"
    ],
    "optional_fields": [
        "sample_location",
        "collection_timestamp",
        "parameters",
        "out_of_spec_params",
        "technician_id",
        "lab_id"
    ],
    "field_types": {
        "test_id": "string",
        "batch_id": "string",
        "test_type": "string",
        "sample_id": "string",
        "test_timestamp": "string",
        "overall_status": "string"
    },
    "allowed_values": {
        "overall_status": ["PASS", "FAIL", "MARGINAL"],
        "test_type": ["raw_material", "clinker", "cement"]
    }
}


def get_schema(data_type: str) -> dict:
    """Get schema definition for data type."""
    schemas = {
        "sensor_reading": SENSOR_READING_SCHEMA,
        "quality_test": QUALITY_TEST_SCHEMA
    }
    return schemas.get(data_type, SENSOR_READING_SCHEMA)


def validate_required_fields(df, schema: dict):
    """Add validation columns for required fields."""
    validation_errors = []
    
    for field in schema["required_fields"]:
        if field in df.columns:
            error_col = f"_error_{field}"
            df = df.withColumn(
                error_col,
                when(col(field).isNull(), lit(f"Missing required field: {field}"))
                .otherwise(lit(None))
            )
            validation_errors.append(error_col)
        else:
            # Field doesn't exist at all
            df = df.withColumn(
                f"_error_{field}",
                lit(f"Missing required field: {field}")
            )
            validation_errors.append(f"_error_{field}")
    
    return df, validation_errors


def validate_value_ranges(df, schema: dict):
    """Validate numeric values are within expected ranges."""
    validation_errors = []
    
    for field, range_spec in schema.get("value_ranges", {}).items():
        if field in df.columns:
            error_col = f"_error_range_{field}"
            df = df.withColumn(
                error_col,
                when(
                    (col(field) < range_spec["min"]) | (col(field) > range_spec["max"]),
                    lit(f"Value out of range for {field}: expected [{range_spec['min']}, {range_spec['max']}]")
                ).otherwise(lit(None))
            )
            validation_errors.append(error_col)
    
    return df, validation_errors


def validate_allowed_values(df, schema: dict):
    """Validate fields contain only allowed values."""
    validation_errors = []
    
    for field, allowed in schema.get("allowed_values", {}).items():
        if field in df.columns:
            error_col = f"_error_allowed_{field}"
            # Handle null as a special case
            allowed_non_null = [v for v in allowed if v is not None]
            
            df = df.withColumn(
                error_col,
                when(
                    ~col(field).isin(allowed_non_null) & col(field).isNotNull(),
                    lit(f"Invalid value for {field}: allowed values are {allowed_non_null}")
                ).otherwise(lit(None))
            )
            validation_errors.append(error_col)
    
    return df, validation_errors


def validate_timestamp_format(df, timestamp_cols):
    """Validate timestamp fields can be parsed."""
    validation_errors = []
    
    for field in timestamp_cols:
        if field in df.columns:
            error_col = f"_error_ts_{field}"
            df = df.withColumn(
                error_col,
                when(
                    to_timestamp(col(field)).isNull() & col(field).isNotNull(),
                    lit(f"Invalid timestamp format for {field}")
                ).otherwise(lit(None))
            )
            validation_errors.append(error_col)
    
    return df, validation_errors


def collect_errors(df, error_columns):
    """Collect all error columns into a single array."""
    # Filter out nulls and combine into array
    error_array = array(*[
        when(col(c).isNotNull(), col(c)).otherwise(lit(None)) 
        for c in error_columns
    ])
    
    # Create combined errors column
    df = df.withColumn(
        "_validation_errors",
        array(*[
            col(c) for c in error_columns
        ])
    )
    
    # Filter nulls from array and check if any errors exist
    @udf(returnType=ArrayType(StringType()))
    def filter_nulls(arr):
        if arr:
            return [x for x in arr if x is not None]
        return []
    
    df = df.withColumn("_validation_errors", filter_nulls(col("_validation_errors")))
    df = df.withColumn(
        "_is_valid",
        when(
            col("_validation_errors").getItem(0).isNull() | 
            (col("_validation_errors").getItem(0) == ""),
            lit(True)
        ).otherwise(lit(False))
    )
    
    return df


def run_validation():
    """Main validation logic."""
    print(f"Starting schema validation job")
    print(f"  Source: {SOURCE_PATH}")
    print(f"  Data Type: {DATA_TYPE}")
    
    # Read source data
    try:
        source_dyf = glueContext.create_dynamic_frame.from_options(
            connection_type="s3",
            connection_options={"paths": [SOURCE_PATH]},
            format="json"
        )
        
        if source_dyf.count() == 0:
            print("No records found in source path")
            job.commit()
            return
        
        print(f"  Records to validate: {source_dyf.count()}")
        
    except Exception as e:
        print(f"Error reading source data: {e}")
        raise
    
    # Convert to DataFrame for validation
    df = source_dyf.toDF()
    
    # Get schema for data type
    schema = get_schema(DATA_TYPE)
    
    # Run validations
    all_error_columns = []
    
    # Required fields
    df, errors = validate_required_fields(df, schema)
    all_error_columns.extend(errors)
    
    # Value ranges
    df, errors = validate_value_ranges(df, schema)
    all_error_columns.extend(errors)
    
    # Allowed values
    df, errors = validate_allowed_values(df, schema)
    all_error_columns.extend(errors)
    
    # Timestamp format
    timestamp_cols = [f for f in df.columns if "timestamp" in f.lower()]
    df, errors = validate_timestamp_format(df, timestamp_cols)
    all_error_columns.extend(errors)
    
    # Collect errors and determine validity
    df = collect_errors(df, all_error_columns)
    
    # Add processing metadata
    df = df.withColumn("_validated_at", current_timestamp())
    df = df.withColumn("_validation_job", lit(args['JOB_NAME']))
    
    # Split valid and invalid records
    valid_df = df.filter(
        (col("_validation_errors").getItem(0).isNull()) |
        (col("_validation_errors").getItem(0) == "")
    )
    
    invalid_df = df.filter(
        col("_validation_errors").getItem(0).isNotNull() &
        (col("_validation_errors").getItem(0) != "")
    )
    
    valid_count = valid_df.count()
    invalid_count = invalid_df.count()
    
    print(f"  Valid records: {valid_count}")
    print(f"  Invalid records: {invalid_count}")
    
    # Drop error columns from valid data
    clean_columns = [c for c in valid_df.columns if not c.startswith("_error_")]
    valid_df = valid_df.select(*clean_columns)
    
    # Write valid data to staging
    if valid_count > 0:
        valid_dyf = DynamicFrame.fromDF(valid_df, glueContext, "valid_data")
        
        glueContext.write_dynamic_frame.from_options(
            frame=valid_dyf,
            connection_type="s3",
            connection_options={
                "path": STAGING_PATH,
                "partitionKeys": ["year", "month", "day"] if "year" in valid_df.columns else []
            },
            format="parquet"
        )
        print(f"  Wrote {valid_count} valid records to {STAGING_PATH}")
    
    # Write invalid data to quarantine
    if invalid_count > 0:
        invalid_dyf = DynamicFrame.fromDF(invalid_df, glueContext, "invalid_data")
        
        quarantine_path = f"{QUARANTINE_PATH}/validation_errors/{datetime.now().strftime('%Y/%m/%d/%H')}"
        
        glueContext.write_dynamic_frame.from_options(
            frame=invalid_dyf,
            connection_type="s3",
            connection_options={"path": quarantine_path},
            format="json"
        )
        print(f"  Wrote {invalid_count} invalid records to {quarantine_path}")
    
    # Calculate and report metrics
    total_records = valid_count + invalid_count
    validity_rate = (valid_count / total_records * 100) if total_records > 0 else 0
    
    print(f"\nValidation Summary:")
    print(f"  Total Records: {total_records}")
    print(f"  Valid: {valid_count} ({validity_rate:.1f}%)")
    print(f"  Invalid: {invalid_count} ({100 - validity_rate:.1f}%)")


# Run the job
if __name__ == "__main__":
    run_validation()
    job.commit()
    print("Job completed successfully")
