"""
Glue Batch ETL: JSONL → S3 Tables (Iceberg)
Reads JSONL files from S3 raw bucket, routes by device_type to Iceberg tables.
Uses Job Bookmark to track processed files.

Requires Glue 5.0+ with S3 Tables catalog configured via --conf job parameters.
"""
import sys
from pyspark.context import SparkContext
from pyspark.sql.functions import col, to_json, struct
from pyspark.sql.types import StringType
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "S3_RAW_PATH",
    "ICEBERG_DATABASE",
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

S3_RAW_PATH = args["S3_RAW_PATH"]
DATABASE = args["ICEBERG_DATABASE"]
CATALOG_NAME = "s3tables"

# device_type → Iceberg table name mapping
TABLE_MAP = {
    "wind_turbine": "turbine_telemetry",
    "energy_storage": "ess_telemetry",
    "grid_meter": "grid_telemetry",
}

# Read new JSONL files using DynamicFrame (supports Job Bookmark)
dynamic_frame = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    format="json",
    connection_options={
        "paths": [S3_RAW_PATH],
        "recurse": True,
    },
    transformation_ctx="raw_input",
)

df = dynamic_frame.toDF()

if df.count() == 0:
    print("No new data to process, exiting.")
    job.commit()
    sys.exit(0)

record_count = df.count()
print(f"Processing {record_count} records")
df.printSchema()

# Debug: check table schema
try:
    desc = spark.sql(f"DESCRIBE TABLE {CATALOG_NAME}.{DATABASE}.turbine_telemetry")
    print("=== turbine_telemetry schema ===")
    desc.show(truncate=False)
except Exception as e:
    print(f"DESCRIBE TABLE failed: {e}")
    print("Table might be empty (no schema). Will create with schema.")

# Ensure tables exist with proper schema via CREATE TABLE IF NOT EXISTS
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {catalog}.{db}.{table} (
    site_id STRING,
    device_id STRING,
    device_type STRING,
    timestamp STRING,
    location STRING,
    measurements STRING,
    status STRING,
    alarm_code STRING
) USING iceberg
"""

for table_name in TABLE_MAP.values():
    try:
        sql = CREATE_TABLE_SQL.format(catalog=CATALOG_NAME, db=DATABASE, table=table_name)
        print(f"Ensuring table: {CATALOG_NAME}.{DATABASE}.{table_name}")
        spark.sql(sql)
    except Exception as e:
        print(f"CREATE TABLE {table_name} note: {e}")

# Route by device_type and write to corresponding Iceberg table
for device_type, table_name in TABLE_MAP.items():
    filtered = df.filter(col("device_type") == device_type)
    count = filtered.count()
    if count == 0:
        continue

    # Convert struct fields to JSON strings for Iceberg STRING columns
    output = filtered.selectExpr(
        "site_id", "device_id", "device_type", "timestamp",
        "to_json(location) as location",
        "to_json(measurements) as measurements",
        "status",
        "CAST(alarm_code AS STRING) as alarm_code"
    )

    iceberg_table = f"{CATALOG_NAME}.{DATABASE}.{table_name}"
    print(f"Writing {count} records to {iceberg_table}")
    output.show(2, truncate=False)

    output.writeTo(iceberg_table).append()
    print(f"Successfully wrote {count} records to {iceberg_table}")

print("ETL complete")
job.commit()
