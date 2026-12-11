# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "1e5f49e5-6dc5-4e7e-850e-f38de8204faa",
# META       "default_lakehouse_name": "maritime_lakehouse",
# META       "default_lakehouse_workspace_id": "aaf34403-f8a2-492f-8cce-3c9811c8cb23",
# META       "known_lakehouses": [
# META         {
# META           "id": "1e5f49e5-6dc5-4e7e-850e-f38de8204faa"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "9f78aa10-4916-b44f-4155-d408e84faffc",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

processing_date = "2024-07-15"
force_reload = False

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

from datetime import date
from time import perf_counter

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

parsed_date = date.fromisoformat(processing_date)

if parsed_date.year != 2024 or parsed_date.isoformat() != processing_date:
    raise ValueError("Expected a date in 2024 using YYYY-MM-DD format")

landing_dir = (
    f"Files/landing/ais/year={parsed_date:%Y}/"
    f"month={parsed_date:%m}/day={parsed_date:%d}"
)

file_name = f"ais-{processing_date}.csv.zst"
source_file = f"{landing_dir}/{file_name}"
manifest_path = f"{landing_dir}/manifest.json"

target_table = "bronze.ais_raw"

# Prevent processing against an incorrectly attached lakehouse.
context = notebookutils.runtime.context

if (
    context["defaultLakehouseName"] != "maritime_lakehouse"
    or context["defaultLakehouseWorkspaceId"] != context["currentWorkspaceId"]
):
    raise RuntimeError("Unexpected default lakehouse context")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

ais_columns = [
    "mmsi",
    "base_date_time",
    "longitude",
    "latitude",
    "sog",
    "cog",
    "heading",
    "vessel_name",
    "imo",
    "call_sign",
    "vessel_type",
    "status",
    "length",
    "width",
    "draft",
    "cargo",
    "transceiver",
]

# Preserve source values before type conversion and validation in Silver.
ais_schema = StructType([
    StructField(column, StringType(), True)
    for column in ais_columns
])

print(f"Source columns: {len(ais_schema.fields)}")
print(f"Source file: {source_file}")
print(f"Manifest: {manifest_path}")
print(f"Target table: {target_table}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import hashlib

fs = notebookutils.fs

if not fs.exists(manifest_path):
    raise FileNotFoundError(manifest_path)

manifest = json.loads(fs.head(manifest_path))

if manifest["processing_date"] != processing_date:
    raise RuntimeError("Manifest processing date mismatch")

if manifest["file_name"] != file_name:
    raise RuntimeError("Manifest file name mismatch")

source_md5 = manifest["content_md5"]
source_etag = manifest["source_etag"]

if not source_md5 or not source_etag:
    raise RuntimeError("Required source metadata is missing")

source_files = [
    item
    for item in fs.ls(landing_dir)
    if item.name == file_name and item.isFile
]

if len(source_files) != 1:
    raise RuntimeError("Expected exactly one AIS source file")

if source_files[0].size != manifest["size_bytes"]:
    raise RuntimeError("Landing file size mismatch")

# Keep the batch identifier stable across reprocessing attempts.
batch_id = hashlib.sha256(
    f"{processing_date}:{source_md5}".encode("utf-8")
).hexdigest()

print(f"Processing date: {processing_date}")
print(f"Source MD5: {source_md5}")
print(f"Source ETag: {source_etag}")
print(f"Batch ID: {batch_id}")
print("Manifest validation: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

started_at = perf_counter()

raw_df = (
    spark.read
    .schema(ais_schema)
    .option("header", True)
    .option("enforceSchema", False)
    .option("mode", "FAILFAST")
    .csv(source_file)
)

print(f"Source columns: {len(raw_df.columns)}")
print(f"Input partitions: {raw_df.rdd.getNumPartitions()}")
print(f"Initialization duration: {perf_counter() - started_at:.2f} s")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bronze_df = (
    raw_df
    .withColumn("processing_date", F.lit(processing_date).cast("date"))
    .withColumn("source_file", F.lit(source_file))
    .withColumn("source_content_md5", F.lit(source_md5))
    .withColumn("source_etag", F.lit(source_etag))
    .withColumn("batch_id", F.lit(batch_id))
    .withColumn("bronze_loaded_at_utc", F.current_timestamp())
)

if len(bronze_df.columns) != 23:
    raise RuntimeError("Unexpected Bronze AIS schema")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

source_row_count = raw_df.count()

if source_row_count == 0:
    raise RuntimeError("Cannot write an empty AIS batch")


def summarize_bronze(frame):
    daily = frame.filter(
        F.col("processing_date") == F.lit(parsed_date)
    )

    invalid_lineage = (
        ~F.col("batch_id").eqNullSafe(F.lit(batch_id))
        | ~F.col("source_file").eqNullSafe(F.lit(source_file))
        | ~F.col("source_content_md5").eqNullSafe(F.lit(source_md5))
        | ~F.col("source_etag").eqNullSafe(F.lit(source_etag))
        | F.col("bronze_loaded_at_utc").isNull()
    )

    return daily.agg(
        F.count("*").alias("row_count"),
        F.count_if(invalid_lineage).alias("invalid_lineage"),
        F.count_distinct("bronze_loaded_at_utc").alias("load_count"),
    ).first()


def is_valid_batch(summary, expected_rows):
    return (
        summary.row_count == expected_rows
        and summary.invalid_lineage == 0
        and summary.load_count == 1
    )


table_exists = spark.catalog.tableExists(target_table)
reuse_batch = False
existing_summary = None

if table_exists:
    target_df = spark.table(target_table)

    if target_df.dtypes != bronze_df.dtypes:
        raise RuntimeError("Target table schema mismatch")

    existing_summary = summarize_bronze(target_df)

    if existing_summary.row_count > 0 and not force_reload:
        if not is_valid_batch(existing_summary, source_row_count):
            raise RuntimeError(
                "Existing Bronze batch validation failed"
            )

        reuse_batch = True

started_at = perf_counter()

if reuse_batch:
    write_mode = "REUSE_BATCH"
    write_duration = 0.0
    summary = existing_summary

else:
    if table_exists:
        (
            bronze_df.write
            .format("delta")
            .mode("overwrite")
            .option(
                "replaceWhere",
                f"processing_date = '{processing_date}'",
            )
            .saveAsTable(target_table)
        )

        write_mode = "REPLACE_DAY"

    else:
        (
            bronze_df.write
            .format("delta")
            .mode("errorifexists")
            .saveAsTable(target_table)
        )

        write_mode = "CREATE_TABLE"

    write_duration = perf_counter() - started_at
    target_df = spark.table(target_table)

    if target_df.dtypes != bronze_df.dtypes:
        raise RuntimeError("Target table schema mismatch")

    summary = summarize_bronze(target_df)

if not is_valid_batch(summary, source_row_count):
    raise RuntimeError("Bronze table validation failed")

row_count = summary.row_count

print(f"Target table: {target_table}")
print(f"Processing date: {processing_date}")
print(f"Source rows: {source_row_count:,}")
print(f"Target rows: {row_count:,}")
print(f"Write mode: {write_mode}")
print(f"Write duration: {write_duration:.2f} s")
print("Bronze table validation: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

result = {
    "status": "LOADED",
    "target_table": target_table,
    "processing_date": processing_date,
    "batch_id": batch_id,
    "row_count": row_count,
    "write_mode": write_mode,
    "write_duration_seconds": round(write_duration, 2),
}

print(json.dumps(result, indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
