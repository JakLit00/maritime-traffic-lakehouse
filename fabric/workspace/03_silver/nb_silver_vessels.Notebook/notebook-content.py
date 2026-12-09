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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_vessels(source: DataFrame) -> DataFrame:
    static_attributes = [
        "vessel_name",
        "imo",
        "call_sign",
        "vessel_type",
        "length",
        "width",
    ]

    dynamic_attributes = [
        "draft",
        "cargo",
        "transceiver",
    ]

    attributes = static_attributes + dynamic_attributes

    completeness = sum(
        (
            F.col(name).isNotNull().cast("int")
            for name in static_attributes
        ),
        F.lit(0),
    )

    representative = F.struct(
        *attributes,
        F.col("event_timestamp").alias(
            "representative_seen_utc"
        ),
        "source_file",
        F.col("silver_loaded_at_utc").alias(
            "source_silver_loaded_at_utc"
        ),
    )

    # Prefer complete identity attributes while retaining
    # a single observed set of vessel properties.
    priority = F.struct(
        completeness.alias("completeness"),
        F.col("event_timestamp"),
    )

    grouped = source.groupBy(
        "processing_date", "mmsi"
    ).agg(
        F.count("*").alias("observation_count"),
        F.min("event_timestamp").alias("first_seen_utc"),
        F.max("event_timestamp").alias("last_seen_utc"),
        F.max_by(
            representative, priority
        ).alias("representative"),
        F.max(completeness).alias("attribute_completeness"),
        *[
            F.coalesce(
                F.min(name) != F.max(name),
                F.lit(False),
            ).alias(f"has_{name}_variation")
            for name in attributes
        ],
        F.min("batch_id").alias("batch_id"),
        F.count_distinct("batch_id").alias("_batch_count"),
        F.count_if(
            F.col("batch_id").isNull()
        ).alias("_missing_batch_rows"),
    )

    static_conflict = F.lit(False)

    for name in static_attributes:
        static_conflict = (
            static_conflict
            | F.col(f"has_{name}_variation")
        )

    return (
        grouped
        .select(
            "processing_date",
            "mmsi",
            "representative.*",
            "observation_count",
            "first_seen_utc",
            "last_seen_utc",
            "attribute_completeness",
            *[
                f"has_{name}_variation"
                for name in attributes
            ],
            "batch_id",
            "_batch_count",
            "_missing_batch_rows",
        )
        .withColumn(
            "has_static_attribute_conflict",
            static_conflict,
        )
    )

# CELL ********************

import json
from datetime import date, datetime, timezone
from time import perf_counter

import notebookutils
from pyspark import StorageLevel
from pyspark.sql import SparkSession


spark = SparkSession.getActiveSession()

if spark is None:
    raise RuntimeError("No active Spark session")

context = notebookutils.runtime.context

if (
    context["currentWorkspaceName"] != "maritime-traffic-dev"
    or context["defaultLakehouseName"] != "maritime_lakehouse"
    or context["defaultLakehouseWorkspaceId"]
    != context["currentWorkspaceId"]
):
    raise RuntimeError("Unexpected Fabric context")

parsed_date = date.fromisoformat(processing_date)

if parsed_date.year != 2024 or parsed_date.isoformat() != processing_date:
    raise ValueError("Expected YYYY-MM-DD processing date in 2024")

if spark.conf.get("spark.sql.session.timeZone") != "UTC":
    raise RuntimeError("Spark session timezone must be UTC")

started_at = perf_counter()

target_table = "silver.vessels"
date_filter = F.col("processing_date") == F.lit(parsed_date)
predicate = f"processing_date = DATE '{processing_date}'"

quality_rows = (
    spark.table("silver.ais_position_quality")
    .filter(date_filter)
    .select("accepted_rows", "batch_id")
    .collect()
)

if len(quality_rows) != 1:
    raise RuntimeError("Expected one Silver AIS quality record")

source_quality = quality_rows[0]

if (
    source_quality.accepted_rows <= 0
    or not source_quality.batch_id
):
    raise RuntimeError("Invalid source quality record")

source = spark.table("silver.ais_positions").filter(date_filter)

vessels = build_vessels(source).persist(
    StorageLevel.MEMORY_AND_DISK
)


def summarize_vessels(frame: DataFrame):
    return frame.agg(
        F.count("*").alias("vessel_count"),
        F.count_distinct("mmsi").alias("unique_mmsi"),
        F.sum("observation_count").alias("observation_count"),
        F.min("observation_count").alias("min_observations"),
        F.max("observation_count").alias("max_observations"),
        F.count_if(
            F.col("vessel_name").isNull()
        ).alias("missing_vessel_name"),
        F.count_if(
            F.col("imo").isNull()
        ).alias("missing_imo"),
        F.count_if(
            F.col("has_static_attribute_conflict")
        ).alias("static_attribute_conflicts"),
        F.count_if(
            F.col("has_draft_variation")
        ).alias("draft_variations"),
        F.count_if(
            F.col("has_cargo_variation")
        ).alias("cargo_variations"),
        F.count_if(
            F.col("has_transceiver_variation")
        ).alias("transceiver_variations"),
        F.count_distinct("batch_id").alias("batch_count"),
        F.min("batch_id").alias("batch_id"),
        F.count_if(
            F.col("batch_id").isNull()
        ).alias("missing_batch_id"),
    ).first()


try:
    invalid_batches = vessels.filter(
        (F.col("_batch_count") != 1)
        | (F.col("_missing_batch_rows") != 0)
    ).count()

    if invalid_batches:
        raise RuntimeError("Inconsistent source batches")

    output = (
        vessels
        .drop("_batch_count", "_missing_batch_rows")
        .withColumn(
            "silver_loaded_at_utc",
            F.lit(datetime.now(timezone.utc)),
        )
    )

    metrics = summarize_vessels(output)

    if (
        metrics.vessel_count == 0
        or metrics.unique_mmsi != metrics.vessel_count
        or metrics.observation_count
        != source_quality.accepted_rows
        or metrics.batch_count != 1
        or metrics.batch_id != source_quality.batch_id
        or metrics.missing_batch_id != 0
    ):
        raise RuntimeError("Vessel reconciliation failed")

    if spark.catalog.tableExists(target_table):
        if spark.table(target_table).dtypes != output.dtypes:
            raise RuntimeError("Silver vessels schema mismatch")

        (
            output.write
            .format("delta")
            .mode("overwrite")
            .option("replaceWhere", predicate)
            .saveAsTable(target_table)
        )

        write_mode = "REPLACE_DAY"

    else:
        (
            output.write
            .format("delta")
            .mode("errorifexists")
            .saveAsTable(target_table)
        )

        write_mode = "CREATE_TABLE"

    target = spark.table(target_table).filter(date_filter)

    if target.dtypes != output.dtypes:
        raise RuntimeError("Target schema validation failed")

    if summarize_vessels(target) != metrics:
        raise RuntimeError("Target vessel reconciliation failed")

    result = {
        "status": "LOADED",
        "target_table": target_table,
        "processing_date": processing_date,
        **metrics.asDict(),
        "write_mode": write_mode,
        "duration_seconds": round(
            perf_counter() - started_at, 2
        ),
    }

finally:
    vessels.unpersist()

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))
