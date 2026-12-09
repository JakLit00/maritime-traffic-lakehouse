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

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


MAX_GAP_SECONDS = 1800
MAX_SPEED_KNOTS = 50.0
EARTH_RADIUS_M = 6371008.8
METERS_PER_NAUTICAL_MILE = 1852

POSITION_COLUMNS = [
    "processing_date",
    "mmsi",
    "event_timestamp",
    "latitude",
    "longitude",
    "sog",
    "batch_id",
    "source_file",
    "silver_loaded_at_utc",
]


def build_movements(
    current: DataFrame,
    previous: DataFrame,
) -> DataFrame:
    current = current.select(*POSITION_COLUMNS)

    previous_anchors = (
        previous.select(*POSITION_COLUMNS)
        .groupBy("mmsi")
        .agg(
            F.max_by(
                F.struct(
                    *[
                        name
                        for name in POSITION_COLUMNS
                        if name != "mmsi"
                    ]
                ),
                F.col("event_timestamp"),
            ).alias("anchor")
        )
        .select("mmsi", "anchor.*")
        .select(*POSITION_COLUMNS)
        .withColumn("_is_anchor", F.lit(True))
    )

    combined = (
        current.withColumn("_is_anchor", F.lit(False))
        .unionByName(previous_anchors)
    )

    trajectory_window = Window.partitionBy("mmsi").orderBy(
        "event_timestamp"
    )

    movements = (
        combined
        .withColumn(
            "_previous",
            F.lag(
                F.struct(
                    "event_timestamp",
                    "latitude",
                    "longitude",
                    "sog",
                    "batch_id",
                    "silver_loaded_at_utc",
                )
            ).over(trajectory_window),
        )
        # Remove reference rows only after computing the window.
        .filter(~F.col("_is_anchor"))
        .select(
            *POSITION_COLUMNS,
            F.col("_previous.event_timestamp").alias(
                "previous_timestamp"
            ),
            F.col("_previous.latitude").alias("previous_latitude"),
            F.col("_previous.longitude").alias("previous_longitude"),
            F.col("_previous.sog").alias("previous_sog"),
            F.col("_previous.batch_id").alias("previous_batch_id"),
            F.col("_previous.silver_loaded_at_utc").alias(
                "previous_silver_loaded_at_utc"
            ),
        )
        .withColumnRenamed(
            "silver_loaded_at_utc",
            "source_silver_loaded_at_utc",
        )
        .withColumn(
            "elapsed_seconds",
            (
                F.unix_micros("event_timestamp")
                - F.unix_micros("previous_timestamp")
            ) / 1_000_000,
        )
        .withColumn(
            "is_cross_day",
            F.coalesce(
                F.to_date("previous_timestamp")
                != F.col("processing_date"),
                F.lit(False),
            ),
        )
    )

    latitude = F.radians("latitude")
    previous_latitude = F.radians("previous_latitude")

    delta_latitude = latitude - previous_latitude

    delta_longitude = F.radians(
        F.col("longitude") - F.col("previous_longitude")
    )

    haversine = (
        F.pow(F.sin(delta_latitude / 2), 2)
        + F.cos(previous_latitude)
        * F.cos(latitude)
        * F.pow(F.sin(delta_longitude / 2), 2)
    )

    haversine = F.least(
        F.lit(1.0),
        F.greatest(F.lit(0.0), haversine),
    )

    movements = (
        movements
        .withColumn(
            "distance_m",
            F.when(
                F.col("previous_timestamp").isNotNull(),
                2 * EARTH_RADIUS_M
                * F.asin(F.sqrt(haversine)),
            ),
        )
        .withColumn(
            "calculated_speed_knots",
            F.when(
                F.col("elapsed_seconds") > 0,
                F.col("distance_m")
                / F.col("elapsed_seconds")
                * 3600 / METERS_PER_NAUTICAL_MILE,
            ),
        )
        .withColumn(
            "segment_status",
            F.when(
                F.col("previous_timestamp").isNull(),
                "NO_PREVIOUS_POSITION",
            )
            .when(
                F.col("elapsed_seconds") <= 0,
                "INVALID_INTERVAL",
            )
            .when(
                F.col("elapsed_seconds") > MAX_GAP_SECONDS,
                "TIME_GAP",
            )
            .when(
                F.col("calculated_speed_knots") > MAX_SPEED_KNOTS,
                "EXCESSIVE_SPEED",
            )
            .otherwise("VALID"),
        )
        .withColumn(
            "valid_distance_m",
            F.when(
                F.col("segment_status") == "VALID",
                F.col("distance_m"),
            ),
        )
        .withColumn(
            "valid_distance_nm",
            F.col("valid_distance_m")
            / METERS_PER_NAUTICAL_MILE,
        )
        .withColumn(
            "valid_elapsed_seconds",
            F.when(
                F.col("segment_status") == "VALID",
                F.col("elapsed_seconds"),
            ),
        )
    )

    return movements


def summarize_movements(frame: DataFrame):
    status = F.col("segment_status")
    valid = status == "VALID"

    return frame.agg(
        F.count("*").alias("observation_count"),
        F.count_distinct(
            "mmsi", "event_timestamp"
        ).alias("unique_event_keys"),
        F.count_if(
            status == "NO_PREVIOUS_POSITION"
        ).alias("no_previous_position"),
        F.count_if(
            status == "INVALID_INTERVAL"
        ).alias("invalid_intervals"),
        F.count_if(
            status == "TIME_GAP"
        ).alias("time_gaps"),
        F.count_if(
            status == "EXCESSIVE_SPEED"
        ).alias("excessive_speed_segments"),
        F.count_if(valid).alias("valid_segments"),
        F.count_if(
            valid & (F.col("valid_distance_m") == 0)
        ).alias("zero_distance_segments"),
        F.count_if("is_cross_day").alias("cross_day_segments"),
        F.count_if(
            valid & F.col("is_cross_day")
        ).alias("valid_cross_day_segments"),
        F.count_if(
            valid
            & (
                F.col("valid_distance_m").isNull()
                | F.col("valid_elapsed_seconds").isNull()
                | F.col("calculated_speed_knots").isNull()
            )
        ).alias("invalid_valid_segments"),
        F.count_distinct("batch_id").alias("batch_count"),
        F.min("batch_id").alias("batch_id"),
        F.count_if(
            F.col("batch_id").isNull()
        ).alias("missing_batch_id"),
        F.coalesce(
            F.sum("valid_distance_nm"), F.lit(0.0)
        ).alias("valid_distance_nm"),
        F.coalesce(
            F.sum("valid_elapsed_seconds"), F.lit(0.0)
        ).alias("valid_elapsed_seconds"),
    ).first()

# CELL ********************

import json
from datetime import date, datetime, timedelta, timezone
from math import isclose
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

previous_date = parsed_date - timedelta(days=1)

target_table = "silver.vessel_movements"
date_filter = F.col("processing_date") == F.lit(parsed_date)
predicate = f"processing_date = DATE '{processing_date}'"

source = spark.table("silver.ais_positions")

quality_rows = (
    spark.table("silver.ais_position_quality")
    .filter(
        F.col("processing_date").isin(
            parsed_date, previous_date
        )
    )
    .select("processing_date", "accepted_rows", "batch_id")
    .collect()
)

quality = {row.processing_date: row for row in quality_rows}

if len(quality) != len(quality_rows):
    raise RuntimeError("Duplicate daily quality records")

if parsed_date not in quality:
    raise RuntimeError("Missing current day quality record")

for row in quality_rows:
    if row.accepted_rows <= 0 or not row.batch_id:
        raise RuntimeError("Invalid source quality record")

current = source.filter(date_filter)

previous = source.filter(
    F.col("processing_date") == F.lit(previous_date)
)

previous_metrics = previous.agg(
    F.count("*").alias("row_count"),
    F.count_distinct("batch_id").alias("batch_count"),
    F.min("batch_id").alias("batch_id"),
    F.count_if(
        F.col("batch_id").isNull()
    ).alias("missing_batch_id"),
).first()

if previous_date in quality:
    previous_quality = quality[previous_date]

    if (
        previous_metrics.row_count != previous_quality.accepted_rows
        or previous_metrics.batch_count != 1
        or previous_metrics.batch_id != previous_quality.batch_id
        or previous_metrics.missing_batch_id != 0
    ):
        raise RuntimeError("Previous day reconciliation failed")

elif previous_metrics.row_count != 0:
    raise RuntimeError("Previous day has no quality record")

output = (
    build_movements(current, previous)
    .withColumn(
        "silver_loaded_at_utc",
        F.lit(datetime.now(timezone.utc)),
    )
    .persist(StorageLevel.MEMORY_AND_DISK)
)


def validate_metrics(metrics):
    classified_rows = (
        metrics.no_previous_position
        + metrics.invalid_intervals
        + metrics.time_gaps
        + metrics.excessive_speed_segments
        + metrics.valid_segments
    )

    if (
        metrics.observation_count != quality[parsed_date].accepted_rows
        or metrics.unique_event_keys != metrics.observation_count
        or classified_rows != metrics.observation_count
        or metrics.invalid_valid_segments != 0
        or metrics.invalid_intervals != 0
        or metrics.batch_count != 1
        or metrics.batch_id != quality[parsed_date].batch_id
        or metrics.missing_batch_id != 0
    ):
        raise RuntimeError("Movement reconciliation failed")


try:
    metrics = summarize_movements(output)
    validate_metrics(metrics)

    if spark.catalog.tableExists(target_table):
        if spark.table(target_table).dtypes != output.dtypes:
            raise RuntimeError("Silver movements schema mismatch")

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

    target_metrics = summarize_movements(target)
    validate_metrics(target_metrics)

    float_metrics = {
        "valid_distance_nm",
        "valid_elapsed_seconds",
    }

    for name in metrics.asDict():
        if name in float_metrics:
            equal = isclose(
                metrics[name],
                target_metrics[name],
                rel_tol=1e-9,
                abs_tol=1e-6,
            )
        else:
            equal = metrics[name] == target_metrics[name]

        if not equal:
            raise RuntimeError(
                f"Target reconciliation failed: {name}"
            )

    result = {
        "status": "LOADED",
        "target_table": target_table,
        "processing_date": processing_date,
        "previous_date_available": previous_date in quality,
        "previous_batch_id": previous_metrics.batch_id,
        **metrics.asDict(),
        "max_gap_seconds": MAX_GAP_SECONDS,
        "max_speed_knots": MAX_SPEED_KNOTS,
        "write_mode": write_mode,
        "duration_seconds": round(
            perf_counter() - started_at, 2
        ),
    }

finally:
    output.unpersist()

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))
