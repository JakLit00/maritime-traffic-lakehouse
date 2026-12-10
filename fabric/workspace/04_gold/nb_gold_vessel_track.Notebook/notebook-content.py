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


from pyspark.sql import Window
from pyspark.sql import functions as F


DAILY_KEYS = [
    "processing_date",
    "mmsi",
    "event_hour_utc",
]

SEGMENT_STATUSES = [
    "VALID",
    "NO_PREVIOUS_POSITION",
    "INVALID_INTERVAL",
    "TIME_GAP",
    "EXCESSIVE_SPEED",
]

TARGET_COLUMNS = [
    "date_key",
    "processing_date",
    "mmsi",
    "track_id",
    "track_start_utc",
    "point_order",
    "event_hour_utc",
    "event_timestamp",
    "latitude",
    "longitude",
    "sog",
    "batch_id",
]


def build_vessel_track(movements, batch_id):
    trajectory = Window.partitionBy(
        "processing_date", "mmsi"
    ).orderBy("event_timestamp")

    running = trajectory.rowsBetween(
        Window.unboundedPreceding,
        Window.currentRow,
    )

    ordered = (
        movements.withColumn(
            "_previous_event",
            F.lag("event_timestamp").over(trajectory),
        )
        .withColumn(
            "_previous_longitude",
            F.lag("longitude").over(trajectory),
        )
    )

    invalid_source = (
        F.col("processing_date").isNull()
        | F.col("mmsi").isNull()
        | F.col("event_timestamp").isNull()
        | ~F.col("processing_date").eqNullSafe(
            F.to_date("event_timestamp")
        )
        | F.col("latitude").isNull()
        | F.col("longitude").isNull()
        | ~F.col("latitude").between(-90.0, 90.0)
        | ~F.col("longitude").between(-180.0, 180.0)
        | F.isnan("latitude")
        | F.isnan("longitude")
        | F.col("segment_status").isNull()
        | ~F.col("segment_status").isin(SEGMENT_STATUSES)
        | ~F.col("batch_id").eqNullSafe(F.lit(batch_id))
        | F.col("source_silver_loaded_at_utc").isNull()
        | (
            F.col("sog").isNotNull()
            & (
                F.isnan("sog")
                | (F.abs(F.col("sog")) == float("inf"))
                | (F.col("sog") < 0)
            )
        )
        | (
            F.col("_previous_event").isNotNull()
            & (
                (
                    F.col("event_timestamp")
                    <= F.col("_previous_event")
                )
                | ~F.col("previous_timestamp").eqNullSafe(
                    F.col("_previous_event")
                )
            )
        )
    )

    new_track = (
        F.col("_previous_event").isNull()
        | (F.col("segment_status") != "VALID")
        | (
            F.abs(
                F.col("longitude")
                - F.col("_previous_longitude")
            ) > 180.0
        )
    )

    segmented = (
        ordered.withColumn(
            "_invalid_source",
            F.coalesce(invalid_source, F.lit(True)),
        )
        .withColumn(
            "track_start_utc",
            F.max(
                F.when(
                    new_track,
                    F.col("event_timestamp"),
                )
            ).over(running),
        )
        .withColumn(
            "event_hour_utc",
            F.date_trunc("hour", "event_timestamp"),
        )
    )

    # Keep the latest actual AIS position in each occupied UTC hour.
    sampled = segmented.groupBy(*DAILY_KEYS).agg(
        F.max_by(
            F.struct(
                "event_timestamp",
                "latitude",
                "longitude",
                "sog",
                "track_start_utc",
            ),
            F.col("event_timestamp"),
        ).alias("point"),
        F.max("event_timestamp").alias("_latest_timestamp"),
        F.count("*").alias("source_observation_count"),
        F.count_if(
            F.col("segment_status") == "VALID"
        ).alias("source_valid_segments"),
        F.count_if(
            "_invalid_source"
        ).alias("source_invalid_rows"),
    )

    return (
        sampled.select(
            *DAILY_KEYS,
            "point.*",
            "_latest_timestamp",
            "source_observation_count",
            "source_valid_segments",
            "source_invalid_rows",
        )
        .withColumn(
            "date_key",
            F.date_format(
                "processing_date", "yyyyMMdd"
            ).cast("int"),
        )
        .withColumn(
            "track_id",
            F.concat_ws(
                "_",
                F.col("mmsi"),
                F.unix_micros("track_start_utc"),
            ),
        )
        .withColumn(
            "point_order",
            F.hour("event_hour_utc") + 1,
        )
        .withColumn("batch_id", F.lit(batch_id))
        .select(
            *TARGET_COLUMNS,
            "_latest_timestamp",
            "source_observation_count",
            "source_valid_segments",
            "source_invalid_rows",
        )
    )


def validate_vessel_track(frame, reference):
    invalid = (
        F.col("date_key").isNull()
        | F.col("processing_date").isNull()
        | F.col("mmsi").isNull()
        | F.col("track_id").isNull()
        | F.col("track_start_utc").isNull()
        | F.col("event_timestamp").isNull()
        | F.col("event_hour_utc").isNull()
        | F.col("point_order").isNull()
        | F.col("batch_id").isNull()
        | F.col("latitude").isNull()
        | F.col("longitude").isNull()
        | ~F.col("latitude").between(-90.0, 90.0)
        | ~F.col("longitude").between(-180.0, 180.0)
        | F.isnan("latitude")
        | F.isnan("longitude")
        | ~F.col("point_order").between(1, 24)
        | ~F.col("event_timestamp").eqNullSafe(
            F.col("_latest_timestamp")
        )
        | ~F.col("event_hour_utc").eqNullSafe(
            F.date_trunc("hour", "event_timestamp")
        )
        | ~F.col("processing_date").eqNullSafe(
            F.to_date("event_timestamp")
        )
        | ~F.col("processing_date").eqNullSafe(
            F.to_date("track_start_utc")
        )
        | (
            F.col("track_start_utc")
            > F.col("event_timestamp")
        )
        | (F.col("source_observation_count") <= 0)
        | (F.col("source_invalid_rows") != 0)
    )

    metrics = frame.agg(
        F.count("*").alias("rows"),
        F.count_distinct(*DAILY_KEYS).alias("unique_keys"),
        F.count_distinct(
            "track_id", "point_order"
        ).alias("unique_track_points"),
        F.count_distinct("mmsi").alias("unique_vessels"),
        F.count_distinct("track_id").alias("unique_tracks"),
        F.count_if(
            F.coalesce(invalid, F.lit(True))
        ).alias("invalid_rows"),
        F.sum("source_observation_count").alias(
            "source_observations"
        ),
        F.sum("source_valid_segments").alias(
            "source_valid_segments"
        ),
        F.sum("source_invalid_rows").alias(
            "source_invalid_rows"
        ),
    ).first()

    if (
        metrics.rows <= 0
        or metrics.rows != metrics.unique_keys
        or metrics.rows != metrics.unique_track_points
        or metrics.invalid_rows != 0
        or metrics.source_invalid_rows != 0
        or metrics.rows > metrics.unique_vessels * 24
        or metrics.rows > metrics.source_observations
    ):
        raise RuntimeError("Invalid vessel track fact")

    if (
        metrics.unique_vessels
        != reference["daily_unique_vessels"]
        or metrics.source_observations
        != reference["observation_count"]
        or metrics.source_valid_segments
        != reference["valid_segment_count"]
    ):
        raise RuntimeError(
            "Vessel track reconciliation failed"
        )

    result = metrics.asDict()

    result["reduction_percent"] = round(
        100 * (
            1 - metrics.rows / metrics.source_observations
        ),
        2,
    )

    return result


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


import json
from datetime import date
from time import perf_counter

import notebookutils
from pyspark import StorageLevel
from pyspark.sql import SparkSession


TARGET_TABLE = "gold.fact_vessel_track"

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
    raise RuntimeError("Expected UTC Spark session")

started_at = perf_counter()

day_filter = F.col("processing_date") == F.lit(parsed_date)

reference_rows = (
    spark.table("gold.fact_daily_traffic")
    .filter(day_filter)
    .collect()
)

if len(reference_rows) != 1:
    raise RuntimeError("Missing or invalid daily traffic reference")

reference = reference_rows[0].asDict()
batch_id = reference["batch_id"]

if not batch_id:
    raise RuntimeError("Invalid daily traffic lineage")

tracks = None
result = None

cleanup_warnings = []

try:
    movements = (
        spark.table("silver.vessel_movements")
        .filter(day_filter)
        .select(
            "processing_date",
            "mmsi",
            "event_timestamp",
            "latitude",
            "longitude",
            "sog",
            "previous_timestamp",
            "segment_status",
            "batch_id",
            "source_silver_loaded_at_utc",
        )
    )

    tracks = build_vessel_track(
        movements,
        batch_id,
    ).persist(StorageLevel.MEMORY_AND_DISK)

    metrics = validate_vessel_track(
        tracks,
        reference,
    )

    activity = tracks.select(*TARGET_COLUMNS)

    if activity.filter(
        ~F.col("processing_date").eqNullSafe(
            F.lit(parsed_date)
        )
    ).limit(1).count():
        raise RuntimeError("Unexpected vessel track date")

    if activity.select("mmsi").distinct().join(
        spark.table("gold.dim_vessel").select("mmsi"),
        "mmsi",
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Missing vessel dimension key")

    if activity.select("date_key").distinct().join(
        spark.table("gold.dim_date").select("date_key"),
        "date_key",
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Missing date dimension key")

    exists = spark.catalog.tableExists(TARGET_TABLE)

    if exists:
        if spark.table(TARGET_TABLE).dtypes != activity.dtypes:
            raise RuntimeError("Vessel track schema mismatch")

        if spark.conf.get(
            "spark.databricks.delta.replaceWhere.constraintCheck.enabled",
            "true",
        ).lower() != "true":
            raise RuntimeError(
                "replaceWhere constraint check disabled"
            )

        (
            activity.coalesce(4)
            .write.format("delta")
            .mode("overwrite")
            .option(
                "replaceWhere",
                f"processing_date = DATE '{processing_date}'",
            )
            .saveAsTable(TARGET_TABLE)
        )

    else:
        (
            activity.coalesce(4)
            .write.format("delta")
            .mode("errorifexists")
            .saveAsTable(TARGET_TABLE)
        )

    target = spark.table(TARGET_TABLE)

    if target.dtypes != activity.dtypes:
        raise RuntimeError("Target schema mismatch")

    target_day = target.filter(day_filter)

    if (
        target_day.exceptAll(activity).limit(1).count()
        or activity.exceptAll(target_day).limit(1).count()
    ):
        raise RuntimeError("Target vessel track mismatch")

    target_day.groupBy("processing_date").agg(
        F.count("*").alias("track_points"),
        F.count_distinct("mmsi").alias("vessels"),
        F.count_distinct("track_id").alias("tracks"),
        F.min("event_timestamp").alias("first_point_utc"),
        F.max("event_timestamp").alias("last_point_utc"),
    ).show(truncate=False)

    result = {
        "status": "LOADED",
        "processing_date": processing_date,
        "target_table": TARGET_TABLE,
        "batch_id": batch_id,
        "sampling_interval_minutes": 60,
        "vessel_track": metrics,
        "write_mode": "REPLACE_DATE" if exists else "CREATE_TABLE",
        "duration_seconds": round(
            perf_counter() - started_at, 2
        ),
    }

finally:
    if tracks is not None:
        try:
            tracks.unpersist(blocking=True)
        except Exception as exc:
            cleanup_warnings.append(
                f"Failed to unpersist vessel tracks: {exc}"
            )

    for warning in cleanup_warnings:
        print(f"WARNING: {warning}")

if result is None:
    raise RuntimeError("Vessel track result was not generated")

result["cleanup_warnings"] = cleanup_warnings

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
