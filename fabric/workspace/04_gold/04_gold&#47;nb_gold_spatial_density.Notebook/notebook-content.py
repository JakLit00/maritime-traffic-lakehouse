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


from pyspark.sql import functions as F


GRID_SCALE = 10

DAILY_KEYS = ["processing_date", "grid_id"]

ADDITIVE_METRICS = [
    "observation_count",
    "sog_sum",
    "sog_count",
    "zero_sog_count",
]

TARGET_COLUMNS = [
    "date_key",
    "processing_date",
    "grid_id",
    "grid_latitude",
    "grid_longitude",
    "observation_count",
    "daily_unique_vessels",
    "sog_sum",
    "sog_count",
    "zero_sog_count",
    "batch_id",
]


def assign_grid_cells(positions):
    latitude = F.col("latitude")
    longitude = F.col("longitude")

    valid_coordinates = (
        latitude.between(-90.0, 90.0)
        & longitude.between(-180.0, 180.0)
        & ~F.isnan(latitude)
        & ~F.isnan(longitude)
    )

    latitude_index = F.least(
        F.floor((latitude + 90) * GRID_SCALE),
        F.lit(180 * GRID_SCALE - 1),
    ).cast("int")

    longitude_index = F.least(
        F.floor((longitude + 180) * GRID_SCALE),
        F.lit(360 * GRID_SCALE - 1),
    ).cast("int")

    return (
        positions.withColumn(
            "valid_coordinates",
            F.coalesce(valid_coordinates, F.lit(False)),
        )
        .withColumn(
            "latitude_index",
            F.when(F.col("valid_coordinates"), latitude_index),
        )
        .withColumn(
            "longitude_index",
            F.when(F.col("valid_coordinates"), longitude_index),
        )
        .withColumn(
            "grid_id",
            F.concat_ws(
                "_",
                F.lit(str(GRID_SCALE)),
                F.col("latitude_index"),
                F.col("longitude_index"),
            ),
        )
        .withColumn(
            "grid_latitude",
            F.round(
                (F.col("latitude_index") + 0.5) / GRID_SCALE - 90,
                6,
            ),
        )
        .withColumn(
            "grid_longitude",
            F.round(
                (F.col("longitude_index") + 0.5) / GRID_SCALE - 180,
                6,
            ),
        )
    )


def build_spatial_density(positions, batch_id):
    spatial = assign_grid_cells(positions)

    invalid_source = (
        ~F.col("valid_coordinates")
        | F.col("processing_date").isNull()
        | F.col("mmsi").isNull()
        | ~F.col("batch_id").eqNullSafe(F.lit(batch_id))
        | F.col("silver_loaded_at_utc").isNull()
        | F.isnan("sog")
        | (F.abs(F.col("sog")) == float("inf"))
        | (F.col("sog") < 0)
    )

    return (
        spatial.groupBy(
            "processing_date",
            "grid_id",
            "grid_latitude",
            "grid_longitude",
        )
        .agg(
            F.count("*").alias("observation_count"),
            F.count_distinct("mmsi").alias("daily_unique_vessels"),
            F.coalesce(
                F.sum("sog"),
                F.lit(0.0),
            ).alias("sog_sum"),
            F.count("sog").alias("sog_count"),
            F.count_if(
                F.col("sog") == 0
            ).alias("zero_sog_count"),
            F.count_if(
                F.coalesce(invalid_source, F.lit(False))
            ).alias("invalid_source_rows"),
            F.min("silver_loaded_at_utc").alias("min_source_load"),
            F.max("silver_loaded_at_utc").alias("max_source_load"),
        )
        .withColumn(
            "date_key",
            F.date_format("processing_date", "yyyyMMdd").cast("int"),
        )
        .withColumn("batch_id", F.lit(batch_id))
        .select(
            *TARGET_COLUMNS,
            "invalid_source_rows",
            "min_source_load",
            "max_source_load",
        )
    )


def validate_spatial_density(frame, reference):
    invalid = (
        F.col("date_key").isNull()
        | F.col("processing_date").isNull()
        | F.col("grid_id").isNull()
        | ~F.coalesce(
            F.col("grid_latitude").between(-90.0, 90.0),
            F.lit(False),
        )
        | ~F.coalesce(
            F.col("grid_longitude").between(-180.0, 180.0),
            F.lit(False),
        )
        | F.col("batch_id").isNull()
        | (F.col("invalid_source_rows") != 0)
        | (F.col("observation_count") <= 0)
        | (F.col("daily_unique_vessels") <= 0)
        | (
            F.col("daily_unique_vessels")
            > F.col("observation_count")
        )
        | (
            F.col("sog_count")
            > F.col("observation_count")
        )
        | (
            F.col("zero_sog_count")
            > F.col("sog_count")
        )
    )

    for name in ADDITIVE_METRICS:
        invalid = (
            invalid
            | F.col(name).isNull()
            | (F.col(name) < 0)
        )

    invalid = (
        invalid
        | F.isnan("sog_sum")
        | (F.abs(F.col("sog_sum")) == float("inf"))
    )

    metrics = frame.agg(
        F.count("*").alias("rows"),
        F.count_distinct(*DAILY_KEYS).alias("unique_keys"),
        F.count_if(
            F.coalesce(invalid, F.lit(True))
        ).alias("invalid_rows"),
        F.min("min_source_load").alias("min_source_load"),
        F.max("max_source_load").alias("max_source_load"),
        F.sum("daily_unique_vessels").alias("vessel_grid_pairs"),
        *[
            F.coalesce(
                F.sum(name),
                F.lit(0),
            ).alias(name)
            for name in ADDITIVE_METRICS
        ],
    ).first()

    if (
        metrics.rows <= 0
        or metrics.rows != metrics.unique_keys
        or metrics.invalid_rows != 0
        or metrics.min_source_load is None
        or metrics.min_source_load != metrics.max_source_load
    ):
        raise RuntimeError("Invalid spatial density fact")

    for name in ADDITIVE_METRICS:
        actual = metrics[name]
        expected = reference[name]

        if name == "sog_sum":
            equal = abs(actual - expected) <= (
                1e-8 + 1e-10 * abs(expected)
            )
        else:
            equal = actual == expected

        if not equal:
            raise RuntimeError(
                f"Spatial density reconciliation failed: "
                f"{name}: {actual} != {expected}"
            )

    result = metrics.asDict()

    result.pop("min_source_load")
    result.pop("max_source_load")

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


TARGET_TABLE = "gold.fact_spatial_density"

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

density = None
result = None

cleanup_warnings = []

try:
    positions = (
        spark.table("silver.ais_positions")
        .filter(day_filter)
        .select(
            "processing_date",
            "mmsi",
            "latitude",
            "longitude",
            "sog",
            "batch_id",
            "silver_loaded_at_utc",
        )
    )

    density = build_spatial_density(
        positions,
        batch_id,
    ).persist(StorageLevel.MEMORY_AND_DISK)

    metrics = validate_spatial_density(
        density,
        reference,
    )

    activity = density.select(*TARGET_COLUMNS)

    if activity.filter(
        ~F.col("processing_date").eqNullSafe(F.lit(parsed_date))
    ).limit(1).count():
        raise RuntimeError("Unexpected spatial density date")

    if activity.select("date_key").distinct().join(
        spark.table("gold.dim_date").select("date_key"),
        "date_key",
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Missing date dimension key")

    exists = spark.catalog.tableExists(TARGET_TABLE)

    if exists:
        existing = spark.table(TARGET_TABLE)

        if existing.dtypes != activity.dtypes:
            raise RuntimeError("Spatial density schema mismatch")

        if existing.filter(
            ~F.col("grid_id").startswith(f"{GRID_SCALE}_")
            | F.col("grid_id").isNull()
        ).limit(1).count():
            raise RuntimeError(
                "Grid resolution changed; rebuild required"
            )

        if spark.conf.get(
            "spark.databricks.delta.replaceWhere.constraintCheck.enabled",
            "true",
        ).lower() != "true":
            raise RuntimeError("replaceWhere constraint check disabled")

        (
            activity.coalesce(1)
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
            activity.coalesce(1)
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
        raise RuntimeError("Target spatial density mismatch")

    target_day.groupBy("processing_date").agg(
        F.count("*").alias("grid_cells"),
        F.sum("observation_count").alias("observations"),
        F.sum("daily_unique_vessels").alias("vessel_grid_pairs"),
        F.round(
            F.sum("sog_sum") / F.sum("sog_count"),
            2,
        ).alias("average_sog"),
        F.sum("zero_sog_count").alias("zero_sog_observations"),
    ).show(truncate=False)

    result = {
        "status": "LOADED",
        "processing_date": processing_date,
        "target_table": TARGET_TABLE,
        "batch_id": batch_id,
        "grid_scale": GRID_SCALE,
        "grid_resolution_degrees": 1 / GRID_SCALE,
        "spatial_density": metrics,
        "write_mode": "REPLACE_DATE" if exists else "CREATE_TABLE",
        "duration_seconds": round(
            perf_counter() - started_at, 2
        ),
    }

finally:
    if density is not None:
        try:
            density.unpersist(blocking=True)
        except Exception as exc:
            cleanup_warnings.append(
                f"Failed to unpersist spatial density: {exc}"
            )

    for warning in cleanup_warnings:
        print(f"WARNING: {warning}")

if result is None:
    raise RuntimeError("Spatial density result was not generated")

result["cleanup_warnings"] = cleanup_warnings

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
