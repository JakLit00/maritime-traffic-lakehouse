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

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F


def clean_text(name: str) -> Column:
    value = F.trim(F.col(name))
    return F.when(F.length(value) > 0, value)


def clean_double(
    name: str,
    minimum: float,
    maximum: float = float("inf"),
    inclusive_minimum: bool = True,
    inclusive_maximum: bool = True,
) -> Column:
    value = F.col(name).try_cast("double")

    lower = value >= minimum if inclusive_minimum else value > minimum
    upper = value <= maximum if inclusive_maximum else value < maximum

    return F.when(
        ~F.isnan(value)
        & (value < float("inf"))
        & lower
        & upper,
        value,
    )


def clean_integer(name: str) -> Column:
    value = F.col(name).try_cast("double")

    return F.when(
        value.between(0, 2147483647)
        & (value == F.floor(value)),
        value.cast("int"),
    )


def classify_positions(source: DataFrame) -> DataFrame:
    raw_columns = [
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

    typed = source.select(
        clean_text("mmsi").alias("mmsi"),
        F.col("base_date_time").try_cast("timestamp").alias(
            "event_timestamp"
        ),
        clean_double("longitude", -180, 180).alias("longitude"),
        clean_double("latitude", -90, 90).alias("latitude"),
        clean_double("sog", 0).alias("sog"),
        clean_double(
            "cog", 0, 360, inclusive_maximum=False
        ).alias("cog"),
        clean_double("heading", 0, 359).alias("heading"),
        clean_text("vessel_name").alias("vessel_name"),
        clean_text("imo").alias("imo"),
        clean_text("call_sign").alias("call_sign"),
        clean_integer("vessel_type").alias("vessel_type"),
        clean_integer("status").alias("status"),
        clean_double(
            "length", 0, inclusive_minimum=False
        ).alias("length"),
        clean_double(
            "width", 0, inclusive_minimum=False
        ).alias("width"),
        clean_double(
            "draft", 0, inclusive_minimum=False
        ).alias("draft"),
        clean_integer("cargo").alias("cargo"),
        clean_text("transceiver").alias("transceiver"),
        "processing_date",
        "source_file",
        "source_content_md5",
        "source_etag",
        "batch_id",
        "bronze_loaded_at_utc",
        F.to_json(
            F.struct(*raw_columns),
            {"ignoreNullFields": "false"},
        ).alias("_raw_payload"),
    )

    typed = (
        typed
        .withColumn(
            "is_high_speed",
            F.coalesce(F.col("sog") > 50, F.lit(False)),
        )
        .withColumn(
            "_invalid_mmsi",
            ~F.coalesce(
                F.col("mmsi").rlike("^[0-9]{9}$"),
                F.lit(False),
            ),
        )
        .withColumn(
            "_invalid_timestamp",
            F.col("event_timestamp").isNull(),
        )
        .withColumn(
            "_date_mismatch",
            F.coalesce(
                F.to_date("event_timestamp")
                != F.col("processing_date"),
                F.lit(False),
            ),
        )
        .withColumn(
            "_invalid_coordinates",
            F.col("latitude").isNull()
            | F.col("longitude").isNull(),
        )
    )

    invalid_required = (
        F.col("_invalid_mmsi")
        | F.col("_invalid_timestamp")
        | F.col("_date_mismatch")
        | F.col("_invalid_coordinates")
    )

    invalid = typed.filter(invalid_required).withColumn(
        "_disposition",
        F.lit("INVALID_REQUIRED"),
    )

    valid = typed.filter(~invalid_required)

    key_window = Window.partitionBy("mmsi", "event_timestamp")

    completeness = (
        F.col("sog").isNotNull().cast("int")
        + F.col("cog").isNotNull().cast("int")
        + F.col("heading").isNotNull().cast("int")
    )

    # Hash only source attributes to keep tie-breaking stable across reloads.
    ranking_window = key_window.orderBy(
        completeness.desc(),
        F.sha2("_raw_payload", 256).asc(),
        F.col("_raw_payload").asc(),
    )

    ranked = (
        valid
        .withColumn("_min_latitude", F.min("latitude").over(key_window))
        .withColumn("_max_latitude", F.max("latitude").over(key_window))
        .withColumn("_min_longitude", F.min("longitude").over(key_window))
        .withColumn("_max_longitude", F.max("longitude").over(key_window))
        .withColumn("_row_number", F.row_number().over(ranking_window))
    )

    conflicting = (
        (F.col("_min_latitude") != F.col("_max_latitude"))
        | (F.col("_min_longitude") != F.col("_max_longitude"))
    )

    classified = (
        ranked
        .withColumn(
            "_disposition",
            F.when(conflicting, "CONFLICTING_POSITION")
            .when(F.col("_row_number") > 1, "DUPLICATE")
            .otherwise("ACCEPTED"),
        )
        .drop(
            "_min_latitude",
            "_max_latitude",
            "_min_longitude",
            "_max_longitude",
            "_row_number",
        )
    )

    return (
        classified.unionByName(invalid)
        .drop("_raw_payload")
    )


def summarize_positions(classified: DataFrame) -> DataFrame:
    accepted = F.col("_disposition") == "ACCEPTED"

    return classified.agg(
        F.count("*").alias("source_rows"),
        F.count_if(accepted).alias("accepted_rows"),
        F.count_if(
            F.col("_disposition") == "DUPLICATE"
        ).alias("duplicate_rows"),
        F.count_if(
            F.col("_disposition") == "CONFLICTING_POSITION"
        ).alias("conflicting_position_rows"),
        F.count_if(
            F.col("_disposition") == "INVALID_REQUIRED"
        ).alias("invalid_required_rows"),
        F.count_if("_invalid_mmsi").alias("invalid_mmsi_rows"),
        F.count_if("_invalid_timestamp").alias(
            "invalid_timestamp_rows"
        ),
        F.count_if("_date_mismatch").alias("date_mismatch_rows"),
        F.count_if("_invalid_coordinates").alias(
            "invalid_coordinates_rows"
        ),
        F.count_if(
            accepted & F.col("sog").isNull()
        ).alias("missing_sog_rows"),
        F.count_if(
            accepted & F.col("cog").isNull()
        ).alias("missing_cog_rows"),
        F.count_if(
            accepted & F.col("heading").isNull()
        ).alias("missing_heading_rows"),
        F.count_if(
            accepted & (F.col("sog") == 0)
        ).alias("zero_sog_rows"),
        F.count_if(
            accepted & F.col("is_high_speed")
        ).alias("high_speed_rows"),
        F.count_distinct("batch_id").alias("source_batch_count"),
        F.count_if(
            F.col("batch_id").isNull()
        ).alias("missing_batch_id"),
        F.min("batch_id").alias("batch_id"),
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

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
    raise ValueError("Expected a valid processing date in 2024")

if spark.conf.get("spark.sql.session.timeZone") != "UTC":
    raise RuntimeError("Spark session timezone must be UTC")

positions_table = "silver.ais_positions"
quality_table = "silver.ais_position_quality"

date_filter = F.col("processing_date") == F.lit(parsed_date)
predicate = f"processing_date = DATE '{processing_date}'"

started_at = perf_counter()
loaded_at = datetime.now(timezone.utc)

source = spark.table("bronze.ais_raw").filter(date_filter)

classified = classify_positions(source).persist(
    StorageLevel.MEMORY_AND_DISK
)


def validate_schema(frame: DataFrame, table_name: str) -> None:
    if spark.catalog.tableExists(table_name):
        if spark.table(table_name).dtypes != frame.dtypes:
            raise RuntimeError(f"Schema mismatch: {table_name}")


def write_day(frame: DataFrame, table_name: str) -> str:
    if spark.catalog.tableExists(table_name):
        (
            frame.write
            .format("delta")
            .mode("overwrite")
            .option("replaceWhere", predicate)
            .saveAsTable(table_name)
        )
        return "REPLACE_DAY"

    (
        frame.write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable(table_name)
    )
    return "CREATE_TABLE"


try:
    summary = summarize_positions(classified)
    metrics = summary.first()

    if metrics is None or metrics.source_rows == 0:
        raise RuntimeError("No Bronze records for processing date")

    if (
        metrics.source_batch_count != 1
        or metrics.missing_batch_id != 0
    ):
        raise RuntimeError("Expected one valid Bronze batch")

    if metrics.accepted_rows == 0:
        raise RuntimeError("No accepted AIS positions")

    reconciled_rows = (
        metrics.accepted_rows
        + metrics.duplicate_rows
        + metrics.conflicting_position_rows
        + metrics.invalid_required_rows
    )

    if reconciled_rows != metrics.source_rows:
        raise RuntimeError("Source row reconciliation failed")

    positions = (
        classified
        .filter(F.col("_disposition") == "ACCEPTED")
        .drop(
            "_disposition",
            "_invalid_mmsi",
            "_invalid_timestamp",
            "_date_mismatch",
            "_invalid_coordinates",
        )
        .withColumn("silver_loaded_at_utc", F.lit(loaded_at))
    )

    quality = (
        spark.createDataFrame([metrics], summary.schema)
        .drop("source_batch_count", "missing_batch_id")
        .withColumn("processing_date", F.lit(parsed_date))
        .withColumn("silver_loaded_at_utc", F.lit(loaded_at))
    )

    validate_schema(positions, positions_table)
    validate_schema(quality, quality_table)

    positions_write_mode = write_day(positions, positions_table)

    target = spark.table(positions_table).filter(date_filter)

    validation = target.agg(
        F.count("*").alias("row_count"),
        F.count_distinct("mmsi", "event_timestamp").alias(
            "unique_event_keys"
        ),
        F.count_distinct("batch_id").alias("batch_count"),
        F.min("batch_id").alias("batch_id"),
    ).first()

    if (
        validation is None
        or validation.row_count != metrics.accepted_rows
        or validation.unique_event_keys != metrics.accepted_rows
        or validation.batch_count != 1
        or validation.batch_id != metrics.batch_id
    ):
        raise RuntimeError("Silver AIS position validation failed")

    quality_write_mode = write_day(quality, quality_table)

    validate_schema(positions, positions_table)
    validate_schema(quality, quality_table)

    quality_rows = (
        spark.table(quality_table)
        .filter(date_filter)
        .collect()
    )

    if len(quality_rows) != 1:
        raise RuntimeError("Expected one daily quality record")

    for name in quality.columns:
        if name == "silver_loaded_at_utc":
            continue

        expected = (
            parsed_date
            if name == "processing_date"
            else metrics[name]
        )

        if quality_rows[0][name] != expected:
            raise RuntimeError(f"Quality reconciliation failed: {name}")

    result = {
        "status": "LOADED",
        "processing_date": processing_date,
        **metrics.asDict(),
        "positions_write_mode": positions_write_mode,
        "quality_write_mode": quality_write_mode,
        "duration_seconds": round(perf_counter() - started_at, 2),
    }

finally:
    classified.unpersist()

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
