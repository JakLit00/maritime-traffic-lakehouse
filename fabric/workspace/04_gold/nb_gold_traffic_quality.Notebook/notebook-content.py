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
snapshot_date = "2026-12-08"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from math import isfinite

from pyspark.sql import functions as F


QUALITY_COUNTERS = [
    "source_rows",
    "accepted_rows",
    "duplicate_rows",
    "conflicting_position_rows",
    "invalid_required_rows",
    "invalid_mmsi_rows",
    "invalid_timestamp_rows",
    "date_mismatch_rows",
    "invalid_coordinates_rows",
    "missing_sog_rows",
    "missing_cog_rows",
    "missing_heading_rows",
    "zero_sog_rows",
    "high_speed_rows",
]

MOVEMENT_STATUSES = {
    "VALID": "valid_segment_count",
    "NO_PREVIOUS_POSITION": "no_previous_position_count",
    "INVALID_INTERVAL": "invalid_interval_count",
    "TIME_GAP": "time_gap_count",
    "EXCESSIVE_SPEED": "excessive_speed_count",
}

MATCH_STATUSES = {
    "MATCHED": "matched_observations",
    "OUTSIDE_PORT": "outside_port_observations",
    "AMBIGUOUS": "ambiguous_observations",
}


def lineage_metrics(batch_id, timestamp_column):
    return [
        F.count_if(
            ~F.col("batch_id").eqNullSafe(F.lit(batch_id))
            | F.col(timestamp_column).isNull()
        ).alias("invalid_lineage"),
        F.min(timestamp_column).alias("first_source_load"),
        F.max(timestamp_column).alias("last_source_load"),
    ]


def summarize_traffic_positions(source, batch_id):
    return source.agg(
        F.count("*").alias("observation_count"),
        F.count_distinct("mmsi").alias("daily_unique_vessels"),
        F.coalesce(
            F.sum("sog"), F.lit(0.0)
        ).alias("sog_sum"),
        F.count("sog").alias("sog_count"),
        F.count_if(
            F.col("sog") == 0
        ).alias("zero_sog_count"),
        *lineage_metrics(
            batch_id,
            "silver_loaded_at_utc",
        ),
    ).first().asDict()


def summarize_traffic_movements(source, batch_id):
    valid = F.col("segment_status") == "VALID"

    invalid_segment = valid & (
        F.col("valid_distance_nm").isNull()
        | F.col("valid_elapsed_seconds").isNull()
        | F.isnan("valid_distance_nm")
        | F.isnan("valid_elapsed_seconds")
        | (F.col("valid_distance_nm") < 0)
        | (F.col("valid_elapsed_seconds") <= 0)
    )

    return source.agg(
        F.count("*").alias("observation_count"),
        *[
            F.count_if(
                F.col("segment_status") == status
            ).alias(name)
            for status, name in MOVEMENT_STATUSES.items()
        ],
        F.coalesce(
            F.sum(
                F.when(valid, F.col("valid_distance_nm"))
            ),
            F.lit(0.0),
        ).alias("observed_distance_nm"),
        F.coalesce(
            F.sum(
                F.when(valid, F.col("valid_elapsed_seconds"))
            ),
            F.lit(0.0),
        ).alias("valid_elapsed_seconds"),
        F.count_if(
            invalid_segment
        ).alias("invalid_valid_segments"),
        *lineage_metrics(
            batch_id,
            "source_silver_loaded_at_utc",
        ),
    ).first().asDict()


def summarize_traffic_matches(
    source,
    batch_id,
    snapshot_date,
    ports_batch_id,
):
    return source.agg(
        F.count("*").alias("observation_count"),
        *[
            F.count_if(
                F.col("match_status") == status
            ).alias(name)
            for status, name in MATCH_STATUSES.items()
        ],
        F.count_if(
            ~F.col("port_snapshot_date").eqNullSafe(
                F.lit(snapshot_date).cast("date")
            )
            | ~F.col("ports_batch_id").eqNullSafe(
                F.lit(ports_batch_id)
            )
        ).alias("invalid_port_lineage"),
        *lineage_metrics(
            batch_id,
            "source_silver_loaded_at_utc",
        ),
    ).first().asDict()


def validate_daily_metrics(
    quality,
    positions,
    movements,
    matches,
):
    if any(
        quality[name] is None or quality[name] < 0
        for name in QUALITY_COUNTERS
    ):
        raise RuntimeError("Invalid quality counters")

    accepted = quality["accepted_rows"]

    if (
        quality["source_rows"] <= 0
        or accepted <= 0
        or not quality["batch_id"]
    ):
        raise RuntimeError("Invalid AIS quality reference")

    rejected = (
        quality["duplicate_rows"]
        + quality["conflicting_position_rows"]
        + quality["invalid_required_rows"]
    )

    if accepted + rejected != quality["source_rows"]:
        raise RuntimeError("Bronze to Silver reconciliation failed")

    for name in [
        "missing_sog_rows",
        "missing_cog_rows",
        "missing_heading_rows",
        "zero_sog_rows",
        "high_speed_rows",
    ]:
        if quality[name] > accepted:
            raise RuntimeError(f"Invalid quality counter: {name}")

    source_load = positions["first_source_load"]

    for source in (positions, movements, matches):
        if (
            source["observation_count"] != accepted
            or source["invalid_lineage"] != 0
            or source_load is None
            or source["first_source_load"] != source_load
            or source["last_source_load"] != source_load
        ):
            raise RuntimeError("Silver source lineage mismatch")

    if (
        not 0 < positions["daily_unique_vessels"] <= accepted
        or positions["sog_count"]
        + quality["missing_sog_rows"] != accepted
        or positions["zero_sog_count"]
        != quality["zero_sog_rows"]
        or positions["zero_sog_count"] > positions["sog_count"]
    ):
        raise RuntimeError("AIS position reconciliation failed")

    if (
        sum(
            movements[name]
            for name in MOVEMENT_STATUSES.values()
        ) != accepted
        or movements["invalid_valid_segments"] != 0
    ):
        raise RuntimeError("Movement reconciliation failed")

    if (
        sum(
            matches[name]
            for name in MATCH_STATUSES.values()
        ) != accepted
        or matches["invalid_port_lineage"] != 0
    ):
        raise RuntimeError("Spatial match reconciliation failed")

    for value in [
        positions["sog_sum"],
        movements["observed_distance_nm"],
        movements["valid_elapsed_seconds"],
    ]:
        if not isfinite(value) or value < 0:
            raise RuntimeError("Invalid aggregated traffic metric")

    if (
        movements["valid_segment_count"] > 0
        and movements["valid_elapsed_seconds"] <= 0
    ):
        raise RuntimeError("Invalid movement duration")


def build_daily_facts(
    spark,
    processing_date,
    snapshot_date,
    ports_batch_id,
    quality,
    positions,
    movements,
    matches,
):
    validate_daily_metrics(
        quality,
        positions,
        movements,
        matches,
    )

    common = {
        "date_key": int(processing_date.strftime("%Y%m%d")),
        "processing_date": processing_date,
        "batch_id": quality["batch_id"],
        "port_snapshot_date": snapshot_date,
        "ports_batch_id": ports_batch_id,
    }

    common_schema = """
        date_key int,
        processing_date date,
        batch_id string,
        port_snapshot_date date,
        ports_batch_id string
    """

    traffic = {
        **common,
        "observation_count": positions["observation_count"],
        "daily_unique_vessels": positions["daily_unique_vessels"],
        "sog_sum": float(positions["sog_sum"]),
        "sog_count": positions["sog_count"],
        "zero_sog_count": positions["zero_sog_count"],
        "valid_segment_count": movements["valid_segment_count"],
        "observed_distance_nm": float(
            movements["observed_distance_nm"]
        ),
        "valid_elapsed_seconds": float(
            movements["valid_elapsed_seconds"]
        ),
        **{
            name: matches[name]
            for name in MATCH_STATUSES.values()
        },
    }

    traffic_schema = common_schema + """
        , observation_count long,
        daily_unique_vessels long,
        sog_sum double,
        sog_count long,
        zero_sog_count long,
        valid_segment_count long,
        observed_distance_nm double,
        valid_elapsed_seconds double,
        matched_observations long,
        outside_port_observations long,
        ambiguous_observations long
    """

    data_quality = {
        **common,
        **{
            name: quality[name]
            for name in QUALITY_COUNTERS
        },
        **{
            name: movements[name]
            for name in MOVEMENT_STATUSES.values()
        },
        **{
            name: matches[name]
            for name in MATCH_STATUSES.values()
        },
    }

    quality_schema = common_schema + ", " + ", ".join(
        f"{name} long"
        for name in [
            *QUALITY_COUNTERS,
            *MOVEMENT_STATUSES.values(),
            *MATCH_STATUSES.values(),
        ]
    )

    return (
        spark.createDataFrame([traffic], traffic_schema),
        spark.createDataFrame([data_quality], quality_schema),
    )


def write_daily_fact(
    spark,
    table_name,
    frame,
    processing_date,
):
    exists = spark.catalog.tableExists(table_name)

    if frame.count() != 1:
        raise RuntimeError(f"Expected one daily row: {table_name}")

    if exists and spark.table(table_name).dtypes != frame.dtypes:
        raise RuntimeError(f"Schema mismatch: {table_name}")

    writer = frame.coalesce(1).write.format("delta")

    if exists:
        (
            writer.mode("overwrite")
            .option(
                "replaceWhere",
                f"processing_date = DATE '{processing_date}'",
            )
            .saveAsTable(table_name)
        )
    else:
        writer.mode("errorifexists").saveAsTable(table_name)

    target = spark.table(table_name)

    daily_target = target.filter(
        F.col("processing_date")
        == F.lit(processing_date).cast("date")
    )

    if (
        target.dtypes != frame.dtypes
        or daily_target.count() != 1
        or frame.exceptAll(daily_target).limit(1).count()
        or daily_target.exceptAll(frame).limit(1).count()
    ):
        raise RuntimeError(f"Target reconciliation failed: {table_name}")

    return {
        "table": table_name,
        "daily_rows": 1,
        "total_rows": target.count(),
        "write_mode": "REPLACE_DAY" if exists else "CREATE_TABLE",
    }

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
parsed_snapshot = date.fromisoformat(snapshot_date)

if (
    parsed_date.year != 2024
    or parsed_date.isoformat() != processing_date
):
    raise ValueError("Expected YYYY-MM-DD processing date in 2024")

if parsed_snapshot.isoformat() != snapshot_date:
    raise ValueError("Expected YYYY-MM-DD snapshot date")

if spark.conf.get("spark.sql.session.timeZone") != "UTC":
    raise RuntimeError("Expected UTC Spark session")

started_at = perf_counter()

day_filter = F.col("processing_date") == F.lit(parsed_date)

date_reference = spark.table("gold.dim_date").filter(
    (F.col("calendar_date") == F.lit(parsed_date))
    & (
        F.col("date_key")
        == int(parsed_date.strftime("%Y%m%d"))
    )
)

if date_reference.count() != 1:
    raise RuntimeError("Missing or invalid date dimension key")

port_reference = (
    spark.table("gold.dim_port")
    .filter(F.col("snapshot_date") == F.lit(parsed_snapshot))
    .agg(
        F.count("*").alias("ports"),
        F.count_distinct("port_id").alias("unique_ports"),
        F.count_distinct("ports_batch_id").alias("batch_count"),
        F.min("ports_batch_id").alias("batch_id"),
        F.count_if(
            F.col("ports_batch_id").isNull()
        ).alias("missing_batch_id"),
    )
    .first()
)

if (
    port_reference.ports <= 0
    or port_reference.ports != port_reference.unique_ports
    or port_reference.batch_count != 1
    or port_reference.missing_batch_id != 0
):
    raise RuntimeError("Invalid port dimension reference")

quality_rows = (
    spark.table("silver.ais_position_quality")
    .filter(day_filter)
    .select(
        *QUALITY_COUNTERS,
        "batch_id",
    )
    .collect()
)

if len(quality_rows) != 1:
    raise RuntimeError("Expected one daily AIS quality record")

quality = quality_rows[0].asDict()
batch_id = quality["batch_id"]
ports_batch_id = port_reference.batch_id

positions = summarize_traffic_positions(
    spark.table("silver.ais_positions").filter(day_filter),
    batch_id,
)

movements = summarize_traffic_movements(
    spark.table("silver.vessel_movements").filter(day_filter),
    batch_id,
)

matches = summarize_traffic_matches(
    spark.table("silver.ais_port_matches").filter(day_filter),
    batch_id,
    snapshot_date,
    ports_batch_id,
)

traffic_fact, quality_fact = build_daily_facts(
    spark,
    parsed_date,
    parsed_snapshot,
    ports_batch_id,
    quality,
    positions,
    movements,
    matches,
)

traffic_fact.show(vertical=True, truncate=False)
quality_fact.show(vertical=True, truncate=False)

traffic_result = write_daily_fact(
    spark,
    "gold.fact_daily_traffic",
    traffic_fact,
    processing_date,
)

quality_result = write_daily_fact(
    spark,
    "gold.fact_data_quality",
    quality_fact,
    processing_date,
)

result = {
    "status": "LOADED",
    "processing_date": processing_date,
    "port_snapshot_date": snapshot_date,
    "batch_id": batch_id,
    "ports_batch_id": ports_batch_id,
    "tables": [
        traffic_result,
        quality_result,
    ],
    "traffic": {
        "observation_count": positions["observation_count"],
        "daily_unique_vessels": positions["daily_unique_vessels"],
        "sog_count": positions["sog_count"],
        "average_sog": (
            positions["sog_sum"] / positions["sog_count"]
            if positions["sog_count"] else None
        ),
        "observed_distance_nm": movements["observed_distance_nm"],
        "valid_elapsed_seconds": movements["valid_elapsed_seconds"],
        **{
            name: movements[name]
            for name in MOVEMENT_STATUSES.values()
        },
        **{
            name: matches[name]
            for name in MATCH_STATUSES.values()
        },
    },
    "quality": {
        name: quality[name]
        for name in QUALITY_COUNTERS
    },
    "duration_seconds": round(
        perf_counter() - started_at, 2
    ),
}

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
