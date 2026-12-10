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


from pyspark.sql import functions as F


VISIT_STATUSES = [
    "ENDED_OBSERVED",
    "ENDED_UNCERTAIN",
    "OPEN_AT_BOUNDARY",
]

TARGET_COLUMNS = [
    "visit_id",
    "mmsi",
    "port_id",
    "date_key",
    "last_seen_date_key",
    "visit_start_date",
    "first_seen_utc",
    "last_seen_utc",
    "end_evidence_timestamp",
    "last_processed_date",
    "observation_count",
    "observed_duration_seconds",
    "stationary_candidate_seconds",
    "start_reason",
    "end_reason",
    "visit_status",
    "is_cross_day",
    "is_qualified_visit",
    "observed_entry_detected",
    "observed_exit_detected",
    "port_snapshot_date",
    "ports_batch_id",
    "source_silver_loaded_at_utc",
]


def build_port_visits(visits, covered_dates):
    return (
        visits.join(
            covered_dates,
            visits.visit_start_date == covered_dates.processing_date,
            "left_semi",
        )
        .withColumn(
            "date_key",
            F.date_format("visit_start_date", "yyyyMMdd").cast("int"),
        )
        .withColumn(
            "last_seen_date_key",
            F.date_format("last_seen_utc", "yyyyMMdd").cast("int"),
        )
        .withColumnRenamed(
            "silver_loaded_at_utc",
            "source_silver_loaded_at_utc",
        )
        .select(*TARGET_COLUMNS)
    )


def validate_port_visits(frame, snapshot_date, ports_batch_id):
    duration = F.col("observed_duration_seconds")
    stationary = F.col("stationary_candidate_seconds")

    elapsed = (
        F.col("last_seen_utc").cast("double")
        - F.col("first_seen_utc").cast("double")
    )

    invalid = (
        F.col("visit_id").isNull()
        | F.col("mmsi").isNull()
        | F.col("port_id").isNull()
        | F.col("date_key").isNull()
        | F.col("last_seen_date_key").isNull()
        | F.col("visit_start_date").isNull()
        | F.col("first_seen_utc").isNull()
        | F.col("last_seen_utc").isNull()
        | F.col("last_processed_date").isNull()
        | F.col("source_silver_loaded_at_utc").isNull()
        | F.col("start_reason").isNull()
        | F.col("end_reason").isNull()
        | F.col("visit_status").isNull()
        | ~F.col("visit_status").isin(VISIT_STATUSES)
        | (F.col("observation_count") <= 0)
        | (elapsed < 0)
        | (duration < 0)
        | (stationary < 0)
        | (stationary > duration + 0.000001)
        | (duration > elapsed + 0.000001)
        | ~F.col("visit_start_date").eqNullSafe(
            F.to_date("first_seen_utc")
        )
        | (
            F.col("last_processed_date")
            < F.to_date("last_seen_utc")
        )
        | ~F.col("is_cross_day").eqNullSafe(
            F.to_date("first_seen_utc")
            != F.to_date("last_seen_utc")
        )
        | ~F.col("observed_exit_detected").eqNullSafe(
            F.col("visit_status") == "ENDED_OBSERVED"
        )
        | (
            F.col("observed_exit_detected")
            & F.col("end_evidence_timestamp").isNull()
        )
        | ~F.col("port_snapshot_date").eqNullSafe(
            F.lit(snapshot_date).cast("date")
        )
        | ~F.col("ports_batch_id").eqNullSafe(
            F.lit(ports_batch_id)
        )
    )

    for name in [
        "observation_count",
        "observed_duration_seconds",
        "stationary_candidate_seconds",
        "is_cross_day",
        "is_qualified_visit",
        "observed_entry_detected",
        "observed_exit_detected",
    ]:
        invalid = invalid | F.col(name).isNull()

    for name in [
        "observed_duration_seconds",
        "stationary_candidate_seconds",
    ]:
        invalid = (
            invalid
            | F.isnan(name)
            | (F.abs(F.col(name)) == float("inf"))
        )

    metrics = frame.agg(
        F.count("*").alias("rows"),
        F.count_distinct("visit_id").alias("unique_visits"),
        F.count_distinct("mmsi").alias("unique_vessels"),
        F.count_distinct("port_id").alias("unique_ports"),
        F.count_if(
            F.coalesce(invalid, F.lit(True))
        ).alias("invalid_rows"),
        F.count_if("is_qualified_visit").alias("qualified_visits"),
        F.count_if("is_cross_day").alias("cross_day_visits"),
        F.count_if(
            "observed_entry_detected"
        ).alias("observed_entries"),
        F.count_if(
            "observed_exit_detected"
        ).alias("observed_exits"),
        F.count_if(
            F.col("visit_status") == "OPEN_AT_BOUNDARY"
        ).alias("open_visits"),
        F.count_if(
            F.col("visit_status") == "ENDED_OBSERVED"
        ).alias("observed_ended_visits"),
        F.count_if(
            F.col("visit_status") == "ENDED_UNCERTAIN"
        ).alias("uncertain_ended_visits"),
        F.coalesce(
            F.sum("observed_duration_seconds"),
            F.lit(0.0),
        ).alias("observed_duration_seconds"),
        F.coalesce(
            F.sum("stationary_candidate_seconds"),
            F.lit(0.0),
        ).alias("stationary_candidate_seconds"),
    ).first()

    if (
        metrics.rows != metrics.unique_visits
        or metrics.invalid_rows != 0
    ):
        raise RuntimeError("Invalid port visit fact")

    return metrics.asDict()


def validate_visit_reconciliation(
    visits,
    port_activity,
    covered_dates,
):
    keys = ["processing_date", "port_id"]

    actual = visits.groupBy(
        F.col("visit_start_date").alias("processing_date"),
        "port_id",
    ).agg(
        F.count("*").alias("port_visit_count"),
        F.count_if(
            "is_qualified_visit"
        ).alias("qualified_port_visit_count"),
        F.count_if(
            "observed_entry_detected"
        ).alias("port_entry_count"),
    )

    expected = (
        port_activity.join(
            covered_dates,
            "processing_date",
            "inner",
        )
        .select(
            *keys,
            "port_visit_count",
            "qualified_port_visit_count",
            "port_entry_count",
        )
        .filter(
            (F.col("port_visit_count") != 0)
            | (F.col("qualified_port_visit_count") != 0)
            | (F.col("port_entry_count") != 0)
        )
    )

    if (
        actual.exceptAll(expected).limit(1).count()
        or expected.exceptAll(actual).limit(1).count()
    ):
        raise RuntimeError("Port visit reconciliation failed")

    return actual.select("processing_date").distinct().count()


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


TARGET_TABLE = "gold.fact_port_visits"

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

if parsed_date.year != 2024 or parsed_date.isoformat() != processing_date:
    raise ValueError("Expected YYYY-MM-DD processing date in 2024")

if parsed_snapshot.isoformat() != snapshot_date:
    raise ValueError("Expected YYYY-MM-DD snapshot date")

if spark.conf.get("spark.sql.session.timeZone") != "UTC":
    raise RuntimeError("Expected UTC Spark session")

started_at = perf_counter()

traffic = spark.table("gold.fact_daily_traffic")

reference_rows = traffic.filter(
    F.col("processing_date") == F.lit(parsed_date)
).collect()

if len(reference_rows) != 1:
    raise RuntimeError("Missing or invalid daily traffic reference")

reference = reference_rows[0].asDict()
ports_batch_id = reference["ports_batch_id"]

if (
    not ports_batch_id
    or reference["port_snapshot_date"] != parsed_snapshot
):
    raise RuntimeError("Invalid daily traffic lineage")

if traffic.filter(
    ~F.col("port_snapshot_date").eqNullSafe(
        F.lit(parsed_snapshot)
    )
    | ~F.col("ports_batch_id").eqNullSafe(
        F.lit(ports_batch_id)
    )
).limit(1).count():
    raise RuntimeError("Inconsistent historical port lineage")

covered_dates = traffic.select("processing_date").distinct()

fact = None
result = None

cleanup_warnings = []

try:
    visits = spark.table("silver.port_visits")

    fact = build_port_visits(
        visits,
        covered_dates,
    ).persist(StorageLevel.MEMORY_AND_DISK)

    metrics = validate_port_visits(
        fact,
        snapshot_date,
        ports_batch_id,
    )

    port_dimension = (
        spark.table("gold.dim_port")
        .filter(
            (F.col("snapshot_date") == F.lit(parsed_snapshot))
            & (F.col("ports_batch_id") == ports_batch_id)
        )
        .select("port_id")
    )

    if fact.select("port_id").distinct().join(
        port_dimension,
        "port_id",
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Missing port dimension key")

    if fact.select("mmsi").distinct().join(
        spark.table("gold.dim_vessel").select("mmsi"),
        "mmsi",
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Missing vessel dimension key")

    date_dimension = spark.table("gold.dim_date").select("date_key")

    visit_dates = (
        fact.select("date_key")
        .unionByName(
            fact.select(
                F.col("last_seen_date_key").alias("date_key")
            )
        )
        .distinct()
    )

    if visit_dates.join(
        date_dimension,
        "date_key",
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Missing date dimension key")

    port_activity = spark.table("gold.fact_port_activity")

    reconciled_days = validate_visit_reconciliation(
        fact,
        port_activity,
        covered_dates,
    )

    exists = spark.catalog.tableExists(TARGET_TABLE)

    if exists and spark.table(TARGET_TABLE).dtypes != fact.dtypes:
        raise RuntimeError("Port visit schema mismatch")

    (
        fact.coalesce(4)
        .write.format("delta")
        .mode("overwrite" if exists else "errorifexists")
        .saveAsTable(TARGET_TABLE)
    )

    target = spark.table(TARGET_TABLE)

    if target.dtypes != fact.dtypes:
        raise RuntimeError("Target schema mismatch")

    if (
        target.exceptAll(fact).limit(1).count()
        or fact.exceptAll(target).limit(1).count()
    ):
        raise RuntimeError("Target port visit mismatch")

    target.groupBy("visit_start_date").agg(
        F.count("*").alias("visits"),
        F.count_distinct("mmsi").alias("vessels"),
        F.count_distinct("port_id").alias("ports"),
        F.count_if(
            "is_qualified_visit"
        ).alias("qualified_visits"),
        F.count_if(
            "is_cross_day"
        ).alias("cross_day_visits"),
        F.count_if(
            F.col("visit_status") == "OPEN_AT_BOUNDARY"
        ).alias("open_visits"),
        F.count_if(
            F.col("visit_status") == "ENDED_OBSERVED"
        ).alias("observed_ended_visits"),
        F.count_if(
            F.col("visit_status") == "ENDED_UNCERTAIN"
        ).alias("uncertain_ended_visits"),
    ).orderBy("visit_start_date").show(truncate=False)

    result = {
        "status": "LOADED",
        "processing_date": processing_date,
        "port_snapshot_date": snapshot_date,
        "target_table": TARGET_TABLE,
        "ports_batch_id": ports_batch_id,
        "port_visits": metrics,
        "reconciled_days": reconciled_days,
        "write_mode": "REBUILD" if exists else "CREATE_TABLE",
        "duration_seconds": round(
            perf_counter() - started_at, 2
        ),
    }

finally:
    if fact is not None:
        try:
            fact.unpersist(blocking=True)
        except Exception as exc:
            cleanup_warnings.append(
                f"Failed to unpersist port visits: {exc}"
            )

    for warning in cleanup_warnings:
        print(f"WARNING: {warning}")

if result is None:
    raise RuntimeError("Port visit result was not generated")

result["cleanup_warnings"] = cleanup_warnings

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
