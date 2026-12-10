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


DAILY_KEYS = ["processing_date", "port_id"]

BASE_METRICS = [
    "matched_observations",
    "daily_unique_vessels",
]

BASE_COLUMNS = [
    "date_key",
    *DAILY_KEYS,
    *BASE_METRICS,
    "batch_id",
    "port_snapshot_date",
    "ports_batch_id",
]

SESSION_COUNTS = [
    "port_visit_count",
    "qualified_port_visit_count",
    "port_entry_count",
    "port_exit_count",
    "in_port_stop_count",
    "qualified_in_port_stop_count",
]

SESSION_DURATIONS = [
    "observed_port_seconds",
    "qualified_port_seconds",
    "in_port_stop_seconds",
    "qualified_in_port_stop_seconds",
]

SESSION_METRICS = SESSION_COUNTS + SESSION_DURATIONS


def build_port_base(matches, batch_id, snapshot_date, ports_batch_id):
    invalid_lineage = (
        ~F.col("batch_id").eqNullSafe(F.lit(batch_id))
        | ~F.col("port_snapshot_date").eqNullSafe(
            F.lit(snapshot_date).cast("date")
        )
        | ~F.col("ports_batch_id").eqNullSafe(
            F.lit(ports_batch_id)
        )
        | F.col("source_silver_loaded_at_utc").isNull()
        | F.col("mmsi").isNull()
        | F.col("port_id").isNull()
    )

    return (
        matches.filter(F.col("match_status") == "MATCHED")
        .groupBy(*DAILY_KEYS)
        .agg(
            F.count("*").alias("matched_observations"),
            F.count_distinct("mmsi").alias("daily_unique_vessels"),
            F.count_if(invalid_lineage).alias("invalid_lineage"),
        )
        .withColumn(
            "date_key",
            F.date_format("processing_date", "yyyyMMdd").cast("int"),
        )
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn(
            "port_snapshot_date",
            F.lit(snapshot_date).cast("date"),
        )
        .withColumn("ports_batch_id", F.lit(ports_batch_id))
        .select(*BASE_COLUMNS, "invalid_lineage")
    )


def validate_port_base(frame, expected_observations):
    metrics = frame.agg(
        F.count("*").alias("rows"),
        F.count_distinct(*DAILY_KEYS).alias("unique_keys"),
        F.count_if(
            F.col("processing_date").isNull()
            | F.col("port_id").isNull()
            | (F.col("invalid_lineage") != 0)
            | (F.col("matched_observations") <= 0)
            | (F.col("daily_unique_vessels") <= 0)
            | (
                F.col("daily_unique_vessels")
                > F.col("matched_observations")
            )
        ).alias("invalid_rows"),
        F.coalesce(
            F.sum("matched_observations"),
            F.lit(0),
        ).alias("matched_observations"),
    ).first()

    if (
        metrics.rows != metrics.unique_keys
        or metrics.invalid_rows != 0
        or metrics.matched_observations != expected_observations
    ):
        raise RuntimeError("Invalid daily port activity")

    return metrics.asDict()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from functools import reduce


def daily_session_counts(visits, stops):
    visit_starts = visits.select(
        F.col("visit_start_date").alias("processing_date"),
        "port_id",
        F.lit(1).cast("long").alias("port_visit_count"),
        F.col("is_qualified_visit").cast("long").alias(
            "qualified_port_visit_count"
        ),
        F.col("observed_entry_detected").cast("long").alias(
            "port_entry_count"
        ),
    )

    visit_exits = (
        visits.filter(F.col("observed_exit_detected"))
        .select(
            F.to_date("end_evidence_timestamp").alias(
                "processing_date"
            ),
            "port_id",
            F.lit(1).cast("long").alias("port_exit_count"),
        )
    )

    stop_starts = stops.select(
        F.col("stop_start_date").alias("processing_date"),
        "port_id",
        F.lit(1).cast("long").alias("in_port_stop_count"),
        F.col("is_qualified_stop").cast("long").alias(
            "qualified_in_port_stop_count"
        ),
    )

    return reduce(
        lambda left, right: left.unionByName(
            right, allowMissingColumns=True
        ),
        [visit_starts, visit_exits, stop_starts],
    )


def allocate_calendar_durations(frame, duration_rules):
    duration = F.col("observed_duration_seconds")
    previous = F.col("previous_day_seconds")

    current_day = frame.select(
        *DAILY_KEYS,
        *[
            F.when(condition, duration - previous)
            .otherwise(0.0)
            .alias(name)
            for name, condition in duration_rules.items()
        ],
    )

    previous_day = (
        frame.filter(previous > 0)
        .select(
            F.date_sub("processing_date", 1).alias(
                "processing_date"
            ),
            "port_id",
            *[
                F.when(condition, previous)
                .otherwise(0.0)
                .alias(name)
                for name, condition in duration_rules.items()
            ],
        )
    )

    return current_day.unionByName(previous_day)


def validate_session_source(
    fragments,
    sessions,
    session_key,
    snapshot_date,
    ports_batch_id,
):
    for frame, keys in [
        (fragments, ["processing_date", session_key]),
        (sessions, [session_key]),
    ]:
        invalid_reference = (
            F.col("mmsi").isNull()
            | ~F.col("port_snapshot_date").eqNullSafe(
                F.lit(snapshot_date).cast("date")
            )
            | ~F.col("ports_batch_id").eqNullSafe(
                F.lit(ports_batch_id)
            )
        )

        metrics = frame.agg(
            F.count("*").alias("rows"),
            F.count_distinct(*keys).alias("unique_keys"),
            F.count_if(
                invalid_reference
            ).alias("invalid_reference"),
        ).first()

        if (
            metrics.rows != metrics.unique_keys
            or metrics.invalid_reference != 0
        ):
            raise RuntimeError(
                f"Invalid session source: {session_key}"
            )

    if fragments.join(
        sessions.select(session_key, "mmsi"),
        [session_key, "mmsi"],
        "left_anti",
    ).limit(1).count():
        raise RuntimeError(
            f"Missing consolidated session: {session_key}"
        )


def build_session_activity(
    visit_segments,
    visits,
    stop_segments,
    stops,
):
    in_port_stops = stops.filter(
        F.col("stop_location") == "IN_PORT"
    )

    visit_durations = visit_segments.join(
        visits.select(
            "visit_id",
            "mmsi",
            "port_id",
            "is_qualified_visit",
        ),
        ["visit_id", "mmsi", "port_id"],
        "inner",
    )

    stop_durations = stop_segments.join(
        in_port_stops.select(
            "stop_id",
            "mmsi",
            "port_id",
            "is_qualified_stop",
        ),
        ["stop_id", "mmsi"],
        "inner",
    )

    daily_visits = allocate_calendar_durations(
        visit_durations,
        {
            "observed_port_seconds": F.lit(True),
            "qualified_port_seconds": F.col(
                "is_qualified_visit"
            ),
        },
    )

    daily_stops = allocate_calendar_durations(
        stop_durations,
        {
            "in_port_stop_seconds": F.lit(True),
            "qualified_in_port_stop_seconds": F.col(
                "is_qualified_stop"
            ),
        },
    )

    counts = daily_session_counts(
        visits,
        in_port_stops,
    )

    combined = (
        counts.unionByName(
            daily_visits, allowMissingColumns=True
        )
        .unionByName(
            daily_stops, allowMissingColumns=True
        )
    )

    aggregated = combined.groupBy(*DAILY_KEYS).agg(
        *[
            F.coalesce(
                F.sum(name), F.lit(0).cast("long")
            ).alias(name)
            for name in SESSION_COUNTS
        ],
        *[
            F.coalesce(
                F.sum(name), F.lit(0.0)
            ).alias(name)
            for name in SESSION_DURATIONS
        ],
    )

    has_activity = reduce(
        lambda left, right: left | right,
        [F.col(name) != 0 for name in SESSION_METRICS],
    )

    return aggregated.filter(has_activity)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


def build_port_activity(base, session_activity):
    return (
        base.join(session_activity, DAILY_KEYS, "left")
        .fillna(0, subset=SESSION_METRICS)
        .select(*BASE_COLUMNS, *SESSION_METRICS)
    )


def summarize_port_activity(frame):
    invalid = (
        F.col("date_key").isNull()
        | F.col("processing_date").isNull()
        | F.col("port_id").isNull()
        | F.col("batch_id").isNull()
        | F.col("ports_batch_id").isNull()
        | F.col("port_snapshot_date").isNull()
        | (
            F.col("daily_unique_vessels")
            > F.col("matched_observations")
        )
        | (
            F.col("qualified_port_visit_count")
            > F.col("port_visit_count")
        )
        | (
            F.col("port_entry_count")
            > F.col("port_visit_count")
        )
        | (
            F.col("qualified_in_port_stop_count")
            > F.col("in_port_stop_count")
        )
        | (
            F.col("qualified_port_seconds")
            > F.col("observed_port_seconds")
        )
        | (
            F.col("qualified_in_port_stop_seconds")
            > F.col("in_port_stop_seconds")
        )
    )

    for name in BASE_METRICS + SESSION_METRICS:
        invalid = (
            invalid
            | F.col(name).isNull()
            | (F.col(name) < 0)
        )

    for name in SESSION_DURATIONS:
        invalid = (
            invalid
            | F.isnan(name)
            | (F.abs(F.col(name)) == float("inf"))
        )

    return frame.agg(
        F.count("*").alias("rows"),
        F.count_distinct(*DAILY_KEYS).alias("unique_keys"),
        F.count_distinct("port_id").alias("unique_ports"),
        F.count_if(
            F.coalesce(invalid, F.lit(True))
        ).alias("invalid_rows"),
        *[
            F.coalesce(
                F.sum(name), F.lit(0)
            ).alias(name)
            for name in BASE_METRICS + SESSION_METRICS
        ],
    ).first()


def validate_port_reconciliation(activity, vessel_activity):
    shared_metrics = [
        "matched_observations",
        "port_visit_count",
        "qualified_port_visit_count",
        "port_entry_count",
        "port_exit_count",
        "observed_port_seconds",
        "qualified_port_seconds",
        "qualified_in_port_stop_seconds",
    ]

    covered_dates = activity.select("processing_date").distinct()

    actual = activity.groupBy("processing_date").agg(
        *[
            F.sum(name).alias(name)
            for name in shared_metrics
        ]
    )

    expected = (
        vessel_activity.join(
            covered_dates,
            "processing_date",
            "inner",
        )
        .groupBy("processing_date")
        .agg(
            *[
                F.sum(name).alias(name)
                for name in shared_metrics
            ]
        )
    )

    actual_rows = {
        row.processing_date: row.asDict()
        for row in actual.collect()
    }

    expected_rows = {
        row.processing_date: row.asDict()
        for row in expected.collect()
    }

    if actual_rows.keys() != expected_rows.keys():
        raise RuntimeError("Port reconciliation date mismatch")

    for day, values in actual_rows.items():
        for name in shared_metrics:
            observed = values[name]
            reference = expected_rows[day][name]

            if name in SESSION_DURATIONS:
                equal = abs(observed - reference) <= (
                    1e-6 + 1e-12 * abs(reference)
                )
            else:
                equal = observed == reference

            if not equal:
                raise RuntimeError(
                    f"Port reconciliation failed: "
                    f"{day}, {name}: "
                    f"{observed} != {reference}"
                )

    return len(actual_rows)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


import json
from datetime import date
from time import perf_counter
from uuid import uuid4

import notebookutils
from pyspark import StorageLevel
from pyspark.sql import SparkSession


TARGET_TABLE = "gold.fact_port_activity"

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
ports_batch_id = reference["ports_batch_id"]

if (
    not batch_id
    or not ports_batch_id
    or reference["port_snapshot_date"] != parsed_snapshot
):
    raise RuntimeError("Invalid daily traffic lineage")

checkpoint_path = (
    "abfss://maritime-traffic-dev@onelake.dfs.fabric.microsoft.com/"
    "maritime_lakehouse.Lakehouse/Files/_checkpoints/"
    f"gold_port_activity/{uuid4().hex}"
)

current_base = None
session_activity = None
activity = None
result = None

cleanup_warnings = []

try:
    spark.sparkContext.setCheckpointDir(checkpoint_path)

    current_base = build_port_base(
        spark.table("silver.ais_port_matches").filter(day_filter),
        batch_id,
        snapshot_date,
        ports_batch_id,
    ).persist(StorageLevel.MEMORY_AND_DISK)

    daily_metrics = validate_port_base(
        current_base,
        reference["matched_observations"],
    )

    current_daily_base = current_base.select(*BASE_COLUMNS)

    exists = spark.catalog.tableExists(TARGET_TABLE)

    if exists:
        historical_base = (
            spark.table(TARGET_TABLE)
            .filter(~day_filter)
            .select(*BASE_COLUMNS)
        )

        if historical_base.filter(
            ~F.col("port_snapshot_date").eqNullSafe(
                F.lit(parsed_snapshot)
            )
            | ~F.col("ports_batch_id").eqNullSafe(
                F.lit(ports_batch_id)
            )
        ).limit(1).count():
            raise RuntimeError(
                "Port reference changed; rebuild required"
            )

        base = historical_base.unionByName(current_daily_base)

    else:
        base = current_daily_base

    covered_dates = (
        base.select("processing_date")
        .unionByName(
            spark.createDataFrame(
                [(parsed_date,)],
                "processing_date date",
            )
        )
        .distinct()
    )

    traffic_reference = (
        spark.table("gold.fact_daily_traffic")
        .join(covered_dates, "processing_date", "inner")
        .select(
            "processing_date",
            "batch_id",
            "port_snapshot_date",
            "ports_batch_id",
            "matched_observations",
        )
    )

    base_reference = base.groupBy(
        "processing_date",
        "batch_id",
        "port_snapshot_date",
        "ports_batch_id",
    ).agg(
        F.sum("matched_observations").alias("matched_observations"),
    )

    expected_base = traffic_reference.filter(
        F.col("matched_observations") > 0
    )

    if (
        expected_base.exceptAll(
            base_reference
        ).limit(1).count()
        or base_reference.exceptAll(
            expected_base
        ).limit(1).count()
    ):
        raise RuntimeError("Historical port activity mismatch")

    port_dimension = (
        spark.table("gold.dim_port")
        .filter(
            (F.col("snapshot_date") == F.lit(parsed_snapshot))
            & (F.col("ports_batch_id") == ports_batch_id)
        )
        .select("port_id")
    )

    if base.select("port_id").distinct().join(
        port_dimension,
        "port_id",
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Missing port dimension key")

    if base.select("date_key").distinct().join(
        spark.table("gold.dim_date").select("date_key"),
        "date_key",
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Missing date dimension key")

    visit_segments = spark.table("silver.port_visit_segments")
    visits = spark.table("silver.port_visits")

    stop_segments = spark.table("silver.vessel_stop_segments")
    stops = spark.table("silver.vessel_stops")

    validate_session_source(
        visit_segments,
        visits,
        "visit_id",
        snapshot_date,
        ports_batch_id,
    )

    validate_session_source(
        stop_segments,
        stops,
        "stop_id",
        snapshot_date,
        ports_batch_id,
    )

    if visits.filter(
        F.col("port_id").isNull()
    ).limit(1).count():
        raise RuntimeError("Visit without port identifier")

    if stops.filter(
        (F.col("stop_location") == "IN_PORT")
        & F.col("port_id").isNull()
    ).limit(1).count():
        raise RuntimeError("In-port stop without port identifier")

    if visit_segments.join(
        visits.select("visit_id", "mmsi", "port_id"),
        ["visit_id", "mmsi", "port_id"],
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Visit fragment port mismatch")

    session_activity = build_session_activity(
        visit_segments,
        visits,
        stop_segments,
        stops,
    ).persist(StorageLevel.MEMORY_AND_DISK)

    covered_sessions = session_activity.join(
        covered_dates,
        "processing_date",
        "inner",
    )

    # Include session activity even when a port has no AIS matches that day.
    session_only_base = (
        covered_sessions.select(*DAILY_KEYS)
        .join(
            base.select(*DAILY_KEYS),
            DAILY_KEYS,
            "left_anti",
        )
        .join(
            traffic_reference.select(
                "processing_date",
                "batch_id",
                "port_snapshot_date",
                "ports_batch_id",
            ),
            "processing_date",
            "inner",
        )
        .withColumn(
            "date_key",
            F.date_format("processing_date", "yyyyMMdd").cast("int"),
        )
        .withColumn(
            "matched_observations",
            F.lit(0).cast("long"),
        )
        .withColumn(
            "daily_unique_vessels",
            F.lit(0).cast("long"),
        )
        .select(*BASE_COLUMNS)
    )

    # Historical session-only records are rebuilt from current sessions.
    base = (
        base.filter(F.col("matched_observations") > 0)
        .unionByName(
            covered_sessions.select(*DAILY_KEYS)
            .join(
                base.filter(
                    F.col("matched_observations") > 0
                ).select(*DAILY_KEYS),
                DAILY_KEYS,
                "left_anti",
            )
            .join(
                session_only_base.select(*BASE_COLUMNS)
                .unionByName(
                    base.filter(
                        F.col("matched_observations") == 0
                    ).select(*BASE_COLUMNS)
                ),
                DAILY_KEYS,
                "inner",
            )
            .select(*BASE_COLUMNS)
        )
    )

    activity = build_port_activity(
        base,
        session_activity,
    ).checkpoint(eager=True)

    metrics = summarize_port_activity(activity)

    if (
        metrics.rows != metrics.unique_keys
        or metrics.invalid_rows != 0
    ):
        raise RuntimeError("Invalid port activity fact")

    if activity.select("port_id").distinct().join(
        port_dimension,
        "port_id",
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Unknown port in consolidated activity")

    reconciled_days = validate_port_reconciliation(
        activity,
        spark.table("gold.fact_vessel_activity"),
    )

    if exists and spark.table(TARGET_TABLE).dtypes != activity.dtypes:
        raise RuntimeError("Port activity schema mismatch")

    (
        activity.coalesce(1)
        .write.format("delta")
        .mode("overwrite" if exists else "errorifexists")
        .saveAsTable(TARGET_TABLE)
    )

    target = spark.table(TARGET_TABLE)

    if target.dtypes != activity.dtypes:
        raise RuntimeError("Target schema mismatch")

    if (
        target.exceptAll(activity).limit(1).count()
        or activity.exceptAll(target).limit(1).count()
    ):
        raise RuntimeError("Target port activity mismatch")

    target.groupBy("processing_date").agg(
        F.count("*").alias("port_days"),
        F.sum("matched_observations").alias("observations"),
        F.sum("port_visit_count").alias("visits"),
        F.sum("qualified_port_visit_count").alias("qualified_visits"),
        F.sum("in_port_stop_count").alias("stops"),
        F.sum("qualified_in_port_stop_count").alias("qualified_stops"),
        F.round(
            F.sum("observed_port_seconds") / 3600, 2
        ).alias("port_hours"),
        F.round(
            F.sum("qualified_in_port_stop_seconds") / 3600, 2
        ).alias("qualified_stop_hours"),
    ).orderBy("processing_date").show(truncate=False)

    result = {
        "status": "LOADED",
        "processing_date": processing_date,
        "port_snapshot_date": snapshot_date,
        "target_table": TARGET_TABLE,
        "batch_id": batch_id,
        "ports_batch_id": ports_batch_id,
        "daily_base": daily_metrics,
        "consolidated_activity": metrics.asDict(),
        "reconciled_days": reconciled_days,
        "write_mode": "REBUILD" if exists else "CREATE_TABLE",
        "duration_seconds": round(
            perf_counter() - started_at, 2
        ),
    }

finally:
    for frame_name, frame in (
        ("session_activity", session_activity),
        ("current_base", current_base),
    ):
        if frame is not None:
            try:
                frame.unpersist(blocking=True)
            except Exception as exc:
                cleanup_warnings.append(
                    f"Failed to unpersist {frame_name}: {exc}"
                )

    activity = None

    try:
        if notebookutils.fs.exists(checkpoint_path):
            removed = notebookutils.fs.rm(
                checkpoint_path,
                recurse=True,
            )

            if not removed:
                cleanup_warnings.append(
                    f"Failed to remove checkpoint: {checkpoint_path}"
                )

    except Exception as exc:
        cleanup_warnings.append(
            f"Checkpoint cleanup failed: {exc}"
        )

    for warning in cleanup_warnings:
        print(f"WARNING: {warning}")

if result is None:
    raise RuntimeError("Port activity result was not generated")

result["cleanup_warnings"] = cleanup_warnings

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
