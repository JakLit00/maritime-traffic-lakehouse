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


DAILY_KEYS = ["processing_date", "mmsi"]

BASE_METRICS = [
    "observation_count",
    "sog_sum",
    "sog_count",
    "zero_sog_count",
    "valid_segment_count",
    "observed_distance_nm",
    "valid_elapsed_seconds",
    "matched_observations",
    "outside_port_observations",
    "ambiguous_observations",
    "daily_distinct_ports",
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
    "stop_count",
    "qualified_stop_count",
]

SESSION_DURATIONS = [
    "observed_port_seconds",
    "qualified_port_seconds",
    "stationary_seconds",
    "qualified_stop_seconds",
    "qualified_in_port_stop_seconds",
    "qualified_outside_port_stop_seconds",
]

SESSION_METRICS = SESSION_COUNTS + SESSION_DURATIONS


def aggregate_lineage(prefix, timestamp_column, batch_id):
    return [
        F.count_if(
            ~F.col("batch_id").eqNullSafe(F.lit(batch_id))
            | F.col(timestamp_column).isNull()
        ).alias(f"{prefix}_invalid_lineage"),
        F.min(timestamp_column).alias(f"{prefix}_min_load"),
        F.max(timestamp_column).alias(f"{prefix}_max_load"),
    ]


def build_vessel_base(
    positions,
    movements,
    matches,
    batch_id,
    snapshot_date,
    ports_batch_id,
):
    position_daily = positions.groupBy(*DAILY_KEYS).agg(
        F.count("*").alias("observation_count"),
        F.coalesce(
            F.sum("sog"), F.lit(0.0)
        ).alias("sog_sum"),
        F.count("sog").alias("sog_count"),
        F.count_if(
            F.col("sog") == 0
        ).alias("zero_sog_count"),
        *aggregate_lineage(
            "position",
            "silver_loaded_at_utc",
            batch_id,
        ),
    )

    valid = F.col("segment_status") == "VALID"

    movement_daily = movements.groupBy(*DAILY_KEYS).agg(
        F.count("*").alias("movement_rows"),
        F.count_if(valid).alias("valid_segment_count"),
        F.coalesce(
            F.sum(F.when(valid, F.col("valid_distance_nm"))),
            F.lit(0.0),
        ).alias("observed_distance_nm"),
        F.coalesce(
            F.sum(F.when(valid, F.col("valid_elapsed_seconds"))),
            F.lit(0.0),
        ).alias("valid_elapsed_seconds"),
        *aggregate_lineage(
            "movement",
            "source_silver_loaded_at_utc",
            batch_id,
        ),
    )

    match_daily = matches.groupBy(*DAILY_KEYS).agg(
        F.count("*").alias("match_rows"),
        F.count_if(
            F.col("match_status") == "MATCHED"
        ).alias("matched_observations"),
        F.count_if(
            F.col("match_status") == "OUTSIDE_PORT"
        ).alias("outside_port_observations"),
        F.count_if(
            F.col("match_status") == "AMBIGUOUS"
        ).alias("ambiguous_observations"),
        F.count_distinct(
            F.when(
                F.col("match_status") == "MATCHED",
                F.col("port_id"),
            )
        ).alias("daily_distinct_ports"),
        F.count_if(
            ~F.col("port_snapshot_date").eqNullSafe(
                F.lit(snapshot_date).cast("date")
            )
            | ~F.col("ports_batch_id").eqNullSafe(
                F.lit(ports_batch_id)
            )
        ).alias("invalid_port_lineage"),
        *aggregate_lineage(
            "match",
            "source_silver_loaded_at_utc",
            batch_id,
        ),
    )

    joined = (
        position_daily
        .join(movement_daily, DAILY_KEYS, "full")
        .join(match_daily, DAILY_KEYS, "full")
    )

    invalid = (
        F.col("mmsi").isNull()
        | F.col("processing_date").isNull()
        | F.col("observation_count").isNull()
        | (F.col("observation_count") <= 0)
        | ~F.col("observation_count").eqNullSafe(
            F.col("movement_rows")
        )
        | ~F.col("observation_count").eqNullSafe(
            F.col("match_rows")
        )
        | (
            F.col("matched_observations")
            + F.col("outside_port_observations")
            + F.col("ambiguous_observations")
            != F.col("observation_count")
        )
        | (F.col("position_invalid_lineage") != 0)
        | (F.col("movement_invalid_lineage") != 0)
        | (F.col("match_invalid_lineage") != 0)
        | (F.col("invalid_port_lineage") != 0)
        | F.col("position_min_load").isNull()
        | (
            F.col("sog_count")
            > F.col("observation_count")
        )
        | (
            F.col("zero_sog_count")
            > F.col("sog_count")
        )
        | (
            F.col("valid_segment_count")
            > F.col("observation_count")
        )
        | (
            F.col("daily_distinct_ports")
            > F.col("matched_observations")
        )
    )

    for prefix in ["position", "movement", "match"]:
        invalid = (
            invalid
            | ~F.col(f"{prefix}_min_load").eqNullSafe(
                F.col("position_min_load")
            )
            | ~F.col(f"{prefix}_max_load").eqNullSafe(
                F.col("position_min_load")
            )
        )

    return (
        joined.withColumn(
            "date_key",
            F.date_format("processing_date", "yyyyMMdd").cast("int"),
        )
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn(
            "port_snapshot_date",
            F.lit(snapshot_date).cast("date"),
        )
        .withColumn("ports_batch_id", F.lit(ports_batch_id))
        .withColumn(
            "invalid_base",
            F.coalesce(invalid, F.lit(True)),
        )
        .select(*BASE_COLUMNS, "invalid_base")
    )


def validate_vessel_base(frame, daily_reference):
    metrics = frame.agg(
        F.count("*").alias("rows"),
        F.count_distinct(*DAILY_KEYS).alias("unique_keys"),
        F.count_if("invalid_base").alias("invalid_rows"),
        *[
            F.sum(name).alias(name)
            for name in BASE_METRICS
        ],
    ).first()

    if (
        metrics.rows != daily_reference["daily_unique_vessels"]
        or metrics.rows != metrics.unique_keys
        or metrics.invalid_rows != 0
    ):
        raise RuntimeError("Invalid daily vessel activity")

    for name in BASE_METRICS:
        if name == "daily_distinct_ports":
            continue

        actual = metrics[name]
        expected = daily_reference[name]

        if name in {"sog_sum", "observed_distance_nm"}:
            equal = abs(actual - expected) <= (
                1e-8 + 1e-10 * abs(expected)
            )
        else:
            equal = actual == expected

        if not equal:
            raise RuntimeError(
                f"Vessel activity mismatch: {name}: "
                f"{actual} != {expected}"
            )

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
        "mmsi",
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
            "mmsi",
            F.lit(1).cast("long").alias("port_exit_count"),
        )
    )

    stop_starts = stops.select(
        F.col("stop_start_date").alias("processing_date"),
        "mmsi",
        F.lit(1).cast("long").alias("stop_count"),
        F.col("is_qualified_stop").cast("long").alias(
            "qualified_stop_count"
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
            "mmsi",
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

    missing_sessions = fragments.join(
        sessions.select(session_key, "mmsi"),
        [session_key, "mmsi"],
        "left_anti",
    )

    if missing_sessions.limit(1).count():
        raise RuntimeError(
            f"Missing consolidated session: {session_key}"
        )


def build_session_activity(
    visit_segments,
    visits,
    stop_segments,
    stops,
):
    visit_durations = visit_segments.join(
        visits.select(
            "visit_id",
            "mmsi",
            "is_qualified_visit",
        ),
        ["visit_id", "mmsi"],
        "inner",
    )

    stop_durations = stop_segments.join(
        stops.select(
            "stop_id",
            "mmsi",
            "is_qualified_stop",
            "stop_location",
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

    qualified = F.col("is_qualified_stop")

    daily_stops = allocate_calendar_durations(
        stop_durations,
        {
            "stationary_seconds": F.lit(True),
            "qualified_stop_seconds": qualified,
            "qualified_in_port_stop_seconds": (
                qualified
                & (F.col("stop_location") == "IN_PORT")
            ),
            "qualified_outside_port_stop_seconds": (
                qualified
                & (F.col("stop_location") == "OUTSIDE_PORT")
            ),
        },
    )

    counts = daily_session_counts(visits, stops)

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


def build_vessel_activity(base, session_activity):
    return (
        base.join(session_activity, DAILY_KEYS, "left")
        .fillna(0, subset=SESSION_METRICS)
        .select(*BASE_COLUMNS, *SESSION_METRICS)
    )


def summarize_vessel_activity(frame):
    invalid = (
        F.col("date_key").isNull()
        | F.col("mmsi").isNull()
        | (
            F.col("qualified_port_visit_count")
            > F.col("port_visit_count")
        )
        | (
            F.col("port_entry_count")
            > F.col("port_visit_count")
        )
        | (
            F.col("qualified_stop_count")
            > F.col("stop_count")
        )
        | (
            F.col("qualified_port_seconds")
            > F.col("observed_port_seconds")
        )
        | (
            F.col("qualified_stop_seconds")
            > F.col("stationary_seconds")
        )
        | (
            F.col("qualified_in_port_stop_seconds")
            + F.col("qualified_outside_port_stop_seconds")
            > F.col("qualified_stop_seconds")
        )
        | (F.col("observed_port_seconds") > 86400.000001)
        | (F.col("stationary_seconds") > 86400.000001)
    )

    for name in BASE_METRICS + SESSION_METRICS:
        invalid = (
            invalid
            | F.col(name).isNull()
            | (F.col(name) < 0)
        )

    for name in [
        "sog_sum",
        "observed_distance_nm",
        "valid_elapsed_seconds",
        *SESSION_DURATIONS,
    ]:
        invalid = invalid | F.isnan(name)

    return frame.agg(
        F.count("*").alias("rows"),
        F.count_distinct(*DAILY_KEYS).alias("unique_keys"),
        F.count_distinct("mmsi").alias("unique_vessels"),
        F.count_if(
            F.coalesce(invalid, F.lit(True))
        ).alias("invalid_rows"),
        *[
            F.coalesce(
                F.sum(name), F.lit(0)
            ).alias(name)
            for name in [
                "observation_count",
                "valid_segment_count",
                "observed_distance_nm",
                "valid_elapsed_seconds",
                *SESSION_METRICS,
            ]
        ],
    ).first()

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


TARGET_TABLE = "gold.fact_vessel_activity"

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

daily_reference_rows = (
    spark.table("gold.fact_daily_traffic")
    .filter(day_filter)
    .collect()
)

if len(daily_reference_rows) != 1:
    raise RuntimeError("Missing or invalid daily traffic reference")

daily_reference = daily_reference_rows[0].asDict()

batch_id = daily_reference["batch_id"]
ports_batch_id = daily_reference["ports_batch_id"]

if (
    not batch_id
    or not ports_batch_id
    or daily_reference["port_snapshot_date"] != parsed_snapshot
):
    raise RuntimeError("Invalid daily traffic lineage")

run_id = uuid4().hex

checkpoint_path = (
    "abfss://maritime-traffic-dev@onelake.dfs.fabric.microsoft.com/"
    "maritime_lakehouse.Lakehouse/Files/_checkpoints/"
    f"gold_vessel_activity/{run_id}"
)

current_base = None
session_activity = None
activity = None
result = None

cleanup_warnings = []

try:
    spark.sparkContext.setCheckpointDir(checkpoint_path)

    current_base = build_vessel_base(
        spark.table("silver.ais_positions").filter(day_filter),
        spark.table("silver.vessel_movements").filter(day_filter),
        spark.table("silver.ais_port_matches").filter(day_filter),
        batch_id,
        snapshot_date,
        ports_batch_id,
    ).persist(StorageLevel.MEMORY_AND_DISK)

    daily_metrics = validate_vessel_base(
        current_base,
        daily_reference,
    )

    vessel_reference = (
        spark.table("silver.vessels")
        .filter(day_filter)
        .select(
            *DAILY_KEYS,
            "observation_count",
        )
    )

    actual_reference = current_base.select(
        *DAILY_KEYS,
        "observation_count",
    )

    if (
        vessel_reference.exceptAll(
            actual_reference
        ).limit(1).count()
        or actual_reference.exceptAll(
            vessel_reference
        ).limit(1).count()
    ):
        raise RuntimeError("Daily vessel snapshot mismatch")

    current_daily_base = current_base.select(*BASE_COLUMNS)

    exists = spark.catalog.tableExists(TARGET_TABLE)

    if exists:
        existing = spark.table(TARGET_TABLE)

        historical_base = (
            existing.filter(~day_filter)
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

    covered_dates = base.select("processing_date").distinct()

    historical_traffic = (
        spark.table("gold.fact_daily_traffic")
        .join(covered_dates, "processing_date", "inner")
        .select(
            "processing_date",
            "batch_id",
            "port_snapshot_date",
            "ports_batch_id",
            "observation_count",
            F.col("daily_unique_vessels").alias("vessel_days"),
        )
    )

    base_reference = base.groupBy(
        "processing_date",
        "batch_id",
        "port_snapshot_date",
        "ports_batch_id",
    ).agg(
        F.sum("observation_count").alias("observation_count"),
        F.count("*").alias("vessel_days"),
    )

    if (
        historical_traffic.exceptAll(
            base_reference
        ).limit(1).count()
        or base_reference.exceptAll(
            historical_traffic
        ).limit(1).count()
    ):
        raise RuntimeError("Historical vessel activity mismatch")

    if base.select("mmsi").distinct().join(
        spark.table("gold.dim_vessel").select("mmsi"),
        "mmsi",
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Missing vessel dimension key")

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

    if covered_sessions.join(
        base.select(*DAILY_KEYS),
        DAILY_KEYS,
        "left_anti",
    ).limit(1).count():
        raise RuntimeError("Session without daily vessel activity")

    # Break the read dependency before replacing the target table.
    activity = build_vessel_activity(
        base,
        session_activity,
    ).checkpoint(eager=True)

    metrics = summarize_vessel_activity(activity)

    if (
        metrics.rows <= 0
        or metrics.rows != metrics.unique_keys
        or metrics.invalid_rows != 0
    ):
        raise RuntimeError("Invalid vessel activity fact")

    session_reference = covered_sessions.agg(
        *[
            F.coalesce(
                F.sum(name), F.lit(0)
            ).alias(name)
            for name in SESSION_METRICS
        ]
    ).first()

    for name in SESSION_METRICS:
        if abs(metrics[name] - session_reference[name]) > 0.000001:
            raise RuntimeError(
                f"Session activity reconciliation failed: {name}"
            )

    if exists and spark.table(TARGET_TABLE).dtypes != activity.dtypes:
        raise RuntimeError("Vessel activity schema mismatch")

    (
        activity.coalesce(4)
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
        raise RuntimeError("Target vessel activity mismatch")

    target.groupBy("processing_date").agg(
        F.count("*").alias("vessel_days"),
        F.sum("observation_count").alias("observations"),
        F.sum("port_visit_count").alias("visits"),
        F.sum("qualified_port_visit_count").alias(
            "qualified_visits"
        ),
        F.sum("stop_count").alias("stops"),
        F.sum("qualified_stop_count").alias("qualified_stops"),
        F.round(
            F.sum("observed_port_seconds") / 3600, 2
        ).alias("port_hours"),
        F.round(
            F.sum("qualified_stop_seconds") / 3600, 2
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

    # Remove only the checkpoint directory owned by this run.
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
    raise RuntimeError("Vessel activity result was not generated")

result["cleanup_warnings"] = cleanup_warnings

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
