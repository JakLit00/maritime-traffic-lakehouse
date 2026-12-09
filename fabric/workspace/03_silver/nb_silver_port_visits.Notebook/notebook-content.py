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

from pyspark.sql import Window
from pyspark.sql import functions as F


MIN_VISIT_SECONDS = 300
STATIONARY_SPEED_KNOTS = 0.5


def classify_events(current, anchors, snapshot_date):
    sequence = Window.partitionBy("mmsi").orderBy(
        "event_timestamp"
    )

    cumulative = sequence.rowsBetween(
        Window.unboundedPreceding,
        Window.currentRow,
    )

    events = (
        current.withColumn("is_anchor", F.lit(False))
        .unionByName(
            anchors.withColumn("is_anchor", F.lit(True)),
            allowMissingColumns=True,
        )
        .withColumn(
            "prior_event_timestamp",
            F.lag("event_timestamp").over(sequence),
        )
        .withColumn(
            "prior_match_status",
            F.lag("match_status").over(sequence),
        )
        .withColumn(
            "prior_port_id",
            F.lag("port_id").over(sequence),
        )
    )

    matched = F.col("match_status") == "MATCHED"
    valid = F.col("segment_status") == "VALID"
    anchor = F.col("is_anchor")

    same_port = (
        (F.col("prior_match_status") == "MATCHED")
        & (F.col("prior_port_id") == F.col("port_id"))
    )

    events = events.withColumn(
        "continues_visit",
        F.coalesce(
            ~anchor & matched & valid & same_port,
            F.lit(False),
        ),
    )

    events = events.withColumn(
        "start_reason",
        F.when(anchor, "CLOSURE_ONLY")
        .when(~matched, F.lit(None).cast("string"))
        .when(F.col("continues_visit"), "CONTINUATION")
        .when(
            F.col("prior_event_timestamp").isNull(),
            "UNKNOWN_ENTRY",
        )
        .when(~valid, "DISCONTINUITY")
        .when(
            F.col("prior_match_status") == "AMBIGUOUS",
            "AMBIGUOUS_TRANSITION",
        )
        .when(
            F.col("prior_match_status") == "OUTSIDE_PORT",
            "OBSERVED_ENTRY",
        )
        .otherwise("PORT_CHANGE"),
    )

    new_visit_id = F.sha2(
        F.to_json(
            F.struct(
                "mmsi",
                "port_id",
                F.unix_micros("event_timestamp").alias(
                    "event_time_us"
                ),
                F.lit(snapshot_date).alias(
                    "port_snapshot_date"
                ),
            )
        ),
        256,
    )

    events = (
        events.withColumn(
            "visit_seed",
            F.when(anchor, F.col("prior_visit_id"))
            .when(
                matched & ~F.col("continues_visit"),
                new_visit_id,
            ),
        )
        .withColumn(
            "visit_id",
            F.when(
                matched,
                F.last(
                    "visit_seed",
                    ignorenulls=True,
                ).over(cumulative),
            ),
        )
        .withColumn(
            "next_event_timestamp",
            F.lead("event_timestamp").over(sequence),
        )
        .withColumn(
            "next_match_status",
            F.lead("match_status").over(sequence),
        )
        .withColumn(
            "next_segment_status",
            F.lead("segment_status").over(sequence),
        )
        .withColumn(
            "next_continues_visit",
            F.coalesce(
                F.lead("continues_visit").over(sequence),
                F.lit(False),
            ),
        )
    )

    events = events.withColumn(
        "end_reason",
        F.when(~matched, F.lit(None).cast("string"))
        .when(
            F.col("next_continues_visit"),
            F.lit(None).cast("string"),
        )
        .when(
            F.col("next_event_timestamp").isNull() & anchor,
            "NO_NEXT_DAY_OBSERVATION",
        )
        .when(
            F.col("next_event_timestamp").isNull(),
            "DAY_BOUNDARY",
        )
        .when(
            F.col("next_segment_status") != "VALID",
            "DISCONTINUITY",
        )
        .when(
            F.col("next_match_status") == "OUTSIDE_PORT",
            "OBSERVED_EXIT",
        )
        .when(
            F.col("next_match_status") == "AMBIGUOUS",
            "AMBIGUOUS_TRANSITION",
        )
        .otherwise("PORT_CHANGE"),
    )

    calculated_speed = F.when(
        valid & (F.col("valid_elapsed_seconds") > 0),
        F.col("valid_distance_nm")
        * 3600
        / F.col("valid_elapsed_seconds"),
    )

    stationary = F.coalesce(
        F.col("continues_visit")
        & (F.col("sog") <= STATIONARY_SPEED_KNOTS)
        & (F.col("previous_sog") <= STATIONARY_SPEED_KNOTS)
        & (calculated_speed <= STATIONARY_SPEED_KNOTS),
        F.lit(False),
    )

    return (
        events.withColumn(
            "observed_seconds",
            F.when(
                F.col("continues_visit"),
                F.col("valid_elapsed_seconds"),
            ).otherwise(0.0),
        )
        .withColumn(
            "stationary_seconds",
            F.when(
                stationary,
                F.col("valid_elapsed_seconds"),
            ).otherwise(0.0),
        )
    )


def build_daily_segments(events, processing_date):
    anchor = F.col("is_anchor")

    midnight = F.to_timestamp(
        F.lit(processing_date)
    )

    crosses_midnight = (
        F.col("continues_visit")
        & (
            F.to_date("prior_event_timestamp")
            != F.to_date("event_timestamp")
        )
    )

    previous_day_seconds = (
        F.unix_micros(midnight)
        - F.unix_micros("prior_event_timestamp")
    ) / 1000000.0

    fragments = (
        events.filter(
            (F.col("match_status") == "MATCHED")
            & (
                ~anchor
                | ~F.col("next_continues_visit")
            )
        )
        .withColumn(
            "previous_day_seconds",
            F.when(
                crosses_midnight,
                previous_day_seconds,
            ).otherwise(0.0),
        )
        .withColumn(
            "previous_day_stationary_seconds",
            F.when(
                crosses_midnight
                & (F.col("stationary_seconds") > 0),
                previous_day_seconds,
            ).otherwise(0.0),
        )
        .groupBy("visit_id", "mmsi", "port_id")
        .agg(
            F.min(
                F.when(~anchor, F.col("event_timestamp"))
            ).alias("first_seen_utc"),
            F.max(
                F.when(~anchor, F.col("event_timestamp"))
            ).alias("last_seen_utc"),
            F.count_if(~anchor).alias("observation_count"),
            F.sum("observed_seconds").alias(
                "observed_duration_seconds"
            ),
            F.sum("stationary_seconds").alias(
                "stationary_candidate_seconds"
            ),
            F.sum("previous_day_seconds").alias(
                "previous_day_seconds"
            ),
            F.sum(
                "previous_day_stationary_seconds"
            ).alias("previous_day_stationary_seconds"),
            F.count_if(crosses_midnight).alias(
                "cross_day_continuations"
            ),
            F.min_by(
                "start_reason", "event_timestamp"
            ).alias("start_reason"),
            F.max_by(
                "end_reason", "event_timestamp"
            ).alias("end_reason"),
            F.max_by(
                "next_event_timestamp",
                "event_timestamp",
            ).alias("end_evidence_timestamp"),
        )
    )

    return (
        fragments.withColumn(
            "processing_date",
            F.lit(processing_date).cast("date"),
        )
        .withColumn(
            "is_closure_only",
            F.col("observation_count") == 0,
        )
        .select(
            "processing_date",
            "visit_id",
            "mmsi",
            "port_id",
            "first_seen_utc",
            "last_seen_utc",
            "observation_count",
            "observed_duration_seconds",
            "stationary_candidate_seconds",
            "previous_day_seconds",
            "previous_day_stationary_seconds",
            "cross_day_continuations",
            "start_reason",
            "end_reason",
            "end_evidence_timestamp",
            "is_closure_only",
        )
    )


def consolidate_visits(segments):
    return (
        segments.groupBy(
            "visit_id",
            "mmsi",
            "port_id",
        )
        .agg(
            F.min("first_seen_utc").alias(
                "first_seen_utc"
            ),
            F.max("last_seen_utc").alias(
                "last_seen_utc"
            ),
            F.sum("observation_count").alias(
                "observation_count"
            ),
            F.sum("observed_duration_seconds").alias(
                "observed_duration_seconds"
            ),
            F.sum("stationary_candidate_seconds").alias(
                "stationary_candidate_seconds"
            ),
            F.min_by(
                "start_reason", "processing_date"
            ).alias("start_reason"),
            F.max_by(
                "end_reason", "processing_date"
            ).alias("end_reason"),
            F.max_by(
                "end_evidence_timestamp",
                "processing_date",
            ).alias("end_evidence_timestamp"),
            F.max("processing_date").alias(
                "last_processed_date"
            ),
        )
        .withColumn(
            "visit_start_date",
            F.to_date("first_seen_utc"),
        )
        .withColumn(
            "is_cross_day",
            F.to_date("first_seen_utc")
            != F.to_date("last_seen_utc"),
        )
        .withColumn(
            "is_qualified_visit",
            F.col("observed_duration_seconds")
            >= MIN_VISIT_SECONDS,
        )
        .withColumn(
            "observed_entry_detected",
            F.col("start_reason") == "OBSERVED_ENTRY",
        )
        .withColumn(
            "observed_exit_detected",
            F.col("end_reason") == "OBSERVED_EXIT",
        )
        .withColumn(
            "visit_status",
            F.when(
                F.col("end_reason") == "DAY_BOUNDARY",
                "OPEN_AT_BOUNDARY",
            )
            .when(
                F.col("observed_exit_detected"),
                "ENDED_OBSERVED",
            )
            .otherwise("ENDED_UNCERTAIN"),
        )
    )

# CELL ********************

from pyspark.sql import functions as F


EVENT_KEYS = [
    "processing_date",
    "mmsi",
    "event_timestamp",
]


def read_matches(spark, day, snapshot_date, ports_batch_id):
    day_filter = (
        F.col("processing_date") == F.lit(day).cast("date")
    )

    quality = (
        spark.table("silver.ais_position_quality")
        .filter(day_filter)
        .select("accepted_rows", "batch_id")
        .collect()
    )

    matches = (
        spark.table("silver.ais_port_matches")
        .filter(day_filter)
        .select(
            *EVENT_KEYS,
            "port_id",
            "match_status",
            "batch_id",
            "port_snapshot_date",
            "ports_batch_id",
            "source_silver_loaded_at_utc",
        )
    )

    if not quality:
        if matches.limit(1).count():
            raise RuntimeError(f"Missing AIS quality: {day}")

        return matches, None

    if len(quality) != 1:
        raise RuntimeError(f"Invalid AIS quality: {day}")

    source = quality[0]

    metrics = matches.agg(
        F.count("*").alias("observations"),
        F.count_distinct(
            "mmsi", "event_timestamp"
        ).alias("unique_keys"),
        F.count_if(
            F.col("match_status") == "MATCHED"
        ).alias("matched_observations"),
        F.count_if(
            ~F.col("batch_id").eqNullSafe(
                F.lit(source.batch_id)
            )
            | ~F.col("port_snapshot_date").eqNullSafe(
                F.lit(snapshot_date).cast("date")
            )
            | ~F.col("ports_batch_id").eqNullSafe(
                F.lit(ports_batch_id)
            )
        ).alias("invalid_lineage"),
    ).first()

    if (
        source.accepted_rows <= 0
        or not source.batch_id
        or metrics.observations != source.accepted_rows
        or metrics.unique_keys != metrics.observations
        or metrics.invalid_lineage != 0
    ):
        raise RuntimeError(f"Spatial source mismatch: {day}")

    return matches, {
        "batch_id": source.batch_id,
        **metrics.asDict(),
    }


def read_daily_events(spark, matches, day):
    movements = (
        spark.table("silver.vessel_movements")
        .filter(
            F.col("processing_date")
            == F.lit(day).cast("date")
        )
        .select(
            *EVENT_KEYS,
            "previous_timestamp",
            "segment_status",
            "valid_elapsed_seconds",
            "valid_distance_nm",
            "sog",
            "previous_sog",
            F.col("batch_id").alias("movement_batch_id"),
            F.col("source_silver_loaded_at_utc").alias(
                "movement_source_load_time"
            ),
        )
    )

    return (
        matches.join(movements, EVENT_KEYS, "left")
        .withColumn(
            "valid_source_lineage",
            F.col("batch_id").eqNullSafe(
                F.col("movement_batch_id")
            )
            & F.col("source_silver_loaded_at_utc").eqNullSafe(
                F.col("movement_source_load_time")
            ),
        )
        .select(
            *EVENT_KEYS,
            "port_id",
            "match_status",
            "previous_timestamp",
            "segment_status",
            "valid_elapsed_seconds",
            "valid_distance_nm",
            "sog",
            "previous_sog",
            "valid_source_lineage",
        )
    )


def restore_anchors(previous_matches, previous_fragments):
    anchors = (
        previous_matches.groupBy("mmsi")
        .agg(
            F.max_by(
                F.struct(
                    "event_timestamp",
                    "match_status",
                    "port_id",
                ),
                "event_timestamp",
            ).alias("anchor")
        )
        .select("mmsi", "anchor.*")
    )

    open_visits = (
        previous_fragments.filter(
            F.col("end_reason") == "DAY_BOUNDARY"
        )
        .select(
            "mmsi",
            F.col("visit_id").alias("prior_visit_id"),
            F.col("port_id").alias("open_port_id"),
            F.col("last_seen_utc").alias("open_last_seen"),
        )
    )

    restored = anchors.join(
        open_visits, "mmsi", "full"
    )

    invalid = restored.filter(
        F.col("event_timestamp").isNull()
        | (
            (F.col("match_status") == "MATCHED")
            & (
                F.col("prior_visit_id").isNull()
                | ~F.col("port_id").eqNullSafe(
                    F.col("open_port_id")
                )
                | ~F.col("event_timestamp").eqNullSafe(
                    F.col("open_last_seen")
                )
            )
        )
        | (
            (F.col("match_status") != "MATCHED")
            & F.col("prior_visit_id").isNotNull()
        )
    )

    if invalid.limit(1).count():
        raise RuntimeError("Invalid previous-day visit state")

    metrics = restored.agg(
        F.count("*").alias("anchors"),
        F.count_distinct("mmsi").alias("unique_vessels"),
    ).first()

    if metrics.anchors != metrics.unique_vessels:
        raise RuntimeError("Duplicate previous-day anchors")

    return restored.select(
        "mmsi",
        "event_timestamp",
        "match_status",
        "port_id",
        "prior_visit_id",
    )


def validate_events(events, source_metrics):
    metrics = (
        events.filter(~F.col("is_anchor"))
        .agg(
            F.count("*").alias("observations"),
            F.count_distinct(
                "mmsi", "event_timestamp"
            ).alias("unique_keys"),
            F.count_if(
                F.col("match_status") == "MATCHED"
            ).alias("matched_observations"),
            F.count_if(
                F.col("segment_status").isNull()
            ).alias("missing_movements"),
            F.count_if(
                ~F.col("previous_timestamp").eqNullSafe(
                    F.col("prior_event_timestamp")
                )
            ).alias("anchor_mismatches"),
            F.count_if(
                (F.col("match_status") == "MATCHED")
                & F.col("visit_id").isNull()
            ).alias("missing_visit_ids"),
            F.count_if(
                ~F.coalesce(
                    F.col("valid_source_lineage"),
                    F.lit(False),
                )
            ).alias("invalid_source_lineage"),
        )
        .first()
    )

    if (
        metrics.observations != source_metrics["observations"]
        or metrics.unique_keys != metrics.observations
        or metrics.matched_observations
        != source_metrics["matched_observations"]
        or metrics.missing_movements != 0
        or metrics.anchor_mismatches != 0
        or metrics.missing_visit_ids != 0
        or metrics.invalid_source_lineage != 0
    ):
        raise RuntimeError("Port event reconciliation failed")

    return metrics.asDict()


def summarize_fragments(frame):
    invalid = (
        F.col("visit_id").isNull()
        | F.col("port_id").isNull()
        | F.col("mmsi").isNull()
        | F.col("start_reason").isNull()
        | F.col("end_reason").isNull()
        | (F.col("observation_count") < 0)
        | (F.col("observed_duration_seconds") < 0)
        | (F.col("stationary_candidate_seconds") < 0)
        | (
            F.col("stationary_candidate_seconds")
            > F.col("observed_duration_seconds")
        )
        | (
            F.col("previous_day_seconds")
            > F.col("observed_duration_seconds")
        )
        | (
            F.col("previous_day_stationary_seconds")
            > F.col("stationary_candidate_seconds")
        )
        | (
            F.col("is_closure_only")
            & (
                (F.col("observation_count") != 0)
                | (F.col("observed_duration_seconds") != 0)
                | F.col("first_seen_utc").isNotNull()
                | F.col("last_seen_utc").isNotNull()
            )
        )
        | (
            ~F.col("is_closure_only")
            & (
                (F.col("observation_count") <= 0)
                | F.col("first_seen_utc").isNull()
                | F.col("last_seen_utc").isNull()
                | (
                    F.col("first_seen_utc")
                    > F.col("last_seen_utc")
                )
            )
        )
    )

    return frame.agg(
        F.count("*").alias("fragment_rows"),
        F.count_distinct(
            "processing_date", "visit_id"
        ).alias("unique_fragment_keys"),
        F.count_if(
            "is_closure_only"
        ).alias("closure_only"),
        F.coalesce(
            F.sum("observation_count"), F.lit(0)
        ).alias("observations"),
        F.coalesce(
            F.sum("cross_day_continuations"), F.lit(0)
        ).alias("cross_day_continuations"),
        F.count_if(
            F.col("start_reason").isin(
                "UNKNOWN_ENTRY",
                "OBSERVED_ENTRY",
                "DISCONTINUITY",
                "PORT_CHANGE",
                "AMBIGUOUS_TRANSITION",
            )
        ).alias("new_visits"),
        F.count_if(
            F.col("start_reason") == "OBSERVED_ENTRY"
        ).alias("observed_entries"),
        F.count_if(
            F.col("end_reason") == "OBSERVED_EXIT"
        ).alias("observed_exits"),
        F.count_if(
            F.coalesce(invalid, F.lit(True))
        ).alias("invalid_fragments"),
    ).first()


def summarize_visits(frame):
    duration = (
        F.unix_micros("last_seen_utc")
        - F.unix_micros("first_seen_utc")
    ) / 1000000.0

    invalid = (
        F.col("visit_id").isNull()
        | F.col("first_seen_utc").isNull()
        | F.col("last_seen_utc").isNull()
        | F.col("start_reason").isNull()
        | F.col("end_reason").isNull()
        | F.col("start_reason").isin(
            "CONTINUATION", "CLOSURE_ONLY"
        )
        | (F.col("observation_count") <= 0)
        | (F.col("observed_duration_seconds") < 0)
        | (F.col("stationary_candidate_seconds") < 0)
        | (
            F.col("stationary_candidate_seconds")
            > F.col("observed_duration_seconds")
        )
        | (
            F.abs(
                duration - F.col("observed_duration_seconds")
            ) > 0.000001
        )
    )

    return frame.agg(
        F.count("*").alias("visits"),
        F.count_distinct("visit_id").alias("unique_visit_ids"),
        F.coalesce(
            F.sum("observation_count"), F.lit(0)
        ).alias("observations"),
        F.count_if(
            "is_qualified_visit"
        ).alias("qualified_visits"),
        F.count_if(
            "is_cross_day"
        ).alias("cross_day_visits"),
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
            F.col("visit_status") == "ENDED_UNCERTAIN"
        ).alias("uncertain_endings"),
        F.count_if(
            F.coalesce(invalid, F.lit(True))
        ).alias("invalid_visits"),
        F.coalesce(
            F.round(
                F.sum("observed_duration_seconds") / 3600,
                2,
            ),
            F.lit(0.0),
        ).alias("observed_hours"),
        F.coalesce(
            F.round(
                F.sum("stationary_candidate_seconds") / 3600,
                2,
            ),
            F.lit(0.0),
        ).alias("stationary_candidate_hours"),
    ).first()

# CELL ********************

import json
from datetime import date, datetime, timedelta, timezone
from time import perf_counter

import notebookutils
from pyspark import StorageLevel
from pyspark.sql import SparkSession


SEGMENTS_TABLE = "silver.port_visit_segments"
VISITS_TABLE = "silver.port_visits"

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
loaded_at = datetime.now(timezone.utc)

previous_date = parsed_date - timedelta(days=1)

day_filter = F.col("processing_date") == F.lit(parsed_date)

previous_filter = (
    F.col("processing_date") == F.lit(previous_date)
)

port_reference = (
    spark.table("silver.ports")
    .filter(F.col("snapshot_date") == F.lit(parsed_snapshot))
    .agg(
        F.count("*").alias("features"),
        F.count_distinct("port_id").alias("unique_ports"),
        F.count_distinct("batch_id").alias("batch_count"),
        F.min("batch_id").alias("batch_id"),
        F.count_if(
            F.col("batch_id").isNull()
        ).alias("missing_batch_id"),
    )
    .first()
)

if (
    port_reference.features <= 0
    or port_reference.features != port_reference.unique_ports
    or port_reference.batch_count != 1
    or port_reference.missing_batch_id != 0
):
    raise RuntimeError("Invalid port reference")

ports_batch_id = port_reference.batch_id

current_matches, source_metrics = read_matches(
    spark,
    processing_date,
    snapshot_date,
    ports_batch_id,
)

if source_metrics is None:
    raise RuntimeError("Missing current-day spatial matches")

previous_matches, previous_metrics = read_matches(
    spark,
    previous_date.isoformat(),
    snapshot_date,
    ports_batch_id,
)

existing = (
    spark.table(SEGMENTS_TABLE)
    if spark.catalog.tableExists(SEGMENTS_TABLE)
    else None
)

if existing is not None:
    invalid_snapshot = existing.filter(
        ~F.col("port_snapshot_date").eqNullSafe(
            F.lit(parsed_snapshot)
        )
        | ~F.col("ports_batch_id").eqNullSafe(
            F.lit(ports_batch_id)
        )
    )

    if invalid_snapshot.limit(1).count():
        raise RuntimeError(
            "Port reference changed; rebuild required"
        )

if previous_metrics is None:
    if (
        existing is not None
        and existing.filter(
            F.col("processing_date") < F.lit(parsed_date)
        ).limit(1).count()
    ):
        raise RuntimeError(
            "Missing previous day in processed range"
        )

    anchors = (
        previous_matches.select(
            "mmsi",
            "event_timestamp",
            "match_status",
            "port_id",
        )
        .withColumn(
            "prior_visit_id",
            F.lit(None).cast("string"),
        )
    )

else:
    if existing is None:
        raise RuntimeError(
            "Previous-day visit fragments are missing"
        )

    previous_fragments = existing.filter(previous_filter)

    previous_summary = summarize_fragments(previous_fragments)

    if (
        previous_summary.fragment_rows == 0
        or previous_summary.fragment_rows
        != previous_summary.unique_fragment_keys
        or previous_summary.observations
        != previous_metrics["matched_observations"]
        or previous_summary.invalid_fragments != 0
        or previous_fragments.filter(
            ~F.col("batch_id").eqNullSafe(
                F.lit(previous_metrics["batch_id"])
            )
        ).limit(1).count()
    ):
        raise RuntimeError(
            "Previous-day fragments failed reconciliation"
        )

    anchors = restore_anchors(
        previous_matches,
        previous_fragments,
    )

current = read_daily_events(
    spark,
    current_matches,
    processing_date,
)

events = None
fragments = None
visits = None

try:
    events = classify_events(
        current,
        anchors,
        snapshot_date,
    ).persist(StorageLevel.MEMORY_AND_DISK)

    event_metrics = validate_events(
        events,
        source_metrics,
    )

    fragments = (
        build_daily_segments(
            events,
            processing_date,
        )
        .withColumn(
            "port_snapshot_date",
            F.lit(parsed_snapshot),
        )
        .withColumn(
            "batch_id",
            F.lit(source_metrics["batch_id"]),
        )
        .withColumn(
            "ports_batch_id",
            F.lit(ports_batch_id),
        )
        .withColumn(
            "silver_loaded_at_utc",
            F.lit(loaded_at),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    fragment_metrics = summarize_fragments(fragments)

    if (
        fragment_metrics.fragment_rows == 0
        or fragment_metrics.fragment_rows
        != fragment_metrics.unique_fragment_keys
        or fragment_metrics.observations
        != source_metrics["matched_observations"]
        or fragment_metrics.invalid_fragments != 0
    ):
        raise RuntimeError("Daily fragment reconciliation failed")

    events.unpersist(blocking=True)
    events = None

    if existing is not None:
        if existing.dtypes != fragments.dtypes:
            raise RuntimeError("Fragment schema mismatch")

        has_future = existing.filter(
            F.col("processing_date") > F.lit(parsed_date)
        ).limit(1).count() > 0

        if has_future:
            # Historical changes may invalidate downstream visit IDs.
            columns = [
                name for name in fragments.columns
                if name != "silver_loaded_at_utc"
            ]

            old_day = existing.filter(day_filter).select(*columns)
            new_day = fragments.select(*columns)

            if (
                old_day.exceptAll(new_day).limit(1).count()
                or new_day.exceptAll(old_day).limit(1).count()
            ):
                raise RuntimeError(
                    "Historical visit fragments changed; "
                    "dependent dates must be rebuilt"
                )

        all_fragments = (
            existing.filter(~day_filter)
            .unionByName(fragments)
        )

        segment_write_mode = "REPLACE_DAY"

    else:
        all_fragments = fragments
        segment_write_mode = "CREATE_TABLE"

    all_fragment_metrics = summarize_fragments(
        all_fragments
    )

    visits = (
        consolidate_visits(all_fragments)
        .withColumn(
            "port_snapshot_date",
            F.lit(parsed_snapshot),
        )
        .withColumn(
            "ports_batch_id",
            F.lit(ports_batch_id),
        )
        .withColumn(
            "silver_loaded_at_utc",
            F.lit(loaded_at),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    visit_metrics = summarize_visits(visits)

    if (
        all_fragment_metrics.fragment_rows
        != all_fragment_metrics.unique_fragment_keys
        or all_fragment_metrics.invalid_fragments != 0
        or visit_metrics.visits != visit_metrics.unique_visit_ids
        or visit_metrics.visits != all_fragment_metrics.new_visits
        or visit_metrics.observations
        != all_fragment_metrics.observations
        or visit_metrics.observed_entries
        != all_fragment_metrics.observed_entries
        or visit_metrics.observed_exits
        != all_fragment_metrics.observed_exits
        or (
            visit_metrics.observed_exits
            + visit_metrics.open_visits
            + visit_metrics.uncertain_endings
        ) != visit_metrics.visits
        or visit_metrics.invalid_visits != 0
    ):
        raise RuntimeError("Consolidated visit reconciliation failed")

    visits_exists = spark.catalog.tableExists(VISITS_TABLE)

    if (
        visits_exists
        and spark.table(VISITS_TABLE).dtypes != visits.dtypes
    ):
        raise RuntimeError("Visit schema mismatch")

    if existing is None:
        (
            fragments.coalesce(4)
            .write.format("delta")
            .mode("errorifexists")
            .saveAsTable(SEGMENTS_TABLE)
        )

    else:
        (
            fragments.coalesce(4)
            .write.format("delta")
            .mode("overwrite")
            .option(
                "replaceWhere",
                f"processing_date = DATE '{processing_date}'",
            )
            .saveAsTable(SEGMENTS_TABLE)
        )

    (
        visits.coalesce(4)
        .write.format("delta")
        .mode("overwrite" if visits_exists else "errorifexists")
        .saveAsTable(VISITS_TABLE)
    )

    target_fragments = spark.table(SEGMENTS_TABLE)
    target_visits = spark.table(VISITS_TABLE)

    if (
        target_fragments.dtypes != fragments.dtypes
        or target_visits.dtypes != visits.dtypes
    ):
        raise RuntimeError("Target schema validation failed")

    if (
        summarize_fragments(
            target_fragments.filter(day_filter)
        ) != fragment_metrics
        or summarize_fragments(
            target_fragments
        ) != all_fragment_metrics
        or summarize_visits(
            target_visits
        ) != visit_metrics
    ):
        raise RuntimeError("Target visit reconciliation failed")

    result = {
        "status": "LOADED",
        "processing_date": processing_date,
        "previous_date_available": previous_metrics is not None,
        "port_snapshot_date": snapshot_date,
        "batch_id": source_metrics["batch_id"],
        "ports_batch_id": ports_batch_id,
        "events": event_metrics,
        "daily_fragments": fragment_metrics.asDict(),
        "consolidated_visits": visit_metrics.asDict(),
        "segment_write_mode": segment_write_mode,
        "visit_write_mode": (
            "REBUILD" if visits_exists else "CREATE_TABLE"
        ),
        "duration_seconds": round(
            perf_counter() - started_at, 2
        ),
    }

finally:
    if events is not None:
        events.unpersist(blocking=True)

    if fragments is not None:
        fragments.unpersist(blocking=True)

    if visits is not None:
        visits.unpersist(blocking=True)

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))
