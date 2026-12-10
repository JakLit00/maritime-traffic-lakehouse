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


STATIONARY_SPEED_KNOTS = 0.5
MIN_STOP_SECONDS = 900


def stationary_condition():
    return F.coalesce(
        (F.col("segment_status") == "VALID")
        & (F.col("valid_elapsed_seconds") > 0)
        & (F.col("sog") <= STATIONARY_SPEED_KNOTS)
        & (F.col("previous_sog") <= STATIONARY_SPEED_KNOTS)
        & (
            F.col("valid_distance_nm") * 3600
            / F.col("valid_elapsed_seconds")
            <= STATIONARY_SPEED_KNOTS
        ),
        F.lit(False),
    )


def restore_stop_anchors(previous_source, previous_fragments):
    anchors = (
        previous_source
        .withColumn(
            "stationary_candidate",
            stationary_condition(),
        )
        .groupBy("mmsi")
        .agg(
            F.max_by(
                F.struct(
                    "event_timestamp",
                    "match_status",
                    "port_id",
                    "stationary_candidate",
                ),
                "event_timestamp",
            ).alias("anchor")
        )
        .select("mmsi", "anchor.*")
    )

    open_stops = (
        previous_fragments.filter(
            F.col("end_reason") == "DAY_BOUNDARY"
        )
        .select(
            "mmsi",
            F.col("stop_id").alias("prior_stop_id"),
            F.col("last_seen_utc").alias("open_last_seen"),
        )
    )

    restored = anchors.join(
        open_stops, "mmsi", "full"
    )

    invalid = restored.filter(
        F.col("event_timestamp").isNull()
        | (
            F.col("stationary_candidate")
            & (
                F.col("prior_stop_id").isNull()
                | ~F.col("event_timestamp").eqNullSafe(
                    F.col("open_last_seen")
                )
            )
        )
        | (
            ~F.col("stationary_candidate")
            & F.col("prior_stop_id").isNotNull()
        )
    )

    if invalid.limit(1).count():
        raise RuntimeError("Invalid previous-day stop state")

    metrics = restored.agg(
        F.count("*").alias("anchors"),
        F.count_distinct("mmsi").alias("unique_vessels"),
    ).first()

    if metrics.anchors != metrics.unique_vessels:
        raise RuntimeError("Duplicate stop anchors")

    return restored.select(
        "mmsi",
        "event_timestamp",
        "match_status",
        "port_id",
        "prior_stop_id",
    )


def classify_stop_events(current, anchors, snapshot_date):
    sequence = Window.partitionBy("mmsi").orderBy(
        "event_timestamp"
    )

    cumulative = sequence.rowsBetween(
        Window.unboundedPreceding,
        Window.currentRow,
    )

    anchor = F.col("is_anchor")

    events = (
        current.withColumn("is_anchor", F.lit(False))
        .unionByName(
            anchors.withColumn("is_anchor", F.lit(True)),
            allowMissingColumns=True,
        )
        .withColumn(
            "stationary_candidate",
            F.when(
                anchor,
                F.col("prior_stop_id").isNotNull(),
            ).otherwise(stationary_condition()),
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
        .withColumn(
            "prior_stationary",
            F.lag(
                "stationary_candidate", 1, False
            ).over(sequence),
        )
    )

    stationary = F.col("stationary_candidate")

    events = events.withColumn(
        "starts_stop",
        ~anchor
        & stationary
        & ~F.col("prior_stationary"),
    )

    new_stop_id = F.sha2(
        F.to_json(
            F.struct(
                "mmsi",
                F.unix_micros(
                    "previous_timestamp"
                ).alias("start_time_us"),
                F.lit(snapshot_date).alias(
                    "port_snapshot_date"
                ),
            )
        ),
        256,
    )

    events = (
        events.withColumn(
            "stop_seed",
            F.when(anchor, F.col("prior_stop_id"))
            .when(F.col("starts_stop"), new_stop_id),
        )
        .withColumn(
            "stop_id",
            F.when(
                stationary,
                F.last(
                    "stop_seed", ignorenulls=True
                ).over(cumulative),
            ),
        )
        .withColumn(
            "speed_missing",
            F.col("sog").isNull()
            | F.col("previous_sog").isNull()
            | F.col("valid_distance_nm").isNull(),
        )
        .withColumn(
            "next_event_timestamp",
            F.lead("event_timestamp").over(sequence),
        )
        .withColumn(
            "next_stationary",
            F.coalesce(
                F.lead(
                    "stationary_candidate"
                ).over(sequence),
                F.lit(False),
            ),
        )
        .withColumn(
            "next_segment_status",
            F.lead("segment_status").over(sequence),
        )
        .withColumn(
            "next_speed_missing",
            F.lead("speed_missing").over(sequence),
        )
    )

    events = events.withColumn(
        "end_reason",
        F.when(~stationary, F.lit(None).cast("string"))
        .when(
            F.col("next_stationary"),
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
            F.col("next_speed_missing"),
            "MISSING_SPEED",
        )
        .otherwise("NON_STATIONARY"),
    )

    return events.withColumn(
        "interval_location",
        F.when(
            anchor | ~stationary,
            F.lit(None).cast("string"),
        )
        .when(
            (F.col("match_status") == "AMBIGUOUS")
            | (
                F.col("prior_match_status")
                == "AMBIGUOUS"
            ),
            "AMBIGUOUS",
        )
        .when(
            (F.col("match_status") == "MATCHED")
            & (F.col("prior_match_status") == "MATCHED")
            & (
                F.col("port_id")
                == F.col("prior_port_id")
            ),
            "IN_PORT",
        )
        .when(
            (F.col("match_status") == "OUTSIDE_PORT")
            & (
                F.col("prior_match_status")
                == "OUTSIDE_PORT"
            ),
            "OUTSIDE_PORT",
        )
        .otherwise("MIXED"),
    )


def build_daily_stop_segments(events, processing_date):
    anchor = F.col("is_anchor")

    midnight = F.to_timestamp(
        F.lit(processing_date)
    )

    crosses_midnight = (
        ~anchor
        & (
            F.to_date("previous_timestamp")
            != F.to_date("event_timestamp")
        )
    )

    previous_day_seconds = (
        F.unix_micros(midnight)
        - F.unix_micros("previous_timestamp")
    ) / 1000000.0

    fragments = (
        events.filter(
            F.col("stationary_candidate")
            & (
                ~anchor | ~F.col("next_stationary")
            )
        )
        .withColumn(
            "previous_day_seconds",
            F.when(
                crosses_midnight,
                previous_day_seconds,
            ).otherwise(0.0),
        )
        .groupBy("stop_id", "mmsi")
        .agg(
            F.min(
                F.when(
                    ~anchor,
                    F.col("previous_timestamp"),
                )
            ).alias("first_seen_utc"),
            F.max(
                F.when(
                    ~anchor,
                    F.col("event_timestamp"),
                )
            ).alias("last_seen_utc"),
            F.count_if(~anchor).alias("segment_count"),
            F.sum(
                F.when(
                    ~anchor,
                    F.col("valid_elapsed_seconds"),
                ).otherwise(0.0)
            ).alias("observed_duration_seconds"),
            F.sum(
                F.when(
                    ~anchor,
                    F.col("valid_distance_nm"),
                ).otherwise(0.0)
            ).alias("observed_distance_nm"),
            F.sum(
                "previous_day_seconds"
            ).alias("previous_day_seconds"),
            F.count_if(
                crosses_midnight
            ).alias("cross_day_segments"),
            F.count_if(
                crosses_midnight
                & F.col("prior_stationary")
            ).alias("cross_day_continuations"),
            F.count_if(
                "starts_stop"
            ).alias("new_stops"),
            F.count_if(
                F.col("interval_location") == "IN_PORT"
            ).alias("in_port_segments"),
            F.count_if(
                F.col("interval_location") == "OUTSIDE_PORT"
            ).alias("outside_port_segments"),
            F.count_if(
                F.col("interval_location") == "AMBIGUOUS"
            ).alias("ambiguous_segments"),
            F.count_if(
                F.col("interval_location") == "MIXED"
            ).alias("mixed_segments"),
            F.min(
                F.when(
                    F.col("interval_location") == "IN_PORT",
                    F.col("port_id"),
                )
            ).alias("min_port_id"),
            F.max(
                F.when(
                    F.col("interval_location") == "IN_PORT",
                    F.col("port_id"),
                )
            ).alias("max_port_id"),
            F.max_by(
                "end_reason", "event_timestamp"
            ).alias("end_reason"),
            F.max_by(
                "next_event_timestamp", "event_timestamp"
            ).alias("end_evidence_timestamp"),
        )
    )

    return (
        fragments
        .withColumn(
            "processing_date",
            F.lit(processing_date).cast("date"),
        )
        .withColumn(
            "is_closure_only",
            F.col("segment_count") == 0,
        )
    )


def consolidate_stops(fragments):
    stops = fragments.groupBy(
        "stop_id", "mmsi"
    ).agg(
        F.min("first_seen_utc").alias("first_seen_utc"),
        F.max("last_seen_utc").alias("last_seen_utc"),
        F.sum("segment_count").alias("segment_count"),
        F.sum("observed_duration_seconds").alias(
            "observed_duration_seconds"
        ),
        F.sum("observed_distance_nm").alias(
            "observed_distance_nm"
        ),
        F.sum("new_stops").alias("new_stops"),
        F.sum("in_port_segments").alias("in_port_segments"),
        F.sum("outside_port_segments").alias(
            "outside_port_segments"
        ),
        F.sum("ambiguous_segments").alias(
            "ambiguous_segments"
        ),
        F.sum("mixed_segments").alias("mixed_segments"),
        F.min("min_port_id").alias("min_port_id"),
        F.max("max_port_id").alias("max_port_id"),
        F.max_by(
            "end_reason", "processing_date"
        ).alias("end_reason"),
        F.max_by(
            "end_evidence_timestamp", "processing_date"
        ).alias("end_evidence_timestamp"),
        F.max("processing_date").alias(
            "last_processed_date"
        ),
    )

    return (
        stops.withColumn(
            "stop_location",
            F.when(
                F.col("ambiguous_segments") > 0,
                "AMBIGUOUS",
            )
            .when(
                (
                    F.col("in_port_segments")
                    == F.col("segment_count")
                )
                & (
                    F.col("min_port_id")
                    == F.col("max_port_id")
                ),
                "IN_PORT",
            )
            .when(
                F.col("outside_port_segments")
                == F.col("segment_count"),
                "OUTSIDE_PORT",
            )
            .otherwise("MIXED"),
        )
        .withColumn(
            "port_id",
            F.when(
                F.col("stop_location") == "IN_PORT",
                F.col("min_port_id"),
            ),
        )
        .withColumn(
            "stop_start_date",
            F.to_date("first_seen_utc"),
        )
        .withColumn(
            "is_cross_day",
            F.to_date("first_seen_utc")
            != F.to_date("last_seen_utc"),
        )
        .withColumn(
            "is_qualified_stop",
            F.col("observed_duration_seconds")
            >= MIN_STOP_SECONDS,
        )
        .withColumn(
            "stop_status",
            F.when(
                F.col("end_reason") == "DAY_BOUNDARY",
                "OPEN_AT_BOUNDARY",
            )
            .when(
                F.col("end_reason") == "NON_STATIONARY",
                "ENDED_NON_STATIONARY",
            )
            .otherwise("ENDED_UNCERTAIN"),
        )
        .drop("min_port_id", "max_port_id")
    )

# CELL ********************

EVENT_KEYS = [
    "processing_date",
    "mmsi",
    "event_timestamp",
]


def read_stop_source(spark, day, snapshot_date, ports_batch_id):
    day_filter = (
        F.col("processing_date") == F.lit(day).cast("date")
    )

    quality = (
        spark.table("silver.ais_position_quality")
        .filter(day_filter)
        .select("accepted_rows", "batch_id")
        .collect()
    )

    movements = (
        spark.table("silver.vessel_movements")
        .filter(day_filter)
        .select(
            *EVENT_KEYS,
            "previous_timestamp",
            "segment_status",
            "valid_elapsed_seconds",
            "valid_distance_nm",
            "sog",
            "previous_sog",
            "batch_id",
            "source_silver_loaded_at_utc",
        )
    )

    matches = (
        spark.table("silver.ais_port_matches")
        .filter(day_filter)
        .select(
            *EVENT_KEYS,
            "match_status",
            "port_id",
            "port_snapshot_date",
            "ports_batch_id",
            F.col("batch_id").alias("match_batch_id"),
            F.col("source_silver_loaded_at_utc").alias(
                "match_source_load_time"
            ),
        )
    )

    if not quality:
        if movements.limit(1).count() or matches.limit(1).count():
            raise RuntimeError(f"Missing AIS quality: {day}")

    elif len(quality) != 1:
        raise RuntimeError(f"Invalid AIS quality: {day}")

    source = (
        movements.join(matches, EVENT_KEYS, "left")
        .withColumn(
            "valid_source_lineage",
            F.col("batch_id").isNotNull()
            & F.col("source_silver_loaded_at_utc").isNotNull()
            & F.col("batch_id").eqNullSafe(
                F.col("match_batch_id")
            )
            & F.col("source_silver_loaded_at_utc").eqNullSafe(
                F.col("match_source_load_time")
            )
            & F.col("port_snapshot_date").eqNullSafe(
                F.lit(snapshot_date).cast("date")
            )
            & F.col("ports_batch_id").eqNullSafe(
                F.lit(ports_batch_id)
            ),
        )
        .drop(
            "match_batch_id",
            "match_source_load_time",
            "port_snapshot_date",
            "ports_batch_id",
        )
    )

    if not quality:
        return source, None

    reference = quality[0]

    metrics = source.agg(
        F.count("*").alias("observations"),
        F.count_distinct(
            "mmsi", "event_timestamp"
        ).alias("unique_keys"),
        F.count_if(
            stationary_condition()
        ).alias("stationary_segments"),
        F.count_if(
            F.col("match_status").isNull()
        ).alias("missing_matches"),
        F.count_if(
            ~F.coalesce(
                F.col("valid_source_lineage"),
                F.lit(False),
            )
            | ~F.col("batch_id").eqNullSafe(
                F.lit(reference.batch_id)
            )
        ).alias("invalid_source_lineage"),
    ).first()

    if (
        reference.accepted_rows <= 0
        or not reference.batch_id
        or metrics.observations != reference.accepted_rows
        or metrics.unique_keys != metrics.observations
        or metrics.missing_matches != 0
        or metrics.invalid_source_lineage != 0
    ):
        raise RuntimeError(f"Stop source reconciliation failed: {day}")

    return source, {
        "batch_id": reference.batch_id,
        **metrics.asDict(),
    }


def validate_stop_events(events, source_metrics):
    metrics = events.filter(
        ~F.col("is_anchor")
    ).agg(
        F.count("*").alias("observations"),
        F.count_distinct(
            "mmsi", "event_timestamp"
        ).alias("unique_keys"),
        F.count_if(
            "stationary_candidate"
        ).alias("stationary_segments"),
        F.count_if(
            F.col("match_status").isNull()
        ).alias("missing_matches"),
        F.count_if(
            ~F.col("previous_timestamp").eqNullSafe(
                F.col("prior_event_timestamp")
            )
        ).alias("anchor_mismatches"),
        F.count_if(
            F.col("stationary_candidate")
            & F.col("stop_id").isNull()
        ).alias("missing_stop_ids"),
        F.count_if(
            ~F.coalesce(
                F.col("valid_source_lineage"),
                F.lit(False),
            )
        ).alias("invalid_source_lineage"),
    ).first()

    if (
        metrics.observations != source_metrics["observations"]
        or metrics.unique_keys != metrics.observations
        or metrics.stationary_segments
        != source_metrics["stationary_segments"]
        or metrics.missing_matches != 0
        or metrics.anchor_mismatches != 0
        or metrics.missing_stop_ids != 0
        or metrics.invalid_source_lineage != 0
    ):
        raise RuntimeError("Stop event reconciliation failed")

    return metrics.asDict()


def summarize_stop_fragments(frame):
    classified_segments = (
        F.col("in_port_segments")
        + F.col("outside_port_segments")
        + F.col("ambiguous_segments")
        + F.col("mixed_segments")
    )

    invalid = (
        F.col("stop_id").isNull()
        | F.col("mmsi").isNull()
        | F.col("end_reason").isNull()
        | (F.col("segment_count") < 0)
        | (F.col("observed_duration_seconds") < 0)
        | (F.col("observed_distance_nm") < 0)
        | F.isnan("observed_distance_nm")
        | (F.col("previous_day_seconds") < 0)
        | (
            F.col("previous_day_seconds")
            > F.col("observed_duration_seconds")
        )
        | (classified_segments != F.col("segment_count"))
        | ~F.col("new_stops").isin(0, 1)
        | ~F.col("cross_day_segments").isin(0, 1)
        | ~F.col("cross_day_continuations").isin(0, 1)
        | (
            F.col("cross_day_continuations")
            > F.col("cross_day_segments")
        )
        | (
            F.col("is_closure_only")
            & (
                (F.col("segment_count") != 0)
                | (F.col("new_stops") != 0)
                | (F.col("observed_duration_seconds") != 0)
                | (F.col("observed_distance_nm") != 0)
                | F.col("first_seen_utc").isNotNull()
                | F.col("last_seen_utc").isNotNull()
            )
        )
        | (
            ~F.col("is_closure_only")
            & (
                (F.col("segment_count") <= 0)
                | (F.col("observed_duration_seconds") <= 0)
                | F.col("first_seen_utc").isNull()
                | F.col("last_seen_utc").isNull()
                | (
                    F.col("first_seen_utc")
                    >= F.col("last_seen_utc")
                )
            )
        )
    )

    return frame.agg(
        F.count("*").alias("fragment_rows"),
        F.count_distinct(
            "processing_date", "stop_id"
        ).alias("unique_fragment_keys"),
        F.count_if(
            "is_closure_only"
        ).alias("closure_only"),
        F.coalesce(
            F.sum("segment_count"), F.lit(0)
        ).alias("stationary_segments"),
        F.coalesce(
            F.sum("new_stops"), F.lit(0)
        ).alias("new_stops"),
        F.coalesce(
            F.sum("cross_day_segments"), F.lit(0)
        ).alias("cross_day_segments"),
        F.coalesce(
            F.sum("cross_day_continuations"), F.lit(0)
        ).alias("cross_day_continuations"),
        F.coalesce(
            F.sum("observed_duration_seconds"), F.lit(0.0)
        ).alias("stationary_seconds"),
        F.count_if(
            F.coalesce(invalid, F.lit(True))
        ).alias("invalid_fragments"),
    ).first()


def summarize_stops(frame):
    classified_segments = (
        F.col("in_port_segments")
        + F.col("outside_port_segments")
        + F.col("ambiguous_segments")
        + F.col("mixed_segments")
    )

    duration = (
        F.unix_micros("last_seen_utc")
        - F.unix_micros("first_seen_utc")
    ) / 1000000.0

    invalid = (
        F.col("stop_id").isNull()
        | F.col("mmsi").isNull()
        | F.col("first_seen_utc").isNull()
        | F.col("last_seen_utc").isNull()
        | F.col("end_reason").isNull()
        | (F.col("new_stops") != 1)
        | (F.col("segment_count") <= 0)
        | (F.col("observed_duration_seconds") <= 0)
        | (F.col("observed_distance_nm") < 0)
        | F.isnan("observed_distance_nm")
        | (classified_segments != F.col("segment_count"))
        | ~F.col("port_id").isNotNull().eqNullSafe(
            F.col("stop_location") == "IN_PORT"
        )
    )

    return frame.agg(
        F.count("*").alias("stops"),
        F.count_distinct("stop_id").alias("unique_stop_ids"),
        F.count_distinct("mmsi").alias("unique_vessels"),
        F.coalesce(
            F.sum("segment_count"), F.lit(0)
        ).alias("stationary_segments"),
        F.count_if(
            F.col("segment_count") == 1
        ).alias("single_segment_stops"),
        F.count_if(
            "is_qualified_stop"
        ).alias("qualified_stops"),
        F.count_if(
            "is_cross_day"
        ).alias("cross_day_stops"),
        F.count_if(
            F.col("is_cross_day")
            & F.col("is_qualified_stop")
        ).alias("qualified_cross_day_stops"),
        F.count_if(
            F.col("is_qualified_stop")
            & (F.col("stop_location") == "IN_PORT")
        ).alias("qualified_in_port"),
        F.count_if(
            F.col("is_qualified_stop")
            & (F.col("stop_location") == "OUTSIDE_PORT")
        ).alias("qualified_outside_port"),
        F.count_if(
            F.col("is_qualified_stop")
            & (F.col("stop_location") == "MIXED")
        ).alias("qualified_mixed"),
        F.count_if(
            F.col("is_qualified_stop")
            & (F.col("stop_location") == "AMBIGUOUS")
        ).alias("qualified_ambiguous"),
        F.count_if(
            F.col("stop_status") == "OPEN_AT_BOUNDARY"
        ).alias("open_stops"),
        F.count_if(
            F.col("stop_status") == "ENDED_NON_STATIONARY"
        ).alias("ended_non_stationary"),
        F.count_if(
            F.col("stop_status") == "ENDED_UNCERTAIN"
        ).alias("uncertain_endings"),
        F.count_if(
            F.coalesce(invalid, F.lit(True))
        ).alias("invalid_stops"),
        F.count_if(
            F.abs(
                duration - F.col("observed_duration_seconds")
            ) > 0.000001
        ).alias("duration_mismatches"),
        F.coalesce(
            F.sum("observed_duration_seconds"), F.lit(0.0)
        ).alias("stationary_seconds"),
    ).first()


def assert_stop_frames_equal(left, right, keys, excluded=()):
    if left.dtypes != right.dtypes:
        raise RuntimeError("Stop schema mismatch")

    distance_column = "observed_distance_nm"

    columns = [
        name for name in left.columns
        if name not in excluded
        and name != distance_column
    ]

    if (
        left.select(*columns)
        .exceptAll(right.select(*columns))
        .limit(1).count()
        or right.select(*columns)
        .exceptAll(left.select(*columns))
        .limit(1).count()
    ):
        raise RuntimeError("Stop content mismatch")

    distances = (
        left.select(
            *keys,
            F.col(distance_column).alias("left_distance"),
        )
        .join(
            right.select(
                *keys,
                F.col(distance_column).alias("right_distance"),
            ),
            keys,
            "full",
        )
    )

    # Distributed floating-point sums can differ slightly.
    invalid = distances.filter(
        F.col("left_distance").isNull()
        | F.col("right_distance").isNull()
        | F.isnan("left_distance")
        | F.isnan("right_distance")
        | (
            F.abs(
                F.col("left_distance") - F.col("right_distance")
            )
            > (
                F.lit(1e-8)
                + F.lit(1e-10) * F.abs("left_distance")
            )
        )
    )

    if invalid.limit(1).count():
        raise RuntimeError("Stop distance mismatch")

# CELL ********************

import json
from datetime import date, datetime, timedelta, timezone
from time import perf_counter

import notebookutils
from pyspark import StorageLevel
from pyspark.sql import SparkSession


SEGMENTS_TABLE = "silver.vessel_stop_segments"
STOPS_TABLE = "silver.vessel_stops"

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

current_source, source_metrics = read_stop_source(
    spark,
    processing_date,
    snapshot_date,
    ports_batch_id,
)

if source_metrics is None:
    raise RuntimeError("Missing current-day stop source")

previous_source, previous_metrics = read_stop_source(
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
        previous_source.select(
            "mmsi",
            "event_timestamp",
            "match_status",
            "port_id",
        )
        .withColumn(
            "prior_stop_id",
            F.lit(None).cast("string"),
        )
    )

else:
    if existing is None:
        raise RuntimeError(
            "Previous-day stop fragments are missing"
        )

    previous_fragments = existing.filter(previous_filter)

    previous_summary = summarize_stop_fragments(
        previous_fragments
    )

    if (
        previous_summary.fragment_rows == 0
        or previous_summary.fragment_rows
        != previous_summary.unique_fragment_keys
        or previous_summary.stationary_segments
        != previous_metrics["stationary_segments"]
        or previous_summary.invalid_fragments != 0
        or previous_fragments.filter(
            ~F.col("batch_id").eqNullSafe(
                F.lit(previous_metrics["batch_id"])
            )
        ).limit(1).count()
    ):
        raise RuntimeError(
            "Previous-day stop fragments failed reconciliation"
        )

    anchors = restore_stop_anchors(
        previous_source,
        previous_fragments,
    )

events = None
fragments = None
stops = None

try:
    events = classify_stop_events(
        current_source,
        anchors,
        snapshot_date,
    ).persist(StorageLevel.MEMORY_AND_DISK)

    event_metrics = validate_stop_events(
        events,
        source_metrics,
    )

    fragments = (
        build_daily_stop_segments(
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

    fragment_metrics = summarize_stop_fragments(fragments)

    if (
        fragment_metrics.fragment_rows == 0
        or fragment_metrics.fragment_rows
        != fragment_metrics.unique_fragment_keys
        or fragment_metrics.stationary_segments
        != source_metrics["stationary_segments"]
        or fragment_metrics.invalid_fragments != 0
    ):
        raise RuntimeError("Daily stop fragment reconciliation failed")

    events.unpersist(blocking=True)
    events = None

    if existing is not None:
        if existing.dtypes != fragments.dtypes:
            raise RuntimeError("Stop fragment schema mismatch")

        has_future = existing.filter(
            F.col("processing_date") > F.lit(parsed_date)
        ).limit(1).count() > 0

        if has_future:
            try:
                assert_stop_frames_equal(
                    existing.filter(day_filter),
                    fragments,
                    keys=["processing_date", "stop_id"],
                    excluded=("silver_loaded_at_utc",),
                )
            except RuntimeError as error:
                raise RuntimeError(
                    "Historical stop fragments changed; "
                    "dependent dates must be rebuilt"
                ) from error

        all_fragments = (
            existing.filter(~day_filter)
            .unionByName(fragments)
        )

        segment_write_mode = "REPLACE_DAY"

    else:
        all_fragments = fragments
        segment_write_mode = "CREATE_TABLE"

    all_fragment_metrics = summarize_stop_fragments(
        all_fragments
    )

    stops = (
        consolidate_stops(all_fragments)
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

    stop_metrics = summarize_stops(stops)

    qualified_locations = (
        stop_metrics.qualified_in_port
        + stop_metrics.qualified_outside_port
        + stop_metrics.qualified_mixed
        + stop_metrics.qualified_ambiguous
    )

    if (
        all_fragment_metrics.fragment_rows
        != all_fragment_metrics.unique_fragment_keys
        or all_fragment_metrics.invalid_fragments != 0
        or stop_metrics.stops != stop_metrics.unique_stop_ids
        or stop_metrics.stops != all_fragment_metrics.new_stops
        or stop_metrics.stationary_segments
        != all_fragment_metrics.stationary_segments
        or abs(
            stop_metrics.stationary_seconds
            - all_fragment_metrics.stationary_seconds
        ) > 0.000001
        or qualified_locations != stop_metrics.qualified_stops
        or (
            stop_metrics.open_stops
            + stop_metrics.ended_non_stationary
            + stop_metrics.uncertain_endings
        ) != stop_metrics.stops
        or stop_metrics.invalid_stops != 0
        or stop_metrics.duration_mismatches != 0
    ):
        raise RuntimeError("Consolidated stop reconciliation failed")

    stops_exists = spark.catalog.tableExists(STOPS_TABLE)

    if (
        stops_exists
        and spark.table(STOPS_TABLE).dtypes != stops.dtypes
    ):
        raise RuntimeError("Stop schema mismatch")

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
        stops.coalesce(4)
        .write.format("delta")
        .mode("overwrite" if stops_exists else "errorifexists")
        .saveAsTable(STOPS_TABLE)
    )

    target_fragments = spark.table(SEGMENTS_TABLE)
    target_stops = spark.table(STOPS_TABLE)

    if (
        target_fragments.dtypes != fragments.dtypes
        or target_stops.dtypes != stops.dtypes
    ):
        raise RuntimeError("Target schema validation failed")

    if (
        summarize_stop_fragments(
            target_fragments.filter(day_filter)
        ) != fragment_metrics
        or summarize_stop_fragments(
            target_fragments
        ) != all_fragment_metrics
        or summarize_stops(
            target_stops
        ) != stop_metrics
    ):
        raise RuntimeError("Target stop reconciliation failed")

    result = {
        "status": "LOADED",
        "processing_date": processing_date,
        "previous_date_available": previous_metrics is not None,
        "port_snapshot_date": snapshot_date,
        "batch_id": source_metrics["batch_id"],
        "ports_batch_id": ports_batch_id,
        "stationary_speed_knots": STATIONARY_SPEED_KNOTS,
        "min_stop_seconds": MIN_STOP_SECONDS,
        "events": event_metrics,
        "daily_fragments": fragment_metrics.asDict(),
        "consolidated_stops": {
            **stop_metrics.asDict(),
            "stationary_hours": round(
                stop_metrics.stationary_seconds / 3600, 2
            ),
        },
        "segment_write_mode": segment_write_mode,
        "stop_write_mode": (
            "REBUILD" if stops_exists else "CREATE_TABLE"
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

    if stops is not None:
        stops.unpersist(blocking=True)

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))
