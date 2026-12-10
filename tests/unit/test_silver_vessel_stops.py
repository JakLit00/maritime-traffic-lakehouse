import ast
from pathlib import Path

import pytest
from pyspark.sql import Window
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = (
    ROOT / "fabric/workspace/03_silver" / "nb_silver_vessel_stops.Notebook/notebook-content.py"
)

SNAPSHOT = "2026-12-08"
FIRST_DAY = "2024-07-15"
SECOND_DAY = "2024-07-16"


@pytest.fixture(scope="module")
def stop_functions():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    functions = {
        "stationary_condition",
        "restore_stop_anchors",
        "classify_stop_events",
        "build_daily_stop_segments",
        "consolidate_stops",
        "summarize_stop_fragments",
        "summarize_stops",
        "assert_stop_frames_equal",
    }

    constants = {
        "STATIONARY_SPEED_KNOTS",
        "MIN_STOP_SECONDS",
    }

    nodes = [
        node
        for node in tree.body
        if (isinstance(node, ast.FunctionDef) and node.name in functions)
        or (
            isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id in constants for target in node.targets
            )
        )
    ]

    namespace = {
        "F": F,
        "Window": Window,
    }

    module = ast.Module(
        body=nodes,
        type_ignores=[],
    )

    exec(
        compile(module, str(NOTEBOOK), "exec"),
        namespace,
    )

    return namespace


def point(
    mmsi,
    timestamp,
    previous=None,
    status="VALID",
    sog=0.1,
    previous_sog=0.1,
    distance=0.0,
    match_status="MATCHED",
    port_id="port-a",
):
    if previous is None:
        status = "NO_PREVIOUS_POSITION"

    return (
        mmsi,
        timestamp,
        previous,
        status,
        sog,
        previous_sog,
        distance if status == "VALID" else None,
        match_status,
        port_id,
    )


def make_source(spark, rows):
    return (
        spark.createDataFrame(
            rows,
            """
            mmsi string,
            event_timestamp string,
            previous_timestamp string,
            segment_status string,
            sog double,
            previous_sog double,
            valid_distance_nm double,
            match_status string,
            port_id string
            """,
        )
        .withColumn(
            "event_timestamp",
            F.to_timestamp("event_timestamp"),
        )
        .withColumn(
            "previous_timestamp",
            F.to_timestamp("previous_timestamp"),
        )
        .withColumn(
            "processing_date",
            F.to_date("event_timestamp"),
        )
        .withColumn(
            "valid_elapsed_seconds",
            F.when(
                F.col("segment_status") == "VALID",
                (F.unix_micros("event_timestamp") - F.unix_micros("previous_timestamp"))
                / 1000000.0,
            ),
        )
        .withColumn(
            "valid_source_lineage",
            F.lit(True),
        )
    )


def empty_anchors(frame):
    return (
        frame.limit(0)
        .select(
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


def build_fragments(functions, source, anchors, day):
    events = functions["classify_stop_events"](source, anchors, SNAPSHOT)

    return functions["build_daily_stop_segments"](events, day)


def test_cross_day_stop_continuation(spark, stop_functions):
    vessel = "123456789"

    first = make_source(
        spark,
        [
            point(vessel, "2024-07-15 23:53:00"),
            point(
                vessel,
                "2024-07-15 23:58:00",
                "2024-07-15 23:53:00",
            ),
        ],
    )

    second = make_source(
        spark,
        [
            point(
                vessel,
                "2024-07-16 00:03:00",
                "2024-07-15 23:58:00",
            ),
            point(
                vessel,
                "2024-07-16 00:08:00",
                "2024-07-16 00:03:00",
            ),
            point(
                vessel,
                "2024-07-16 00:13:00",
                "2024-07-16 00:08:00",
                sog=2.0,
            ),
        ],
    )

    first_fragments = build_fragments(
        stop_functions,
        first,
        empty_anchors(first),
        FIRST_DAY,
    )

    anchors = stop_functions["restore_stop_anchors"](first, first_fragments)

    second_fragments = build_fragments(
        stop_functions,
        second,
        anchors,
        SECOND_DAY,
    )

    first_row = first_fragments.first()
    second_row = second_fragments.first()

    assert first_row.stop_id == second_row.stop_id
    assert first_row.observed_duration_seconds == 300
    assert first_row.end_reason == "DAY_BOUNDARY"

    assert second_row.observed_duration_seconds == 600
    assert second_row.previous_day_seconds == 120
    assert second_row.cross_day_segments == 1
    assert second_row.cross_day_continuations == 1
    assert second_row.new_stops == 0
    assert second_row.end_reason == "NON_STATIONARY"

    stops = stop_functions["consolidate_stops"](
        first_fragments.unionByName(second_fragments)
    ).collect()

    assert len(stops) == 1

    stop = stops[0]

    assert stop.segment_count == 3
    assert stop.observed_duration_seconds == 900
    assert stop.is_qualified_stop
    assert stop.is_cross_day
    assert stop.stop_location == "IN_PORT"
    assert stop.port_id == "port-a"
    assert stop.stop_status == "ENDED_NON_STATIONARY"


def test_new_stop_across_midnight(spark, stop_functions):
    vessel = "123456789"

    first = make_source(
        spark,
        [
            point(vessel, "2024-07-15 23:55:00"),
        ],
    )

    second = make_source(
        spark,
        [
            point(
                vessel,
                "2024-07-16 00:10:00",
                "2024-07-15 23:55:00",
            ),
        ],
    )

    first_fragments = build_fragments(
        stop_functions,
        first,
        empty_anchors(first),
        FIRST_DAY,
    )

    assert first_fragments.count() == 0

    anchors = stop_functions["restore_stop_anchors"](first, first_fragments)

    second_fragments = build_fragments(
        stop_functions,
        second,
        anchors,
        SECOND_DAY,
    )

    fragment = second_fragments.first()

    assert fragment.new_stops == 1
    assert fragment.cross_day_segments == 1
    assert fragment.cross_day_continuations == 0
    assert fragment.previous_day_seconds == 300
    assert fragment.observed_duration_seconds == 900

    stop = stop_functions["consolidate_stops"](second_fragments).first()

    assert str(stop.stop_start_date) == FIRST_DAY
    assert stop.is_cross_day
    assert stop.is_qualified_stop
    assert stop.stop_status == "OPEN_AT_BOUNDARY"


def test_stop_closure_without_new_stationary_segments(spark, stop_functions):
    vessels = [
        "123456789",
        "234567890",
        "345678901",
    ]

    rows = []

    for vessel in vessels:
        rows.extend(
            [
                point(vessel, "2024-07-15 23:44:00"),
                point(
                    vessel,
                    "2024-07-15 23:59:00",
                    "2024-07-15 23:44:00",
                ),
            ]
        )

    first = make_source(spark, rows)

    second = make_source(
        spark,
        [
            point(
                vessels[0],
                "2024-07-16 00:04:00",
                "2024-07-15 23:59:00",
                sog=2.0,
            ),
            point(
                vessels[1],
                "2024-07-16 00:04:00",
                "2024-07-15 23:59:00",
                sog=None,
            ),
        ],
    )

    first_fragments = build_fragments(
        stop_functions,
        first,
        empty_anchors(first),
        FIRST_DAY,
    )

    anchors = stop_functions["restore_stop_anchors"](first, first_fragments)

    second_fragments = build_fragments(
        stop_functions,
        second,
        anchors,
        SECOND_DAY,
    )

    closures = {row.mmsi: row for row in second_fragments.collect()}

    assert len(closures) == 3

    assert closures[vessels[0]].end_reason == "NON_STATIONARY"
    assert closures[vessels[1]].end_reason == "MISSING_SPEED"
    assert closures[vessels[2]].end_reason == "NO_NEXT_DAY_OBSERVATION"

    for closure in closures.values():
        assert closure.is_closure_only
        assert closure.segment_count == 0
        assert closure.observed_duration_seconds == 0
        assert closure.observed_distance_nm == 0
        assert closure.first_seen_utc is None
        assert closure.last_seen_utc is None

    stops = stop_functions["consolidate_stops"](first_fragments.unionByName(second_fragments))

    metrics = stop_functions["summarize_stops"](stops)

    assert metrics.stops == 3
    assert metrics.stationary_segments == 3
    assert metrics.stationary_seconds == 2700
    assert metrics.qualified_stops == 3
    assert metrics.ended_non_stationary == 1
    assert metrics.uncertain_endings == 2
    assert metrics.open_stops == 0
    assert metrics.invalid_stops == 0


def test_stop_location_classification(spark, stop_functions):
    cases = {
        "123456789": (
            "MATCHED",
            "port-a",
            "MATCHED",
            "port-a",
            "IN_PORT",
            "port-a",
        ),
        "234567890": (
            "OUTSIDE_PORT",
            None,
            "OUTSIDE_PORT",
            None,
            "OUTSIDE_PORT",
            None,
        ),
        "345678901": (
            "MATCHED",
            "port-a",
            "MATCHED",
            "port-b",
            "MIXED",
            None,
        ),
        "456789012": (
            "MATCHED",
            "port-a",
            "AMBIGUOUS",
            None,
            "AMBIGUOUS",
            None,
        ),
    }

    rows = []

    for vessel, case in cases.items():
        first_status, first_port, last_status, last_port, _, _ = case

        rows.extend(
            [
                point(
                    vessel,
                    "2024-07-15 12:00:00",
                    match_status=first_status,
                    port_id=first_port,
                ),
                point(
                    vessel,
                    "2024-07-15 12:15:00",
                    "2024-07-15 12:00:00",
                    match_status=last_status,
                    port_id=last_port,
                ),
            ]
        )

    source = make_source(spark, rows)

    fragments = build_fragments(
        stop_functions,
        source,
        empty_anchors(source),
        FIRST_DAY,
    )

    stops = {row.mmsi: row for row in stop_functions["consolidate_stops"](fragments).collect()}

    assert len(stops) == 4

    for vessel, case in cases.items():
        stop = stops[vessel]

        assert stop.stop_location == case[4]
        assert stop.port_id == case[5]
        assert stop.is_qualified_stop
        assert stop.observed_duration_seconds == 900


def test_stop_thresholds_and_discontinuity(spark, stop_functions):
    source = make_source(
        spark,
        [
            point("123456789", "2024-07-15 12:00:00"),
            point(
                "123456789",
                "2024-07-15 12:14:59",
                "2024-07-15 12:00:00",
            ),
            point("234567890", "2024-07-15 12:00:00"),
            point(
                "234567890",
                "2024-07-15 12:15:00",
                "2024-07-15 12:00:00",
                sog=0.5,
                previous_sog=0.5,
                distance=0.125,
            ),
            point(
                "234567890",
                "2024-07-15 12:46:00",
                "2024-07-15 12:15:00",
                status="TIME_GAP",
            ),
            point(
                "234567890",
                "2024-07-15 13:01:00",
                "2024-07-15 12:46:00",
                distance=0.126,
            ),
        ],
    )

    fragments = build_fragments(
        stop_functions,
        source,
        empty_anchors(source),
        FIRST_DAY,
    )

    stops = {row.mmsi: row for row in stop_functions["consolidate_stops"](fragments).collect()}

    assert len(stops) == 2

    short_stop = stops["123456789"]
    qualified_stop = stops["234567890"]

    assert short_stop.observed_duration_seconds == 899
    assert not short_stop.is_qualified_stop

    assert qualified_stop.observed_duration_seconds == 900
    assert qualified_stop.is_qualified_stop
    assert qualified_stop.segment_count == 1
    assert qualified_stop.observed_distance_nm == 0.125
    assert qualified_stop.end_reason == "DISCONTINUITY"
    assert qualified_stop.stop_status == "ENDED_UNCERTAIN"


def test_missing_previous_day_stop_state(spark, stop_functions):
    source = make_source(
        spark,
        [
            point("123456789", "2024-07-15 23:44:00"),
            point(
                "123456789",
                "2024-07-15 23:59:00",
                "2024-07-15 23:44:00",
            ),
        ],
    )

    missing_fragments = spark.createDataFrame(
        [],
        """
        mmsi string,
        stop_id string,
        last_seen_utc timestamp,
        end_reason string
        """,
    )

    with pytest.raises(
        RuntimeError,
        match="Invalid previous-day stop state",
    ):
        stop_functions["restore_stop_anchors"](
            source,
            missing_fragments,
        )
