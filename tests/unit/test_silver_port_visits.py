import ast
from pathlib import Path

import pytest
from pyspark.sql import Window
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = (
    ROOT / "fabric/workspace/03_silver" / "nb_silver_port_visits.Notebook/notebook-content.py"
)

SNAPSHOT = "2026-12-08"
FIRST_DAY = "2024-07-15"
SECOND_DAY = "2024-07-16"


@pytest.fixture(scope="module")
def visit_functions():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    functions = {
        "classify_events",
        "build_daily_segments",
        "consolidate_visits",
        "restore_anchors",
        "validate_events",
        "summarize_fragments",
        "summarize_visits",
    }

    constants = {
        "MIN_VISIT_SECONDS",
        "STATIONARY_SPEED_KNOTS",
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


def make_events(spark, rows):
    frame = spark.createDataFrame(
        rows,
        """
        mmsi string,
        event_timestamp string,
        match_status string,
        port_id string,
        previous_timestamp string,
        segment_status string,
        sog double
        """,
    )

    return (
        frame.withColumn(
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
            "valid_distance_nm",
            F.when(
                F.col("segment_status") == "VALID",
                F.lit(0.0),
            ),
        )
        .withColumn("previous_sog", F.lit(0.1))
        .withColumn("valid_source_lineage", F.lit(True))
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
            "prior_visit_id",
            F.lit(None).cast("string"),
        )
    )


def test_cross_day_visit_continuation(spark, visit_functions):
    first = make_events(
        spark,
        [
            (
                "123456789",
                "2024-07-15 23:53:00",
                "OUTSIDE_PORT",
                None,
                None,
                "NO_PREVIOUS_POSITION",
                0.1,
            ),
            (
                "123456789",
                "2024-07-15 23:55:00",
                "MATCHED",
                "port-a",
                "2024-07-15 23:53:00",
                "VALID",
                0.1,
            ),
            (
                "123456789",
                "2024-07-15 23:58:00",
                "MATCHED",
                "port-a",
                "2024-07-15 23:55:00",
                "VALID",
                0.1,
            ),
        ],
    )

    second = make_events(
        spark,
        [
            (
                "123456789",
                "2024-07-16 00:03:00",
                "MATCHED",
                "port-a",
                "2024-07-15 23:58:00",
                "VALID",
                0.1,
            ),
            (
                "123456789",
                "2024-07-16 00:06:00",
                "OUTSIDE_PORT",
                None,
                "2024-07-16 00:03:00",
                "VALID",
                0.1,
            ),
        ],
    )

    classify = visit_functions["classify_events"]
    build = visit_functions["build_daily_segments"]

    first_segments = build(
        classify(first, empty_anchors(first), SNAPSHOT),
        FIRST_DAY,
    )

    anchors = visit_functions["restore_anchors"](first, first_segments)

    second_events = classify(second, anchors, SNAPSHOT)

    second_segments = build(second_events, SECOND_DAY)

    first_row = first_segments.first()
    second_row = second_segments.first()

    assert first_row.visit_id == second_row.visit_id
    assert first_row.start_reason == "OBSERVED_ENTRY"
    assert first_row.end_reason == "DAY_BOUNDARY"
    assert second_row.start_reason == "CONTINUATION"
    assert second_row.end_reason == "OBSERVED_EXIT"

    assert first_row.observed_duration_seconds == 180
    assert second_row.observed_duration_seconds == 300
    assert second_row.previous_day_seconds == 120
    assert second_row.previous_day_stationary_seconds == 120
    assert second_row.cross_day_continuations == 1

    visits = visit_functions["consolidate_visits"](
        first_segments.unionByName(second_segments)
    ).collect()

    assert len(visits) == 1

    visit = visits[0]

    assert visit.observation_count == 3
    assert visit.observed_duration_seconds == 480
    assert visit.stationary_candidate_seconds == 480
    assert visit.is_cross_day
    assert visit.is_qualified_visit
    assert visit.observed_entry_detected
    assert visit.observed_exit_detected
    assert visit.visit_status == "ENDED_OBSERVED"


def test_closure_without_new_port_observations(spark, visit_functions):
    first = make_events(
        spark,
        [
            (
                "123456789",
                "2024-07-15 23:59:00",
                "MATCHED",
                "port-a",
                None,
                "NO_PREVIOUS_POSITION",
                0.1,
            ),
            (
                "987654321",
                "2024-07-15 23:59:00",
                "MATCHED",
                "port-a",
                None,
                "NO_PREVIOUS_POSITION",
                0.1,
            ),
        ],
    )

    second = make_events(
        spark,
        [
            (
                "123456789",
                "2024-07-16 00:02:00",
                "OUTSIDE_PORT",
                None,
                "2024-07-15 23:59:00",
                "VALID",
                0.1,
            ),
        ],
    )

    classify = visit_functions["classify_events"]
    build = visit_functions["build_daily_segments"]

    first_segments = build(
        classify(first, empty_anchors(first), SNAPSHOT),
        FIRST_DAY,
    )

    anchors = visit_functions["restore_anchors"](first, first_segments)

    second_segments = build(
        classify(second, anchors, SNAPSHOT),
        SECOND_DAY,
    )

    closures = {row.mmsi: row for row in second_segments.collect()}

    assert len(closures) == 2

    assert closures["123456789"].end_reason == "OBSERVED_EXIT"

    assert closures["987654321"].end_reason == "NO_NEXT_DAY_OBSERVATION"

    for row in closures.values():
        assert row.is_closure_only
        assert row.observation_count == 0
        assert row.observed_duration_seconds == 0
        assert row.first_seen_utc is None
        assert row.last_seen_utc is None

    visits = visit_functions["consolidate_visits"](first_segments.unionByName(second_segments))

    metrics = visit_functions["summarize_visits"](visits)

    assert metrics.visits == 2
    assert metrics.observations == 2
    assert metrics.observed_exits == 1
    assert metrics.uncertain_endings == 1
    assert metrics.open_visits == 0
    assert metrics.invalid_visits == 0


def test_visit_discontinuities_and_port_changes(spark, visit_functions):
    source = make_events(
        spark,
        [
            (
                "123456789",
                "2024-07-15 00:00:00",
                "MATCHED",
                "port-a",
                None,
                "NO_PREVIOUS_POSITION",
                0.1,
            ),
            (
                "123456789",
                "2024-07-15 00:05:00",
                "AMBIGUOUS",
                None,
                "2024-07-15 00:00:00",
                "VALID",
                0.1,
            ),
            (
                "123456789",
                "2024-07-15 00:10:00",
                "MATCHED",
                "port-a",
                "2024-07-15 00:05:00",
                "VALID",
                0.1,
            ),
            (
                "123456789",
                "2024-07-15 00:15:00",
                "MATCHED",
                "port-b",
                "2024-07-15 00:10:00",
                "VALID",
                0.1,
            ),
            (
                "123456789",
                "2024-07-15 00:46:00",
                "MATCHED",
                "port-b",
                "2024-07-15 00:15:00",
                "TIME_GAP",
                0.1,
            ),
            (
                "123456789",
                "2024-07-15 00:51:00",
                "MATCHED",
                "port-b",
                "2024-07-15 00:46:00",
                "EXCESSIVE_SPEED",
                0.1,
            ),
            (
                "123456789",
                "2024-07-15 00:56:00",
                "OUTSIDE_PORT",
                None,
                "2024-07-15 00:51:00",
                "VALID",
                0.1,
            ),
        ],
    )

    events = visit_functions["classify_events"](source, empty_anchors(source), SNAPSHOT)

    segments = visit_functions["build_daily_segments"](events, FIRST_DAY)

    visits = visit_functions["consolidate_visits"](segments).orderBy("first_seen_utc").collect()

    assert len(visits) == 5
    assert len({row.visit_id for row in visits}) == 5

    assert [row.start_reason for row in visits] == [
        "UNKNOWN_ENTRY",
        "AMBIGUOUS_TRANSITION",
        "PORT_CHANGE",
        "DISCONTINUITY",
        "DISCONTINUITY",
    ]

    assert [row.end_reason for row in visits] == [
        "AMBIGUOUS_TRANSITION",
        "PORT_CHANGE",
        "DISCONTINUITY",
        "DISCONTINUITY",
        "OBSERVED_EXIT",
    ]

    assert all(
        row.observation_count == 1
        and row.observed_duration_seconds == 0
        and not row.is_qualified_visit
        for row in visits
    )


def test_visit_threshold_and_missing_sog(spark, visit_functions):
    source = make_events(
        spark,
        [
            (
                "123456789",
                "2024-07-15 12:00:00",
                "MATCHED",
                "port-a",
                None,
                "NO_PREVIOUS_POSITION",
                0.1,
            ),
            (
                "123456789",
                "2024-07-15 12:04:59",
                "MATCHED",
                "port-a",
                "2024-07-15 12:00:00",
                "VALID",
                0.1,
            ),
            (
                "987654321",
                "2024-07-15 12:00:00",
                "MATCHED",
                "port-a",
                None,
                "NO_PREVIOUS_POSITION",
                0.1,
            ),
            (
                "987654321",
                "2024-07-15 12:05:00",
                "MATCHED",
                "port-a",
                "2024-07-15 12:00:00",
                "VALID",
                None,
            ),
        ],
    )

    events = visit_functions["classify_events"](source, empty_anchors(source), SNAPSHOT)

    segments = visit_functions["build_daily_segments"](events, FIRST_DAY)

    visits = {row.mmsi: row for row in visit_functions["consolidate_visits"](segments).collect()}

    short_visit = visits["123456789"]
    qualified_visit = visits["987654321"]

    assert short_visit.observed_duration_seconds == 299
    assert not short_visit.is_qualified_visit
    assert short_visit.stationary_candidate_seconds == 299

    assert qualified_visit.observed_duration_seconds == 300
    assert qualified_visit.is_qualified_visit
    assert qualified_visit.stationary_candidate_seconds == 0


def test_missing_previous_day_visit_state(spark, visit_functions):
    source = make_events(
        spark,
        [
            (
                "123456789",
                "2024-07-15 23:59:00",
                "MATCHED",
                "port-a",
                None,
                "NO_PREVIOUS_POSITION",
                0.1,
            ),
        ],
    )

    missing_fragments = spark.createDataFrame(
        [],
        """
        mmsi string,
        visit_id string,
        port_id string,
        last_seen_utc timestamp,
        end_reason string
        """,
    )

    with pytest.raises(
        RuntimeError,
        match="Invalid previous-day visit state",
    ):
        visit_functions["restore_anchors"](
            source,
            missing_fragments,
        )
