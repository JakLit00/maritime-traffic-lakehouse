import ast
from datetime import date
from functools import reduce
from pathlib import Path

import pytest
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = (
    ROOT / "fabric/workspace/04_gold" / "nb_gold_vessel_activity.Notebook/notebook-content.py"
)

DAY = date(2024, 7, 15)
MMSI = "123456789"


@pytest.fixture(scope="module")
def vessel_functions():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    constants = {
        "DAILY_KEYS",
        "BASE_METRICS",
        "BASE_COLUMNS",
        "SESSION_COUNTS",
        "SESSION_DURATIONS",
        "SESSION_METRICS",
    }

    nodes = [
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        or (
            isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id in constants for target in node.targets
            )
        )
    ]

    namespace = {"F": F, "reduce": reduce}
    exec(
        compile(ast.Module(body=nodes, type_ignores=[]), str(NOTEBOOK), "exec"),
        namespace,
    )
    return namespace


@pytest.fixture(scope="module")
def daily_base(spark, vessel_functions):
    values = dict.fromkeys(vessel_functions["BASE_METRICS"], 0)
    values.update(
        observation_count=2,
        sog_sum=4.0,
        sog_count=2,
        zero_sog_count=1,
        valid_segment_count=1,
        observed_distance_nm=0.5,
        valid_elapsed_seconds=600.0,
        matched_observations=1,
        outside_port_observations=1,
        daily_distinct_ports=1,
    )

    return spark.createDataFrame(
        [
            {
                **values,
                "processing_date": DAY,
                "date_key": 20240715,
                "mmsi": MMSI,
                "batch_id": "ais-batch",
                "port_snapshot_date": date(2026, 12, 8),
                "ports_batch_id": "ports-batch",
                "invalid_base": False,
            }
        ]
    )


@pytest.mark.parametrize("valid", [True, False])
def test_vessel_base_reconciliation(vessel_functions, daily_base, valid):
    reference = {
        "daily_unique_vessels": 1,
        "observation_count": 2 if valid else 3,
        "sog_sum": 4.0,
        "sog_count": 2,
        "zero_sog_count": 1,
        "valid_segment_count": 1,
        "observed_distance_nm": 0.5,
        "valid_elapsed_seconds": 600.0,
        "matched_observations": 1,
        "outside_port_observations": 1,
        "ambiguous_observations": 0,
    }

    validate = vessel_functions["validate_vessel_base"]

    if valid:
        metrics = validate(daily_base, reference)
        assert metrics["rows"] == 1
        assert metrics["invalid_rows"] == 0
    else:
        with pytest.raises(RuntimeError, match="Vessel activity mismatch"):
            validate(daily_base, reference)


def test_calendar_duration_allocation(spark, vessel_functions):
    frame = spark.createDataFrame(
        [(DAY, MMSI, 1200.0, 300.0)],
        """
        processing_date date,
        mmsi string,
        observed_duration_seconds double,
        previous_day_seconds double
        """,
    )

    result = vessel_functions["allocate_calendar_durations"](
        frame,
        {"duration_seconds": F.lit(True)},
    )

    assert {row.processing_date: row.duration_seconds for row in result.collect()} == {
        date(2024, 7, 14): 300.0,
        DAY: 900.0,
    }


def test_vessel_activity_construction(spark, vessel_functions, daily_base):
    metrics = dict.fromkeys(vessel_functions["SESSION_COUNTS"], 0)
    metrics.update(dict.fromkeys(vessel_functions["SESSION_DURATIONS"], 0.0))
    metrics.update(
        port_visit_count=1,
        qualified_port_visit_count=1,
        observed_port_seconds=600.0,
        qualified_port_seconds=600.0,
    )

    sessions = spark.createDataFrame([{**metrics, "processing_date": DAY, "mmsi": MMSI}])

    base = daily_base.unionByName(daily_base.withColumn("mmsi", F.lit("987654321")))

    activity = vessel_functions["build_vessel_activity"](base, sessions)
    rows = {row.mmsi: row for row in activity.collect()}

    assert len(rows) == 2
    assert rows[MMSI].observation_count == 2
    assert rows[MMSI].port_visit_count == 1
    assert rows[MMSI].qualified_port_seconds == 600.0

    for name in vessel_functions["SESSION_METRICS"]:
        assert rows["987654321"][name] == 0


def test_empty_vessel_session_activity(spark, vessel_functions):
    next_day = date(2024, 7, 16)

    visits = spark.createDataFrame(
        [("visit-1", MMSI, DAY, True, False, False)],
        """
        visit_id string,
        mmsi string,
        visit_start_date date,
        is_qualified_visit boolean,
        observed_entry_detected boolean,
        observed_exit_detected boolean
        """,
    ).withColumn("end_evidence_timestamp", F.lit(None).cast("timestamp"))

    visit_segments = spark.createDataFrame(
        [
            ("visit-1", MMSI, DAY, 600.0, 0.0, False),
            ("visit-1", MMSI, next_day, 0.0, 0.0, True),
        ],
        """
        visit_id string,
        mmsi string,
        processing_date date,
        observed_duration_seconds double,
        previous_day_seconds double,
        is_closure_only boolean
        """,
    )

    stops = spark.createDataFrame(
        [("stop-1", MMSI, DAY, True, "IN_PORT")],
        """
        stop_id string,
        mmsi string,
        stop_start_date date,
        is_qualified_stop boolean,
        stop_location string
        """,
    )

    stop_segments = spark.createDataFrame(
        [
            ("stop-1", MMSI, DAY, 300.0, 0.0, False),
            ("stop-1", MMSI, next_day, 0.0, 0.0, True),
        ],
        """
        stop_id string,
        mmsi string,
        processing_date date,
        observed_duration_seconds double,
        previous_day_seconds double,
        is_closure_only boolean
        """,
    )

    result = vessel_functions["build_session_activity"](
        visit_segments, visits, stop_segments, stops
    )

    rows = result.collect()

    assert len(rows) == 1
    assert rows[0].processing_date == DAY
    assert rows[0].mmsi == MMSI
    assert rows[0].port_visit_count == 1
    assert rows[0].stop_count == 1
    assert rows[0].observed_port_seconds == 600.0
    assert rows[0].stationary_seconds == 300.0
    assert rows[0].qualified_in_port_stop_seconds == 300.0
