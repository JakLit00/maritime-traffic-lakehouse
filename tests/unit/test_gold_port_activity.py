import ast
from datetime import date
from functools import reduce
from pathlib import Path

import pytest
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = ROOT / "fabric/workspace/04_gold" / "nb_gold_port_activity.Notebook/notebook-content.py"

DAY = date(2024, 7, 15)


@pytest.fixture(scope="module")
def port_functions():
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
def port_base(spark):
    return spark.createDataFrame(
        [
            (
                20240715,
                DAY,
                "port-1",
                3,
                2,
                "ais-batch",
                date(2026, 12, 8),
                "ports-batch",
                0,
            )
        ],
        """
        date_key int,
        processing_date date,
        port_id string,
        matched_observations long,
        daily_unique_vessels long,
        batch_id string,
        port_snapshot_date date,
        ports_batch_id string,
        invalid_lineage long
        """,
    )


@pytest.mark.parametrize("expected", [3, 4])
def test_port_base_reconciliation(port_functions, port_base, expected):
    validate = port_functions["validate_port_base"]

    if expected == 3:
        metrics = validate(port_base, expected)

        assert metrics["rows"] == 1
        assert metrics["unique_keys"] == 1
        assert metrics["invalid_rows"] == 0
    else:
        with pytest.raises(RuntimeError, match="Invalid daily port activity"):
            validate(port_base, expected)


def test_port_calendar_duration_allocation(spark, port_functions):
    frame = spark.createDataFrame(
        [(DAY, "port-1", 1200.0, 300.0)],
        """
        processing_date date,
        port_id string,
        observed_duration_seconds double,
        previous_day_seconds double
        """,
    )

    result = port_functions["allocate_calendar_durations"](
        frame,
        {"duration_seconds": F.lit(True)},
    )

    assert {row.processing_date: row.duration_seconds for row in result.collect()} == {
        date(2024, 7, 14): 300.0,
        DAY: 900.0,
    }


def test_port_activity_construction(spark, port_functions, port_base):
    metrics = dict.fromkeys(port_functions["SESSION_COUNTS"], 0)
    metrics.update(dict.fromkeys(port_functions["SESSION_DURATIONS"], 0.0))
    metrics.update(
        port_visit_count=2,
        qualified_port_visit_count=1,
        observed_port_seconds=1200.0,
        qualified_port_seconds=600.0,
    )

    sessions = spark.createDataFrame([{**metrics, "processing_date": DAY, "port_id": "port-1"}])

    base = port_base.unionByName(port_base.withColumn("port_id", F.lit("port-2")))

    activity = port_functions["build_port_activity"](base, sessions)
    rows = {row.port_id: row for row in activity.collect()}

    assert len(rows) == 2
    assert rows["port-1"].matched_observations == 3
    assert rows["port-1"].daily_unique_vessels == 2
    assert rows["port-1"].port_visit_count == 2
    assert rows["port-1"].qualified_port_seconds == 600.0

    for name in port_functions["SESSION_METRICS"]:
        assert rows["port-2"][name] == 0


def test_empty_port_session_activity(spark, port_functions):
    next_day = date(2024, 7, 16)

    visits = spark.createDataFrame(
        [("visit-1", "123456789", "port-1", DAY, True, False, False)],
        """
        visit_id string,
        mmsi string,
        port_id string,
        visit_start_date date,
        is_qualified_visit boolean,
        observed_entry_detected boolean,
        observed_exit_detected boolean
        """,
    ).withColumn("end_evidence_timestamp", F.lit(None).cast("timestamp"))

    visit_segments = spark.createDataFrame(
        [
            ("visit-1", "123456789", "port-1", DAY, 600.0, 0.0, False),
            ("visit-1", "123456789", "port-1", next_day, 0.0, 0.0, True),
        ],
        """
        visit_id string,
        mmsi string,
        port_id string,
        processing_date date,
        observed_duration_seconds double,
        previous_day_seconds double,
        is_closure_only boolean
        """,
    )

    stops = spark.createDataFrame(
        [("stop-1", "123456789", "port-1", DAY, True, "IN_PORT")],
        """
        stop_id string,
        mmsi string,
        port_id string,
        stop_start_date date,
        is_qualified_stop boolean,
        stop_location string
        """,
    )

    stop_segments = spark.createDataFrame(
        [
            ("stop-1", "123456789", DAY, 300.0, 0.0, False),
            ("stop-1", "123456789", next_day, 0.0, 0.0, True),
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

    result = port_functions["build_session_activity"](visit_segments, visits, stop_segments, stops)

    rows = result.collect()

    assert len(rows) == 1
    assert rows[0].processing_date == DAY
    assert rows[0].port_id == "port-1"
    assert rows[0].port_visit_count == 1
    assert rows[0].in_port_stop_count == 1
    assert rows[0].observed_port_seconds == 600.0
    assert rows[0].in_port_stop_seconds == 300.0
    assert rows[0].qualified_in_port_stop_seconds == 300.0
