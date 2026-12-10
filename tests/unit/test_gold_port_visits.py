import ast
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = ROOT / "fabric/workspace/04_gold" / "nb_gold_port_visits.Notebook/notebook-content.py"

DAY = date(2024, 7, 15)
NEXT_DAY = date(2024, 7, 16)
SNAPSHOT = date(2026, 12, 8)
PORTS_BATCH = "ports-batch"


@pytest.fixture(scope="module")
def visit_functions():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    constants = {"VISIT_STATUSES", "TARGET_COLUMNS"}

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

    namespace = {"F": F}

    exec(
        compile(ast.Module(body=nodes, type_ignores=[]), str(NOTEBOOK), "exec"),
        namespace,
    )

    return namespace


@pytest.fixture(scope="module")
def covered_dates(spark):
    return spark.createDataFrame(
        [(DAY,)],
        "processing_date date",
    )


@pytest.fixture(scope="module")
def visit_fact(spark, visit_functions, covered_dates):
    visit = {
        "visit_id": "visit-1",
        "mmsi": "123456789",
        "port_id": "port-1",
        "visit_start_date": DAY,
        "first_seen_utc": datetime(2024, 7, 15, 23, 55, tzinfo=UTC),
        "last_seen_utc": datetime(2024, 7, 16, 0, 5, tzinfo=UTC),
        "end_evidence_timestamp": datetime(2024, 7, 16, 0, 6, tzinfo=UTC),
        "last_processed_date": NEXT_DAY,
        "observation_count": 3,
        "observed_duration_seconds": 600.0,
        "stationary_candidate_seconds": 300.0,
        "start_reason": "OBSERVED_ENTRY",
        "end_reason": "OBSERVED_EXIT",
        "visit_status": "ENDED_OBSERVED",
        "is_cross_day": True,
        "is_qualified_visit": True,
        "observed_entry_detected": True,
        "observed_exit_detected": True,
        "port_snapshot_date": SNAPSHOT,
        "ports_batch_id": PORTS_BATCH,
        "silver_loaded_at_utc": datetime(2024, 7, 17, tzinfo=UTC),
    }

    visits = spark.createDataFrame([visit])

    return visit_functions["build_port_visits"](visits, covered_dates)


def test_port_visit_construction(visit_functions, visit_fact):
    row = visit_fact.first()

    assert row.visit_id == "visit-1"
    assert row.date_key == 20240715
    assert row.last_seen_date_key == 20240716
    assert row.is_cross_day
    assert row.observed_duration_seconds == 600.0

    metrics = visit_functions["validate_port_visits"](
        visit_fact,
        SNAPSHOT.isoformat(),
        PORTS_BATCH,
    )

    assert metrics["rows"] == 1
    assert metrics["unique_visits"] == 1
    assert metrics["invalid_rows"] == 0
    assert metrics["qualified_visits"] == 1
    assert metrics["cross_day_visits"] == 1
    assert metrics["observed_entries"] == 1
    assert metrics["observed_exits"] == 1


@pytest.mark.parametrize("expected_count", [1, 2])
def test_port_visit_reconciliation(
    spark,
    visit_functions,
    visit_fact,
    covered_dates,
    expected_count,
):
    activity = spark.createDataFrame(
        [(DAY, "port-1", expected_count, 1, 1)],
        """
        processing_date date,
        port_id string,
        port_visit_count long,
        qualified_port_visit_count long,
        port_entry_count long
        """,
    )

    validate = visit_functions["validate_visit_reconciliation"]

    if expected_count == 1:
        assert validate(visit_fact, activity, covered_dates) == 1
    else:
        with pytest.raises(
            RuntimeError,
            match="Port visit reconciliation failed",
        ):
            validate(visit_fact, activity, covered_dates)
