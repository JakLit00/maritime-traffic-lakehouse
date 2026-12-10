import ast
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from pyspark.sql import Window
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = ROOT / "fabric/workspace/04_gold" / "nb_gold_vessel_track.Notebook/notebook-content.py"

DAY = date(2024, 7, 15)
MMSI = "123456789"
BATCH = "ais-batch"

REFERENCE = {
    "daily_unique_vessels": 1,
    "observation_count": 8,
    "valid_segment_count": 6,
}


@pytest.fixture(scope="module")
def track_functions():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    constants = {
        "DAILY_KEYS",
        "SEGMENT_STATUSES",
        "TARGET_COLUMNS",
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

    namespace = {"F": F, "Window": Window}

    exec(
        compile(ast.Module(body=nodes, type_ignores=[]), str(NOTEBOOK), "exec"),
        namespace,
    )

    return namespace


def timestamp(hour, minute):
    return datetime(2024, 7, 15, hour, minute, tzinfo=UTC)


@pytest.fixture(scope="module")
def movements(spark):
    positions = [
        (0, 45, 179.5, "NO_PREVIOUS_POSITION"),
        (0, 55, 179.6, "VALID"),
        (1, 5, 179.7, "VALID"),
        (2, 0, 179.8, "TIME_GAP"),
        (2, 20, 179.8, "VALID"),
        (2, 45, 179.9, "VALID"),
        (3, 5, -179.9, "VALID"),
        (3, 15, -179.8, "VALID"),
    ]

    rows = []
    previous = None

    for hour, minute, longitude, status in positions:
        current = timestamp(hour, minute)

        rows.append(
            (
                DAY,
                MMSI,
                current,
                45.0,
                longitude,
                12.0,
                previous,
                status,
                BATCH,
                datetime(2024, 7, 17, tzinfo=UTC),
            )
        )

        previous = current

    return spark.createDataFrame(
        rows,
        """
        processing_date date,
        mmsi string,
        event_timestamp timestamp,
        latitude double,
        longitude double,
        sog double,
        previous_timestamp timestamp,
        segment_status string,
        batch_id string,
        source_silver_loaded_at_utc timestamp
        """,
    )


def test_vessel_track_sampling(track_functions, movements):
    frame = track_functions["build_vessel_track"](movements, BATCH)

    rows = frame.orderBy("point_order").collect()

    assert len(rows) == 4
    assert [row.point_order for row in rows] == [1, 2, 3, 4]

    assert [row.event_timestamp.minute for row in rows] == [55, 5, 45, 15]

    assert [row.longitude for row in rows] == [179.6, 179.7, 179.9, -179.8]

    assert rows[0].track_id == rows[1].track_id
    assert rows[1].track_id != rows[2].track_id
    assert rows[2].track_id != rows[3].track_id

    metrics = track_functions["validate_vessel_track"](frame, REFERENCE)

    assert metrics["rows"] == 4
    assert metrics["unique_tracks"] == 3
    assert metrics["source_observations"] == 8
    assert metrics["source_valid_segments"] == 6
    assert metrics["invalid_rows"] == 0
    assert metrics["reduction_percent"] == 50.0


def test_vessel_track_invalid_source(track_functions, movements):
    invalid = movements.withColumn(
        "batch_id",
        F.when(
            F.col("event_timestamp") == F.lit(timestamp(0, 45)),
            F.lit("wrong-batch"),
        ).otherwise(F.col("batch_id")),
    )

    frame = track_functions["build_vessel_track"](invalid, BATCH)

    with pytest.raises(RuntimeError, match="Invalid vessel track fact"):
        track_functions["validate_vessel_track"](frame, REFERENCE)


def test_vessel_track_reconciliation(track_functions, movements):
    frame = track_functions["build_vessel_track"](movements, BATCH)

    reference = {
        **REFERENCE,
        "observation_count": 9,
    }

    with pytest.raises(
        RuntimeError,
        match="Vessel track reconciliation failed",
    ):
        track_functions["validate_vessel_track"](frame, reference)
