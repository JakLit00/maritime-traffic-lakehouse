import ast
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = (
    ROOT / "fabric/workspace/03_silver" / "nb_silver_vessel_movements.Notebook/notebook-content.py"
)


@pytest.fixture(scope="module")
def movement_functions():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    names = {
        "MAX_GAP_SECONDS",
        "MAX_SPEED_KNOTS",
        "EARTH_RADIUS_M",
        "METERS_PER_NAUTICAL_MILE",
        "POSITION_COLUMNS",
    }

    functions = {
        "build_movements",
        "summarize_movements",
    }

    nodes = []

    for node in tree.body:
        if isinstance(node, ast.Assign):
            if any(isinstance(target, ast.Name) and target.id in names for target in node.targets):
                nodes.append(node)

        elif isinstance(node, ast.FunctionDef) and node.name in functions:
            nodes.append(node)

    namespace = {
        "F": F,
        "DataFrame": DataFrame,
        "Window": Window,
    }

    module = ast.Module(body=nodes, type_ignores=[])

    exec(
        compile(module, str(NOTEBOOK), "exec"),
        namespace,
    )

    return namespace


def observation(**overrides):
    record = {
        "processing_date": "2024-07-15",
        "mmsi": "123456789",
        "event_timestamp": "2024-07-15 12:00:00",
        "latitude": 0.0,
        "longitude": 0.0,
        "sog": 10.0,
        "batch_id": "test-batch",
        "source_file": "test.csv.zst",
        "silver_loaded_at_utc": "2026-12-09 12:00:00",
    }

    record.update(overrides)
    return record


def build_source(spark, records):
    schema = """
        processing_date string,
        mmsi string,
        event_timestamp string,
        latitude double,
        longitude double,
        sog double,
        batch_id string,
        source_file string,
        silver_loaded_at_utc string
    """

    return (
        spark.createDataFrame(records, schema)
        .withColumn(
            "processing_date",
            F.col("processing_date").cast("date"),
        )
        .withColumn(
            "event_timestamp",
            F.col("event_timestamp").cast("timestamp"),
        )
        .withColumn(
            "silver_loaded_at_utc",
            F.col("silver_loaded_at_utc").cast("timestamp"),
        )
    )


def test_segment_classification(spark, movement_functions):
    records = [
        observation(),
        observation(
            event_timestamp="2024-07-15 12:01:00",
            longitude=0.001,
        ),
        observation(
            event_timestamp="2024-07-15 12:31:00",
            longitude=0.001,
        ),
        observation(
            event_timestamp="2024-07-15 13:01:01",
            longitude=0.001,
        ),
        observation(
            event_timestamp="2024-07-15 13:02:01",
            longitude=1.0,
        ),
        observation(
            event_timestamp="2024-07-15 13:03:01",
            longitude=1.0,
            sog=None,
        ),
    ]

    source = build_source(spark, records)

    result = movement_functions["build_movements"](source, source.limit(0))

    rows = result.orderBy("event_timestamp").collect()

    assert len(rows) == 6

    assert [row.segment_status for row in rows] == [
        "NO_PREVIOUS_POSITION",
        "VALID",
        "VALID",
        "TIME_GAP",
        "EXCESSIVE_SPEED",
        "VALID",
    ]

    assert rows[0].distance_m is None

    assert rows[1].distance_m == pytest.approx(111.195, abs=0.01)

    assert rows[2].elapsed_seconds == 1800
    assert rows[2].valid_distance_m == 0

    assert rows[3].elapsed_seconds == 1801
    assert rows[3].valid_distance_m is None

    assert rows[4].calculated_speed_knots > 50
    assert rows[4].valid_distance_nm is None

    assert rows[5].sog is None
    assert rows[5].valid_distance_m == 0

    metrics = movement_functions["summarize_movements"](result)

    assert metrics.observation_count == 6
    assert metrics.unique_event_keys == 6
    assert metrics.valid_segments == 3
    assert metrics.time_gaps == 1
    assert metrics.excessive_speed_segments == 1
    assert metrics.no_previous_position == 1
    assert metrics.zero_distance_segments == 2


def test_cross_day_anchor(spark, movement_functions):
    previous = build_source(
        spark,
        [
            observation(
                event_timestamp="2024-07-15 23:00:00",
                longitude=0.0,
                batch_id="previous-batch",
            ),
            observation(
                event_timestamp="2024-07-15 23:59:00",
                longitude=0.001,
                batch_id="previous-batch",
            ),
        ],
    )

    current = build_source(
        spark,
        [
            observation(
                processing_date="2024-07-16",
                event_timestamp="2024-07-16 00:01:00",
                longitude=0.002,
                batch_id="current-batch",
            ),
            observation(
                processing_date="2024-07-16",
                event_timestamp="2024-07-16 00:02:00",
                longitude=0.003,
                batch_id="current-batch",
            ),
            observation(
                processing_date="2024-07-16",
                event_timestamp="2024-07-16 00:01:00",
                mmsi="987654321",
                batch_id="current-batch",
            ),
        ],
    )

    result = movement_functions["build_movements"](current, previous)

    rows = result.orderBy("mmsi", "event_timestamp").collect()

    assert len(rows) == 3

    assert rows[0].is_cross_day
    assert rows[0].elapsed_seconds == 120
    assert rows[0].previous_longitude == 0.001
    assert rows[0].previous_batch_id == "previous-batch"
    assert rows[0].batch_id == "current-batch"
    assert rows[0].segment_status == "VALID"

    assert not rows[1].is_cross_day
    assert rows[1].previous_batch_id == "current-batch"
    assert rows[1].elapsed_seconds == 60

    assert rows[2].segment_status == "NO_PREVIOUS_POSITION"
    assert rows[2].previous_batch_id is None


def test_antimeridian_distance(spark, movement_functions):
    source = build_source(
        spark,
        [
            observation(longitude=179.99),
            observation(
                event_timestamp="2024-07-15 12:10:00",
                longitude=-179.99,
            ),
        ],
    )

    result = movement_functions["build_movements"](source, source.limit(0))

    row = result.filter(F.col("segment_status") == "VALID").first()

    assert row is not None
    assert row.distance_m == pytest.approx(2223.9, abs=0.1)
    assert row.calculated_speed_knots == pytest.approx(7.205, abs=0.01)
