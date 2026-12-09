import ast
from pathlib import Path

import pytest
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = ROOT / "fabric/workspace/03_silver" / "nb_silver_vessels.Notebook/notebook-content.py"


@pytest.fixture(scope="module")
def build_vessels():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    function = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "build_vessels"
    )

    namespace = {"F": F, "DataFrame": DataFrame}
    module = ast.Module(body=[function], type_ignores=[])

    exec(
        compile(module, str(NOTEBOOK), "exec"),
        namespace,
    )

    return namespace["build_vessels"]


def observation(**overrides):
    record = {
        "processing_date": "2024-07-15",
        "mmsi": "123456789",
        "event_timestamp": "2024-07-15 12:00:00",
        "vessel_name": "TEST VESSEL",
        "imo": "IMO1234567",
        "call_sign": "TEST",
        "vessel_type": 70,
        "length": 100.0,
        "width": 20.0,
        "draft": 5.0,
        "cargo": 70,
        "transceiver": "A",
        "source_file": "test.csv.zst",
        "batch_id": "test-batch",
        "silver_loaded_at_utc": "2026-12-09 12:00:00",
    }

    record.update(overrides)
    return record


def build_source(spark, records):
    schema = """
        processing_date string,
        mmsi string,
        event_timestamp string,
        vessel_name string,
        imo string,
        call_sign string,
        vessel_type int,
        length double,
        width double,
        draft double,
        cargo int,
        transceiver string,
        source_file string,
        batch_id string,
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


def test_representative_selection(spark, build_vessels):
    records = [
        observation(),
        observation(
            event_timestamp="2024-07-15 13:00:00",
            draft=6.0,
            cargo=80,
            transceiver="B",
        ),
        observation(
            event_timestamp="2024-07-15 14:00:00",
            vessel_name=None,
            draft=7.0,
        ),
    ]

    result = (
        build_vessels(build_source(spark, records))
        .withColumn(
            "last_seen_hour_utc",
            F.hour("last_seen_utc"),
        )
        .withColumn(
            "representative_seen_hour_utc",
            F.hour("representative_seen_utc"),
        )
        .first()
    )

    assert result.observation_count == 3
    assert result.attribute_completeness == 6
    assert result.vessel_name == "TEST VESSEL"
    assert result.draft == 6.0
    assert result.cargo == 80
    assert result.transceiver == "B"
    assert result.has_draft_variation
    assert result.has_cargo_variation
    assert result.has_transceiver_variation
    assert not result.has_static_attribute_conflict
    assert result.last_seen_hour_utc == 14
    assert result.representative_seen_hour_utc == 13


def test_daily_grain_and_missing_attributes(spark, build_vessels):
    records = [
        observation(),
        observation(
            event_timestamp="2024-07-15 13:00:00",
            vessel_name="OTHER NAME",
        ),
        observation(
            processing_date="2024-07-16",
            event_timestamp="2024-07-16 12:00:00",
        ),
        observation(
            mmsi="987654321",
            vessel_name=None,
            imo=None,
            call_sign=None,
            vessel_type=None,
            length=None,
            width=None,
        ),
    ]

    result = build_vessels(build_source(spark, records)).collect()

    rows = {(str(row.processing_date), row.mmsi): row for row in result}

    assert len(result) == 3
    assert sum(row.observation_count for row in result) == 4

    first = rows[("2024-07-15", "123456789")]
    missing = rows[("2024-07-15", "987654321")]

    assert first.observation_count == 2
    assert first.vessel_name == "OTHER NAME"
    assert first.has_static_attribute_conflict
    assert missing.attribute_completeness == 0
    assert missing.vessel_name is None
    assert not missing.has_static_attribute_conflict


def test_inconsistent_batch_detection(spark, build_vessels):
    records = [
        observation(),
        observation(
            event_timestamp="2024-07-15 13:00:00",
            batch_id="other-batch",
        ),
        observation(
            event_timestamp="2024-07-15 14:00:00",
            batch_id=None,
        ),
    ]

    result = build_vessels(build_source(spark, records)).first()

    assert result["_batch_count"] == 2
    assert result["_missing_batch_rows"] == 1
