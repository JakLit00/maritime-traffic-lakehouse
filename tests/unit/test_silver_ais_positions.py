import ast
from pathlib import Path

import pytest
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = (
    ROOT / "fabric/workspace/03_silver" / "nb_silver_ais_positions.Notebook/notebook-content.py"
)

SOURCE_COLUMNS = [
    "mmsi",
    "base_date_time",
    "longitude",
    "latitude",
    "sog",
    "cog",
    "heading",
    "vessel_name",
    "imo",
    "call_sign",
    "vessel_type",
    "status",
    "length",
    "width",
    "draft",
    "cargo",
    "transceiver",
]


@pytest.fixture(scope="module")
def silver_functions():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    names = {
        "clean_text",
        "clean_double",
        "clean_integer",
        "classify_positions",
        "summarize_positions",
    }

    functions = [
        node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names
    ]

    assert {node.name for node in functions} == names

    namespace = {
        "F": F,
        "Window": Window,
        "Column": Column,
        "DataFrame": DataFrame,
    }

    module = ast.Module(body=functions, type_ignores=[])
    exec(compile(module, str(NOTEBOOK), "exec"), namespace)

    return namespace


def observation(**overrides):
    record = {
        "mmsi": "123456789",
        "base_date_time": "2024-07-15T00:00:00",
        "longitude": "-74.0",
        "latitude": "40.0",
        "sog": "12.5",
        "cog": "90",
        "heading": "90",
        "vessel_name": "TEST VESSEL",
        "imo": "1234567",
        "call_sign": "TEST",
        "vessel_type": "70",
        "status": "0",
        "length": "100",
        "width": "20",
        "draft": "5",
        "cargo": "70",
        "transceiver": "A",
    }

    record.update(overrides)
    return record


def build_source(spark, records):
    schema = ", ".join(f"{name} string" for name in SOURCE_COLUMNS)

    return (
        spark.createDataFrame(records, schema)
        .withColumn(
            "processing_date",
            F.lit("2024-07-15").cast("date"),
        )
        .withColumn("source_file", F.lit("ais-2024-07-15.csv.zst"))
        .withColumn("source_content_md5", F.lit("test-checksum"))
        .withColumn("source_etag", F.lit("test-etag"))
        .withColumn("batch_id", F.lit("test-batch"))
        .withColumn(
            "bronze_loaded_at_utc",
            F.lit("2026-12-08 12:00:00").cast("timestamp"),
        )
    )


def test_classification_and_quality_reconciliation(
    spark,
    silver_functions,
):
    records = [
        observation(sog=None),
        observation(),
        observation(
            base_date_time="2024-07-15T00:01:00",
            latitude="40.1",
        ),
        observation(
            base_date_time="2024-07-15T00:01:00",
            latitude="40.2",
        ),
        observation(
            base_date_time="2024-07-15T00:02:00",
            sog=None,
            cog="360",
            heading="511",
            length="-1",
            vessel_type="70.0",
        ),
        observation(
            base_date_time="2024-07-15T00:03:00",
            sog="0",
        ),
        observation(
            base_date_time="2024-07-15T00:04:00",
            sog="99.8",
        ),
        observation(mmsi="123"),
        observation(base_date_time="invalid"),
        observation(base_date_time="2024-07-16T00:00:00"),
        observation(latitude="91"),
        observation(longitude="NaN"),
    ]

    source = build_source(spark, records)

    classified = silver_functions["classify_positions"](source).cache()

    try:
        metrics = silver_functions["summarize_positions"](classified).first()

        assert metrics.source_rows == 12
        assert metrics.accepted_rows == 4
        assert metrics.duplicate_rows == 1
        assert metrics.conflicting_position_rows == 2
        assert metrics.invalid_required_rows == 5

        assert metrics.invalid_mmsi_rows == 1
        assert metrics.invalid_timestamp_rows == 1
        assert metrics.date_mismatch_rows == 1
        assert metrics.invalid_coordinates_rows == 2

        assert metrics.missing_sog_rows == 1
        assert metrics.missing_cog_rows == 1
        assert metrics.missing_heading_rows == 1
        assert metrics.zero_sog_rows == 1
        assert metrics.high_speed_rows == 1
        assert metrics.source_batch_count == 1

        accepted = (
            classified.filter(F.col("_disposition") == "ACCEPTED")
            .orderBy("event_timestamp")
            .collect()
        )

        assert accepted[0].sog == 12.5
        assert accepted[1].sog is None
        assert accepted[1].cog is None
        assert accepted[1].heading is None
        assert accepted[1].length is None
        assert accepted[1].vessel_type == 70
        assert accepted[2].sog == 0
        assert accepted[3].is_high_speed is True

    finally:
        classified.unpersist()


def test_deduplication_is_deterministic(spark, silver_functions):
    records = [
        observation(vessel_name="VESSEL A"),
        observation(vessel_name="VESSEL B"),
    ]

    classify = silver_functions["classify_positions"]

    def selected_name(rows):
        result = (
            classify(build_source(spark, rows))
            .filter(F.col("_disposition") == "ACCEPTED")
            .select("vessel_name")
            .collect()
        )

        assert len(result) == 1
        return result[0].vessel_name

    assert selected_name(records) == selected_name(list(reversed(records)))
