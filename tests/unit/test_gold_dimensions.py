import ast
from pathlib import Path

import pytest
import shapely
from pyspark.sql import functions as F
from shapely.geometry import Polygon

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = ROOT / "fabric/workspace/04_gold" / "nb_gold_dimensions.Notebook/notebook-content.py"


@pytest.fixture(scope="module")
def dimension_functions():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    nodes = [
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        or (
            isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "VESSEL_ATTRIBUTES"
                for target in node.targets
            )
        )
    ]

    namespace = {
        "F": F,
        "shapely": shapely,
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


def make_vessels(spark, rows):
    return (
        spark.createDataFrame(
            rows,
            """
            processing_date string,
            mmsi string,
            vessel_name string,
            imo string,
            call_sign string,
            vessel_type int,
            length double,
            width double,
            has_static_attribute_conflict boolean
            """,
        )
        .withColumn(
            "processing_date",
            F.to_date("processing_date"),
        )
        .withColumn(
            "first_seen_utc",
            F.to_timestamp("processing_date"),
        )
        .withColumn(
            "last_seen_utc",
            F.to_timestamp("processing_date") + F.expr("INTERVAL 12 HOURS"),
        )
        .withColumn(
            "representative_seen_utc",
            F.col("last_seen_utc"),
        )
    )


def test_calendar_leap_year_and_iso_weeks(spark, dimension_functions):
    frame = dimension_functions["build_dim_date"](spark, 2024)

    metrics = frame.agg(
        F.count("*").alias("rows"),
        F.count_distinct("date_key").alias("unique_keys"),
        F.min("date_key").alias("first_key"),
        F.max("date_key").alias("last_key"),
    ).first()

    assert metrics.rows == 366
    assert metrics.unique_keys == 366
    assert metrics.first_key == 20240101
    assert metrics.last_key == 20241231

    selected = {
        row.date_key: row
        for row in frame.filter(
            F.col("date_key").isin(
                20240101,
                20240229,
                20240302,
                20241230,
            )
        ).collect()
    }

    assert selected[20240101].day_of_week == 1
    assert selected[20240101].day_name == "Monday"
    assert not selected[20240101].is_weekend

    assert selected[20240229].month == 2
    assert selected[20240229].day_of_month == 29

    assert selected[20240302].is_weekend

    assert selected[20241230].week_of_year == 1
    assert selected[20241230].iso_week_year == 2025


def test_vessel_type_classification(spark, dimension_functions):
    expected = [
        (None, "Unknown"),
        (0, "Unknown"),
        (1, "Unclassified"),
        (20, "Wing in Ground"),
        (29, "Wing in Ground"),
        (30, "Fishing"),
        (31, "Tug and Towing"),
        (32, "Tug and Towing"),
        (33, "Service and Special Purpose"),
        (34, "Service and Special Purpose"),
        (35, "Military and Law Enforcement"),
        (36, "Pleasure and Sailing"),
        (37, "Pleasure and Sailing"),
        (40, "High Speed Craft"),
        (49, "High Speed Craft"),
        (50, "Service and Special Purpose"),
        (51, "Service and Special Purpose"),
        (52, "Tug and Towing"),
        (55, "Military and Law Enforcement"),
        (58, "Service and Special Purpose"),
        (59, "Other"),
        (60, "Passenger"),
        (69, "Passenger"),
        (70, "Cargo"),
        (79, "Cargo"),
        (80, "Tanker"),
        (89, "Tanker"),
        (90, "Other"),
        (99, "Other"),
        (100, "Unclassified"),
    ]

    source = spark.createDataFrame(
        expected,
        "vessel_type int, expected_group string",
    )

    result = source.withColumn(
        "actual_group",
        dimension_functions["vessel_type_group"](F.col("vessel_type")),
    )

    assert result.filter(~F.col("actual_group").eqNullSafe(F.col("expected_group"))).count() == 0


def test_vessel_latest_coherent_snapshot(spark, dimension_functions):
    source = make_vessels(
        spark,
        [
            (
                "2024-07-15",
                "012345678",
                "VESSEL A",
                "IMO1234567",
                "CALL-A",
                70,
                100.0,
                20.0,
                False,
            ),
            (
                "2024-07-16",
                "012345678",
                "VESSEL A",
                None,
                "CALL-A",
                70,
                100.0,
                20.0,
                False,
            ),
        ],
    )

    frame = dimension_functions["build_dim_vessel"](source)

    rows = (
        frame.withColumn("first_date", F.to_date("first_seen_utc"))
        .withColumn("last_date", F.to_date("last_seen_utc"))
        .collect()
    )

    assert len(rows) == 1

    vessel = rows[0]

    assert vessel.mmsi == "012345678"
    assert vessel.vessel_name == "VESSEL A"
    assert vessel.imo is None
    assert vessel.call_sign == "CALL-A"
    assert vessel.vessel_type_group == "Cargo"
    assert str(vessel.first_date) == "2024-07-15"
    assert str(vessel.last_date) == "2024-07-16"
    assert str(vessel.representative_date) == "2024-07-16"
    assert not vessel.has_static_attribute_conflict


def test_vessel_static_attribute_conflicts(spark, dimension_functions):
    source = make_vessels(
        spark,
        [
            (
                "2024-07-15",
                "123456789",
                "OLD NAME",
                None,
                None,
                70,
                100.0,
                20.0,
                False,
            ),
            (
                "2024-07-16",
                "123456789",
                "NEW NAME",
                None,
                None,
                70,
                100.0,
                20.0,
                False,
            ),
            (
                "2024-07-15",
                "234567890",
                "VESSEL B",
                None,
                None,
                30,
                15.0,
                4.0,
                True,
            ),
            (
                "2024-07-16",
                "234567890",
                "VESSEL B",
                None,
                None,
                30,
                15.0,
                4.0,
                False,
            ),
            (
                "2024-07-15",
                "345678901",
                None,
                None,
                None,
                None,
                None,
                None,
                False,
            ),
        ],
    )

    vessels = {row.mmsi: row for row in dimension_functions["build_dim_vessel"](source).collect()}

    assert len(vessels) == 3

    assert vessels["123456789"].has_static_attribute_conflict
    assert vessels["123456789"].vessel_name == "NEW NAME"

    assert vessels["234567890"].has_static_attribute_conflict

    assert not vessels["345678901"].has_static_attribute_conflict
    assert vessels["345678901"].vessel_type_group == "Unknown"


def test_representative_port_coordinates(dimension_functions):
    polygon = Polygon(
        [
            (0, 0),
            (4, 0),
            (4, 1),
            (1, 1),
            (1, 3),
            (4, 3),
            (4, 4),
            (0, 4),
            (0, 0),
        ]
    )

    assert polygon.is_valid
    assert not polygon.covers(polygon.centroid)

    longitude, latitude = dimension_functions["representative_coordinates"](shapely.to_wkb(polygon))

    assert polygon.covers(shapely.Point(longitude, latitude))

    invalid = Polygon(
        [
            (0, 0),
            (2, 2),
            (0, 2),
            (2, 0),
            (0, 0),
        ]
    )

    with pytest.raises(
        ValueError,
        match="Invalid port geometry",
    ):
        dimension_functions["representative_coordinates"](shapely.to_wkb(invalid))


def test_dimension_validation_rejects_duplicate_keys(spark, dimension_functions):
    source = spark.createDataFrame(
        [(1,), (1,)],
        "date_key int",
    )

    with pytest.raises(
        RuntimeError,
        match="Dimension validation failed",
    ):
        dimension_functions["validate_dimension"](
            source,
            "date_key",
            2,
            F.col("date_key").isNull(),
        )
