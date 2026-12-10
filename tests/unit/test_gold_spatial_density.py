import ast
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = (
    ROOT / "fabric/workspace/04_gold" / "nb_gold_spatial_density.Notebook/notebook-content.py"
)

DAY = date(2024, 7, 15)
BATCH_ID = "ais-batch"


@pytest.fixture(scope="module")
def spatial_functions():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    constants = {
        "GRID_SCALE",
        "DAILY_KEYS",
        "ADDITIVE_METRICS",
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

    namespace = {"F": F}

    exec(
        compile(ast.Module(body=nodes, type_ignores=[]), str(NOTEBOOK), "exec"),
        namespace,
    )

    return namespace


def test_grid_assignment(spark, spatial_functions):
    positions = spark.createDataFrame(
        [
            (0.01, 0.01),
            (0.09, 0.09),
            (-0.01, -0.01),
            (90.0, 180.0),
            (-90.0, -180.0),
        ],
        "latitude double, longitude double",
    )

    rows = {
        (row.latitude, row.longitude): row
        for row in spatial_functions["assign_grid_cells"](positions).collect()
    }

    assert rows[(0.01, 0.01)].grid_id == "10_900_1800"
    assert rows[(0.09, 0.09)].grid_id == "10_900_1800"
    assert rows[(-0.01, -0.01)].grid_id == "10_899_1799"

    assert rows[(90.0, 180.0)].grid_latitude == 89.95
    assert rows[(90.0, 180.0)].grid_longitude == 179.95
    assert rows[(-90.0, -180.0)].grid_latitude == -89.95
    assert rows[(-90.0, -180.0)].grid_longitude == -179.95


def test_invalid_coordinates(spark, spatial_functions):
    positions = spark.createDataFrame(
        [
            (91.0, 0.0),
            (0.0, 181.0),
            (None, 0.0),
            (float("nan"), 0.0),
        ],
        "latitude double, longitude double",
    )

    rows = spatial_functions["assign_grid_cells"](positions).collect()

    assert all(not row.valid_coordinates for row in rows)


@pytest.fixture(scope="module")
def spatial_density(spark, spatial_functions):
    positions = (
        spark.createDataFrame(
            [
                (DAY, "123456789", 0.01, 0.01, 0.0),
                (DAY, "123456789", 0.02, 0.02, 4.0),
                (DAY, "987654321", 0.03, 0.03, None),
            ],
            """
            processing_date date,
            mmsi string,
            latitude double,
            longitude double,
            sog double
            """,
        )
        .withColumn("batch_id", F.lit(BATCH_ID))
        .withColumn(
            "silver_loaded_at_utc",
            F.to_timestamp(F.lit("2024-07-15 12:00:00")),
        )
    )

    frame = spatial_functions["build_spatial_density"](positions, BATCH_ID)
    return frame


@pytest.mark.parametrize("valid", [True, False])
def test_spatial_reconciliation(spatial_functions, spatial_density, valid):
    reference = {
        "observation_count": 3 if valid else 4,
        "sog_sum": 4.0,
        "sog_count": 2,
        "zero_sog_count": 1,
    }

    validate = spatial_functions["validate_spatial_density"]

    if valid:
        metrics = validate(spatial_density, reference)

        assert metrics["rows"] == 1
        assert metrics["unique_keys"] == 1
        assert metrics["invalid_rows"] == 0
        assert metrics["vessel_grid_pairs"] == 2
        assert metrics["observation_count"] == 3
    else:
        with pytest.raises(
            RuntimeError,
            match="Spatial density reconciliation failed",
        ):
            validate(spatial_density, reference)
