import ast
from datetime import date
from math import isfinite
from pathlib import Path

import pytest
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = (
    ROOT / "fabric/workspace/04_gold" / "nb_gold_traffic_quality.Notebook/notebook-content.py"
)

BATCH_ID = "ais-batch"
PORTS_BATCH_ID = "ports-batch"
SNAPSHOT = "2026-12-08"


@pytest.fixture(scope="module")
def traffic_functions():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    constants = {
        "QUALITY_COUNTERS",
        "MOVEMENT_STATUSES",
        "MATCH_STATUSES",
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

    namespace = {
        "F": F,
        "isfinite": isfinite,
    }

    exec(
        compile(
            ast.Module(body=nodes, type_ignores=[]),
            str(NOTEBOOK),
            "exec",
        ),
        namespace,
    )

    return namespace


@pytest.fixture(scope="module")
def daily_metrics(spark, traffic_functions):
    loaded_at = F.to_timestamp(F.lit("2024-07-15 12:00:00"))

    positions = (
        spark.createDataFrame(
            [
                ("123456789", None),
                ("123456789", 1.0),
            ],
            "mmsi string, sog double",
        )
        .withColumn("batch_id", F.lit(BATCH_ID))
        .withColumn("silver_loaded_at_utc", loaded_at)
    )

    movements = (
        spark.createDataFrame(
            [
                ("NO_PREVIOUS_POSITION", None, None),
                ("VALID", 0.1, 600.0),
            ],
            """
            segment_status string,
            valid_distance_nm double,
            valid_elapsed_seconds double
            """,
        )
        .withColumn("batch_id", F.lit(BATCH_ID))
        .withColumn(
            "source_silver_loaded_at_utc",
            loaded_at,
        )
    )

    matches = (
        spark.createDataFrame(
            [
                ("MATCHED",),
                ("OUTSIDE_PORT",),
            ],
            "match_status string",
        )
        .withColumn("batch_id", F.lit(BATCH_ID))
        .withColumn(
            "source_silver_loaded_at_utc",
            loaded_at,
        )
        .withColumn(
            "port_snapshot_date",
            F.lit(SNAPSHOT).cast("date"),
        )
        .withColumn(
            "ports_batch_id",
            F.lit(PORTS_BATCH_ID),
        )
    )

    quality = dict.fromkeys(
        traffic_functions["QUALITY_COUNTERS"],
        0,
    )

    quality.update(
        {
            "source_rows": 3,
            "accepted_rows": 2,
            "duplicate_rows": 1,
            "missing_sog_rows": 1,
            "batch_id": BATCH_ID,
        }
    )

    return {
        "quality": quality,
        "positions": traffic_functions["summarize_traffic_positions"](positions, BATCH_ID),
        "movements": traffic_functions["summarize_traffic_movements"](movements, BATCH_ID),
        "matches": traffic_functions["summarize_traffic_matches"](
            matches,
            BATCH_ID,
            SNAPSHOT,
            PORTS_BATCH_ID,
        ),
    }


def test_daily_fact_construction(spark, traffic_functions, daily_metrics):
    traffic, quality = traffic_functions["build_daily_facts"](
        spark,
        date(2024, 7, 15),
        date.fromisoformat(SNAPSHOT),
        PORTS_BATCH_ID,
        **daily_metrics,
    )

    assert traffic.count() == 1
    assert quality.count() == 1

    traffic_row = traffic.first()
    quality_row = quality.first()

    assert traffic_row.date_key == 20240715
    assert traffic_row.observation_count == 2
    assert traffic_row.daily_unique_vessels == 1
    assert traffic_row.sog_sum == 1.0
    assert traffic_row.sog_count == 1
    assert traffic_row.valid_segment_count == 1
    assert traffic_row.observed_distance_nm == pytest.approx(0.1)
    assert traffic_row.valid_elapsed_seconds == 600.0
    assert traffic_row.matched_observations == 1
    assert traffic_row.outside_port_observations == 1
    assert traffic_row.ambiguous_observations == 0

    assert quality_row.source_rows == 3
    assert quality_row.accepted_rows == 2
    assert quality_row.duplicate_rows == 1
    assert quality_row.missing_sog_rows == 1
    assert quality_row.no_previous_position_count == 1
    assert quality_row.batch_id == BATCH_ID
    assert quality_row.ports_batch_id == PORTS_BATCH_ID


@pytest.mark.parametrize(
    ("source", "field", "value", "error"),
    [
        (
            "quality",
            "source_rows",
            4,
            "Bronze to Silver reconciliation failed",
        ),
        (
            "movements",
            "invalid_lineage",
            1,
            "Silver source lineage mismatch",
        ),
        (
            "matches",
            "matched_observations",
            2,
            "Spatial match reconciliation failed",
        ),
    ],
)
def test_daily_fact_rejects_inconsistent_metrics(
    traffic_functions,
    daily_metrics,
    source,
    field,
    value,
    error,
):
    metrics = {name: values.copy() for name, values in daily_metrics.items()}

    metrics[source][field] = value

    with pytest.raises(RuntimeError, match=error):
        traffic_functions["validate_daily_metrics"](**metrics)
