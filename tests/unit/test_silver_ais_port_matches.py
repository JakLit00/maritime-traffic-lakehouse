import ast
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import shapely
from shapely.geometry import MultiPolygon, Polygon, box

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = (
    ROOT / "fabric/workspace/03_silver" / "nb_silver_ais_port_matches.Notebook/notebook-content.py"
)


@pytest.fixture(scope="module")
def spatial_functions():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    names = {"build_port_index", "match_batches"}

    nodes = [
        node
        for node in tree.body
        if (isinstance(node, ast.FunctionDef) and node.name in names)
        or (
            isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "MATCH_SCHEMA"
                for target in node.targets
            )
        )
    ]

    namespace = {
        "np": np,
        "shapely": shapely,
    }

    module = ast.Module(body=nodes, type_ignores=[])

    exec(
        compile(module, str(NOTEBOOK), "exec"),
        namespace,
    )

    return namespace


def build_batch(coordinates):
    return pd.DataFrame(
        {
            "mmsi": ["123456789" for _ in coordinates],
            "event_time_us": [
                1721044800000000 + index * 60000000 for index in range(len(coordinates))
            ],
            "source_load_time_us": [1796817600000000 for _ in coordinates],
            "batch_id": ["test-batch" for _ in coordinates],
            "longitude": [longitude for longitude, _ in coordinates],
            "latitude": [latitude for _, latitude in coordinates],
        }
    )


def test_polygon_boundaries_and_holes(spatial_functions):
    polygon = Polygon(
        [(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)],
        holes=[[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]],
    )

    payload = [("port-a", shapely.to_wkb(polygon))]

    batch = build_batch(
        [
            (0.5, 0.5),
            (0, 2),
            (2, 2),
            (1, 2),
            (5, 5),
        ]
    )

    result = next(spatial_functions["match_batches"](iter([batch]), payload))

    assert result["matched_port_ids"].tolist() == [
        ["port-a"],
        ["port-a"],
        [],
        ["port-a"],
        [],
    ]

    assert result["event_time_us"].tolist() == batch["event_time_us"].tolist()


def test_multipolygon_and_ambiguous_matches(
    spatial_functions,
):
    multi = MultiPolygon(
        [
            box(0, 0, 1, 1),
            box(1, 1, 2, 2),
        ]
    )

    payload = [
        ("port-b", shapely.to_wkb(box(0.5, 0.5, 1.5, 1.5))),
        ("port-a", shapely.to_wkb(multi)),
    ]

    batch = build_batch(
        [
            (1, 1),
            (0.2, 0.2),
            (1.8, 1.8),
            (3, 3),
        ]
    )

    result = next(spatial_functions["match_batches"](iter([batch]), payload))

    assert result["matched_port_ids"].tolist() == [
        ["port-a", "port-b"],
        ["port-a"],
        ["port-a"],
        [],
    ]


def test_no_candidates(spatial_functions):
    payload = [("port-a", shapely.to_wkb(box(0, 0, 1, 1)))]

    batch = build_batch([(10, 10), (20, 20)])

    result = next(spatial_functions["match_batches"](iter([batch]), payload))

    assert len(result) == 2
    assert result["matched_port_ids"].tolist() == [[], []]


def test_arrow_roundtrip(spark, spatial_functions):
    payload = [("port-a", shapely.to_wkb(box(0, 0, 1, 1)))]

    source = spark.createDataFrame(
        [
            (
                "123456789",
                1721044800000000,
                1796817600000000,
                "test-batch",
                0.5,
                0.5,
            ),
            (
                "123456789",
                1721044860000000,
                1796817600000000,
                "test-batch",
                5.0,
                5.0,
            ),
        ],
        """
        mmsi string,
        event_time_us long,
        source_load_time_us long,
        batch_id string,
        longitude double,
        latitude double
        """,
    )

    match_batches = spatial_functions["match_batches"]

    result = (
        source.mapInPandas(
            lambda batches: match_batches(batches, payload),
            schema=spatial_functions["MATCH_SCHEMA"],
        )
        .orderBy("event_time_us")
        .collect()
    )

    assert len(result) == 2
    assert result[0].matched_port_ids == ["port-a"]
    assert result[1].matched_port_ids == []
    assert result[0].event_time_us == 1721044800000000
    assert result[0].source_load_time_us == 1796817600000000
    assert result[0].batch_id == "test-batch"
