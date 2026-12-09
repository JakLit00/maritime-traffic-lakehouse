import ast
import json
from pathlib import Path

import numpy as np
import pytest
import shapely
from shapely.geometry import shape

ROOT = Path(__file__).resolve().parents[2]

NOTEBOOK = ROOT / "fabric/workspace/03_silver" / "nb_silver_ports.Notebook/notebook-content.py"


@pytest.fixture(scope="module")
def prepare_geometry():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))

    names = {
        "validate_coordinates",
        "prepare_geometry",
    }

    functions = [
        node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names
    ]

    assert {node.name for node in functions} == names

    namespace = {
        "json": json,
        "np": np,
        "shapely": shapely,
        "shape": shape,
    }

    module = ast.Module(body=functions, type_ignores=[])
    exec(compile(module, str(NOTEBOOK), "exec"), namespace)

    return namespace["prepare_geometry"]


def polygon(coordinates):
    return json.dumps(
        {
            "type": "Polygon",
            "coordinates": [coordinates],
        }
    )


def test_valid_polygon(prepare_geometry):
    source = polygon(
        [
            [-74, 40],
            [-73, 40],
            [-73, 41],
            [-74, 41],
            [-74, 40],
        ]
    )

    result = prepare_geometry(source)
    geometry = shapely.from_wkb(result["geometry_wkb"])

    assert geometry.is_valid
    assert geometry.equals(shape(json.loads(source)))
    assert result["geometry_repaired"] is False
    assert result["geometry_repair_method"] is None
    assert result["srid"] == 4326
    assert result["coordinate_count"] == 5
    assert result["min_longitude"] == -74
    assert result["max_longitude"] == -73
    assert result["min_latitude"] == 40
    assert result["max_latitude"] == 41


def test_repair_self_intersection(prepare_geometry):
    source = polygon(
        [
            [0, 0],
            [2, 2],
            [0, 2],
            [2, 0],
            [0, 0],
        ]
    )

    assert not shape(json.loads(source)).is_valid

    result = prepare_geometry(source)
    geometry = shapely.from_wkb(result["geometry_wkb"])

    assert result["geometry_repaired"] is True
    assert result["geometry_repair_method"] == "structure"
    assert result["geometry_type"] == "MultiPolygon"
    assert geometry.is_valid
    assert geometry.area == pytest.approx(2.0)


def test_geometry_with_hole(prepare_geometry):
    source = json.dumps(
        {
            "type": "Polygon",
            "coordinates": [
                [[0, 0], [4, 0], [4, 4], [0, 4], [0, 0]],
                [[1, 1], [1, 3], [3, 3], [3, 1], [1, 1]],
            ],
        }
    )

    result = prepare_geometry(source)
    geometry = shapely.from_wkb(result["geometry_wkb"])

    assert len(geometry.interiors) == 1
    assert geometry.area == pytest.approx(12.0)
    assert not result["geometry_repaired"]


def test_deterministic_wkb(prepare_geometry):
    coordinates = [
        [0, 0],
        [2, 0],
        [2, 2],
        [0, 2],
        [0, 0],
    ]

    first = prepare_geometry(polygon(coordinates))
    second = prepare_geometry(polygon(list(reversed(coordinates))))

    assert first["geometry_wkb"] == second["geometry_wkb"]


@pytest.mark.parametrize(
    "coordinates",
    [
        [[0, 91], [1, 91], [1, 89], [0, 91]],
        [[181, 0], [179, 1], [179, 0], [181, 0]],
        [[179, 0], [-179, 0], [-179, 1], [179, 0]],
        [[0, 0], [1, 1], [2, 2], [0, 0]],
    ],
)
def test_reject_invalid_geometry(
    prepare_geometry,
    coordinates,
):
    with pytest.raises(ValueError):
        prepare_geometry(polygon(coordinates))


def test_reject_non_polygon(prepare_geometry):
    source = json.dumps(
        {
            "type": "Point",
            "coordinates": [0, 0],
        }
    )

    with pytest.raises(ValueError, match="polygonal"):
        prepare_geometry(source)


def test_reject_empty_polygon(prepare_geometry):
    source = json.dumps(
        {
            "type": "Polygon",
            "coordinates": [],
        }
    )

    with pytest.raises(ValueError):
        prepare_geometry(source)
