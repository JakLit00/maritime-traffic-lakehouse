import ast
import base64
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).resolve().parents[2]
NOTEBOOKS = ROOT / "fabric" / "workspace"
NOTEBOOK_FILES = sorted(NOTEBOOKS.rglob("*.Notebook/notebook-content.py"))

DIAGNOSTIC_FILES = sorted(
    path
    for path in (ROOT / "fabric" / "notebooks").rglob("*.ipynb")
    if path.stem
    in {
        "nb_ais_source_validation",
        "nb_ports_source_validation",
    }
)


def read_source(path):
    return path.read_text(encoding="utf-8-sig")


def load_function(notebook_name, function_name, namespace):
    matches = list(NOTEBOOKS.rglob(f"{notebook_name}.Notebook/notebook-content.py"))
    assert len(matches) == 1
    path = matches[0]
    tree = ast.parse(read_source(path))
    function = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == function_name
    )
    # Load only the function under test without executing notebook cells.
    module = ast.Module(body=[function], type_ignores=[])
    exec(compile(module, str(path), "exec"), namespace)
    return namespace[function_name]


@pytest.mark.parametrize("path", NOTEBOOK_FILES, ids=lambda path: path.parent.stem)
def test_notebook_syntax(path):
    ast.parse(read_source(path))


def test_notebook_inventory():
    expected = {
        "nb_validate_ais_landing",
        "nb_ingest_ports",
        "nb_bronze_ais",
        "nb_bronze_ports",
        "nb_silver_ais_positions",
        "nb_environment_check",
        "nb_validate_bronze",
    }

    names = [path.parent.stem for path in NOTEBOOK_FILES]

    assert expected.issubset(names)
    assert len(names) == len(set(names))


@pytest.fixture
def ais_validation(tmp_path):
    payload = b"example AIS content"
    checksum = base64.b64encode(
        hashlib.md5(payload, usedforsecurity=False).digest()
    ).decode("ascii")

    response = Mock()
    response.headers = {
        "Content-Length": str(len(payload)),
        "Content-MD5": checksum,
        "ETag": "test-etag",
    }

    file_path = tmp_path / "ais-2024-07-15.csv.zst"

    def list_files(path):
        return [
            SimpleNamespace(
                name=item.name,
                size=item.stat().st_size,
                isFile=item.is_file(),
            )
            for item in Path(path).iterdir()
        ]

    def copy_file(source, destination, recurse):
        Path.from_uri(destination).write_bytes(
            Path(source).read_bytes()
        )
        return True

    def put_file(path, content, overwrite):
        target = Path(path)

        if target.exists() and not overwrite:
            raise FileExistsError(target)

        target.write_text(content, encoding="utf-8")
        return True

    fs = SimpleNamespace(
        exists=Mock(side_effect=lambda path: Path(path).exists()),
        ls=Mock(side_effect=list_files),
        cp=Mock(side_effect=copy_file),
        head=Mock(
            side_effect=lambda path: Path(path).read_text(
                encoding="utf-8"
            )
        ),
        put=Mock(side_effect=put_file),
    )

    namespace = {
        "file_path": file_path,
        "manifest_path": tmp_path / "manifest.json",
        "landing_path": tmp_path,
        "file_name": file_path.name,
        "processing_date": "2024-07-15",
        "validation_mode": "preflight",
        "source_url": "https://example.com/ais.csv.zst",
        "requests": SimpleNamespace(head=Mock(return_value=response)),
        "notebookutils": SimpleNamespace(fs=fs),
        "hashlib": hashlib,
        "base64": base64,
        "json": json,
        "datetime": datetime,
        "timezone": timezone,
        "Path": Path,
        "TemporaryDirectory": TemporaryDirectory,
    }

    return (
        load_function("nb_validate_ais_landing", "validate_landing", namespace),
        namespace,
        payload,
    )


def test_missing_ais_preflight(ais_validation):
    validate, namespace, _ = ais_validation
    assert validate()["status"] == "MISSING"
    namespace["requests"].head.assert_not_called()


def test_missing_ais_postcopy(ais_validation):
    validate, namespace, _ = ais_validation
    namespace["validation_mode"] = "postcopy"
    with pytest.raises(FileNotFoundError):
        validate()


def test_valid_ais_manifest(ais_validation):
    validate, namespace, payload = ais_validation
    namespace["file_path"].write_bytes(payload)
    assert validate()["status"] == "VALID"
    original_manifest = namespace["manifest_path"].read_bytes()
    assert validate()["status"] == "VALID"
    assert namespace["manifest_path"].read_bytes() == original_manifest


def test_corrupted_ais_checksum(ais_validation):
    validate, namespace, payload = ais_validation
    namespace["file_path"].write_bytes(b"x" * len(payload))
    with pytest.raises(RuntimeError, match="MD5"):
        validate()
    assert not namespace["manifest_path"].exists()

def test_ais_postcopy_after_missing_preflight(ais_validation):
    validate, namespace, payload = ais_validation

    assert validate()["status"] == "MISSING"

    namespace["file_path"].write_bytes(payload)
    namespace["validation_mode"] = "postcopy"

    assert validate()["status"] == "VALID"
    assert namespace["manifest_path"].exists()


def test_ais_temporary_copy_failure(ais_validation):
    validate, namespace, payload = ais_validation

    namespace["file_path"].write_bytes(payload)

    fs = namespace["notebookutils"].fs
    fs.cp.side_effect = None
    fs.cp.return_value = False

    with pytest.raises(RuntimeError, match="Temporary AIS file copy failed"):
        validate()

    assert not namespace["manifest_path"].exists()


def test_ais_file_size_mismatch(ais_validation):
    validate, namespace, payload = ais_validation

    namespace["file_path"].write_bytes(payload + b"x")

    with pytest.raises(RuntimeError, match="File size validation failed"):
        validate()

    assert not namespace["manifest_path"].exists()


def test_ais_manifest_mismatch(ais_validation):
    validate, namespace, payload = ais_validation

    namespace["file_path"].write_bytes(payload)

    assert validate()["status"] == "VALID"

    manifest_path = namespace["manifest_path"]
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["source_etag"] = "changed-etag"

    manifest_path.write_text(
        json.dumps(manifest),
        encoding="utf-8",
    )

    with pytest.raises(RuntimeError, match="Manifest mismatch: source_etag"):
        validate()

def test_incomplete_ports_snapshot(tmp_path):
    validate = load_function(
        "nb_ingest_ports",
        "validate_snapshot",
        {"landing_path": tmp_path, "manifest_path": tmp_path / "manifest.json"},
    )
    with pytest.raises(RuntimeError, match="without a manifest"):
        validate()


def test_existing_ports_snapshot_is_skipped():
    fetch_ports = Mock()
    ingest = load_function(
        "nb_ingest_ports",
        "ingest_ports",
        {
            "validate_snapshot": Mock(
                return_value={"layer_count": 7, "feature_count": 79, "total_size_bytes": 1000}
            ),
            "snapshot_date": "2026-12-08",
            "fetch_ports": fetch_ports,
        },
    )
    assert ingest()["status"] == "SKIPPED"
    fetch_ports.assert_not_called()


def test_unexpected_ports_layer_name(tmp_path):
    expected_layers = {1: "Pacific Islands"}
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "snapshot_date": "2026-12-08",
                "crs": "EPSG:4326",
                "layers": [{"layer_id": 1, "layer_name": "Wrong name"}],
            }
        ),
        encoding="utf-8",
    )
    validate = load_function(
        "nb_ingest_ports",
        "validate_snapshot",
        {
            "landing_path": tmp_path,
            "manifest_path": manifest_path,
            "snapshot_date": "2026-12-08",
            "expected_layers": expected_layers,
            "json": json,
        },
    )
    with pytest.raises(RuntimeError, match="Unexpected layer name"):
        validate()


@pytest.mark.parametrize("path", DIAGNOSTIC_FILES, ids=lambda path: path.stem)
def test_notebook_has_no_outputs(path):
    notebook = json.loads(path.read_text(encoding="utf-8"))
    assert all(
        not cell.get("outputs") and cell.get("execution_count") is None
        for cell in notebook["cells"]
    )
    assert "dependencies" not in notebook["metadata"]


@pytest.mark.parametrize("path", NOTEBOOK_FILES, ids=lambda path: path.parent.stem)
def test_native_notebook_metadata(path):
    source = read_source(path)
    metadata = json.loads((path.parent / ".platform").read_text(encoding="utf-8-sig"))

    assert source.startswith("# Fabric notebook source")
    assert metadata["metadata"]["type"] == "Notebook"
    assert metadata["metadata"]["displayName"] == path.parent.stem


@pytest.mark.parametrize(
    "name",
    ["pl_ingest_ais", "pl_ingest_ports", "pl_maritime_daily"],
)
def test_pipeline_definition(name):
    matches = list(NOTEBOOKS.rglob(f"{name}.DataPipeline/pipeline-content.json"))
    assert len(matches) == 1

    definition = json.loads(matches[0].read_text(encoding="utf-8-sig"))
    assert definition["properties"]["activities"]


def test_diagnostic_inventory():
    assert {path.stem for path in DIAGNOSTIC_FILES} == {
        "nb_ais_source_validation",
        "nb_ports_source_validation",
    }

def get_pipeline_properties(name):
    path = (
        NOTEBOOKS
        / "05_pipelines"
        / f"{name}.DataPipeline"
        / "pipeline-content.json"
    )

    return json.loads(read_source(path))["properties"]


def test_daily_pipeline_dependencies():
    properties = get_pipeline_properties("pl_maritime_daily")
    activities = properties["activities"]

    expected = {
        "validate_ais_preflight": set(),
        "route_ais_ingestion": {"validate_ais_preflight"},
        "load_bronze_ais": {"route_ais_ingestion"},
        "silver_ais_positions": {"load_bronze_ais"},
        "silver_vessels": {"silver_ais_positions"},
        "silver_vessel_movements": {"silver_ais_positions"},
        "silver_ais_port_matches": {"silver_vessel_movements"},
        "silver_port_visits": {"silver_ais_port_matches"},
        "silver_vessel_stops": {"silver_ais_port_matches"},
        "gold_dimensions": {
            "silver_vessels",
            "silver_port_visits",
            "silver_vessel_stops",
        },
        "gold_traffic_quality": {"gold_dimensions"},
        "gold_vessel_activity": {"gold_traffic_quality"},
        "gold_spatial_density": {"gold_traffic_quality"},
        "gold_vessel_track": {"gold_traffic_quality"},
        "gold_port_activity": {"gold_vessel_activity"},
        "gold_port_visits": {"gold_port_activity"},
    }

    actual = {
        activity["name"]: {
            dependency["activity"]
            for dependency in activity.get("dependsOn", [])
        }
        for activity in activities
    }

    assert len(activities) == 16
    assert actual == expected
    assert set(properties["parameters"]) == {
        "processing_date",
        "snapshot_date",
        "calendar_year",
    }

    for activity in activities:
        assert activity["type"] != "InvokePipeline"

        for dependency in activity.get("dependsOn", []):
            assert dependency["dependencyConditions"] == [
                "Succeeded"
            ]


def test_daily_pipeline_session_tags():
    properties = get_pipeline_properties("pl_maritime_daily")

    def walk(activities):
        for activity in activities:
            yield activity

            if activity["type"] == "Switch":
                settings = activity["typeProperties"]

                for case in settings["cases"]:
                    yield from walk(case["activities"])

                yield from walk(settings["defaultActivities"])

    notebooks = [
        activity
        for activity in walk(properties["activities"])
        if activity["type"] == "TridentNotebook"
    ]

    assert len(notebooks) == 16

    assert all(
        activity["typeProperties"]["sessionTag"]
        == "maritime_processing"
        for activity in notebooks
    )


def test_daily_ingestion_routing():
    properties = get_pipeline_properties("pl_maritime_daily")

    switch = next(
        activity
        for activity in properties["activities"]
        if activity["name"] == "route_ais_ingestion"
    )

    settings = switch["typeProperties"]

    cases = {
        case["value"]: [
            activity["name"]
            for activity in case["activities"]
        ]
        for case in settings["cases"]
    }

    assert cases == {
        "VALID": ["mark_ais_skipped"],
        "MISSING": [
            "copy_ais_file",
            "validate_ais_postcopy",
            "mark_ais_ingested",
        ],
    }

    assert settings["defaultActivities"][0]["type"] == "Fail"
    assert "ingestion_status" in properties["variables"]


def test_ports_reference_pipeline():
    properties = get_pipeline_properties("pl_ingest_ports")

    activities = properties["activities"]

    assert [activity["name"] for activity in activities] == [
        "ingest_ports_snapshot",
        "load_bronze_ports",
        "silver_ports",
    ]

    for previous, current in zip(activities, activities[1:], strict=False):
        assert current["dependsOn"] == [
            {
                "activity": previous["name"],
                "dependencyConditions": ["Succeeded"],
            }
        ]

@pytest.mark.parametrize(
    ("row_count", "invalid_lineage", "load_count", "expected"),
    [
        (100, 0, 1, True),
        (99, 0, 1, False),
        (101, 0, 1, False),
        (100, 1, 1, False),
        (100, 0, 2, False),
        (100, 0, 0, False),
        (0, 0, 0, False),
    ],
)
def test_bronze_batch_reuse_validation(
    row_count,
    invalid_lineage,
    load_count,
    expected,
):
    validate = load_function(
        "nb_bronze_ais",
        "is_valid_batch",
        {},
    )

    summary = SimpleNamespace(
        row_count=row_count,
        invalid_lineage=invalid_lineage,
        load_count=load_count,
    )

    assert validate(summary, 100) is expected
