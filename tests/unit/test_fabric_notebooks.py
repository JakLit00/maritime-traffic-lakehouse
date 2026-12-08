import ast
import base64
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).resolve().parents[2]
NOTEBOOKS = ROOT / "fabric" / "notebooks"
NOTEBOOK_FILES = sorted(NOTEBOOKS.rglob("*.ipynb"))


def read_source(path):
    notebook = json.loads(path.read_text(encoding="utf-8"))
    return "\n\n".join(
        "".join(cell["source"]) for cell in notebook["cells"] if cell["cell_type"] == "code"
    )


def load_function(notebook_name, function_name, namespace):
    path = next(NOTEBOOKS.rglob(f"{notebook_name}.ipynb"))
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


@pytest.mark.parametrize("path", NOTEBOOK_FILES, ids=lambda path: path.stem)
def test_notebook_syntax(path):
    ast.parse(read_source(path))


def test_notebook_inventory():
    assert len(NOTEBOOK_FILES) == 8


@pytest.fixture
def ais_validation(tmp_path):
    payload = b"example AIS content"
    checksum = base64.b64encode(hashlib.md5(payload, usedforsecurity=False).digest()).decode(
        "ascii"
    )
    response = Mock()
    response.headers = {
        "Content-Length": str(len(payload)),
        "Content-MD5": checksum,
        "ETag": "test-etag",
    }
    file_path = tmp_path / "ais-2024-07-15.csv.zst"
    namespace = {
        "file_path": file_path,
        "manifest_path": tmp_path / "manifest.json",
        "file_name": file_path.name,
        "processing_date": "2024-07-15",
        "validation_mode": "preflight",
        "source_url": "https://example.com/ais.csv.zst",
        "requests": SimpleNamespace(head=Mock(return_value=response)),
        "hashlib": hashlib,
        "base64": base64,
        "json": json,
        "datetime": datetime,
        "timezone": timezone,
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


@pytest.mark.parametrize("path", NOTEBOOK_FILES, ids=lambda path: path.stem)
def test_notebook_has_no_outputs(path):
    notebook = json.loads(path.read_text(encoding="utf-8"))
    assert all(
        not cell.get("outputs") and cell.get("execution_count") is None
        for cell in notebook["cells"]
    )
    assert "dependencies" not in notebook["metadata"]
