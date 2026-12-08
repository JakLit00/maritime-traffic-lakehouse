import json
import re
import sys
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FABRIC_DIR = ROOT / "fabric"
NOTEBOOK_GROUPS = {
    "ingestion": ["nb_validate_ais_landing", "nb_ingest_ports"],
    "bronze": ["nb_bronze_ais", "nb_bronze_ports"],
    "validation": [
        "nb_environment_check",
        "nb_ais_source_validation",
        "nb_ports_source_validation",
        "nb_validate_bronze",
    ],
}
NOTEBOOK_BINDINGS = {
    "validate_ais_preflight": "nb_validate_ais_landing",
    "validate_ais_postcopy": "nb_validate_ais_landing",
    "load_bronze_ais": "nb_bronze_ais",
    "ingest_ports_snapshot": "nb_ingest_ports",
    "load_bronze_ports": "nb_bronze_ports",
}
UUID_PATTERN = re.compile(r"(?i)\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b")


def write_json(path, data):
    content = json.dumps(data, indent=2, ensure_ascii=False)
    if UUID_PATTERN.search(content):
        raise RuntimeError(f"Unresolved identifier in {path.name}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content + "\n", encoding="utf-8")
    print(f"Prepared: {path.relative_to(ROOT)}")


def export_notebooks(source_dir):
    for group, names in NOTEBOOK_GROUPS.items():
        for name in names:
            source = source_dir / f"{name}.ipynb"
            notebook = json.loads(source.read_text(encoding="utf-8-sig"))
            # Environment bindings must be recreated in the target workspace.
            notebook["metadata"] = {
                key: value
                for key, value in notebook["metadata"].items()
                if key in {"kernelspec", "kernel_info", "language_info"}
            }
            for cell in notebook["cells"]:
                cell["metadata"] = {
                    key: value for key, value in cell.get("metadata", {}).items() if key == "tags"
                }
                if cell["cell_type"] == "code":
                    cell["outputs"] = []
                    cell["execution_count"] = None
            write_json(FABRIC_DIR / "notebooks" / group / source.name, notebook)


def sanitize_pipeline(value):
    if isinstance(value, list):
        return [sanitize_pipeline(item) for item in value]
    if not isinstance(value, dict):
        return value
    result = {
        key: sanitize_pipeline(item)
        for key, item in value.items()
        if key not in {"lastModifiedByObjectId", "lastPublishTime"}
    }
    if "workspaceId" in result:
        result["workspaceId"] = "${WORKSPACE_ID}"
    if result.get("type") == "TridentNotebook":
        notebook_name = NOTEBOOK_BINDINGS[result["name"]]
        result["typeProperties"]["notebookId"] = "${" + notebook_name.upper() + "_ID}"
    return result


def export_pipelines(source_dir):
    for name in ("pl_ingest_ais", "pl_ingest_ports"):
        with zipfile.ZipFile(source_dir / f"{name}.zip") as archive:
            definition = json.loads(archive.read(f"{name}/{name}.json"))
        if name == "pl_ingest_ais":
            connection_key = next(
                key for key in definition["parameters"] if key.startswith("conn_noaa_ais_http")
            )
            definition = json.loads(
                json.dumps(definition).replace(connection_key, "conn_noaa_ais_http")
            )
        write_json(FABRIC_DIR / "pipelines" / f"{name}.json", sanitize_pipeline(definition))


def main():
    source_dir = Path(sys.argv[1])
    export_notebooks(source_dir)
    export_pipelines(source_dir)


if __name__ == "__main__":
    main()
