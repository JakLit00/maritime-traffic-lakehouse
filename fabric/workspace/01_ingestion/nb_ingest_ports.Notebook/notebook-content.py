# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "1e5f49e5-6dc5-4e7e-850e-f38de8204faa",
# META       "default_lakehouse_name": "maritime_lakehouse",
# META       "default_lakehouse_workspace_id": "aaf34403-f8a2-492f-8cce-3c9811c8cb23",
# META       "known_lakehouses": [
# META         {
# META           "id": "1e5f49e5-6dc5-4e7e-850e-f38de8204faa"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

snapshot_date = "2026-12-08"
batch_size = 3

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import hashlib
import json

from datetime import date, datetime, timezone
from pathlib import Path
from time import sleep, perf_counter

import requests

parsed_date = date.fromisoformat(snapshot_date)

if parsed_date.isoformat() != snapshot_date:
    raise ValueError("Expected YYYY-MM-DD date format")

if not 1 <= batch_size <= 1000:
    raise ValueError("Invalid batch size")

service_url = (
    "https://encdirect.noaa.gov/arcgis/rest/services/"
    "ports_delineation/ports_delineation/MapServer"
)

# Detect unexpected changes in the upstream layer structure.
expected_layers = {
    1: "Pacific Islands",
    2: "Pacific Coast",
    3: "Gulf Coast",
    4: "Great Lakes",
    5: "East Coast",
    6: "Caribbean Islands",
    7: "Alaska",
}

landing_path = Path(
    f"/lakehouse/default/Files/landing/ports/"
    f"snapshot_date={snapshot_date}"
)

manifest_path = landing_path / "manifest.json"

# Prevent processing against an incorrectly attached lakehouse.
context = notebookutils.runtime.context

if (
    context["defaultLakehouseName"] != "maritime_lakehouse"
    or context["defaultLakehouseWorkspaceId"] != context["currentWorkspaceId"]
):
    raise RuntimeError("Unexpected default lakehouse context")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def validate_snapshot():
    if not landing_path.exists():
        return None

    # Reject incomplete snapshots to prevent accidental overwrites.
    if not manifest_path.is_file():
        raise RuntimeError("Snapshot exists without a manifest")

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    if manifest["snapshot_date"] != snapshot_date:
        raise RuntimeError("Snapshot date mismatch")

    if manifest["crs"] != "EPSG:4326":
        raise RuntimeError("Unexpected coordinate system")

    layers = manifest["layers"]
    layer_ids = {layer["layer_id"] for layer in layers}

    if layer_ids != set(expected_layers) or len(layers) != len(expected_layers):
        raise RuntimeError("Unexpected snapshot layers")

    total_features = 0
    total_bytes = 0

    for layer in layers:
        layer_id = layer["layer_id"]
        layer_name = expected_layers[layer_id]

        if layer["layer_name"] != layer_name:
            raise RuntimeError(f"Unexpected layer name: {layer_id}")

        expected_file = layer_name.lower().replace(" ", "_") + ".geojson"

        if layer["file_name"] != expected_file:
            raise RuntimeError(f"Unexpected file name: {layer_id}")

        file_path = landing_path / expected_file

        if not file_path.is_file():
            raise FileNotFoundError(file_path)

        payload = file_path.read_bytes()

        if len(payload) != layer["size_bytes"]:
            raise RuntimeError(f"Size mismatch: {expected_file}")

        if hashlib.sha256(payload).hexdigest() != layer["sha256"]:
            raise RuntimeError(f"Checksum mismatch: {expected_file}")

        total_features += layer["feature_count"]
        total_bytes += len(payload)

        print(f"{expected_file}: PASS")

    if total_features != manifest["feature_count"]:
        raise RuntimeError("Feature count mismatch")

    if total_bytes != manifest["total_size_bytes"]:
        raise RuntimeError("Total size mismatch")

    if manifest["layer_count"] != len(expected_layers):
        raise RuntimeError("Layer count mismatch")

    return manifest

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def get_json(url, params, timeout=120, max_attempts=3):
    for attempt in range(1, max_attempts + 1):
        try:
            response = requests.get(
                url,
                params=params,
                timeout=timeout,
            )
            response.raise_for_status()

            # ArcGIS may return an HTML error page with HTTP 200.
            payload = response.json()

            if not isinstance(payload, dict):
                raise ValueError("Unexpected response format")

        except requests.HTTPError as exc:
            status = exc.response.status_code

            if status not in {408, 429} and status < 500:
                raise

            error = exc

        except (requests.ConnectionError, requests.Timeout, ValueError) as exc:
            error = exc

        else:
            if "error" in payload:
                raise RuntimeError(f"ArcGIS API error: {payload['error']}")

            return payload

        if attempt == max_attempts:
            raise RuntimeError(
                f"Request failed after {max_attempts} attempts: {url}"
            ) from error

        delay = 2 ** attempt

        print(
            f"Attempt {attempt}/{max_attempts} failed: "
            f"{type(error).__name__}. Retrying in {delay}s."
        )

        sleep(delay)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def fetch_layer(layer_id, layer_name):
    query_url = f"{service_url}/{layer_id}/query"

    ids_result = get_json(
        query_url,
        params={
            "where": "1=1",
            "returnIdsOnly": "true",
            "f": "json",
        },
        timeout=30,
    )

    object_ids = sorted(ids_result["objectIds"])
    id_field = ids_result["objectIdFieldName"]

    if not object_ids:
        raise RuntimeError(f"Empty source layer: {layer_name}")

    if len(object_ids) != len(set(object_ids)):
        raise RuntimeError(f"Duplicate source IDs: {layer_name}")

    features = []

    # Small batches avoid oversized responses observed for East Coast.
    for offset in range(0, len(object_ids), batch_size):
        batch_ids = object_ids[offset:offset + batch_size]

        dataset = get_json(
            query_url,
            params={
                "objectIds": ",".join(map(str, batch_ids)),
                "outFields": "*",
                "returnGeometry": "true",
                "outSR": 4326,
                "f": "geojson",
            },
        )

        if dataset.get("type") != "FeatureCollection":
            raise RuntimeError(f"Invalid GeoJSON: {layer_name}")

        batch_features = dataset["features"]

        received_ids = {
            feature["properties"][id_field]
            for feature in batch_features
        }

        if (
            received_ids != set(batch_ids)
            or len(batch_features) != len(batch_ids)
        ):
            raise RuntimeError(
                f"Incomplete batch: {layer_name}, IDs: {batch_ids}"
            )

        for feature in batch_features:
            geometry = feature.get("geometry") or {}
            port_group = feature["properties"].get("Port_Group")

            if (
                geometry.get("type") not in {"Polygon", "MultiPolygon"}
                or not geometry.get("coordinates")
            ):
                raise RuntimeError(f"Invalid geometry: {layer_name}")

            if not port_group or not port_group.strip():
                raise RuntimeError(f"Missing port group: {layer_name}")

        features.extend(batch_features)

        print(f"{layer_name} | IDs: {batch_ids} | PASS")

    if len(features) != len(object_ids):
        raise RuntimeError(f"Incomplete layer: {layer_name}")

    return {
        "type": "FeatureCollection",
        "features": features,
    }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def fetch_ports():
    metadata = get_json(
        f"{service_url}/layers",
        params={"f": "json"},
        timeout=30,
    )

    source_layers = {
        layer["id"]: layer["name"]
        for layer in metadata["layers"]
        if layer.get("geometryType") == "esriGeometryPolygon"
    }

    if source_layers != expected_layers:
        raise RuntimeError("Unexpected upstream layer structure")

    datasets = {}
    started_at = perf_counter()

    for layer_id, layer_name in expected_layers.items():
        dataset = fetch_layer(layer_id, layer_name)
        datasets[layer_id] = dataset

        print(
            f"{layer_name}: "
            f"{len(dataset['features'])} features | PASS"
        )

    total_features = sum(
        len(dataset["features"])
        for dataset in datasets.values()
    )

    elapsed = perf_counter() - started_at

    print(f"Downloaded layers: {len(datasets)}")
    print(f"Total features: {total_features}")
    print(f"Download duration: {elapsed:.2f} s")

    return datasets

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def save_snapshot(datasets):
    if set(datasets) != set(expected_layers):
        raise RuntimeError("Incomplete source dataset")

    saved_at = datetime.now(timezone.utc)

    landing_path.mkdir(parents=True, exist_ok=False)

    manifest = {
        "source": "NOAA Port Delineation",
        "source_url": service_url,
        "snapshot_date": snapshot_date,
        "saved_at_utc": saved_at.isoformat(),
        "crs": "EPSG:4326",
        "layers": [],
    }

    started_at = perf_counter()

    for layer_id, layer_name in expected_layers.items():
        dataset = datasets[layer_id]
        file_name = layer_name.lower().replace(" ", "_") + ".geojson"

        payload = json.dumps(
            dataset,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")

        (landing_path / file_name).write_bytes(payload)

        manifest["layers"].append({
            "layer_id": layer_id,
            "layer_name": layer_name,
            "file_name": file_name,
            "source_url": f"{service_url}/{layer_id}/query",
            "feature_count": len(dataset["features"]),
            "size_bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        })

        print(f"{file_name}: {len(payload):,} bytes | SAVED")

    manifest["layer_count"] = len(manifest["layers"])
    manifest["feature_count"] = sum(
        layer["feature_count"] for layer in manifest["layers"]
    )
    manifest["total_size_bytes"] = sum(
        layer["size_bytes"] for layer in manifest["layers"]
    )

    # Publish the manifest last as a snapshot completion marker.
    manifest_path.write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    print(f"Write duration: {perf_counter() - started_at:.2f} s")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def ingest_ports():
    manifest = validate_snapshot()

    if manifest is not None:
        status = "SKIPPED"
    else:
        # The API exposes current geometries, not historical snapshots.
        if parsed_date != datetime.now(timezone.utc).date():
            raise ValueError("New snapshots must use the current UTC date")

        datasets = fetch_ports()
        save_snapshot(datasets)

        manifest = validate_snapshot()

        if manifest is None:
            raise RuntimeError("Snapshot validation failed after ingestion")

        status = "INGESTED"

    return {
        "status": status,
        "snapshot_date": snapshot_date,
        "layer_count": manifest["layer_count"],
        "feature_count": manifest["feature_count"],
        "total_size_bytes": manifest["total_size_bytes"],
    }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

result = ingest_ports()

print(json.dumps(result, indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
