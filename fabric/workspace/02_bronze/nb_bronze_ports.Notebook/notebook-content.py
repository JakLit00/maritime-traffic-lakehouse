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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import hashlib
import json

from datetime import date
from pathlib import Path
from time import perf_counter

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

parsed_date = date.fromisoformat(snapshot_date)

if parsed_date.isoformat() != snapshot_date:
    raise ValueError("Expected YYYY-MM-DD date format")

landing_dir = f"Files/landing/ports/snapshot_date={snapshot_date}"

landing_path = Path(f"/lakehouse/default/{landing_dir}")
manifest_path = landing_path / "manifest.json"

target_table = "bronze.ports_raw"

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

ports_schema = StructType([
    StructField("snapshot_date", DateType(), False),
    StructField("source_layer_id", IntegerType(), False),
    StructField("source_layer_name", StringType(), False),
    StructField("source_object_id", LongType(), False),
    StructField("port_group", StringType(), False),
    StructField("geometry_type", StringType(), False),
    StructField("geometry_geojson", StringType(), False),
    StructField("properties_json", StringType(), False),
    StructField("source_crs", StringType(), False),
    StructField("source_file", StringType(), False),
    StructField("source_url", StringType(), False),
    StructField("source_sha256", StringType(), False),
    StructField("batch_id", StringType(), False),
])

print(f"Schema columns: {len(ports_schema.fields)}")
print(f"Source directory: {landing_dir}")
print(f"Manifest: {manifest_path}")
print(f"Target table: {target_table}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if not manifest_path.is_file():
    raise FileNotFoundError(manifest_path)

manifest = json.loads(
    manifest_path.read_text(encoding="utf-8")
)

if manifest["snapshot_date"] != snapshot_date:
    raise RuntimeError("Manifest snapshot date mismatch")

if manifest["crs"] != "EPSG:4326":
    raise RuntimeError("Unexpected coordinate system")

layers = sorted(
    manifest["layers"],
    key=lambda layer: layer["layer_id"],
)

if len(layers) != manifest["layer_count"]:
    raise RuntimeError("Layer count mismatch")

expected_layers = {
    1: "Pacific Islands",
    2: "Pacific Coast",
    3: "Gulf Coast",
    4: "Great Lakes",
    5: "East Coast",
    6: "Caribbean Islands",
    7: "Alaska",
}

actual_layers = {
    layer["layer_id"]: layer["layer_name"]
    for layer in layers
}

if actual_layers != expected_layers or len(layers) != len(expected_layers):
    raise RuntimeError("Unexpected source layers")

expected_feature_count = sum(
    layer["feature_count"] for layer in layers
)

if expected_feature_count != manifest["feature_count"]:
    raise RuntimeError("Feature count mismatch")

# Stable batch identity based on the snapshot date and ordered file checksums.
batch_content = ":".join(
    [snapshot_date] + [layer["sha256"] for layer in layers]
)

batch_id = hashlib.sha256(
    batch_content.encode("utf-8")
).hexdigest()

print(f"Snapshot date: {snapshot_date}")
print(f"Layers: {len(layers)}")
print(f"Expected features: {expected_feature_count}")
print(f"CRS: {manifest['crs']}")
print(f"Batch ID: {batch_id}")
print("Manifest validation: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

rows = []
feature_keys = set()

started_at = perf_counter()

for layer in layers:
    layer_id = layer["layer_id"]
    layer_name = layer["layer_name"]
    file_name = layer["file_name"]

    expected_file = layer_name.lower().replace(" ", "_") + ".geojson"

    if file_name != expected_file:
        raise RuntimeError(f"Unexpected file name: {file_name}")

    file_path = landing_path / file_name
    payload = file_path.read_bytes()

    if len(payload) != layer["size_bytes"]:
        raise RuntimeError(f"File size mismatch: {file_name}")

    if hashlib.sha256(payload).hexdigest() != layer["sha256"]:
        raise RuntimeError(f"Checksum mismatch: {file_name}")

    dataset = json.loads(payload)

    if dataset.get("type") != "FeatureCollection":
        raise RuntimeError(f"Invalid GeoJSON: {file_name}")

    features = dataset["features"]

    if len(features) != layer["feature_count"]:
        raise RuntimeError(f"Feature count mismatch: {file_name}")

    for feature in features:
        properties = feature["properties"]
        geometry = feature["geometry"]

        object_id = properties["OBJECTID"]
        port_group = properties["Port_Group"]
        geometry_type = geometry["type"]

        # OBJECTID is unique only within its source layer.
        feature_key = (layer_id, object_id)

        if feature_key in feature_keys:
            raise RuntimeError(f"Duplicate feature key: {feature_key}")

        if geometry_type not in {"Polygon", "MultiPolygon"}:
            raise RuntimeError(f"Unexpected geometry type: {geometry_type}")

        if not geometry.get("coordinates"):
            raise RuntimeError(f"Missing coordinates: {feature_key}")

        if not port_group or not port_group.strip():
            raise RuntimeError(f"Missing port group: {feature_key}")

        feature_keys.add(feature_key)

        rows.append({
            "snapshot_date": parsed_date,
            "source_layer_id": layer_id,
            "source_layer_name": layer_name,
            "source_object_id": object_id,
            "port_group": port_group,
            "geometry_type": geometry_type,
            "geometry_geojson": json.dumps(
                geometry,
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            ),
            "properties_json": json.dumps(
                properties,
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            ),
            "source_crs": manifest["crs"],
            "source_file": f"{landing_dir}/{file_name}",
            "source_url": layer["source_url"],
            "source_sha256": layer["sha256"],
            "batch_id": batch_id,
        })

    print(f"{layer_name}: {len(features)} features | PASS")

if len(rows) != expected_feature_count:
    raise RuntimeError("Unexpected total feature count")

if not rows:
    raise RuntimeError("Empty port dataset")

print(f"Prepared records: {len(rows)}")
print(f"Unique feature keys: {len(feature_keys)}")
print(f"Preparation duration: {perf_counter() - started_at:.2f} s")
print("Source preparation: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

started_at = perf_counter()

bronze_df = (
    spark.createDataFrame(rows, schema=ports_schema)
    .withColumn("bronze_loaded_at_utc", F.current_timestamp())
)

if len(bronze_df.columns) != 14:
    raise RuntimeError("Unexpected Bronze Ports schema")

print(f"Columns: {len(bronze_df.columns)}")
print(f"DataFrame initialization: {perf_counter() - started_at:.2f} s")
print("Bronze DataFrame preparation: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

started_at = perf_counter()

if spark.catalog.tableExists(target_table):
    if spark.table(target_table).dtypes != bronze_df.dtypes:
        raise RuntimeError("Target table schema mismatch")

    # Replace only the selected snapshot to preserve historical versions.
    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"snapshot_date = '{snapshot_date}'")
        .saveAsTable(target_table)
    )

    write_mode = "REPLACE_SNAPSHOT"

else:
    (
        bronze_df.write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable(target_table)
    )

    write_mode = "CREATE_TABLE"

write_duration = perf_counter() - started_at

print(f"Target table: {target_table}")
print(f"Snapshot date: {snapshot_date}")
print(f"Write mode: {write_mode}")
print(f"Write duration: {write_duration:.2f} s")
print("Bronze write: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

started_at = perf_counter()

target_df = spark.table(target_table)

if target_df.dtypes != bronze_df.dtypes:
    raise RuntimeError("Target table schema mismatch")

snapshot_df = target_df.filter(
    F.col("snapshot_date") == F.lit(snapshot_date).cast("date")
)

summary = snapshot_df.agg(
    F.count("*").alias("row_count"),
    F.countDistinct(
        "source_layer_id",
        "source_object_id",
    ).alias("unique_feature_count"),
    F.countDistinct("source_layer_id").alias("layer_count"),
    F.countDistinct("batch_id").alias("batch_count"),
    F.min("batch_id").alias("stored_batch_id"),
    F.countDistinct("source_file").alias("source_file_count"),
).first()

row_count = summary["row_count"]

if row_count != expected_feature_count:
    raise RuntimeError("Source and Bronze feature counts differ")

if summary["unique_feature_count"] != expected_feature_count:
    raise RuntimeError("Duplicate or missing source feature keys")

if summary["layer_count"] != len(layers):
    raise RuntimeError("Unexpected source layer count")

if summary["batch_count"] != 1 or summary["stored_batch_id"] != batch_id:
    raise RuntimeError("Unexpected batch identity")

if summary["source_file_count"] != len(layers):
    raise RuntimeError("Unexpected source file count")

print(f"Target rows: {row_count}")
print(f"Target columns: {len(target_df.columns)}")
print(f"Unique feature keys: {summary['unique_feature_count']}")
print(f"Layer count: {summary['layer_count']}")
print(f"Batch count: {summary['batch_count']}")
print(f"Source file count: {summary['source_file_count']}")
print(f"Validation duration: {perf_counter() - started_at:.2f} s")
print("Bronze table validation: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

result = {
    "status": "LOADED",
    "target_table": target_table,
    "snapshot_date": snapshot_date,
    "batch_id": batch_id,
    "row_count": row_count,
    "layer_count": len(layers),
    "write_mode": write_mode,
    "write_duration_seconds": round(write_duration, 2),
}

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
