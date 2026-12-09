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

# CELL ********************

import hashlib
import json

from pathlib import Path
from time import perf_counter

from pyspark.sql import functions as F

landing_root = Path("/lakehouse/default/Files/landing")

# Stage I integration baseline; update when the validation dataset changes.
expected_ais_dates = {
    "2024-07-15": 9842280,
    "2024-07-16": 9436706,
}

snapshot_date = "2026-12-08"

ais_df = spark.table("bronze.ais_raw")
ports_df = spark.table("bronze.ports_raw")

assert len(ais_df.columns) == 23
assert len(ports_df.columns) == 14

print("Table schema validation: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

started_at = perf_counter()

ais_summary = (
    ais_df.groupBy(
        "processing_date",
        "source_file",
        "source_content_md5",
        "source_etag",
        "batch_id",
    )
    .agg(F.count("*").alias("row_count"))
    .collect()
)

assert len(ais_summary) == len(expected_ais_dates)

actual_dates = set()

for row in ais_summary:
    day = row["processing_date"].isoformat()
    actual_dates.add(day)

    year, month, day_number = day.split("-")

    relative_dir = (
        f"ais/year={year}/month={month}/day={day_number}"
    )

    manifest = json.loads(
        (landing_root / relative_dir / "manifest.json")
        .read_text(encoding="utf-8")
    )

    expected_batch_id = hashlib.sha256(
        f"{day}:{manifest['content_md5']}".encode("utf-8")
    ).hexdigest()

    assert row["row_count"] == expected_ais_dates[day]
    assert row["source_file"] == (
        f"Files/landing/{relative_dir}/{manifest['file_name']}"
    )
    assert row["source_content_md5"] == manifest["content_md5"]
    assert row["source_etag"] == manifest["source_etag"]
    assert row["batch_id"] == expected_batch_id

    print(f"{day}: {row['row_count']:,} records | PASS")

assert actual_dates == set(expected_ais_dates)

print(f"Total AIS records: {sum(expected_ais_dates.values()):,}")
print(f"Validation duration: {perf_counter() - started_at:.2f} s")
print("AIS metadata reconciliation: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

started_at = perf_counter()

source_path = (
    "Files/landing/ais/year=2024/month=07/day=16/"
    "ais-2024-07-16.csv.zst"
)

source_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .option("mode", "FAILFAST")
    .csv(source_path)
)

source_count = source_df.count()

assert len(source_df.columns) == 17
assert source_count == expected_ais_dates["2024-07-16"]

print(f"Landing records: {source_count:,}")
print(f"Bronze records: {expected_ais_dates['2024-07-16']:,}")
print(f"Validation duration: {perf_counter() - started_at:.2f} s")
print("AIS source count reconciliation: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

started_at = perf_counter()

ports_manifest = json.loads(
    (
        landing_root
        / "ports"
        / f"snapshot_date={snapshot_date}"
        / "manifest.json"
    ).read_text(encoding="utf-8")
)

layers = sorted(
    ports_manifest["layers"],
    key=lambda layer: layer["layer_id"],
)

batch_content = ":".join(
    [snapshot_date] + [layer["sha256"] for layer in layers]
)

expected_batch_id = hashlib.sha256(
    batch_content.encode("utf-8")
).hexdigest()

expected_layers = {
    layer["layer_id"]: layer
    for layer in layers
}

ports_summary = (
    ports_df.groupBy(
        "snapshot_date",
        "source_layer_id",
        "source_layer_name",
        "source_file",
        "source_url",
        "source_sha256",
        "source_crs",
        "batch_id",
    )
    .agg(
        F.count("*").alias("row_count"),
        F.countDistinct("source_object_id").alias("unique_objects"),
    )
    .collect()
)

assert len(ports_summary) == len(expected_layers)

for row in ports_summary:
    layer = expected_layers[row["source_layer_id"]]

    assert row["snapshot_date"].isoformat() == snapshot_date
    assert row["row_count"] == layer["feature_count"]
    assert row["unique_objects"] == layer["feature_count"]
    assert row["source_layer_name"] == layer["layer_name"]
    assert row["source_sha256"] == layer["sha256"]
    assert row["source_url"] == layer["source_url"]
    assert row["source_crs"] == ports_manifest["crs"]
    assert row["batch_id"] == expected_batch_id
    assert row["source_file"] == (
        f"Files/landing/ports/snapshot_date={snapshot_date}/"
        f"{layer['file_name']}"
    )

    print(
        f"{row['source_layer_name']}: "
        f"{row['row_count']} records | PASS"
    )

assert sum(
    row["row_count"] for row in ports_summary
) == ports_manifest["feature_count"]

print(f"Total port features: {ports_manifest['feature_count']}")
print(f"Validation duration: {perf_counter() - started_at:.2f} s")
print("Ports metadata reconciliation: PASS")
print("Bronze integration validation: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
