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
# META     },
# META     "environment": {
# META       "environmentId": "9f78aa10-4916-b44f-4155-d408e84faffc",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

processing_date = "2024-07-15"
snapshot_date = "2026-12-08"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import numpy as np
import pandas as pd
import shapely


MATCH_SCHEMA = """
    mmsi string,
    event_time_us long,
    source_load_time_us long,
    batch_id string,
    matched_port_ids array<string>
"""


def build_port_index(port_payload):
    polygons = []
    port_indices = []
    port_ids = []

    for index, (port_id, wkb) in enumerate(port_payload):
        geometry = shapely.from_wkb(wkb)

        if (
            geometry.is_empty
            or not geometry.is_valid
            or geometry.geom_type not in {"Polygon", "MultiPolygon"}
        ):
            raise ValueError(f"Invalid port geometry: {port_id}")

        parts = (
            list(geometry.geoms)
            if geometry.geom_type == "MultiPolygon"
            else [geometry]
        )

        polygons.extend(parts)
        port_indices.extend([index] * len(parts))
        port_ids.append(port_id)

    if not polygons or len(set(port_ids)) != len(port_ids):
        raise ValueError("Invalid port reference data")

    polygons = np.asarray(polygons, dtype=object)

    shapely.prepare(polygons)

    return (
        shapely.STRtree(polygons),
        polygons,
        np.asarray(port_indices, dtype=np.int64),
        port_ids,
    )


def match_batches(batches, port_payload):
    tree, polygons, port_indices, port_ids = build_port_index(
        port_payload
    )

    for batch in batches:
        if batch.empty:
            continue

        longitude = batch["longitude"].to_numpy()
        latitude = batch["latitude"].to_numpy()

        if (
            not np.isfinite(longitude).all()
            or not np.isfinite(latitude).all()
            or np.any(np.abs(longitude) > 180)
            or np.any(np.abs(latitude) > 90)
        ):
            raise ValueError("Invalid AIS coordinates")

        points = shapely.points(longitude, latitude)

        point_idx, polygon_idx = tree.query(points)

        exact = shapely.intersects_xy(
            polygons[polygon_idx],
            longitude[point_idx],
            latitude[point_idx],
        )

        pairs = np.column_stack(
            (
                point_idx[exact],
                port_indices[polygon_idx[exact]],
            )
        )

        # Multiple polygon components may belong to the same port.
        unique_pairs = np.unique(pairs, axis=0)

        matches = [[] for _ in range(len(batch))]

        for point_index, port_index in unique_pairs:
            matches[int(point_index)].append(
                port_ids[int(port_index)]
            )

        result = batch[
            [
                "mmsi",
                "event_time_us",
                "source_load_time_us",
                "batch_id",
            ]
        ].copy()

        result["matched_port_ids"] = [
            sorted(port_matches) for port_matches in matches
        ]

        yield result

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
from datetime import date, datetime, timezone
from time import perf_counter

import notebookutils
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


SPATIAL_PARTITIONS = 32

spark = SparkSession.getActiveSession()

if spark is None:
    raise RuntimeError("No active Spark session")

context = notebookutils.runtime.context

if (
    context["currentWorkspaceName"] != "maritime-traffic-dev"
    or context["defaultLakehouseName"] != "maritime_lakehouse"
    or context["defaultLakehouseWorkspaceId"]
    != context["currentWorkspaceId"]
):
    raise RuntimeError("Unexpected Fabric context")

parsed_date = date.fromisoformat(processing_date)
parsed_snapshot = date.fromisoformat(snapshot_date)

if parsed_date.year != 2024 or parsed_date.isoformat() != processing_date:
    raise ValueError("Expected YYYY-MM-DD processing date in 2024")

if parsed_snapshot.isoformat() != snapshot_date:
    raise ValueError("Expected YYYY-MM-DD snapshot date")

if spark.conf.get("spark.sql.session.timeZone") != "UTC":
    raise RuntimeError("Spark session timezone must be UTC")

started_at = perf_counter()

target_table = "silver.ais_port_matches"
date_filter = F.col("processing_date") == F.lit(parsed_date)
predicate = f"processing_date = DATE '{processing_date}'"

quality_rows = (
    spark.table("silver.ais_position_quality")
    .filter(date_filter)
    .select("accepted_rows", "batch_id")
    .collect()
)

if len(quality_rows) != 1:
    raise RuntimeError("Expected one Silver AIS quality record")

source_quality = quality_rows[0]

if (
    source_quality.accepted_rows <= 0
    or not source_quality.batch_id
):
    raise RuntimeError("Invalid source quality record")

ports = (
    spark.table("silver.ports")
    .filter(F.col("snapshot_date") == F.lit(parsed_snapshot))
    .select("port_id", "geometry_wkb", "batch_id", "srid")
    .orderBy("port_id")
    .collect()
)

if not ports:
    raise RuntimeError("No port geometries for snapshot date")

if any(
    not row.port_id
    or not row.geometry_wkb
    or not row.batch_id
    or row.srid != 4326
    for row in ports
):
    raise RuntimeError("Invalid port reference data")

port_ids = [row.port_id for row in ports]

if len(set(port_ids)) != len(ports):
    raise RuntimeError("Duplicate port identifiers")

port_batches = {row.batch_id for row in ports}

if len(port_batches) != 1:
    raise RuntimeError("Expected one port source batch")

ports_batch_id = next(iter(port_batches))

bronze_port_keys = (
    spark.table("bronze.ports_raw")
    .filter(F.col("snapshot_date") == F.lit(parsed_snapshot))
    .select(
        "source_layer_id",
        "source_object_id",
        "batch_id",
    )
    .collect()
)

if not bronze_port_keys:
    raise RuntimeError("Missing Bronze port snapshot")

expected_port_ids = {
    f"noaa:{row.source_layer_id}:{row.source_object_id}"
    for row in bronze_port_keys
}

if len(expected_port_ids) != len(bronze_port_keys):
    raise RuntimeError("Duplicate Bronze port identifiers")

if expected_port_ids != set(port_ids):
    raise RuntimeError("Incomplete Silver port snapshot")

if {row.batch_id for row in bronze_port_keys} != {ports_batch_id}:
    raise RuntimeError("Port snapshot batch mismatch")

port_payload = [
    (row.port_id, bytes(row.geometry_wkb))
    for row in ports
]

source = (
    spark.table("silver.ais_positions")
    .filter(date_filter)
    .select(
        "mmsi",
        F.unix_micros("event_timestamp").alias(
            "event_time_us"
        ),
        F.unix_micros("silver_loaded_at_utc").alias(
            "source_load_time_us"
        ),
        "longitude",
        "latitude",
        "batch_id",
    )
    .repartition(SPATIAL_PARTITIONS)
)

broadcast_ports = spark.sparkContext.broadcast(port_payload)
output = None


def summarize_matches(frame):
    match_count = F.col("match_count")
    status = F.col("match_status")

    expected_status = (
        F.when(match_count == 0, "OUTSIDE_PORT")
        .when(match_count == 1, "MATCHED")
        .otherwise("AMBIGUOUS")
    )

    known_ports = F.array(
        *[F.lit(port_id) for port_id in port_ids]
    )

    invalid_match = (
        F.col("matched_port_ids").isNull()
        | match_count.isNull()
        | (match_count < 0)
        | (match_count != F.size("matched_port_ids"))
        | (
            F.col("matched_port_ids")
            != F.sort_array(
                F.array_distinct("matched_port_ids")
            )
        )
        | (F.size(
            F.array_except("matched_port_ids", known_ports)
        ) > 0)
        | ~status.eqNullSafe(expected_status)
        | ~F.col("port_id").eqNullSafe(
            F.when(
                match_count == 1,
                F.get("matched_port_ids", 0),
            )
        )
    )

    return frame.agg(
        F.count("*").alias("observation_count"),
        F.count_distinct(
            "mmsi", "event_timestamp"
        ).alias("unique_event_keys"),
        F.count_if(
            status == "OUTSIDE_PORT"
        ).alias("outside_port"),
        F.count_if(
            status == "MATCHED"
        ).alias("single_match"),
        F.count_if(
            status == "AMBIGUOUS"
        ).alias("multiple_matches"),
        F.sum("match_count").alias("matched_port_pairs"),
        F.max("match_count").alias("max_matches"),
        F.count_if(
            F.coalesce(invalid_match, F.lit(True))
        ).alias("invalid_matches"),
        F.count_if(
            F.col("source_silver_loaded_at_utc").isNull()
        ).alias("missing_source_load_time"),
        F.count_distinct("batch_id").alias("batch_count"),
        F.min("batch_id").alias("batch_id"),
        F.count_if(
            F.col("batch_id").isNull()
        ).alias("missing_batch_id"),
        F.count_if(
            ~F.col("ports_batch_id").eqNullSafe(
                F.lit(ports_batch_id)
            )
            | ~F.col("port_snapshot_date").eqNullSafe(
                F.lit(parsed_snapshot)
            )
        ).alias("invalid_port_lineage"),
    ).first()


def validate_metrics(metrics):
    classified_rows = (
        metrics.outside_port
        + metrics.single_match
        + metrics.multiple_matches
    )

    if (
        metrics.observation_count != source_quality.accepted_rows
        or metrics.unique_event_keys != metrics.observation_count
        or classified_rows != metrics.observation_count
        or metrics.invalid_matches != 0
        or metrics.missing_source_load_time != 0
        or metrics.batch_count != 1
        or metrics.batch_id != source_quality.batch_id
        or metrics.missing_batch_id != 0
        or metrics.invalid_port_lineage != 0
    ):
        raise RuntimeError("Spatial matching reconciliation failed")


try:
    matched = source.mapInPandas(
        lambda batches: match_batches(
            batches, broadcast_ports.value
        ),
        schema=MATCH_SCHEMA,
    )

    output = (
        matched
        .withColumn("processing_date", F.lit(parsed_date))
        .withColumn(
            "event_timestamp",
            F.timestamp_micros("event_time_us"),
        )
        .withColumn(
            "source_silver_loaded_at_utc",
            F.timestamp_micros("source_load_time_us"),
        )
        .withColumn(
            "port_snapshot_date", F.lit(parsed_snapshot)
        )
        .withColumn(
            "match_count", F.size("matched_port_ids")
        )
        .withColumn(
            "match_status",
            F.when(
                F.col("match_count") == 0, "OUTSIDE_PORT"
            )
            .when(
                F.col("match_count") == 1, "MATCHED"
            )
            .otherwise("AMBIGUOUS"),
        )
        .withColumn(
            "port_id",
            F.when(
                F.col("match_count") == 1,
                F.get("matched_port_ids", 0),
            ),
        )
        .withColumn(
            "ports_batch_id", F.lit(ports_batch_id)
        )
        .withColumn(
            "silver_loaded_at_utc",
            F.lit(datetime.now(timezone.utc)),
        )
        .select(
            "processing_date",
            "mmsi",
            "event_timestamp",
            "port_snapshot_date",
            "match_status",
            "port_id",
            "matched_port_ids",
            "match_count",
            "batch_id",
            "ports_batch_id",
            "source_silver_loaded_at_utc",
            "silver_loaded_at_utc",
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    metrics = summarize_matches(output)
    validate_metrics(metrics)

    if spark.catalog.tableExists(target_table):
        if spark.table(target_table).dtypes != output.dtypes:
            raise RuntimeError("Spatial matching schema mismatch")

        (
            output.write
            .format("delta")
            .mode("overwrite")
            .option("replaceWhere", predicate)
            .saveAsTable(target_table)
        )

        write_mode = "REPLACE_DAY"

    else:
        (
            output.write
            .format("delta")
            .mode("errorifexists")
            .saveAsTable(target_table)
        )

        write_mode = "CREATE_TABLE"

    target = spark.table(target_table).filter(date_filter)

    if target.dtypes != output.dtypes:
        raise RuntimeError("Target schema validation failed")

    target_metrics = summarize_matches(target)
    validate_metrics(target_metrics)

    if target_metrics != metrics:
        raise RuntimeError("Target spatial reconciliation failed")

    result = {
        "status": "LOADED",
        "target_table": target_table,
        "processing_date": processing_date,
        "port_snapshot_date": snapshot_date,
        **metrics.asDict(),
        "ports_batch_id": ports_batch_id,
        "port_features": len(port_payload),
        "broadcast_bytes": sum(
            len(wkb) for _, wkb in port_payload
        ),
        "spatial_partitions": SPATIAL_PARTITIONS,
        "write_mode": write_mode,
        "duration_seconds": round(
            perf_counter() - started_at, 2
        ),
    }

finally:
    if output is not None:
        output.unpersist(blocking=True)

    broadcast_ports.destroy()

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
