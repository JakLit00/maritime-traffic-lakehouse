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

snapshot_date = "2026-12-08"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

import numpy as np
import shapely
from shapely.geometry import shape


def validate_coordinates(geometry):
    coordinates = shapely.get_coordinates(geometry)

    if (
        geometry.is_empty
        or geometry.has_z
        or len(coordinates) == 0
        or not np.isfinite(coordinates).all()
        or np.any(np.abs(coordinates[:, 0]) > 180)
        or np.any(np.abs(coordinates[:, 1]) > 90)
    ):
        raise ValueError("Invalid geographic coordinates")

    polygons = (
        list(geometry.geoms)
        if geometry.geom_type == "MultiPolygon"
        else [geometry]
    )

    for polygon in polygons:
        for ring in [polygon.exterior, *polygon.interiors]:
            longitude = np.asarray(ring.coords)[:, 0]

            if np.any(np.abs(np.diff(longitude)) > 180):
                raise ValueError("Antimeridian crossing detected")


def prepare_geometry(geometry_geojson):
    original = shape(json.loads(geometry_geojson))

    if original.geom_type not in {"Polygon", "MultiPolygon"}:
        raise ValueError("Expected a polygonal geometry")

    validate_coordinates(original)

    original_validity_reason = shapely.is_valid_reason(original)
    repaired = not original.is_valid

    geometry = (
        shapely.make_valid(
            original,
            method="structure",
            keep_collapsed=False,
        )
        if repaired
        else original
    )

    if (
        geometry.is_empty
        or not geometry.is_valid
        or geometry.geom_type not in {"Polygon", "MultiPolygon"}
        or geometry.area <= 0
    ):
        raise ValueError("Invalid polygonal geometry after repair")

    validate_coordinates(geometry)

    # Canonical ordering makes WKB stable across repeated loads.
    geometry = shapely.normalize(geometry)

    min_x, min_y, max_x, max_y = geometry.bounds

    return {
        "geometry_wkb": shapely.to_wkb(
            geometry,
            output_dimension=2,
            byte_order=1,
        ),
        "geometry_type": geometry.geom_type,
        "srid": 4326,
        "min_longitude": min_x,
        "max_longitude": max_x,
        "min_latitude": min_y,
        "max_latitude": max_y,
        "geometry_repaired": repaired,
        "geometry_repair_method": "structure" if repaired else None,
        "original_validity_reason": original_validity_reason,
        "original_coordinate_count": int(
            shapely.get_num_coordinates(original)
        ),
        "coordinate_count": int(
            shapely.get_num_coordinates(geometry)
        ),
    }


def transform_port(row):
    if row["source_crs"] != "EPSG:4326":
        raise ValueError("Unexpected source CRS")

    port_name = row["port_group"].strip()

    if not port_name:
        raise ValueError("Missing port name")

    geometry = prepare_geometry(row["geometry_geojson"])

    return {
        "port_id": (
            f"noaa:{row['source_layer_id']}:"
            f"{row['source_object_id']}"
        ),
        "port_name": port_name,
        "region": row["source_layer_name"],
        "snapshot_date": row["snapshot_date"],
        **geometry,
        "source_layer_id": row["source_layer_id"],
        "source_object_id": row["source_object_id"],
        "source_geometry_type": row["geometry_type"],
        "source_crs": row["source_crs"],
        "source_file": row["source_file"],
        "source_url": row["source_url"],
        "source_sha256": row["source_sha256"],
        "batch_id": row["batch_id"],
        "bronze_loaded_at_utc": row["bronze_loaded_at_utc"],
    }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import date, datetime, timezone
from time import perf_counter

import notebookutils
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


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

parsed_date = date.fromisoformat(snapshot_date)

if parsed_date.isoformat() != snapshot_date:
    raise ValueError("Expected YYYY-MM-DD snapshot date")

if spark.conf.get("spark.sql.session.timeZone") != "UTC":
    raise RuntimeError("Spark session timezone must be UTC")

started_at = perf_counter()
target_table = "silver.ports"

date_filter = F.col("snapshot_date") == F.lit(parsed_date)
predicate = f"snapshot_date = DATE '{snapshot_date}'"

source = spark.table("bronze.ports_raw").filter(date_filter)

source_columns = [
    "snapshot_date",
    "source_layer_id",
    "source_layer_name",
    "source_object_id",
    "port_group",
    "geometry_type",
    "geometry_geojson",
    "source_crs",
    "source_file",
    "source_url",
    "source_sha256",
    "batch_id",
    "bronze_loaded_at_utc",
]

source_rows = source.select(*source_columns).collect()

if not source_rows:
    raise RuntimeError("No Bronze ports for snapshot date")

source_keys = {
    (row.source_layer_id, row.source_object_id)
    for row in source_rows
}

if len(source_keys) != len(source_rows):
    raise RuntimeError("Duplicate source port keys")

batch_ids = {row.batch_id for row in source_rows}

if len(batch_ids) != 1 or None in batch_ids:
    raise RuntimeError("Expected one valid Bronze batch")

records = []

for row in source_rows:
    try:
        records.append(transform_port(row))
    except Exception as error:
        raise RuntimeError(
            f"Port transformation failed: "
            f"{row.source_layer_id}/{row.source_object_id}"
        ) from error

schema = """
    port_id string,
    port_name string,
    region string,
    snapshot_date date,
    geometry_wkb binary,
    geometry_type string,
    srid int,
    min_longitude double,
    max_longitude double,
    min_latitude double,
    max_latitude double,
    geometry_repaired boolean,
    geometry_repair_method string,
    original_validity_reason string,
    original_coordinate_count long,
    coordinate_count long,
    source_layer_id int,
    source_object_id long,
    source_geometry_type string,
    source_crs string,
    source_file string,
    source_url string,
    source_sha256 string,
    batch_id string,
    bronze_loaded_at_utc timestamp
"""

ports = (
    spark.createDataFrame(records, schema)
    .withColumn(
        "silver_loaded_at_utc",
        F.lit(datetime.now(timezone.utc)),
    )
)

expected_count = len(records)
expected_repaired = sum(
    record["geometry_repaired"] for record in records
)
expected_coordinates = sum(
    record["coordinate_count"] for record in records
)
expected_original_coordinates = sum(
    record["original_coordinate_count"] for record in records
)

if spark.catalog.tableExists(target_table):
    if spark.table(target_table).dtypes != ports.dtypes:
        raise RuntimeError("Silver ports schema mismatch")

    (
        ports.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", predicate)
        .saveAsTable(target_table)
    )

    write_mode = "REPLACE_SNAPSHOT"

else:
    (
        ports.write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable(target_table)
    )

    write_mode = "CREATE_TABLE"

target = spark.table(target_table).filter(date_filter)

if target.dtypes != ports.dtypes:
    raise RuntimeError("Target schema validation failed")

metrics = target.agg(
    F.count("*").alias("row_count"),
    F.count_distinct("port_id").alias("unique_port_ids"),
    F.count_distinct("port_name").alias("unique_port_names"),
    F.count_distinct("source_layer_id").alias("layer_count"),
    F.count_distinct("batch_id").alias("batch_count"),
    F.min("batch_id").alias("batch_id"),
    F.count_if("geometry_repaired").alias("repaired_features"),
    F.count_if(
        F.col("geometry_type") == "Polygon"
    ).alias("polygon_features"),
    F.count_if(
        F.col("geometry_type") == "MultiPolygon"
    ).alias("multipolygon_features"),
    F.sum("original_coordinate_count").alias(
        "original_coordinates"
    ),
    F.sum("coordinate_count").alias("total_coordinates"),
    F.count_if(
        F.col("geometry_wkb").isNull()
        | (F.length("geometry_wkb") == 0)
    ).alias("missing_geometries"),
    F.count_if(
        F.col("srid").isNull() | (F.col("srid") != 4326)
    ).alias("invalid_srid"),
).first()

if (
    metrics.row_count != expected_count
    or metrics.unique_port_ids != expected_count
    or metrics.batch_count != 1
    or metrics.batch_id != next(iter(batch_ids))
    or metrics.repaired_features != expected_repaired
    or metrics.total_coordinates != expected_coordinates
    or metrics.original_coordinates != expected_original_coordinates
    or metrics.missing_geometries != 0
    or metrics.invalid_srid != 0
    or (
        metrics.polygon_features
        + metrics.multipolygon_features
    ) != expected_count
):
    raise RuntimeError("Silver ports validation failed")


def geometry_signatures(frame):
    return (
        frame.select(
            "port_id",
            F.sha2("geometry_wkb", 256).alias("geometry_hash"),
        )
        .orderBy("port_id")
        .collect()
    )


if geometry_signatures(ports) != geometry_signatures(target):
    raise RuntimeError("Geometry checksum reconciliation failed")

result = {
    "status": "LOADED",
    "target_table": target_table,
    "snapshot_date": snapshot_date,
    "source_rows": len(source_rows),
    **metrics.asDict(),
    "shapely_version": shapely.__version__,
    "geos_version": shapely.geos_version_string,
    "write_mode": write_mode,
    "duration_seconds": round(perf_counter() - started_at, 2),
}

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
