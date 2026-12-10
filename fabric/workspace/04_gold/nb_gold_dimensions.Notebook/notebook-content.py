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
calendar_year = 2024

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import shapely

from pyspark.sql import functions as F


VESSEL_ATTRIBUTES = [
    "vessel_name",
    "imo",
    "call_sign",
    "vessel_type",
    "length",
    "width",
]


def build_dim_date(spark, calendar_year):
    dates = spark.range(1).select(
        F.explode(
            F.sequence(
                F.make_date(
                    F.lit(calendar_year), F.lit(1), F.lit(1)
                ),
                F.make_date(
                    F.lit(calendar_year), F.lit(12), F.lit(31)
                ),
            )
        ).alias("calendar_date")
    )

    day = F.col("calendar_date")

    return dates.select(
        F.date_format(day, "yyyyMMdd").cast("int").alias(
            "date_key"
        ),
        day,
        F.year(day).alias("year"),
        F.quarter(day).alias("quarter"),
        F.month(day).alias("month"),
        F.date_format(day, "MMMM").alias("month_name"),
        F.date_format(day, "yyyy-MM").alias("year_month"),
        F.weekofyear(day).alias("week_of_year"),
        F.year(
            F.date_add(day, 3 - F.weekday(day))
        ).alias("iso_week_year"),
        F.dayofmonth(day).alias("day_of_month"),
        (F.weekday(day) + 1).alias("day_of_week"),
        F.date_format(day, "EEEE").alias("day_name"),
        (F.weekday(day) >= 5).alias("is_weekend"),
    )


def vessel_type_group(code):
    return (
        F.when(code.isNull() | (code == 0), "Unknown")
        .when(code.between(60, 69), "Passenger")
        .when(code.between(70, 79), "Cargo")
        .when(code.between(80, 89), "Tanker")
        .when(code == 30, "Fishing")
        .when(code.isin(31, 32, 52), "Tug and Towing")
        .when(code.isin(36, 37), "Pleasure and Sailing")
        .when(
            code.isin(35, 55),
            "Military and Law Enforcement",
        )
        .when(code.between(20, 29), "Wing in Ground")
        .when(code.between(40, 49), "High Speed Craft")
        .when(
            code.isin(33, 34, 50, 51, 53, 54, 58),
            "Service and Special Purpose",
        )
        .when(
            code.between(90, 99) | code.isin(56, 57, 59),
            "Other",
        )
        .otherwise("Unclassified")
    )


def build_dim_vessel(source):
    grouped = source.groupBy("mmsi").agg(
        F.max_by(
            F.struct(
                *VESSEL_ATTRIBUTES,
                "processing_date",
                "representative_seen_utc",
            ),
            "processing_date",
        ).alias("latest"),
        F.min("first_seen_utc").alias("first_seen_utc"),
        F.max("last_seen_utc").alias("last_seen_utc"),
        F.max(
            F.col("has_static_attribute_conflict").cast("int")
        ).alias("within_day_conflict"),
        *[
            F.count_distinct(name).alias(f"{name}_versions")
            for name in VESSEL_ATTRIBUTES
        ],
    )

    conflict = F.col("within_day_conflict") == 1

    for name in VESSEL_ATTRIBUTES:
        conflict = conflict | (
            F.col(f"{name}_versions") > 1
        )

    return grouped.select(
        "mmsi",
        *[
            F.col(f"latest.{name}").alias(name)
            for name in VESSEL_ATTRIBUTES
        ],
        vessel_type_group(
            F.col("latest.vessel_type")
        ).alias("vessel_type_group"),
        "first_seen_utc",
        "last_seen_utc",
        F.col("latest.processing_date").alias(
            "representative_date"
        ),
        F.col("latest.representative_seen_utc").alias(
            "representative_seen_utc"
        ),
        conflict.alias("has_static_attribute_conflict"),
    )


def representative_coordinates(wkb):
    geometry = shapely.from_wkb(bytes(wkb))

    if (
        geometry.is_empty
        or not geometry.is_valid
        or geometry.geom_type not in {"Polygon", "MultiPolygon"}
    ):
        raise ValueError("Invalid port geometry")

    point = shapely.point_on_surface(geometry)

    if (
        point.is_empty
        or not geometry.covers(point)
        or not (-180 <= point.x <= 180)
        or not (-90 <= point.y <= 90)
    ):
        raise ValueError("Invalid representative port point")

    return float(point.x), float(point.y)


def build_dim_port(spark, source):
    rows = []

    for row in source.select(
        "port_id",
        "port_name",
        "region",
        "snapshot_date",
        "geometry_repaired",
        "geometry_wkb",
        "batch_id",
        "srid",
    ).collect():
        if row.srid != 4326:
            raise ValueError("Expected EPSG:4326")

        longitude, latitude = representative_coordinates(
            row.geometry_wkb
        )

        rows.append(
            (
                row.port_id,
                row.port_name,
                row.region,
                latitude,
                longitude,
                row.snapshot_date,
                row.geometry_repaired,
                row.batch_id,
            )
        )

    return spark.createDataFrame(
        rows,
        """
        port_id string,
        port_name string,
        region string,
        latitude double,
        longitude double,
        snapshot_date date,
        geometry_repaired boolean,
        ports_batch_id string
        """,
    )


def validate_dimension(frame, key, expected_rows, invalid_condition):
    metrics = frame.agg(
        F.count("*").alias("rows"),
        F.count_distinct(key).alias("unique_keys"),
        F.count_if(
            F.coalesce(invalid_condition, F.lit(True))
        ).alias("invalid_rows"),
    ).first()

    if (
        metrics.rows != expected_rows
        or metrics.rows != metrics.unique_keys
        or metrics.invalid_rows != 0
    ):
        raise RuntimeError(
            f"Dimension validation failed: {key}: {metrics}"
        )

    return metrics.asDict()


def write_dimension(spark, table_name, frame, key, expected_rows):
    exists = spark.catalog.tableExists(table_name)

    if exists and spark.table(table_name).dtypes != frame.dtypes:
        raise RuntimeError(f"Schema mismatch: {table_name}")

    (
        frame.coalesce(1)
        .write.format("delta")
        .mode("overwrite" if exists else "errorifexists")
        .saveAsTable(table_name)
    )

    target = spark.table(table_name)

    if target.dtypes != frame.dtypes:
        raise RuntimeError(f"Target schema mismatch: {table_name}")

    metrics = validate_dimension(
        target,
        key,
        expected_rows,
        F.col(key).isNull(),
    )

    if (
        frame.exceptAll(target).limit(1).count()
        or target.exceptAll(frame).limit(1).count()
    ):
        raise RuntimeError(f"Target content mismatch: {table_name}")

    return {
        "table": table_name,
        **metrics,
        "write_mode": "REBUILD" if exists else "CREATE_TABLE",
    }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import calendar
import json
from datetime import date
from time import perf_counter

import notebookutils
from pyspark import StorageLevel
from pyspark.sql import SparkSession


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

parsed_snapshot = date.fromisoformat(snapshot_date)

if parsed_snapshot.isoformat() != snapshot_date:
    raise ValueError("Expected YYYY-MM-DD snapshot date")

if calendar_year != 2024:
    raise ValueError("Expected calendar year 2024")

if spark.conf.get("spark.sql.session.timeZone") != "UTC":
    raise RuntimeError("Expected UTC Spark session")

started_at = perf_counter()

vessels = spark.table("silver.vessels").filter(
    F.year("processing_date") == calendar_year
)

vessel_reference = vessels.agg(
    F.count("*").alias("vessel_days"),
    F.count_distinct("mmsi").alias("unique_vessels"),
    F.count_distinct(
        "processing_date", "mmsi"
    ).alias("unique_daily_keys"),
    F.count_if(
        F.col("mmsi").isNull()
        | F.col("first_seen_utc").isNull()
        | F.col("last_seen_utc").isNull()
        | F.col("representative_seen_utc").isNull()
        | F.col("has_static_attribute_conflict").isNull()
    ).alias("invalid_rows"),
).first()

if (
    vessel_reference.vessel_days <= 0
    or vessel_reference.vessel_days
    != vessel_reference.unique_daily_keys
    or vessel_reference.invalid_rows != 0
):
    raise RuntimeError("Invalid vessel dimension source")

ports = spark.table("silver.ports").filter(
    F.col("snapshot_date") == F.lit(parsed_snapshot)
)

port_reference = ports.agg(
    F.count("*").alias("features"),
    F.count_distinct("port_id").alias("unique_ports"),
    F.count_distinct("batch_id").alias("batch_count"),
    F.min("batch_id").alias("batch_id"),
    F.count_if(
        F.col("port_id").isNull()
        | F.col("port_name").isNull()
        | F.col("region").isNull()
        | F.col("geometry_wkb").isNull()
        | F.col("geometry_repaired").isNull()
        | F.col("batch_id").isNull()
        | ~F.col("srid").eqNullSafe(F.lit(4326))
    ).alias("invalid_rows"),
).first()

if (
    port_reference.features <= 0
    or port_reference.features != port_reference.unique_ports
    or port_reference.batch_count != 1
    or port_reference.invalid_rows != 0
):
    raise RuntimeError("Invalid port dimension source")

expected_dates = 366 if calendar.isleap(calendar_year) else 365

dim_date = None
dim_vessel = None
dim_port = None

try:
    dim_date = build_dim_date(
        spark, calendar_year
    ).persist(StorageLevel.MEMORY_AND_DISK)

    dim_vessel = build_dim_vessel(
        vessels
    ).persist(StorageLevel.MEMORY_AND_DISK)

    dim_port = build_dim_port(
        spark, ports
    ).persist(StorageLevel.MEMORY_AND_DISK)

    date_metrics = validate_dimension(
        dim_date,
        "date_key",
        expected_dates,
        F.col("date_key").isNull()
        | (F.year("calendar_date") != calendar_year)
        | (
            F.col("date_key")
            != F.date_format("calendar_date", "yyyyMMdd").cast("int")
        )
        | ~F.col("day_of_week").between(1, 7)
        | ~F.col("week_of_year").between(1, 53),
    )

    vessel_metrics = validate_dimension(
        dim_vessel,
        "mmsi",
        vessel_reference.unique_vessels,
        F.col("mmsi").isNull()
        | ~F.col("mmsi").rlike("^[0-9]{9}$")
        | F.col("vessel_type_group").isNull()
        | F.col("has_static_attribute_conflict").isNull()
        | F.col("first_seen_utc").isNull()
        | F.col("last_seen_utc").isNull()
        | (
            F.col("first_seen_utc")
            > F.col("last_seen_utc")
        )
        | (
            F.col("representative_seen_utc")
            < F.col("first_seen_utc")
        )
        | (
            F.col("representative_seen_utc")
            > F.col("last_seen_utc")
        )
        | (
            F.to_date("representative_seen_utc")
            != F.col("representative_date")
        ),
    )

    port_metrics = validate_dimension(
        dim_port,
        "port_id",
        port_reference.features,
        F.col("port_id").isNull()
        | F.col("port_name").isNull()
        | F.col("region").isNull()
        | F.col("geometry_repaired").isNull()
        | F.isnan("latitude")
        | F.isnan("longitude")
        | ~F.col("latitude").between(-90, 90)
        | ~F.col("longitude").between(-180, 180)
        | ~F.col("snapshot_date").eqNullSafe(
            F.lit(parsed_snapshot)
        )
        | ~F.col("ports_batch_id").eqNullSafe(
            F.lit(port_reference.batch_id)
        ),
    )

    dimensions = [
        write_dimension(
            spark,
            "gold.dim_date",
            dim_date,
            "date_key",
            expected_dates,
        ),
        write_dimension(
            spark,
            "gold.dim_vessel",
            dim_vessel,
            "mmsi",
            vessel_reference.unique_vessels,
        ),
        write_dimension(
            spark,
            "gold.dim_port",
            dim_port,
            "port_id",
            port_reference.features,
        ),
    ]

    vessel_summary = dim_vessel.agg(
        F.count_if(
            F.col("vessel_name").isNull()
        ).alias("missing_vessel_name"),
        F.count_if(
            F.col("imo").isNull()
        ).alias("missing_imo"),
        F.count_if(
            "has_static_attribute_conflict"
        ).alias("static_attribute_conflicts"),
        F.count_if(
            F.col("vessel_type_group") == "Unknown"
        ).alias("unknown_vessel_types"),
        F.count_if(
            F.col("vessel_type_group") == "Unclassified"
        ).alias("unclassified_vessel_types"),
    ).first()

    vessel_groups = (
        dim_vessel.groupBy("vessel_type_group")
        .count()
        .orderBy(F.desc("count"), "vessel_type_group")
        .collect()
    )

    result = {
        "status": "LOADED",
        "calendar_year": calendar_year,
        "port_snapshot_date": snapshot_date,
        "ports_batch_id": port_reference.batch_id,
        "dimensions": dimensions,
        "source_vessel_days": vessel_reference.vessel_days,
        "vessel_quality": vessel_summary.asDict(),
        "vessel_groups": {
            row.vessel_type_group: row["count"]
            for row in vessel_groups
        },
        "repaired_port_geometries": dim_port.filter(
            F.col("geometry_repaired")
        ).count(),
        "duration_seconds": round(
            perf_counter() - started_at, 2
        ),
    }

finally:
    for frame in (dim_date, dim_vessel, dim_port):
        if frame is not None:
            frame.unpersist(blocking=True)

print(json.dumps(result, indent=2))
notebookutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
