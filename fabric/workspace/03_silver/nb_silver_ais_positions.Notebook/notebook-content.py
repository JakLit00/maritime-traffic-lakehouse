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

processing_date = "2024-07-16"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

source_df = spark.table("bronze.ais_raw").filter(
    F.col("processing_date") == F.lit(processing_date).cast("date")
)

profile_df = source_df.select(
    "mmsi",
    F.expr("try_cast(base_date_time as timestamp)").alias("event_timestamp"),
    F.expr("try_cast(latitude as double)").alias("latitude"),
    F.expr("try_cast(longitude as double)").alias("longitude"),
    F.expr("try_cast(sog as double)").alias("sog"),
    F.expr("try_cast(cog as double)").alias("cog"),
    F.expr("try_cast(heading as double)").alias("heading"),
)

profile_df.agg(
    F.count("*").alias("total_rows"),
    F.countDistinct("mmsi").alias("distinct_mmsi"),
    F.count_if(
        F.col("mmsi").isNull() | ~F.col("mmsi").rlike("^[0-9]{9}$")
    ).alias("invalid_mmsi"),
    F.count_if(
        F.col("event_timestamp").isNull()
    ).alias("invalid_timestamp"),
    F.count_if(
        F.to_date("event_timestamp") != F.lit(processing_date).cast("date")
    ).alias("timestamp_date_mismatch"),
    F.count_if(
        F.col("latitude").isNull()
        | F.isnan("latitude")
        | ~F.col("latitude").between(-90, 90)
    ).alias("invalid_latitude"),
    F.count_if(
        F.col("longitude").isNull()
        | F.isnan("longitude")
        | ~F.col("longitude").between(-180, 180)
    ).alias("invalid_longitude"),
    F.count_if(F.col("sog").isNull()).alias("missing_sog"),
    F.min("sog").alias("min_sog"),
    F.max("sog").alias("max_sog"),
    F.min("cog").alias("min_cog"),
    F.max("cog").alias("max_cog"),
    F.min("heading").alias("min_heading"),
    F.max("heading").alias("max_heading"),
).show(vertical=True, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from time import perf_counter

started_at = perf_counter()

key_profile = (
    profile_df.groupBy("mmsi", "event_timestamp")
    .agg(
        F.count("*").alias("row_count"),
        F.min("latitude").alias("min_latitude"),
        F.max("latitude").alias("max_latitude"),
        F.min("longitude").alias("min_longitude"),
        F.max("longitude").alias("max_longitude"),
    )
)

key_profile.agg(
    F.count("*").alias("unique_event_keys"),
    F.count_if(
        F.col("row_count") > 1
    ).alias("duplicate_key_groups"),
    F.sum(
        F.col("row_count") - 1
    ).alias("additional_rows"),
    F.max("row_count").alias("max_rows_per_key"),
    F.count_if(
        (F.col("min_latitude") != F.col("max_latitude"))
        | (F.col("min_longitude") != F.col("max_longitude"))
    ).alias("conflicting_position_groups"),
).show(vertical=True, truncate=False)

print(f"Profiling duration: {perf_counter() - started_at:.2f} s")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

profile_df.agg(
    F.count_if(F.col("sog").isNull()).alias("missing_sog"),
    F.count_if(F.isnan("sog")).alias("nan_sog"),
    F.count_if(F.col("sog") < 0).alias("negative_sog"),
    F.count_if(F.col("sog") == 0).alias("zero_sog"),
    F.count_if(F.col("sog") > 50).alias("sog_above_50"),
    F.count_if(F.col("sog") > 70).alias("sog_above_70"),
    F.count_if(F.col("cog").isNull()).alias("missing_cog"),
    F.count_if(F.col("heading").isNull()).alias("missing_heading"),
    F.count_if(
        (F.col("latitude") == 0) & (F.col("longitude") == 0)
    ).alias("zero_coordinates"),
).show(vertical=True, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
