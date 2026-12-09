from pyspark.sql import functions as F


def test_local_spark_runtime(spark):
    assert spark.version == "4.1.2"
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"

    source = spark.createDataFrame(
        [
            ("123456789", 0.0),
            ("123456789", 12.5),
            ("987654321", 8.0),
        ],
        "mmsi string, sog double",
    )

    result = (
        source.filter(F.col("sog") > 0)
        .groupBy("mmsi")
        .agg(F.avg("sog").alias("average_sog"))
        .collect()
    )

    assert {row.mmsi: row.average_sog for row in result} == {
        "123456789": 12.5,
        "987654321": 8.0,
    }
