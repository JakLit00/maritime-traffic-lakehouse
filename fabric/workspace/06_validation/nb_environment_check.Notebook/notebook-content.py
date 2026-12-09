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

import platform

import pyspark

print(f"Python: {platform.python_version()}")
print(f"PySpark: {pyspark.__version__}")
print(f"Spark: {spark.version}")
print(f"Platform: {platform.platform()}")

print(
    f"Java: {spark.sparkContext._jvm.java.lang.System.getProperty('java.version')}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

settings = [
    "spark.driver.cores",
    "spark.driver.memory",
    "spark.executor.cores",
    "spark.executor.memory",
    "spark.dynamicAllocation.enabled",
    "spark.dynamicAllocation.minExecutors",
    "spark.dynamicAllocation.maxExecutors",
    "spark.sql.adaptive.enabled",
    "spark.sql.shuffle.partitions",
    "spark.native.enabled",
    "spark.sql.session.timeZone",
]

conf = spark.sparkContext.getConf()

for key in settings:
    print(f"{key}: {conf.get(key, 'Not explicitly set')}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

context = notebookutils.runtime.context

print(f"Workspace: {context['currentWorkspaceName']}")
print(f"Lakehouse: {context['defaultLakehouseName']}")

spark.sql("SHOW SCHEMAS").show(truncate=False)

for path in ["Files/landing/ais", "Files/landing/ports", "Files/staging"]:
    exists = notebookutils.fs.exists(path)
    print(f"{path}: {'PASS' if exists else 'FAIL'}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from importlib.metadata import PackageNotFoundError, version

for package in ["backports.zstd", "zstd", "zstandard"]:
    try:
        print(f"{package}: {version(package)}")
    except PackageNotFoundError:
        print(f"{package}: Not installed")

jvm = spark.sparkContext._jvm
hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

codec_factory = jvm.org.apache.hadoop.io.compress.CompressionCodecFactory(
    hadoop_conf
)

codec = codec_factory.getCodec(
    jvm.org.apache.hadoop.fs.Path("test.csv.zst")
)

print(
    f"Hadoop Zstandard codec: "
    f"{codec.getClass().getName() if codec else 'Not detected'}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
