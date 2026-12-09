"""One place to build the SparkSession: Delta Lake, Kafka connector and Azure (ABFS) access."""

from __future__ import annotations

import os

HADOOP_VERSION = "3.3.4"  # the Hadoop version bundled with PySpark 3.5 - hadoop-azure must match it
SCALA_VERSION = "2.12"


def get_spark(app_name: str, kafka: bool = False):
    import pyspark
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    from .config import _load_env

    _load_env()
    packages = [f"org.apache.hadoop:hadoop-azure:{HADOOP_VERSION}"]
    if kafka:
        packages.append(f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_VERSION}:{pyspark.__version__}")

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
    )

    account = os.getenv("AZURE_STORAGE_ACCOUNT", "").strip()
    key = os.getenv("AZURE_STORAGE_KEY", "").strip()
    if account and key:
        builder = builder.config(f"spark.hadoop.fs.azure.account.key.{account}.dfs.core.windows.net", key)

    spark = configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def is_delta_table(spark, path: str) -> bool:
    from delta.tables import DeltaTable

    try:
        return DeltaTable.isDeltaTable(spark, path)
    except Exception:  # path that doesn't exist yet on some filesystems raises instead of returning False
        return False


def write_partition(df, path: str, partition_col: str, value: str) -> None:
    """Idempotent overwrite of exactly one partition (re-running a day never duplicates it)."""
    spark = df.sparkSession
    writer = df.write.format("delta").partitionBy(partition_col)
    if is_delta_table(spark, path):
        writer.mode("overwrite").option("replaceWhere", f"{partition_col} = '{value}'").save(path)
    else:
        writer.mode("overwrite").save(path)
