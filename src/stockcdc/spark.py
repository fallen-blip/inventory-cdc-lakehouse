"""Spark session with Delta and the Kafka source."""

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from stockcdc.config import Settings


def session(settings: Settings, app: str = "stockcdc", kafka: bool = True) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app)
        .master(f"local[{settings.cores}]")
        .config("spark.driver.memory", settings.driver_memory)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.databricks.delta.properties.defaults.enableDeletionVectors", "false")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
        .config("spark.scheduler.mode", "FAIR")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    packages = [f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"] if kafka else []
    spark = configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
