"""Kafka to bronze: every event kept exactly as it arrived.

Bronze does no parsing and rejects nothing, so silver and gold can always be rebuilt from it.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from stockcdc.config import Settings

BRONZE_SCHEMA = """
    topic string, partition int, offset bigint, key string, value string,
    injected string, kafka_ts timestamp, bronze_ts timestamp
"""


def ensure_bronze(spark: SparkSession, settings: Settings) -> str:
    path = settings.table("bronze", "events")
    spark.createDataFrame([], BRONZE_SCHEMA).write.format("delta").mode("append").save(path)
    return path


def read_kafka(spark: SparkSession, settings: Settings, tables: list[str]) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka)
        .option("subscribe", ",".join(settings.topic(t) for t in tables))
        .option("startingOffsets", "earliest")
        .option("includeHeaders", "true")
        .option("maxOffsetsPerTrigger", 100_000)
        .load()
        .select(
            "topic", "partition", "offset",
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("value"),
            # Set by the fault injector. Only the evaluation reads it, never the pipeline's logic.
            F.expr("cast(get(filter(headers, h -> h.key = 'injected'), 0).value as string)").alias("injected"),
            F.col("timestamp").alias("kafka_ts"),
            F.current_timestamp().alias("bronze_ts"),
        )
    )


def start_bronze(spark: SparkSession, settings: Settings, tables: list[str]):
    path = ensure_bronze(spark, settings)
    return (
        read_kafka(spark, settings, tables)
        .writeStream.format("delta")
        .queryName("bronze")
        .option("checkpointLocation", settings.checkpoint("bronze"))
        .trigger(processingTime=settings.bronze_trigger)
        .start(path)
    )
