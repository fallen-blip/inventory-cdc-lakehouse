"""The running pipeline: Kafka -> bronze -> silver -> gold, as two streaming queries.

Bronze only copies, so it keeps up with bursts. Silver and gold run together in one foreachBatch.
Spark replays a batch with the same input if the process dies before the checkpoint is written,
and every write in the batch can be repeated safely.
"""

import os
import signal
import time
from concurrent.futures import ThreadPoolExecutor

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from stockcdc.bronze import start_bronze
from stockcdc.config import Settings
from stockcdc.contracts import Contract, load_contracts
from stockcdc.gold import ensure_gold, refresh_gold
from stockcdc.silver import Failpoint, apply_table, ensure_silver, no_failpoint

OPS = {
    # One row per silver batch. delays: tenths of a second from the commit in Postgres to the commit
    # in gold -> number of events. next_offsets: "topic/partition" -> the next Kafka offset to handle.
    "batches": """
        batch_id bigint, events bigint, silver_seconds double, gold_seconds double,
        delays map<bigint, bigint>, next_offsets map<string, bigint>, finished_at timestamp""",
}


def ensure_ops(spark: SparkSession, settings: Settings) -> None:
    for name, ddl in OPS.items():
        path = settings.table("ops", name)
        if not DeltaTable.isDeltaTable(spark, path):
            spark.createDataFrame([], ddl).write.format("delta").save(path)


def ensure_all(spark: SparkSession, settings: Settings, contracts: dict[str, Contract]) -> None:
    ensure_silver(spark, settings, contracts)
    ensure_gold(spark, settings)
    ensure_ops(spark, settings)


def failpoint_from_env() -> Failpoint:
    """STOCKCDC_FAILPOINT=silver:orders@12 kills the process at that point of batch 12 or later, once."""
    spec = os.environ.get("STOCKCDC_FAILPOINT")
    if not spec:
        return no_failpoint
    name, _, after = spec.partition("@")

    def hit(point: str) -> None:
        if point == name and hit.batch >= int(after or 0):
            os.kill(os.getpid(), signal.SIGKILL)

    hit.batch = 0
    return hit


def process_batch(spark: SparkSession, settings: Settings, contracts: dict[str, Contract],
                  events: DataFrame, batch_id: int, failpoint: Failpoint = no_failpoint) -> None:
    started = time.time()
    events = events.persist()
    topics = {r["topic"]: r["n"] for r in events.groupBy("topic").agg(F.count("*").alias("n")).collect()}
    busy = [c for t, c in contracts.items() if settings.topic(t) in topics]

    def silver(contract: Contract) -> DataFrame:
        rows = events.where(F.col("topic") == settings.topic(contract.table))
        return apply_table(spark, settings, contract, rows, batch_id, failpoint)

    # The tables do not depend on each other, so their merges can run side by side.
    with ThreadPoolExecutor(max_workers=3) as pool:
        touched = dict(zip([c.table for c in busy], pool.map(silver, busy), strict=True))
    silver_done = time.time()

    housekeeping = batch_id % settings.housekeeping_every == settings.housekeeping_every - 1
    refresh_gold(spark, settings, touched, batch_id, full=housekeeping, failpoint=failpoint)
    gold_done = time.time()

    record_run(spark, settings, events, batch_id, sum(topics.values()),
               silver_done - started, gold_done - silver_done)
    if housekeeping:
        compact(spark, settings, contracts)
    events.unpersist()
    spark.catalog.clearCache()


def record_run(spark: SparkSession, settings: Settings, events: DataFrame, batch_id: int, n: int,
               silver_s: float, gold_s: float) -> None:
    """Offsets and timings. Keyed by batch, so a replayed batch replaces its own record."""
    source_ms = F.get_json_object("value", "$.source.ts_ms").cast("bigint")
    live = (F.col("injected").isNull()
            & (F.get_json_object("value", "$.op") != "r"))  # the first snapshot has no commit time
    delays = events.where(live).groupBy(
        F.floor((F.lit(time.time() * 1000) - source_ms) / 100).alias("k")).agg(F.count("*").alias("v"))
    offsets = events.groupBy(F.concat_ws("/", "topic", "partition").alias("k")).agg(
        (F.max("offset") + 1).alias("v"))

    def as_map(frame: DataFrame, name: str) -> DataFrame:
        return frame.agg(F.map_from_entries(F.collect_list(F.struct("k", "v"))).alias(name))

    run = as_map(delays, "delays").crossJoin(as_map(offsets, "next_offsets")).select(
        F.lit(batch_id).cast("bigint").alias("batch_id"), F.lit(n).cast("bigint").alias("events"),
        F.lit(silver_s).alias("silver_seconds"), F.lit(gold_s).alias("gold_seconds"),
        "delays", "next_offsets", F.current_timestamp().alias("finished_at"))
    (run.write.format("delta").mode("overwrite").option("replaceWhere", f"batch_id = {batch_id}")
     .save(settings.table("ops", "batches")))


def compact(spark: SparkSession, settings: Settings, contracts: dict[str, Contract]) -> None:
    """Many small batches leave many small files. Rewrite them into few, without changing any data."""
    for table in contracts:
        DeltaTable.forPath(spark, settings.table("silver", table)).optimize().executeCompaction()
    for name in ("demand_hourly", "stock_position", "stockout_alerts"):
        DeltaTable.forPath(spark, settings.table("gold", name)).optimize().executeCompaction()
    for name in OPS:
        DeltaTable.forPath(spark, settings.table("ops", name)).optimize().executeCompaction()


def start_silver(spark: SparkSession, settings: Settings, contracts: dict[str, Contract]):
    failpoint = failpoint_from_env()

    def handle(events: DataFrame, batch_id: int) -> None:
        if failpoint is not no_failpoint:
            failpoint.batch = batch_id
        process_batch(spark, settings, contracts, events, batch_id, failpoint)

    return (
        spark.readStream.format("delta").option("maxFilesPerTrigger", 200)
        .load(settings.table("bronze", "events"))
        .writeStream.queryName("silver_gold")
        .option("checkpointLocation", settings.checkpoint("silver_gold"))
        .trigger(processingTime=settings.silver_trigger)
        .foreachBatch(handle)
        .start()
    )


def run(settings: Settings, spark: SparkSession) -> None:
    contracts = load_contracts(settings.contracts)
    ensure_all(spark, settings, contracts)
    start_bronze(spark, settings, list(contracts))
    start_silver(spark, settings, contracts)
    print("pipeline running", flush=True)
    spark.streams.awaitAnyTermination()
