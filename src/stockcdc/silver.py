"""Bronze to silver: a current, typed copy of each source table.

Kafka and Debezium deliver at least once, a restart can replay a whole batch, and an old event can
turn up after a newer one. Three rules make all of that harmless:

1. Order comes from the source, not from arrival. Each change carries its position in Postgres's
   write-ahead log (the LSN). Two transactions cannot hold the same row lock at once, so for one row
   a higher LSN always means a later change.
2. A row is only overwritten by a higher LSN. Applying an event twice, or late, changes nothing.
3. A delete leaves a tombstone. Without it, a late copy of an old update would bring the row back.
"""

from collections.abc import Callable

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from stockcdc.config import Settings
from stockcdc.contracts import Contract

ENVELOPE = """
    op string, before string, after string,
    source struct<lsn: bigint, ts_ms: bigint, table: string, snapshot: string>
"""
META = "_lsn bigint, _op string, _source_ts timestamp, _deleted boolean, _silver_ts timestamp"
QUARANTINE_SCHEMA = """
    topic string, partition int, offset bigint, key string, value string, reason string,
    injected string, kafka_ts timestamp, quarantined_at timestamp
"""

Failpoint = Callable[[str], None]


def no_failpoint(_: str) -> None:
    pass


def ensure_silver(spark: SparkSession, settings: Settings, contracts: dict[str, Contract]) -> None:
    for c in contracts.values():
        path = settings.table("silver", c.table)
        if not DeltaTable.isDeltaTable(spark, path):
            ddl = ", ".join(f"{col.name} {col.type}" for col in c.columns) + ", " + META
            spark.createDataFrame([], ddl).write.format("delta").save(path)
    for name, ddl in {
        "quarantine": QUARANTINE_SCHEMA,
        "schema_changes": "table_name string, column_name string, first_batch bigint, seen_at timestamp",
    }.items():
        path = settings.table("ops", name)
        if not DeltaTable.isDeltaTable(spark, path):
            by = ["topic"] if name == "quarantine" else []
            spark.createDataFrame([], ddl).write.format("delta").partitionBy(*by).save(path)


def parse(events: DataFrame, contract: Contract) -> DataFrame:
    """Open the Debezium envelope, cast each column to its contract type and give bad events a reason."""
    parsed = (
        events.where("value is not null")
        .withColumn("e", F.from_json("value", ENVELOPE))
        .withColumn("row", F.from_json(F.expr("if(e.op = 'd', e.before, e.after)"), "map<string,string>"))
        .withColumn("deleted", F.col("e.op") == "d")
    )

    problems = [
        F.when(F.col("e.op").isNull(), F.lit("not a change event")),
        F.when(F.col("e.source.lsn").isNull(), F.lit("no log position")),
        F.when(F.col("row").isNull(), F.lit("no row data")),
    ]
    typed = {}
    for col in contract.columns:
        raw = F.col("row")[col.name]
        value = raw.try_cast(col.type)
        typed[col.name] = value
        if col.name in contract.key:
            problems.append(F.when(raw.isNull(), F.lit(f"missing {col.name}")))
        elif col.required:  # a delete event only carries the key
            problems.append(F.when(raw.isNull() & ~F.col("deleted"), F.lit(f"missing {col.name}")))
        problems.append(F.when(raw.isNotNull() & value.isNull(), F.lit(f"bad type in {col.name}")))

    return parsed.select(
        "topic", "partition", "offset", "key", "value", "injected", "kafka_ts",
        F.coalesce(*problems).alias("reason"),
        *[v.alias(n) for n, v in typed.items()],
        F.expr(f"map_filter(row, (k, v) -> k not in ({', '.join(repr(n) for n in contract.names)}))")
        .alias("extra"),
        F.col("e.source.lsn").alias("_lsn"),
        F.col("e.op").alias("_op"),
        F.timestamp_millis(F.col("e.source.ts_ms")).alias("_source_ts"),
        F.coalesce("deleted", F.lit(False)).alias("_deleted"),
    )


def write_quarantine(spark: SparkSession, settings: Settings, bad: DataFrame, topic: str) -> None:
    """Keep rejected events with the reason. Keyed by Kafka position, so a replay adds nothing.

    All tables write here at the same time. The table is partitioned by topic and the merge names its
    topic, so Delta can see that two merges never touch the same files and does not reject one of them.
    """
    target = DeltaTable.forPath(spark, settings.table("ops", "quarantine"))
    rows = bad.select("topic", "partition", "offset", "key", "value", "reason", "injected", "kafka_ts",
                      F.current_timestamp().alias("quarantined_at")).dropDuplicates(
                          ["topic", "partition", "offset"])
    (target.alias("t")
     .merge(rows.alias("s"), f"t.topic = '{topic}' and t.topic = s.topic "
                             "and t.partition = s.partition and t.offset = s.offset")
     .whenNotMatchedInsertAll().execute())


def add_new_columns(spark: SparkSession, settings: Settings, contract: Contract, seen: set[str],
                    batch_id: int) -> list[str]:
    """A column the source added since the contract was written joins the table as text.

    Its type is a decision for a person: guessing from the first few values is how a column
    of order codes ends up as a number. Promoting it is a one-line change to the contract.
    """
    path = settings.table("silver", contract.table)
    present = set(spark.read.format("delta").load(path).columns)
    new = sorted(seen - present)
    if new:
        # Log first: after a crash here the column is still missing, so the replay comes back to both steps.
        (spark.createDataFrame([(contract.table, c, batch_id) for c in new],
                               "table_name string, column_name string, first_batch bigint")
         .withColumn("seen_at", F.current_timestamp())
         .write.format("delta").mode("append").save(settings.table("ops", "schema_changes")))
        spark.sql(f"ALTER TABLE delta.`{path}` ADD COLUMNS ({', '.join(f'`{c}` string' for c in new)})")
        present |= set(new)
    known = set(contract.names)
    return sorted(c for c in present if c not in known and not c.startswith("_"))


def latest_per_key(good: DataFrame, contract: Contract) -> DataFrame:
    order = Window.partitionBy(*contract.key).orderBy(F.col("_lsn").desc(), F.col("offset").desc())
    return good.withColumn("_rn", F.row_number().over(order)).where("_rn = 1").drop("_rn")


def merge_table(spark: SparkSession, settings: Settings, contract: Contract, changes: DataFrame,
                extra: list[str]) -> None:
    columns = contract.names + extra
    source = changes.select(
        *contract.names, *[F.col("extra")[c].alias(c) for c in extra],
        "_lsn", "_op", "_source_ts", "_deleted", F.current_timestamp().alias("_silver_ts"))
    target = DeltaTable.forPath(spark, settings.table("silver", contract.table)).alias("t")
    merge = target.merge(source.alias("s"), " and ".join(f"t.{k} = s.{k}" for k in contract.key))
    if not contract.append_only:
        meta = {c: f"s.{c}" for c in ("_lsn", "_op", "_source_ts", "_deleted", "_silver_ts")}
        # A delete event only carries the key, so the last known values stay on the tombstone.
        merge = merge.whenMatchedUpdate("s._lsn > t._lsn and s._deleted", meta)
        merge = merge.whenMatchedUpdate("s._lsn > t._lsn", {**{f"`{c}`": f"s.`{c}`" for c in columns}, **meta})
    merge.whenNotMatchedInsertAll().execute()


def apply_table(spark: SparkSession, settings: Settings, contract: Contract, events: DataFrame,
                batch_id: int, failpoint: Failpoint = no_failpoint) -> DataFrame:
    """Merge one table's events and return the keys that this batch touched.

    The keys come from the events, not from what the merge changed. After a crash between silver
    and gold, the replayed merge changes nothing, but gold still has to be rebuilt for these keys.
    """
    parsed = parse(events, contract).persist()
    summary = parsed.agg(
        F.count("reason").alias("bad"),
        F.array_distinct(F.flatten(F.collect_set(
            F.when(F.col("reason").isNull(), F.map_keys("extra"))))).alias("extra")).first()
    if summary["bad"]:
        write_quarantine(spark, settings, parsed.where("reason is not null"), settings.topic(contract.table))
    failpoint(f"quarantine:{contract.table}")
    good = parsed.where("reason is null")
    extra = add_new_columns(spark, settings, contract, set(summary["extra"]), batch_id)
    merge_table(spark, settings, contract, latest_per_key(good, contract), extra)
    failpoint(f"silver:{contract.table}")
    return good.select(*contract.key).distinct()


def current(spark: SparkSession, settings: Settings, table: str) -> DataFrame:
    """The live rows of a silver table, without tombstones."""
    return spark.read.format("delta").load(settings.table("silver", table)).where("not _deleted")

