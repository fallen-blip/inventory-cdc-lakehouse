"""Silver to gold: hourly demand, live stock position and stockout alerts.

Every gold row is recomputed from silver for the keys a batch touched. Nothing is added to a
running total, so late orders and cancellations correct old hours, and a replay cannot count twice.
"""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from stockcdc.config import Settings
from stockcdc.silver import Failpoint, current, no_failpoint

# Demand is the average of the last day, which reacts to a spike, and the last three days, which is steadier.
SHORT_HOURS, LONG_HOURS = 24, 72

TABLES = {
    "demand_hourly": "sku string, location_id string, hour timestamp, units bigint, orders bigint",
    "stock_position": """
        sku string, location_id string, on_hand bigint, reserved bigint, available bigint,
        units_last_24h bigint, demand_per_hour double, on_order bigint, next_delivery timestamp,
        hours_to_delivery double, hours_of_cover double, expected_need double, status string,
        as_of timestamp""",
    "stockout_alerts": """
        alert_id string, sku string, location_id string, opened_at timestamp, closed_at timestamp,
        available bigint, demand_per_hour double, hours_of_cover double, hours_to_delivery double,
        opened_batch bigint, opened_wall_ts timestamp""",
}


def ensure_gold(spark: SparkSession, settings: Settings) -> None:
    for name, ddl in TABLES.items():
        path = settings.table("gold", name)
        if not DeltaTable.isDeltaTable(spark, path):
            spark.createDataFrame([], ddl).write.format("delta").save(path)


def business_clock(spark: SparkSession, settings: Settings):
    """The latest time the shop has told us about. Alerts use it, so a replay gives the same answer."""
    return current(spark, settings, "stock_levels").agg(F.max("updated_at")).first()[0]


def refresh_demand(spark: SparkSession, settings: Settings, order_keys: DataFrame) -> None:
    orders = spark.read.format("delta").load(settings.table("silver", "orders"))
    hour = F.date_trunc("hour", "placed_at").alias("hour")
    touched = (orders.join(F.broadcast(order_keys), "order_id")
               .where("placed_at is not null").select("sku", "location_id", hour).distinct())
    fresh = (
        orders.where("placed_at is not null")
        .select("sku", "location_id", hour,
                F.expr("if(status = 'cancelled' or _deleted, null, quantity)").alias("q"))
        .join(F.broadcast(touched), ["sku", "location_id", "hour"])
        .groupBy("sku", "location_id", "hour")
        .agg(F.coalesce(F.sum("q"), F.lit(0)).alias("units"), F.count("q").alias("orders")))
    (DeltaTable.forPath(spark, settings.table("gold", "demand_hourly")).alias("t")
     .merge(fresh.alias("s"), "t.sku = s.sku and t.location_id = s.location_id and t.hour = s.hour")
     .whenMatchedUpdateAll(condition="t.units <> s.units or t.orders <> s.orders")
     .whenNotMatchedInsertAll().execute())


def position(spark: SparkSession, settings: Settings, now, keys: DataFrame | None) -> DataFrame:
    """Will this item run out before the next delivery can arrive?

    expected_need is the demand between now and the next delivery. Orders are counts, so they vary by
    about the square root of their number. An item is at risk when its stock is below the need by more
    than that, which keeps slow items with noisy demand from raising an alert every other day.
    """
    pair = ["sku", "location_id"]
    stock = current(spark, settings, "stock_levels").select(*pair, "on_hand", "reserved")
    if keys is not None:
        stock = stock.join(F.broadcast(keys), pair)
    hourly = spark.read.format("delta").load(settings.table("gold", "demand_hourly"))
    first_hour = hourly.agg(F.min("hour")).first()[0]
    history = (now - first_hour).total_seconds() / 3600 if first_hour else 0.0
    long_hours = float(min(LONG_HOURS, max(SHORT_HOURS, history)))
    age = (F.unix_timestamp(F.lit(now)) - F.unix_timestamp("hour")) / 3600.0
    demand = (
        hourly.where(age < LONG_HOURS).groupBy(*pair)
        .agg(F.sum(F.when(age < SHORT_HOURS, F.col("units"))).alias("units_last_24h"), F.sum("units").alias("long")))
    inbound = (
        current(spark, settings, "purchase_orders").where("status = 'open'")
        .groupBy(*pair).agg(F.sum("quantity").alias("on_order"), F.min("eta").alias("next_delivery")))
    lead = current(spark, settings, "products").select("sku", "lead_time_hours")

    hours_until = (F.unix_timestamp("next_delivery") - F.unix_timestamp(F.lit(now))) / 3600.0
    return (
        stock.join(demand, pair, "left").join(inbound, pair, "left").join(lead, "sku", "left")
        .withColumn("available", F.col("on_hand") - F.col("reserved"))
        .withColumn("units_last_24h", F.coalesce("units_last_24h", F.lit(0)))
        .withColumn("on_order", F.coalesce("on_order", F.lit(0)))
        .withColumn("demand_per_hour", (F.col("units_last_24h") / F.lit(float(SHORT_HOURS))
                                        + F.coalesce("long", F.lit(0)) / F.lit(long_hours)) / 2)
        # Nothing on order: a new purchase order needs the full lead time.
        .withColumn("hours_to_delivery",
                    F.coalesce(F.greatest(hours_until, F.lit(0.0)), F.col("lead_time_hours").cast("double")))
        .withColumn("hours_of_cover", F.expr("available / nullif(demand_per_hour, 0)"))
        .withColumn("expected_need", F.col("demand_per_hour") * F.col("hours_to_delivery"))
        .withColumn("status", F.expr("""
            case when available <= 0 then 'out'
                 when available < expected_need - sqrt(expected_need) then 'at_risk'
                 else 'ok' end"""))
        .withColumn("as_of", F.lit(now))
        .select(*[c.strip().split()[0] for c in TABLES["stock_position"].split(",")]))


def refresh_alerts(spark: SparkSession, settings: Settings, fresh: DataFrame, batch_id: int) -> None:
    alerts = DeltaTable.forPath(spark, settings.table("gold", "stockout_alerts")).alias("t")
    source = fresh.select(
        "*",
        (F.col("status") != "ok").alias("bad"),
        # Opening and closing at the same line would make an alert flap, so closing needs the full amount.
        F.expr("status = 'ok' and coalesce(available >= expected_need, true)").alias("clear"))
    (alerts.merge(source.alias("s"),
                  "t.sku = s.sku and t.location_id = s.location_id and t.closed_at is null")
     .whenMatchedUpdate("s.clear", {"closed_at": "s.as_of"})
     .whenNotMatchedInsert("s.bad", {
         "alert_id": F.expr(f"concat_ws(':', s.sku, s.location_id, '{batch_id}')"),
         "sku": "s.sku", "location_id": "s.location_id", "opened_at": "s.as_of",
         "available": "s.available", "demand_per_hour": "s.demand_per_hour",
         "hours_of_cover": "s.hours_of_cover", "hours_to_delivery": "s.hours_to_delivery",
         "opened_batch": F.lit(batch_id), "opened_wall_ts": F.current_timestamp()})
     .execute())


def touched_pairs(spark: SparkSession, settings: Settings, touched: dict[str, DataFrame]) -> DataFrame:
    """Which stock positions could have changed, given the keys touched in each source table."""
    pair = ["sku", "location_id"]
    frames = [touched["stock_levels"].select(*pair)] if "stock_levels" in touched else []
    for table, key in (("orders", "order_id"), ("purchase_orders", "po_id")):
        if table in touched:
            silver = spark.read.format("delta").load(settings.table("silver", table))
            frames.append(silver.join(F.broadcast(touched[table]), key).select(*pair))
    if "products" in touched:
        frames.append(current(spark, settings, "stock_levels")
                      .join(F.broadcast(touched["products"]), "sku").select(*pair))
    if not frames:
        return spark.createDataFrame([], "sku string, location_id string")
    out = frames[0]
    for frame in frames[1:]:
        out = out.unionByName(frame)
    return out.where("sku is not null").distinct()


def refresh_gold(spark: SparkSession, settings: Settings, touched: dict[str, DataFrame], batch_id: int,
                 full: bool = False, failpoint: Failpoint = no_failpoint) -> None:
    if "orders" in touched:
        refresh_demand(spark, settings, touched["orders"])
    failpoint("gold:demand")
    now = business_clock(spark, settings)
    if now is None:
        return
    # Cover also shrinks when nothing happens, so every few batches all positions are refreshed.
    keys = None if full else touched_pairs(spark, settings, touched).persist()
    fresh = position(spark, settings, now, keys).persist()
    (DeltaTable.forPath(spark, settings.table("gold", "stock_position")).alias("t")
     .merge(fresh.alias("s"), "t.sku = s.sku and t.location_id = s.location_id")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    failpoint("gold:position")
    refresh_alerts(spark, settings, fresh, batch_id)
    fresh.unpersist()
