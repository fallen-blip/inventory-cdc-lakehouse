"""The main experiment: run the shop, break things while it runs, then compare every row."""

import dataclasses
import json
import shutil
import threading
import time
from collections import Counter
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition
from deltalake import DeltaTable

from stockcdc import connector
from stockcdc.config import Settings
from stockcdc.contracts import Contract, load_contracts
from stockcdc.evaluate import demand_is_right, freshness, late_orders, score_alerts
from stockcdc.faults import BadNeighbour, PipelineRunner, kill_service
from stockcdc.naive import score_naive
from stockcdc.simulator import Shop
from stockcdc.verify import lake_rows, ledger_gaps, next_offsets, verify_silver, wrong

# The worst places to die: between two silver tables, between silver and gold, and inside gold.
FAILPOINTS = ["silver:orders@6", "gold:demand@15", "gold:position@25"]


def end_offsets(settings: Settings, tables: list[str]) -> dict[str, int]:
    consumer = Consumer({"bootstrap.servers": settings.kafka, "group.id": "offset-check", "log_level": 0})
    ends = {}
    for table in tables:
        topic = settings.topic(table)
        for partition in consumer.list_topics(topic, timeout=20).topics[topic].partitions:
            ends[f"{topic}/{partition}"] = consumer.get_watermark_offsets(TopicPartition(topic, partition), 20)[1]
    consumer.close()
    return ends


def wait_until(what: str, check, runner: PipelineRunner, timeout: float = 900, every: float = 3) -> None:
    deadline = time.monotonic() + timeout
    while not check():
        runner.check()
        if time.monotonic() > deadline:
            raise TimeoutError(f"gave up waiting for {what}")
        time.sleep(every)


def caught_up(settings: Settings, ends: dict[str, int]) -> bool:
    try:
        done = next_offsets(settings)
    except Exception:  # the table does not exist yet
        return False
    return all(done.get(p, 0) >= end for p, end in ends.items() if end)


def marker_arrived(settings: Settings, stamp) -> bool:
    rows = lake_rows(settings, "silver", "products", ["sku", "updated_at"])
    return any(r["sku"] == "SKU-0000" and r["updated_at"] == stamp for r in rows)


def service_faults(settings: Settings, runner: PipelineRunner, stop: threading.Event, seconds: float,
                   log: Counter) -> None:
    """Kill each moving part at fixed shares of the run. Health checks restart what should come back."""
    began = time.monotonic()
    plan = [(0.25, "connect"), (0.45, "pipeline"), (0.6, "kafka"), (0.72, "pipeline"), (0.82, "connect")]
    while not stop.wait(2):
        try:
            connector.keep_running(settings)
        except Exception:
            pass
        if plan and time.monotonic() - began >= plan[0][0] * seconds:
            target = plan.pop(0)[1]
            print(f"  killing {target}", flush=True)
            if target == "pipeline":
                runner.kill_group()
            else:
                kill_service(target)
            log[target] += 1


def run_chaos(settings: Settings, hours: float, minutes_per_second: float, skus: int, seed: int,
              faults: bool = True) -> dict:
    contracts = load_contracts(settings.contracts)
    tables = list(contracts)
    with psycopg.connect(settings.pg_dsn) as conn:
        if conn.execute("SELECT count(*) FROM products").fetchone()[0]:
            raise SystemExit("The shop database is not empty. Start clean: docker compose down -v, then up.")
    shutil.rmtree(settings.lake, ignore_errors=True)
    settings.lake.mkdir(parents=True)

    print("registering the connector", flush=True)
    connector.register(settings, tables)
    runner = PipelineRunner(settings, FAILPOINTS if faults else [], settings.lake / "pipeline.log")
    runner.start()
    neighbour = BadNeighbour(settings, tables, seed=seed)
    kills: Counter = Counter()
    stop = threading.Event()
    seconds = hours * 60 / minutes_per_second
    breaker = threading.Thread(target=service_faults, args=(settings, runner, stop, seconds, kills), daemon=True)
    shop = Shop(settings.pg_dsn, skus=skus, seed=seed, new_column_at_hour=hours / 2,
                manual_edits=8 if faults else 0)

    print(f"running the shop: {hours:g} business hours in about {seconds / 60:.0f} minutes", flush=True)
    if faults:
        neighbour.start()
        breaker.start()
    shop.run(hours, minutes_per_second, on_tick=lambda _: runner.check())
    if faults:
        neighbour.done.set()
        neighbour.join(60)
    marker = shop.close_with_marker()

    print("waiting for the last change to reach gold", flush=True)
    wait_until("the last change", lambda: marker_arrived(settings, marker), runner)
    ends = end_offsets(settings, tables)
    wait_until("silver and gold to catch up", lambda: caught_up(settings, ends), runner)
    stop.set()
    if faults:
        breaker.join(60)
    runner.stop()

    result = {
        "setup": {"business_hours": hours, "minutes_per_second": minutes_per_second, "skus": skus, "seed": seed,
                  "items": skus * 4, "orders": shop.orders_written, "kafka_events": sum(ends.values())},
        "faults": {"service_kills": dict(kills), "pipeline_deaths": runner.exits, "injected": dict(neighbour.sent)},
        **score(settings, contracts),
    }
    return result


def score(settings: Settings, contracts: dict[str, Contract]) -> dict:
    with psycopg.connect(settings.pg_dsn) as conn:
        edits = {(s, loc): int(q) for s, loc, q in conn.execute(
            "SELECT sku, location_id, sum(quantity) FROM truth.manual_edits GROUP BY 1, 2").fetchall()}
    gaps = ledger_gaps(settings)
    quarantine = lake_rows(settings, "ops", "quarantine")
    return {
        "silver": verify_silver(settings, contracts),
        "naive": score_naive(settings, contracts),
        "gold_demand": demand_is_right(settings),
        "ledger": {"items_edited_by_hand": len(edits), "found": sum(gaps.get(k) == v for k, v in edits.items()),
                   "false_alarms": len(gaps.keys() - edits.keys())},
        "quarantine": {"events": len(quarantine), "injected": sum(q["injected"] == "poison" for q in quarantine),
                       "reasons": dict(Counter(q["reason"] for q in quarantine))},
        "schema_changes": sorted({(c["table_name"], c["column_name"])
                                  for c in lake_rows(settings, "ops", "schema_changes")}),
        "freshness": freshness(settings),
        "late_orders": late_orders(settings),
        "alerts": score_alerts(settings),
        "files": {t: len(DeltaTable(settings.table("silver", t)).file_uris()) for t in contracts},
    }


def run_rebuild(settings: Settings) -> dict:
    """Throw the lake away and build it again from Kafka. The answer must be the same."""
    contracts = load_contracts(settings.contracts)
    fresh = dataclasses.replace(settings, lake=settings.lake.with_name(settings.lake.name + "_rebuild"))
    shutil.rmtree(fresh.lake, ignore_errors=True)
    fresh.lake.mkdir(parents=True)
    ends = end_offsets(settings, list(contracts))
    runner = PipelineRunner(fresh, [], fresh.lake / "pipeline.log")
    runner.start()
    wait_until("the rebuild", lambda: caught_up(fresh, ends), runner, every=1)
    runner.stop()
    batches = lake_rows(fresh, "ops", "batches")
    busy = sum(b["silver_seconds"] + b["gold_seconds"] for b in batches)
    events = sum(b["events"] for b in batches)
    return {"events": events, "batches": len(batches), "processing_seconds": round(busy, 1),
            "events_per_second": round(events / busy),
            "wrong_rows": sum(wrong(r) for r in verify_silver(fresh, contracts).values()),
            "wrong_demand_hours": demand_is_right(fresh)["wrong"]}


def problems(result: dict) -> list[str]:
    """What would make this run a failure. An empty list is a pass."""
    found = [f"{t}: {wrong(r)} wrong rows {r['examples']}" for t, r in result["silver"].items() if wrong(r)]
    if result["gold_demand"]["wrong"]:
        found.append(f"gold demand: {result['gold_demand']['wrong']} wrong hours")
    ledger = result["ledger"]
    if ledger["found"] != ledger["items_edited_by_hand"] or ledger["false_alarms"]:
        found.append(f"ledger check: {ledger}")
    if result["quarantine"]["events"] != result["faults"]["injected"].get("poison", 0):
        found.append(f"quarantine: {result['quarantine']}, sent {result['faults']['injected']}")
    rebuild = result.get("rebuild")
    if rebuild and (rebuild["wrong_rows"] or rebuild["wrong_demand_hours"]):
        found.append(f"rebuild: {rebuild}")
    return found


def save(result: dict, folder: Path) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "metrics.json").write_text(json.dumps(result, indent=2, default=str) + "\n")
