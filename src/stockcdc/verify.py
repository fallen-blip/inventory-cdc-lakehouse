"""Compare the lakehouse with Postgres, row by row and value by value."""

from datetime import datetime, timezone
from decimal import Decimal

import psycopg
from deltalake import DeltaTable
from psycopg.rows import dict_row

from stockcdc.config import Settings
from stockcdc.contracts import Contract


def lake_rows(settings: Settings, layer: str, name: str, columns: list[str] | None = None) -> list[dict]:
    return DeltaTable(settings.table(layer, name)).to_pyarrow_table(columns=columns, engine="datafusion").to_pylist()


def _plain(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc)
    if isinstance(value, Decimal):
        return value.normalize()
    return value


def compare(expected: dict[tuple, dict], actual: dict[tuple, dict]) -> dict:
    missing = expected.keys() - actual.keys()
    unexpected = actual.keys() - expected.keys()
    different = [k for k in expected.keys() & actual.keys()
                 if any(_plain(v) != _plain(actual[k].get(c)) for c, v in expected[k].items())]
    return {"rows": len(expected), "missing": len(missing), "unexpected": len(unexpected),
            "different": len(different), "examples": [list(map(str, k)) for k in sorted(
                [*missing, *unexpected, *different], key=str)[:3]]}


def wrong(result: dict) -> int:
    return result["missing"] + result["unexpected"] + result["different"]


def postgres_rows(settings: Settings, contract: Contract) -> dict[tuple, dict]:
    with psycopg.connect(settings.pg_dsn, row_factory=dict_row) as conn:
        rows = conn.execute(f"SELECT * FROM {contract.table}").fetchall()
    return {tuple(r[k] for k in contract.key): r for r in rows}


def silver_rows(settings: Settings, contract: Contract) -> dict[tuple, dict]:
    return {tuple(r[k] for k in contract.key): r
            for r in lake_rows(settings, "silver", contract.table) if not r["_deleted"]}


def verify_silver(settings: Settings, contracts: dict[str, Contract]) -> dict[str, dict]:
    return {t: compare(postgres_rows(settings, c), silver_rows(settings, c)) for t, c in contracts.items()}


def ledger_gaps(settings: Settings) -> dict[tuple, int]:
    """Items whose stock does not equal the sum of their movements, using only the lakehouse."""
    total: dict[tuple, int] = {}
    for m in lake_rows(settings, "silver", "stock_movements", ["sku", "location_id", "quantity"]):
        key = (m["sku"], m["location_id"])
        total[key] = total.get(key, 0) + m["quantity"]
    return {(s["sku"], s["location_id"]): s["on_hand"] - total.get((s["sku"], s["location_id"]), 0)
            for s in lake_rows(settings, "silver", "stock_levels") if not s["_deleted"]
            and s["on_hand"] != total.get((s["sku"], s["location_id"]), 0)}


def next_offsets(settings: Settings) -> dict[str, int]:
    """How far silver and gold have read, per "topic/partition"."""
    done: dict[str, int] = {}
    for row in lake_rows(settings, "ops", "batches", ["next_offsets"]):
        for partition, offset in row["next_offsets"] or []:
            done[partition] = max(offset, done.get(partition, 0))
    return done
