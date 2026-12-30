"""What a simpler consumer would have ended up with, from the same bronze events.

It does what many first versions do: apply events in the order they arrive, overwrite the row,
remove it on delete, and append every ledger line.
"""

import json
from collections import defaultdict

from stockcdc.config import Settings
from stockcdc.contracts import Contract
from stockcdc.verify import compare, lake_rows, postgres_rows


def arrival_order(settings: Settings) -> list[dict]:
    rows = lake_rows(settings, "bronze", "events", ["topic", "partition", "offset", "value"])
    return sorted(rows, key=lambda r: (r["topic"], r["partition"], r["offset"]))


def naive_state(settings: Settings, contracts: dict[str, Contract]) -> tuple[dict, dict]:
    state: dict[str, dict] = {t: {} for t in contracts}
    ledger: dict[tuple, int] = defaultdict(int)
    by_topic = {settings.topic(t): c for t, c in contracts.items()}
    for event in arrival_order(settings):
        contract = by_topic[event["topic"]]
        try:
            body = json.loads(event["value"])
            row = body["before"] if body["op"] == "d" else body["after"]
            key = tuple(row[k] for k in contract.key)
            int(row.get("on_hand") or 0)  # give it the benefit of the doubt on messages that would crash it
        except (ValueError, KeyError, TypeError):
            continue
        if body["op"] == "d":
            state[contract.table].pop(key, None)
        else:
            state[contract.table][key] = row
        if contract.table == "stock_movements":
            ledger[(row["sku"], row["location_id"])] += row["quantity"]
    return state, ledger


def _same_types(expected: dict[tuple, dict], actual: dict[tuple, dict]) -> dict[tuple, dict]:
    """Read the JSON text back with the types Postgres uses, so only real differences count."""
    from datetime import datetime
    from decimal import Decimal

    types = {c: type(v) for row in expected.values() for c, v in row.items() if v is not None}

    def cast(column, value):
        kind = types.get(column)
        if value is None or kind is None:
            return value
        if kind is datetime:
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        return Decimal(value) if kind is Decimal else value

    return {k: {c: cast(c, v) for c, v in row.items()} for k, row in actual.items()}


def score_naive(settings: Settings, contracts: dict[str, Contract]) -> dict:
    state, ledger = naive_state(settings, contracts)
    tables = {}
    for name, contract in contracts.items():
        expected = postgres_rows(settings, contract)
        tables[name] = compare(expected, _same_types(expected, state[name]))
    truth: dict[tuple, int] = defaultdict(int)
    for row in postgres_rows(settings, contracts["stock_movements"]).values():
        truth[(row["sku"], row["location_id"])] += row["quantity"]
    return {"tables": tables, "ledger_items": len(truth),
            "ledger_items_wrong": sum(1 for k, v in truth.items() if ledger.get(k, 0) != v)}
