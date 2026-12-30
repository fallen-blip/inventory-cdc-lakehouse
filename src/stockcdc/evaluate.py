"""Score a finished run against the simulator's answer key."""

from collections import Counter, defaultdict
from datetime import timedelta
from statistics import median

import psycopg

from stockcdc.config import Settings
from stockcdc.simulator import START
from stockcdc.verify import lake_rows

# Two lost sales of one item within this time belong to the same stockout.
EPISODE_GAP = timedelta(hours=12)


def stockouts(settings: Settings, warmup_hours: float = 24) -> dict[tuple, list]:
    """When each item really ran out: the first lost sale of every spell of lost sales."""
    with psycopg.connect(settings.pg_dsn) as conn:
        rows = conn.execute("SELECT sku, location_id, event_ts FROM truth.lost_sales ORDER BY event_ts").fetchall()
    last, found = {}, defaultdict(list)
    for sku, location, ts in rows:
        key = (sku, location)
        if key not in last or ts - last[key] > EPISODE_GAP:
            found[key].append(ts)
        last[key] = ts
    first_day = START + timedelta(hours=warmup_hours)  # no demand history yet, so nothing can be predicted
    return {k: [t for t in v if t >= first_day] for k, v in found.items() if any(t >= first_day for t in v)}


def nightly_warnings(settings: Settings) -> list[tuple]:
    """The same rule run once a day at midnight. A warning lasts until a night without one."""
    with psycopg.connect(settings.pg_dsn) as conn:
        rows = conn.execute("SELECT sku, location_id, run_ts FROM truth.nightly_flags ORDER BY run_ts").fetchall()
    nights = defaultdict(list)
    for sku, location, ts in rows:
        nights[(sku, location)].append(ts)
    out = []
    for key, times in nights.items():
        start = previous = times[0]
        for ts in times[1:]:
            if ts - previous > timedelta(hours=25):
                out.append((key, start, previous + timedelta(hours=24)))
                start = ts
            previous = ts
        out.append((key, start, previous + timedelta(hours=24)))
    return out


def score_warnings(warnings: list[tuple], truth: dict[tuple, list], end) -> dict:
    """A stockout is caught if a warning was open before the first lost sale."""
    by_item = defaultdict(list)
    for key, opened, closed in warnings:
        by_item[key].append((opened, closed or end))
    notice = []
    total = sum(len(v) for v in truth.values())
    for key, times in truth.items():
        for ts in times:
            open_then = [o for o, c in by_item[key] if o <= ts <= c]
            if open_then:
                notice.append((ts - min(open_then)).total_seconds() / 3600)
    first_day = START + timedelta(hours=24)
    judged = [(k, o, c or end) for k, o, c in warnings if (c or end) > first_day]
    useful = sum(1 for k, o, c in judged if any(o <= t <= c for t in truth.get(k, [])))
    return {"stockouts": total, "caught": len(notice), "warnings": len(judged), "useful": useful,
            "median_notice_hours": round(median(notice), 1) if notice else None}


def score_alerts(settings: Settings) -> dict:
    truth = stockouts(settings)
    alerts = [((a["sku"], a["location_id"]), a["opened_at"], a["closed_at"])
              for a in lake_rows(settings, "gold", "stockout_alerts")]
    end = max(r["as_of"] for r in lake_rows(settings, "gold", "stock_position", ["as_of"]))
    return {"streaming": score_warnings(alerts, truth, end),
            "nightly": score_warnings(nightly_warnings(settings), truth, end)}


def percentile(counts: Counter, share: float) -> float:
    goal, seen = share * sum(counts.values()), 0
    for value in sorted(counts):
        seen += counts[value]
        if seen >= goal:
            return value / 10
    return float("nan")


def freshness(settings: Settings) -> dict:
    """Seconds from a commit in Postgres to the matching commit in gold, over every live event."""
    counts: Counter = Counter()
    seconds = []
    for row in lake_rows(settings, "ops", "batches"):
        for delay, n in row["delays"] or []:
            counts[delay] += n
        seconds.append(row["silver_seconds"] + row["gold_seconds"])
    return {"events": sum(counts.values()), "p50_s": percentile(counts, .5), "p95_s": percentile(counts, .95),
            "max_s": percentile(counts, 1.0), "batches": len(seconds), "median_batch_s": round(median(seconds), 1)}


def late_orders(settings: Settings, watermark_hours: float = 2) -> dict:
    """How much demand an event-time watermark would have thrown away."""
    kept = dropped = 0
    for o in lake_rows(settings, "silver", "orders", ["location_id", "quantity", "placed_at", "updated_at",
                                                      "channel", "status", "_deleted"]):
        if o["location_id"] == "POPUP":
            late = o["updated_at"] - o["placed_at"] > timedelta(hours=watermark_hours)
        else:
            late = False
        dropped, kept = dropped + late * o["quantity"], kept + (not late) * o["quantity"]
    return {"watermark_hours": watermark_hours, "units": kept + dropped, "units_dropped": dropped}


def demand_is_right(settings: Settings) -> dict:
    """Hourly demand in gold against the same sum done directly in Postgres."""
    with psycopg.connect(settings.pg_dsn) as conn:
        rows = conn.execute("""
            SELECT sku, location_id, date_trunc('hour', placed_at AT TIME ZONE 'UTC') AS hour, sum(quantity)
            FROM orders WHERE status <> 'cancelled' GROUP BY 1, 2, 3""").fetchall()
    expected = {(s, loc, h): int(q) for s, loc, h, q in rows}
    actual = {(d["sku"], d["location_id"], d["hour"].replace(tzinfo=None)): d["units"]
              for d in lake_rows(settings, "gold", "demand_hourly") if d["units"]}
    return {"hours": len(expected), "wrong": sum(1 for k in expected.keys() | actual.keys()
                                                  if expected.get(k) != actual.get(k))}
