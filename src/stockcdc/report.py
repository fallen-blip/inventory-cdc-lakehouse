"""results/metrics.json -> results/summary.md"""

import json

from stockcdc.config import Settings
from stockcdc.verify import wrong


def write_report(settings: Settings) -> None:
    m = json.loads((settings.results / "metrics.json").read_text())
    s, f, fresh = m["setup"], m["faults"], m["freshness"]
    lines = [
        "# Results of the last chaos run", "",
        f"{s['business_hours']:g} business hours, {s['items']} items (product and location), "
        f"{s['orders']:,} orders, {s['kafka_events']:,} Kafka events.", "",
        "## What was broken on purpose", "",
        f"- Pipeline process died {len(f['pipeline_deaths'])} times: {', '.join(f['pipeline_deaths']) or 'none'}",
        f"- Services killed without a clean stop: "
        f"{', '.join(f'{k} {v}x' for k, v in f['service_kills'].items()) or 'none'}",
        f"- Old events sent again, 1 to 90 seconds late: {f['injected'].get('repeats', 0):,}",
        f"- Broken messages sent: {f['injected'].get('poison', 0)}", "",
        "## Is the copy right?", "",
        "Every row and every value, compared with Postgres after the run.", "",
        "| Table | Rows in Postgres | Wrong rows, this pipeline | Wrong rows, simple consumer |",
        "|---|---:|---:|---:|",
    ]
    for table, r in m["silver"].items():
        lines.append(f"| {table} | {r['rows']:,} | {wrong(r)} | {wrong(m['naive']['tables'][table]):,} |")
    n, d, led, q, late = m["naive"], m["gold_demand"], m["ledger"], m["quarantine"], m["late_orders"]
    lines += [
        "", f"The simple consumer applies events as they arrive. Its appended ledger is wrong for "
        f"{n['ledger_items_wrong']} of {n['ledger_items']} items.", "",
        f"- **Hourly demand in gold**: {d['hours']:,} item hours checked against Postgres, {d['wrong']} wrong.",
        f"- **Late orders**: {late['units_dropped']:,} of {late['units']:,} units came from orders more than "
        f"{late['watermark_hours']:g} hours late. A watermark of that length would have dropped them.",
        f"- **Ledger check**: {led['found']} of {led['items_edited_by_hand']} items edited by hand in SQL found, "
        f"{led['false_alarms']} false alarms.",
        f"- **Quarantine**: {q['events']} events, by reason: "
        + ", ".join(f"{k} ({v})" for k, v in sorted(q["reasons"].items())) + ".",
        f"- **New column during the run**: {', '.join('.'.join(c) for c in m['schema_changes']) or 'none'}.", "",
        "## How fast is it?", "",
        f"- Commit in Postgres to commit in gold: median {fresh['p50_s']:.1f} s, 95th percentile "
        f"{fresh['p95_s']:.1f} s, worst {fresh['max_s']:.0f} s (outages included), over {fresh['events']:,} events.",
        f"- {fresh['batches']} batches, median {fresh['median_batch_s']} s each.",
    ]
    if r := m.get("rebuild"):
        lines.append(f"- Full rebuild from Kafka: {r['events']:,} events in {r['processing_seconds']:.0f} s of "
                     f"processing ({r['events_per_second']:,} a second), {r['wrong_rows']} wrong rows.")
    lines += ["", "## Do the stockout alerts help?", "",
              "| | Stockouts | Warned before the first lost sale | Median notice | Warnings | Followed by a stockout |",
              "|---|---:|---:|---:|---:|---:|"]
    for label, key in (("Streaming alerts", "streaming"), ("Same rule, once a night", "nightly")):
        a = m["alerts"][key]
        share = f"{100 * a['caught'] / a['stockouts']:.0f}%" if a["stockouts"] else "n/a"
        good = f"{100 * a['useful'] / a['warnings']:.0f}%" if a["warnings"] else "n/a"
        notice = f"{a['median_notice_hours']} h" if a["median_notice_hours"] is not None else "n/a"
        lines.append(f"| {label} | {a['stockouts']} | {a['caught']} ({share}) | {notice} | {a['warnings']} "
                     f"| {a['useful']} ({good}) |")
    (settings.results / "summary.md").write_text("\n".join(lines) + "\n")
