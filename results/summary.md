# Results of the last chaos run

240 business hours, 480 items (product and location), 52,155 orders, 221,729 Kafka events.

## What was broken on purpose

- Pipeline process died 5 times: silver:orders@6, gold:demand@15, gold:position@25, exit -9, exit -9
- Services killed without a clean stop: connect 2x, pipeline 2x, kafka 1x
- Old events sent again, 1 to 90 seconds late: 4,093
- Broken messages sent: 120

## Is the copy right?

Every row and every value, compared with Postgres after the run.

| Table | Rows in Postgres | Wrong rows, this pipeline | Wrong rows, simple consumer |
|---|---:|---:|---:|
| products | 120 | 0 | 0 |
| stock_levels | 480 | 0 | 8 |
| stock_movements | 51,143 | 0 | 0 |
| orders | 50,164 | 0 | 318 |
| purchase_orders | 1,371 | 0 | 0 |

The simple consumer applies events as they arrive. Its appended ledger is wrong for 408 of 480 items.

- **Hourly demand in gold**: 32,776 item hours checked against Postgres, 0 wrong.
- **Late orders**: 13,965 of 78,214 units came from orders more than 2 hours late. A watermark of that length would have dropped them.
- **Ledger check**: 8 of 8 items edited by hand in SQL found, 0 false alarms.
- **Quarantine**: 120 events, by reason: bad type in on_hand (5), missing movement_id (5), missing order_id (5), missing po_id (8), missing unit_price (7), no row data (32), not a change event (58).
- **New column during the run**: orders.promo_code.

## How fast is it?

- Commit in Postgres to commit in gold: median 24.2 s, 95th percentile 56.9 s, worst 78 s (outages included), over 217,516 events.
- 92 batches, median 11.9 s each.
- Full rebuild from Kafka: 221,729 events in 35 s of processing (6,386 a second), 0 wrong rows.

## Do the stockout alerts help?

| | Stockouts | Warned before the first lost sale | Median notice | Warnings | Followed by a stockout |
|---|---:|---:|---:|---:|---:|
| Streaming alerts | 366 | 295 (81%) | 17.4 h | 552 | 254 (46%) |
| Same rule, once a night | 366 | 219 (60%) | 17.0 h | 381 | 184 (48%) |
