# Live stock from Postgres to a lakehouse, correct after crashes

A shop's app keeps its stock in Postgres. Planners need the same numbers in the lakehouse, seconds
later and exactly right, because a wrong stock number means selling something that is not there or
buying something that is.

Copying changes through Kafka is the easy part. The hard part is that everything on the way delivers
"at least once": processes die and repeat work, old events turn up after newer ones, a store uploads
yesterday's sales today, someone adds a column. This project builds that pipeline with Debezium,
Kafka, Spark Structured Streaming and Delta Lake, then kills its parts in the middle of a run and
compares every row with Postgres.

**In the last full run the pipeline was killed five times, Kafka once and Debezium twice, while old messages
were sent again and broken ones mixed in. After 221,729 events, all 103,278 rows in the five tables matched
Postgres.**

## What it shows

- **Change data capture**: Debezium reads the Postgres write-ahead log, so inserts, updates and
  deletes all arrive, and the shop's tables need no extra columns or triggers.
- **Correct under at-least-once delivery**: events are ordered by their position in the log, not by
  arrival. Repeats and late copies change nothing, and deleted rows stay deleted.
- **Crash safety at the worst moments**: tests and the main experiment kill the process between two
  tables, between silver and gold, and inside gold.
- **Late data that still counts**: gold is recomputed for the hours a batch touched, so a sale uploaded
  six hours late or an order cancelled later corrects the old hour.
- **Contracts and quarantine**: broken messages are kept with a reason and never block the good ones. A new
  column in the source is added as text and logged for a person to decide on.
- **A check the source cannot give you**: stock must equal the sum of its movements. The lakehouse finds
  items that someone edited by hand in SQL.
- **A use for the speed**: stockout alerts, scored against what really ran out and against the same rule
  run once a night.

## How it works

```mermaid
flowchart LR
    S[Shop simulator<br/>orders, shipments, deliveries] --> P[(Postgres<br/>5 tables)]
    P -->|write-ahead log| D[Debezium]
    D -->|one topic per table,<br/>keyed by primary key| K[[Kafka]]
    X[Fault injector<br/>repeats, broken messages] -.-> K
    K -->|query 1| B[(bronze.events<br/>as it arrived)]
    B -->|query 2| V[(silver<br/>current rows + tombstones)]
    V --> G[(gold<br/>hourly demand,<br/>stock position, alerts)]
    B --> Q[(ops<br/>quarantine, batches,<br/>schema changes)]
    G --> L[Dashboard]
```

| Layer | Tables | Rule |
|---|---|---|
| bronze | `events` | Append only. Nothing parsed, nothing rejected, so everything after it can be rebuilt. |
| silver | `products`, `stock_levels`, `stock_movements`, `orders`, `purchase_orders` | One row per key, typed by [`configs/tables.yaml`](configs/tables.yaml). `_lsn` holds the log position of the last change applied. |
| gold | `demand_hourly`, `stock_position`, `stockout_alerts` | Recomputed from silver for the keys a batch touched. |
| ops | `quarantine`, `batches`, `schema_changes` | Rejected events with a reason, timings and offsets per batch, new columns. |

### The four rules that keep it right

1. **Order by log position (LSN).** A row is overwritten only by a change with a higher LSN. Postgres locks
   a row until its transaction commits, so for one row a higher LSN is always a later change.
2. **Leave a tombstone on delete.** Really removing the row would let a late copy of an old update bring it
   back, because there would be nothing left to compare its LSN with.
3. **Take the touched keys from the events, not from what the merge changed.** If the process dies after
   silver and before gold, the repeated batch changes nothing in silver. Gold still has to be rebuilt for
   those keys, and only the events say which ones they are.
4. **Recompute, never add.** Gold sums the orders of an hour again instead of adding to a running total. A
   repeated batch gives the same answer, and late or cancelled orders fix the hour they belong to.

Together these give an exactly-once result on top of at-least-once delivery. No step needs a transaction
across several tables.

## Results

From the last full run ([`results/summary.md`](results/summary.md), raw numbers in
[`results/metrics.json`](results/metrics.json)). Everything ran on one machine with 4 cores.

| | This pipeline | A simple consumer* |
|---|---:|---:|
| Wrong rows in the five tables, of 103,278 | 0 | 326 |
| Items whose stock ledger adds up wrong, of 480 | 0 | 408 |
| Wrong hours of demand in gold, of 32,776 | 0 | |

\* The same messages, applied in the order they arrive: overwrite the row, remove it on delete, append every
ledger line.

- **Faults**: the pipeline process died 5 times (3 of them at chosen steps inside a batch), Kafka was killed once and
  Kafka Connect twice, 4,093 old messages were sent again up to 90 seconds late, and 120 broken ones were mixed in.
  All 120 ended in quarantine and nothing else did.
- **Delay**: from the commit in Postgres to the commit in gold, median 24 s and 95th percentile 57 s, outages included.
- **Rebuild**: throwing the lake away and reading Kafka from the start gives the same tables, at about 6,400 events a
  second of processing time.
- **Late data**: 18% of all units came from orders that reached the database more than two hours after the sale. A
  two hour watermark would have dropped them.
- **Ledger check**: 8 of 8 items edited by hand in SQL were found, with no false alarm.
- **Alerts**: 81% of the 366 real stockouts had an open alert before the first lost sale, with a median notice of 17
  hours. The same rule run once a night caught 60%. In both cases a bit under half of the warnings were followed by a
  stockout, so the speed finds more stockouts but does not make a single warning more certain.

## What went wrong while building it

- **The first run with faults kept restarting.** The five silver tables are merged side by side, and all of
  them write to one quarantine table. When broken messages reached two tables in the same batch, Delta
  rejected one of the two merges as a conflict and the batch failed. The data was still right at the end,
  because each restart got one table further, but the pipeline lost minutes. The table is now partitioned by
  topic and each merge names its topic, so Delta can see they never overlap. There is a test for it.
- **The first alert rule cried wolf.** It compared stock with the last 24 hours of demand. For an item that
  sells a few units a day that number is mostly noise, and only about one warning in five was followed by a
  stockout. The rule now mixes one day with three and allows for the normal variation of a count. It was
  tuned on one random seed of the simulator, and the results above come from another.

## Run it

You need Docker, Python 3.10 to 3.13 and Java 17 or 21.

```bash
pip install -e ".[dev,app]"
docker compose up -d --build                 # Postgres, Kafka, Kafka Connect with Debezium

# The whole experiment: simulate, break, compare. Exit code 1 if any row differs.
stockcdc chaos --hours 48 --pace 8 --skus 40  # about 10 minutes
stockcdc chaos                                # the full 10 days, about 30 minutes

docker compose down -v                        # start clean before the next run
```

Or run the parts yourself, in separate terminals:

```bash
stockcdc connect                              # register Debezium
stockcdc pipeline                             # Kafka -> bronze -> silver -> gold
stockcdc shop --hours 48                      # the shop starts selling
streamlit run app/dashboard.py                # live stock, alerts and delay
```

## Tests

- `tests/test_silver.py`: repeats, late copies, deletes in any order, broken messages, new columns, and random
  histories that are shuffled, repeated and crashed at a random step in every batch, then compared with the truth.
- `tests/test_gold.py`: late and cancelled orders, alerts that open once and close after the delivery.
- `tests/test_scoring.py`: the code that judges the run, since a wrong judge would pass anything.
- CI also starts the real stack in Docker, runs two business days with faults and fails if one row differs.

## Limits

- The shop is simulated. The volumes are small (about 150 events a second), and the delay comes mostly from
  many small Spark jobs sharing 4 cores with Kafka, Postgres and the simulator.
- Shop time runs 600 times faster than real time in the full run, so half a minute of delay costs the alerts
  about five shop hours. At real speed they would have more notice, not less.
- Kafka and Postgres run as single nodes. Losing a disk is not tested, only losing a process.
- Kafka is the ordering point per key. If a row's primary key changes, Debezium sends a delete and an insert, which
  works, but a gold hour is only corrected if the order's own time did not change.
- Silver tables are not partitioned, which is fine here. At a larger size `orders` and `stock_movements` would need
  clustering by key so a merge does not read the whole table.

## Layout

```
configs/tables.yaml     table contracts: keys, columns, types
sql/schema.sql          the shop's database, plus the simulator's answer key
docker/connect          Kafka Connect image with Debezium
src/stockcdc/           bronze, silver, gold, pipeline; simulator, faults, verify, evaluate, chaos
app/dashboard.py        Streamlit view of gold
tests/                  pytest
```
