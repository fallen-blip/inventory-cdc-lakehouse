"""The rules that keep silver correct when events repeat, arrive late or arrive broken."""

import random

import pytest

T0 = "2026-01-05T00:00:00Z"


def stock(on_hand, sku="A", loc="L1", reserved=0, **extra):
    return {"sku": sku, "location_id": loc, "on_hand": on_hand, "reserved": reserved, "updated_at": T0, **extra}


def order(oid, status="placed", quantity=2, placed_at=T0):
    return {"order_id": oid, "sku": "A", "location_id": "L1", "quantity": quantity, "status": status,
            "channel": "online", "placed_at": placed_at, "updated_at": placed_at}


def on_hand(lake):
    return {r["sku"]: r["on_hand"] for r in lake.rows("silver", "stock_levels", "not _deleted")}


def test_late_copy_of_an_old_event_changes_nothing(lake):
    old = lake.event("stock_levels", "u", stock(10), lsn=100)
    lake.run([old, lake.event("stock_levels", "u", stock(7), lsn=200)])
    lake.run([old])
    assert on_hand(lake) == {"A": 7}


def test_order_inside_a_batch_comes_from_the_log_not_from_arrival(lake):
    lake.run([lake.event("stock_levels", "u", stock(7), lsn=200),
              lake.event("stock_levels", "u", stock(10), lsn=100)])
    assert on_hand(lake) == {"A": 7}


def test_deleted_row_does_not_come_back(lake):
    create = lake.event("orders", "c", order(1), lsn=10)
    lake.run([create])
    lake.run([lake.event("orders", "d", {"order_id": 1}, lsn=20)])
    lake.run([create])
    rows = lake.rows("silver", "orders")
    assert [r["_deleted"] for r in rows] == [True]
    assert rows[0]["quantity"] == 2, "the tombstone keeps the last known values"


def test_delete_that_arrives_before_its_insert(lake):
    lake.run([lake.event("orders", "d", {"order_id": 1}, lsn=20)])
    lake.run([lake.event("orders", "c", order(1), lsn=10)])
    assert lake.rows("silver", "orders", "not _deleted") == []


def test_bad_events_are_kept_with_a_reason_and_good_ones_still_land(lake):
    bad = [
        lake.raw("stock_levels", "not json at all"),
        lake.event("stock_levels", "u", {**stock(5), "on_hand": "twelve"}, lsn=300),
        lake.event("stock_levels", "u", {**stock(5), "reserved": None}, lsn=301),
    ]
    events = [lake.event("stock_levels", "c", stock(9), lsn=50), *bad]
    lake.run(events)
    lake.run(events)
    reasons = sorted(r["reason"] for r in lake.rows("ops", "quarantine"))
    assert reasons == ["bad type in on_hand", "missing reserved", "not a change event"]
    assert on_hand(lake) == {"A": 9}


def test_bad_events_in_every_table_at_once_do_not_block_each_other(lake):
    """The tables are merged side by side and share one quarantine table."""
    lake.run([lake.raw(table, "broken") for table in lake.contracts])
    lake.run([lake.raw(table, "broken again") for table in lake.contracts])
    assert len(lake.rows("ops", "quarantine")) == 2 * len(lake.contracts)


def test_new_source_column_is_added_as_text_and_logged(lake):
    lake.run([lake.event("stock_levels", "c", stock(1), lsn=1)])
    lake.run([lake.event("stock_levels", "c", stock(2, sku="B", bin_code="0042"), lsn=2)])
    lake.run([lake.event("stock_levels", "u", stock(3), lsn=3)])
    rows = {r["sku"]: r for r in lake.rows("silver", "stock_levels")}
    assert rows["B"]["bin_code"] == "0042", "a guessed number type would have lost the zeros"
    assert rows["A"]["bin_code"] is None and rows["A"]["on_hand"] == 3
    assert [(c["table_name"], c["column_name"]) for c in lake.rows("ops", "schema_changes")] == [
        ("stock_levels", "bin_code")]


class Crash(Exception):
    pass


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_random_history_survives_shuffles_repeats_and_crashes(lake, seed):
    """Build a random history, deliver it badly, crash in the middle of batches, compare with the truth."""
    rng = random.Random(seed)
    truth, events = {}, []
    for lsn in range(1, 401):
        oid = rng.randint(1, 40)
        if oid not in truth:
            truth[oid] = order(oid, quantity=rng.randint(1, 9))
            events.append(lake.event("orders", "c", truth[oid], lsn))
        elif rng.random() < 0.15:
            del truth[oid]
            events.append(lake.event("orders", "d", {"order_id": oid}, lsn))
        else:
            truth[oid] = {**truth[oid], "status": rng.choice(["placed", "shipped", "cancelled"])}
            events.append(lake.event("orders", "u", truth[oid], lsn))

    delivery = events + rng.sample(events, 80)
    rng.shuffle(delivery)
    points = ["quarantine:orders", "silver:orders", "gold:demand", "gold:position"]
    # Gold needs a clock, so one stock row goes first.
    lake.run([lake.event("stock_levels", "c", stock(100), lsn=1)])
    for i in range(0, len(delivery), 120):
        batch = delivery[i:i + 120]
        lake.batch_id += 1
        crash_at = rng.choice(points)

        def fail(point, crash_at=crash_at):
            if point == crash_at:
                raise Crash(point)

        with pytest.raises(Crash):
            lake.run(batch, batch_id=lake.batch_id, failpoint=fail)
        lake.run(batch, batch_id=lake.batch_id)

    got = {r["order_id"]: (r["status"], r["quantity"]) for r in lake.rows("silver", "orders", "not _deleted")}
    assert got == {k: (v["status"], v["quantity"]) for k, v in truth.items()}
    sold = sum(v["quantity"] for v in truth.values() if v["status"] != "cancelled")
    assert sum(r["units"] for r in lake.rows("gold", "demand_hourly")) == sold


def test_first_snapshot_and_live_changes_agree(lake):
    lake.run([lake.event("stock_levels", "r", stock(10), lsn=500, snapshot="true"),
              lake.event("stock_levels", "u", stock(4), lsn=510)])
    assert on_hand(lake) == {"A": 4}
