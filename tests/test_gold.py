"""Demand, stock position and alerts."""

from datetime import datetime

T0 = "2026-01-05T00:00:00Z"


def product(lead=48):
    return {"sku": "A", "name": "Lamp", "category": "lighting", "unit_price": "9.90", "lead_time_hours": lead,
            "updated_at": T0}


def stock(on_hand, at, reserved=0):
    return {"sku": "A", "location_id": "L1", "on_hand": on_hand, "reserved": reserved, "updated_at": at}


def order(oid, quantity, placed_at, status="shipped"):
    return {"order_id": oid, "sku": "A", "location_id": "L1", "quantity": quantity, "status": status,
            "channel": "store", "placed_at": placed_at, "updated_at": placed_at}


def po(eta, status="open"):
    return {"po_id": 1, "sku": "A", "location_id": "L1", "quantity": 100, "status": status, "ordered_at": T0,
            "eta": eta, "updated_at": T0}


def units(lake):
    return {r["hour"]: r["units"] for r in lake.rows("gold", "demand_hourly")}


def test_late_and_cancelled_orders_correct_old_hours(lake):
    lake.run([lake.event("stock_levels", "c", stock(50, "2026-01-05T12:00:00Z"), 1),
              lake.event("orders", "c", order(1, 3, "2026-01-05T02:10:00Z"), 2)])
    # Ten hours later the pop-up store uploads a sale from the same hour, and order 1 is cancelled.
    late = [lake.event("orders", "c", order(2, 5, "2026-01-05T02:40:00Z"), 3),
            lake.event("orders", "u", order(1, 3, "2026-01-05T02:10:00Z", "cancelled"), 4)]
    lake.run(late)
    assert units(lake) == {datetime(2026, 1, 5, 2): 5}
    lake.run(late)
    assert units(lake) == {datetime(2026, 1, 5, 2): 5}


def test_alert_opens_once_and_closes_after_the_delivery(lake):
    lake.run([
        lake.event("products", "c", product(), 1),
        lake.event("orders", "c", order(1, 48, "2026-01-05T11:00:00Z"), 2),  # 2 units an hour
        lake.event("purchase_orders", "c", po("2026-01-06T12:00:00Z"), 3),   # lands in 24 hours, so 48 units
        lake.event("stock_levels", "c", stock(100, "2026-01-05T12:00:00Z"), 4)])
    assert lake.rows("gold", "stock_position")[0]["status"] == "ok"
    assert lake.rows("gold", "stockout_alerts") == []

    # Two more hours of wait than the stock covers is within the noise of 104 expected units.
    lake.run([lake.event("purchase_orders", "u", po("2026-01-07T16:00:00Z"), 5)])
    assert lake.rows("gold", "stockout_alerts") == []

    # The supplier moves the delivery to 60 hours away. 100 units last 50 hours.
    delay = [lake.event("purchase_orders", "u", po("2026-01-08T00:00:00Z"), 6)]
    lake.run(delay, batch_id=50)
    lake.run(delay, batch_id=50)
    alert, = lake.rows("gold", "stockout_alerts")
    assert (alert["alert_id"], alert["closed_at"]) == ("A:L1:50", None)
    assert (alert["hours_of_cover"], alert["hours_to_delivery"]) == (50, 60)

    lake.run([lake.event("purchase_orders", "u", po("2026-01-08T00:00:00Z", "received"), 7),
              lake.event("stock_levels", "u", stock(200, "2026-01-05T13:00:00Z"), 8)], batch_id=51)
    alert, = lake.rows("gold", "stockout_alerts")
    assert alert["closed_at"] == datetime(2026, 1, 5, 13)


def test_reserved_units_are_not_available(lake):
    lake.run([lake.event("products", "c", product(), 1),
              lake.event("stock_levels", "c", stock(5, "2026-01-05T12:00:00Z", reserved=5), 2)])
    row, = lake.rows("gold", "stock_position")
    assert (row["available"], row["status"]) == (0, "out")
