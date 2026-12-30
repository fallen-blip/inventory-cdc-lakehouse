"""A small shop that runs in fast-forward and writes to Postgres like a real one would.

Each order, shipment, cancellation and delivery is its own transaction. One location is a pop-up
store that is offline most of the time and uploads its sales every few hours, so its orders reach
the database late. Demand spikes and supplier delays make some items run out. Nobody in the
simulation reacts to alerts, so the alerts can be scored against what really happened.
"""

import heapq
import itertools
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import numpy as np
import psycopg

START = datetime(2026, 1, 5, tzinfo=timezone.utc)
LOCATIONS = ["LOC-1", "LOC-2", "LOC-3", "POPUP"]
CATEGORIES = {"lighting": "Lamp", "switches": "Switch", "cables": "Cable", "sockets": "Socket",
              "sensors": "Sensor"}
TICK = timedelta(minutes=10)
UPLOAD_EVERY_HOURS = 6
# Share of a day's demand by hour of day, scaled to average 1.
HOUR_SHAPE = np.array([.2, .1, .1, .1, .1, .2, .5, .9, 1.3, 1.6, 1.7, 1.6,
                       1.4, 1.3, 1.3, 1.4, 1.6, 1.8, 1.9, 1.8, 1.4, .9, .5, .3])
HOUR_SHAPE = HOUR_SHAPE / HOUR_SHAPE.mean()

# The same rule as gold.position, run in Postgres once a day, to compare a nightly job with the stream.
NIGHTLY_CHECK = """
INSERT INTO truth.nightly_flags
SELECT %(now)s, sku, location_id, available / nullif(per_hour, 0), wait FROM (
  SELECT s.sku, s.location_id, s.on_hand - s.reserved AS available,
         (coalesce(d.day, 0) / 24.0 + coalesce(d.three_days, 0) / %(history)s) / 2 AS per_hour,
         coalesce(greatest(extract(epoch FROM p.eta - %(now)s) / 3600, 0), pr.lead_time_hours) AS wait
  FROM stock_levels s JOIN products pr USING (sku)
  LEFT JOIN (SELECT sku, location_id, sum(quantity) AS three_days,
                    sum(quantity) FILTER (WHERE placed_at > %(now)s - interval '24 hours') AS day
             FROM orders WHERE status <> 'cancelled' AND placed_at > %(now)s - interval '72 hours'
             GROUP BY 1, 2) d USING (sku, location_id)
  LEFT JOIN (SELECT sku, location_id, min(eta) AS eta FROM purchase_orders
             WHERE status = 'open' GROUP BY 1, 2) p USING (sku, location_id)
) q WHERE available <= 0 OR available < per_hour * wait - sqrt(per_hour * wait)
"""


@dataclass
class Item:
    sku: str
    location: str
    rate: float  # units per hour on a normal day
    lead: int
    on_hand: int
    reserved: int = 0
    on_order: int = 0
    spike_until: datetime = START

    @property
    def available(self) -> int:
        return self.on_hand - self.reserved


@dataclass
class Shop:
    dsn: str
    skus: int = 120
    seed: int = 7
    new_column_at_hour: float | None = None
    manual_edits: int = 0
    now: datetime = START
    orders_written: int = 0
    _ids: itertools.count = field(default_factory=lambda: itertools.count(1))
    _seq: itertools.count = field(default_factory=itertools.count)

    def __post_init__(self) -> None:
        self.rng = np.random.default_rng(self.seed)
        self.conn = psycopg.connect(self.dsn, autocommit=True)
        self.conn.execute("SET synchronous_commit = off")
        self.events: list[tuple[datetime, int, Callable, tuple]] = []
        self.popup_queue: list[tuple] = []
        self.items: list[Item] = []
        self.promo = False

    # -- helpers ---------------------------------------------------------------------------

    def at(self, when: datetime, action: Callable, *args) -> None:
        heapq.heappush(self.events, (when, next(self._seq), action, args))

    def hours(self, low: float, high: float) -> timedelta:
        return timedelta(hours=float(self.rng.uniform(low, high)))

    def save_stock(self, item: Item) -> None:
        self.conn.execute(
            "UPDATE stock_levels SET on_hand = %s, reserved = %s, updated_at = %s "
            "WHERE sku = %s AND location_id = %s",
            (item.on_hand, item.reserved, self.now, item.sku, item.location))

    def move(self, item: Item, kind: str, quantity: int, reference: str, event_ts: datetime) -> None:
        self.conn.execute(
            "INSERT INTO stock_movements VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (next(self._ids), item.sku, item.location, kind, quantity, reference, event_ts, self.now))

    # -- opening day -----------------------------------------------------------------------

    def open(self) -> None:
        rng = self.rng
        with self.conn.transaction(), self.conn.cursor() as cur:
            for n in range(self.skus):
                sku, lead = f"SKU-{n:04d}", int(rng.integers(24, 73))
                category = list(CATEGORIES)[n % len(CATEGORIES)]
                cur.execute("INSERT INTO products VALUES (%s, %s, %s, %s, %s, %s)",
                            (sku, f"{CATEGORIES[category]} {n:04d}", category,
                             round(float(rng.uniform(3, 180)), 2), lead, self.now))
                for location in LOCATIONS:
                    rate = float(np.clip(rng.lognormal(-0.7, 0.7), 0.1, 4))
                    item = Item(sku, location, rate, lead, on_hand=int(rate * lead * rng.uniform(1.2, 2.6)) + 3)
                    self.items.append(item)
                    cur.execute("INSERT INTO stock_levels VALUES (%s, %s, %s, 0, %s)",
                                (sku, location, item.on_hand, self.now))
                    self.move(item, "opening", item.on_hand, "opening stock", self.now)

    # -- the shop's daily life -------------------------------------------------------------

    def sell(self, item: Item, quantity: int, when: datetime) -> None:
        if item.available < quantity:
            self.conn.execute("INSERT INTO truth.lost_sales VALUES (%s, %s, %s, %s)",
                              (when, item.sku, item.location, quantity))
            return
        order_id = next(self._ids)
        if item.location == "POPUP":
            item.on_hand -= quantity
            self.popup_queue.append((order_id, item, quantity, when))
            return
        online = self.rng.random() < 0.7
        with self.conn.transaction():
            self.insert_order(order_id, item, quantity, "placed" if online else "shipped",
                              "online" if online else "store", when)
            if online:
                item.reserved += quantity
            else:
                item.on_hand -= quantity
                self.move(item, "sale", -quantity, f"order {order_id}", when)
            self.save_stock(item)
        if online:
            action = self.cancel if self.rng.random() < 0.08 else self.ship
            self.at(self.now + self.hours(1, 7), action, order_id, item, quantity)

    def insert_order(self, order_id, item, quantity, status, channel, placed_at) -> None:
        row = (order_id, item.sku, item.location, quantity, status, channel, placed_at, self.now)
        if self.promo:
            code = f"0{self.rng.integers(100, 999)}" if self.rng.random() < 0.2 else None
            self.conn.execute("INSERT INTO orders VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)", (*row, code))
        else:
            self.conn.execute("INSERT INTO orders VALUES (%s, %s, %s, %s, %s, %s, %s, %s)", row)
        self.orders_written += 1

    def ship(self, order_id: int, item: Item, quantity: int) -> None:
        item.on_hand -= quantity
        item.reserved -= quantity
        with self.conn.transaction():
            self.conn.execute("UPDATE orders SET status = 'shipped', updated_at = %s WHERE order_id = %s",
                              (self.now, order_id))
            self.move(item, "sale", -quantity, f"order {order_id}", self.now)
            self.save_stock(item)

    def cancel(self, order_id: int, item: Item, quantity: int) -> None:
        item.reserved -= quantity
        with self.conn.transaction():
            self.conn.execute("UPDATE orders SET status = 'cancelled', updated_at = %s WHERE order_id = %s",
                              (self.now, order_id))
            self.save_stock(item)
        self.at(self.now + timedelta(hours=24), self.purge, order_id)

    def purge(self, order_id: int) -> None:
        self.conn.execute("DELETE FROM orders WHERE order_id = %s", (order_id,))

    def popup_upload(self) -> None:
        for order_id, item, quantity, when in self.popup_queue:
            with self.conn.transaction():
                self.insert_order(order_id, item, quantity, "shipped", "store", when)
                self.move(item, "sale", -quantity, f"order {order_id}", when)
                self.conn.execute(
                    "UPDATE stock_levels SET on_hand = on_hand - %s, updated_at = %s "
                    "WHERE sku = %s AND location_id = %s",
                    (quantity, self.now, item.sku, item.location))
        self.popup_queue.clear()

    def reorder(self) -> None:
        for item in self.items:
            if item.available + item.on_order < item.rate * item.lead * 1.3 + 2:
                po_id, quantity = next(self._ids), int(item.rate * item.lead * 1.8) + 5
                eta = self.now + timedelta(hours=item.lead * float(self.rng.uniform(0.9, 1.1)))
                item.on_order += quantity
                self.conn.execute(
                    "INSERT INTO purchase_orders VALUES (%s, %s, %s, %s, 'open', %s, %s, %s)",
                    (po_id, item.sku, item.location, quantity, self.now, eta, self.now))
                if self.rng.random() < 0.15:
                    notice = self.now + (eta - self.now) * float(self.rng.uniform(0.4, 0.9))
                    eta += self.hours(12, 48)
                    self.at(notice, self.delay, po_id, eta)
                self.at(eta, self.receive, po_id, item, quantity)

    def delay(self, po_id: int, eta: datetime) -> None:
        self.conn.execute("UPDATE purchase_orders SET eta = %s, updated_at = %s WHERE po_id = %s",
                          (eta, self.now, po_id))

    def receive(self, po_id: int, item: Item, quantity: int) -> None:
        item.on_hand += quantity
        item.on_order -= quantity
        with self.conn.transaction():
            self.conn.execute("UPDATE purchase_orders SET status = 'received', updated_at = %s WHERE po_id = %s",
                              (self.now, po_id))
            self.move(item, "receipt", quantity, f"po {po_id}", self.now)
            self.conn.execute("UPDATE stock_levels SET on_hand = on_hand + %s, updated_at = %s "
                              "WHERE sku = %s AND location_id = %s",
                              (quantity, self.now, item.sku, item.location))

    def manual_edit(self) -> None:
        """Someone fixes stock by hand in SQL and leaves no movement behind."""
        item = self.rng.choice([i for i in self.items if i.location != "POPUP" and i.available > 3])
        lost = int(self.rng.integers(1, 4))
        item.on_hand -= lost
        with self.conn.transaction():
            self.save_stock(item)
            self.conn.execute("INSERT INTO truth.manual_edits VALUES (%s, %s, %s, %s)",
                              (self.now, item.sku, item.location, -lost))

    def release_new_column(self) -> None:
        self.conn.execute("ALTER TABLE orders ADD COLUMN promo_code text")
        self.promo = True

    # -- the clock -------------------------------------------------------------------------

    def tick(self) -> None:
        self.now += TICK
        while self.events and self.events[0][0] <= self.now:
            _, _, action, args = heapq.heappop(self.events)
            action(*args)
        rates = np.array([i.rate * (4 if i.spike_until > self.now else 1) for i in self.items])
        expected = rates * HOUR_SHAPE[self.now.hour] * TICK.total_seconds() / 3600 / 1.5
        for index in np.repeat(np.arange(len(self.items)), self.rng.poisson(expected)):
            self.sell(self.items[index], int(self.rng.choice([1, 2, 3], p=[.65, .2, .15])),
                      self.now - TICK * float(self.rng.random()))
        if self.now.minute == 0:
            self.reorder()
            for item in self.items:
                if self.rng.random() < 0.0012:
                    item.spike_until = self.now + self.hours(24, 48)
            if self.now.hour % UPLOAD_EVERY_HOURS == 0:
                self.popup_upload()
            if self.now.hour == 0:
                age = (self.now - START).total_seconds() / 3600
                self.conn.execute(NIGHTLY_CHECK, {"now": self.now, "history": min(72.0, max(24.0, age))})

    def run(self, hours: float, minutes_per_second: float, on_tick: Callable[[float], None] = lambda _: None):
        """Run the shop. minutes_per_second is how fast shop time passes; 0 means as fast as possible."""
        self.open()
        end = START + timedelta(hours=hours)
        if self.new_column_at_hour is not None:
            self.at(START + timedelta(hours=self.new_column_at_hour), self.release_new_column)
        for n in range(self.manual_edits):
            self.at(START + timedelta(hours=hours * (n + 1) / (self.manual_edits + 1)), self.manual_edit)
        began = time.monotonic()
        while self.now < end:
            self.tick()
            elapsed = (self.now - START).total_seconds() / 60
            on_tick(elapsed / 60)
            if minutes_per_second:
                time.sleep(max(0.0, began + elapsed / minutes_per_second - time.monotonic()))
        self.popup_upload()

    def close_with_marker(self) -> datetime:
        """One last change. Debezium reads the log in order, so once this arrives, everything has."""
        self.now += timedelta(seconds=1)
        self.conn.execute("UPDATE products SET updated_at = %s WHERE sku = 'SKU-0000'", (self.now,))
        self.conn.close()
        return self.now

