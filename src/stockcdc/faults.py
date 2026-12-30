"""Everything that goes wrong on purpose: bad messages, repeated messages and killed processes."""

import json
import os
import random
import signal
import subprocess
import sys
import threading
import time
from collections import Counter

from confluent_kafka import Consumer, Producer

from stockcdc.config import ROOT, Settings


class BadNeighbour(threading.Thread):
    """Reads the topics and sends some events again, seconds or minutes late, plus some broken ones."""

    def __init__(self, settings: Settings, tables: list[str], repeat_share: float = 0.02,
                 poison_every: float = 12.0, seed: int = 7):
        super().__init__(daemon=True)
        self.settings, self.tables = settings, tables
        self.repeat_share, self.poison_every = repeat_share, poison_every
        self.rng = random.Random(seed)
        self.done = threading.Event()
        self.sent = Counter()

    def run(self) -> None:
        # Quiet, because the broker is killed on purpose during the run.
        common = {"bootstrap.servers": self.settings.kafka, "log_level": 0, "reconnect.backoff.ms": 500}
        consumer = Consumer({**common, "group.id": f"neighbour-{time.time()}", "auto.offset.reset": "earliest"})
        producer = Producer(common)
        consumer.subscribe([self.settings.topic(t) for t in self.tables])
        waiting: list[tuple[float, str, int, bytes, bytes]] = []
        next_poison = time.monotonic() + self.poison_every
        while not self.done.is_set():
            for message in consumer.consume(500, timeout=0.5):
                original = not message.error() and "injected" not in dict(message.headers() or [])
                if original and self.rng.random() < self.repeat_share:
                    due = time.monotonic() + self.rng.uniform(1, 90)
                    waiting.append((due, message.topic(), message.partition(), message.key(), message.value()))
            for item in [w for w in waiting if w[0] <= time.monotonic()]:
                waiting.remove(item)
                # Same partition as the original, so the old copy lands right behind newer changes.
                producer.produce(item[1], value=item[4], key=item[3], partition=item[2],
                                 headers={"injected": "repeat"})
                self.sent["repeats"] += 1
            if time.monotonic() >= next_poison:
                next_poison += self.poison_every
                topic = self.settings.topic(self.rng.choice(self.tables))
                producer.produce(topic, value=self.poison(), headers={"injected": "poison"})
                self.sent["poison"] += 1
            producer.poll(0)
        producer.flush(30)
        consumer.close()

    def poison(self) -> str:
        lsn = 2**62  # a bad event with a huge position would win every comparison if it got through
        source = {"lsn": lsn, "ts_ms": int(time.time() * 1000)}
        return self.rng.choice([
            "}{ not json",
            json.dumps({"op": "u", "after": None, "source": source}),
            json.dumps({"op": "u", "after": {"sku": "SKU-0001", "location_id": "LOC-1", "on_hand": "twelve",
                                             "reserved": 0, "updated_at": "yesterday"}, "source": source}),
            json.dumps({"hello": "wrong topic"}),
        ])


class PipelineRunner(threading.Thread):
    """Keeps the pipeline process alive, the way an orchestrator would restart a failed job.

    Each start can carry a failpoint: the process then kills itself at that exact step.
    """

    def __init__(self, settings: Settings, failpoints: list[str], log_path):
        super().__init__(daemon=True)
        self.settings, self.failpoints, self.log_path = settings, list(failpoints), log_path
        self.process: subprocess.Popen | None = None
        self.exits: list[str] = []
        self.stopping = threading.Event()
        self.quick_exits = 0

    def check(self) -> None:
        """A pipeline that dies again and again at start is a bug, not a fault to ride out."""
        if self.quick_exits >= 4:
            raise RuntimeError(f"the pipeline keeps failing at start, see {self.log_path}")

    def run(self) -> None:
        while not self.stopping.is_set():
            started = time.monotonic()
            env = {**os.environ, "STOCKCDC_LAKE": str(self.settings.lake)}
            failpoint = self.failpoints.pop(0) if self.failpoints else ""
            env["STOCKCDC_FAILPOINT"] = failpoint
            with open(self.log_path, "a") as log:
                self.process = subprocess.Popen([sys.executable, "-m", "stockcdc.cli", "pipeline"], env=env,
                                                stdout=log, stderr=log, start_new_session=True)
                code = self.process.wait()
            self.kill_group()  # the JVM is a child of the Python process
            if not self.stopping.is_set():
                self.quick_exits = self.quick_exits + 1 if time.monotonic() - started < 45 else 0
                self.exits.append(failpoint if failpoint and code == -signal.SIGKILL else f"exit {code}")
                print(f"  pipeline stopped ({self.exits[-1]}), starting it again", flush=True)

    def kill_group(self) -> None:
        try:
            os.killpg(self.process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    def stop(self) -> None:
        self.stopping.set()
        self.kill_group()
        self.join(30)


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True)


def kill_service(name: str) -> None:
    """Pull the plug on a container, no clean shutdown, then bring it back."""
    compose("kill", "-s", "KILL", name)
    time.sleep(3)
    compose("up", "-d", "--no-deps", name)
