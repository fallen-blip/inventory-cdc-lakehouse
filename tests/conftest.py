import json
from pathlib import Path

import pytest

from stockcdc.config import Settings
from stockcdc.contracts import load_contracts
from stockcdc.pipeline import ensure_all, process_batch
from stockcdc.spark import session

EVENTS = ("topic string, partition int, offset bigint, key string, value string, injected string, "
          "kafka_ts timestamp, bronze_ts timestamp")


@pytest.fixture(scope="session")
def spark():
    s = session(Settings(cores="2", driver_memory="2g"), app="tests", kafka=False)
    yield s
    s.stop()


@pytest.fixture(scope="session")
def contracts():
    return load_contracts(Settings().contracts)


class Lake:
    """A throwaway lake that takes hand-made change events."""

    def __init__(self, spark, settings, contracts):
        self.spark, self.settings, self.contracts = spark, settings, contracts
        self.offset = 0
        self.batch_id = 0
        ensure_all(spark, settings, contracts)

    def event(self, table, op, row, lsn, **source):
        self.offset += 1
        key = {k: row[k] for k in self.contracts[table].key}
        body = {"op": op, "before": key if op == "d" else None, "after": None if op == "d" else row,
                "source": {"lsn": lsn, "ts_ms": 1767571200000 + lsn, "table": table, **source}}
        return self.raw(table, json.dumps(body), json.dumps(key))

    def raw(self, table, value, key=None):
        self.offset += 1
        return (self.settings.topic(table), 0, self.offset, key, value, None, None, None)

    def run(self, events, batch_id=None, **kwargs):
        if batch_id is None:
            self.batch_id += 1
            batch_id = self.batch_id
        frame = self.spark.createDataFrame(events, EVENTS)
        process_batch(self.spark, self.settings, self.contracts, frame, batch_id, **kwargs)

    def rows(self, layer, table, where="true"):
        frame = self.spark.read.format("delta").load(self.settings.table(layer, table)).where(where)
        return [r.asDict() for r in frame.collect()]


@pytest.fixture
def lake(spark, contracts, tmp_path: Path):
    return Lake(spark, Settings(lake=tmp_path), contracts)


@pytest.fixture
def new_lake(spark, contracts, tmp_path_factory):
    return lambda: Lake(spark, Settings(lake=tmp_path_factory.mktemp("lake")), contracts)
