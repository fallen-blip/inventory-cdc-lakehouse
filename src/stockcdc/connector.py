"""Register the Debezium connector and wait until it is streaming."""

import time

import requests
from confluent_kafka.admin import AdminClient, NewTopic

from stockcdc.config import Settings

NAME = "shop-postgres"


def connector_config(settings: Settings, tables: list[str]) -> dict[str, str]:
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "plugin.name": "pgoutput",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": "shop",
        "database.password": "shop",
        "database.dbname": "shop",
        "topic.prefix": settings.topic_prefix,
        "table.include.list": ",".join(f"public.{t}" for t in tables),
        "publication.name": "shop_cdc",
        "publication.autocreate.mode": "disabled",
        "slot.name": "stockcdc",
        "snapshot.mode": "initial",
        "decimal.handling.mode": "string",  # money must not pass through a float
        "tombstones.on.delete": "false",
        "heartbeat.interval.ms": "5000",
        "poll.interval.ms": "100",
    }


def create_topics(settings: Settings, tables: list[str], partitions: int = 3) -> None:
    admin = AdminClient({"bootstrap.servers": settings.kafka})
    topics = [NewTopic(settings.topic(t), num_partitions=partitions, replication_factor=1) for t in tables]
    for future in admin.create_topics(topics).values():
        try:
            future.result()
        except Exception as error:
            if "already exists" not in str(error):
                raise


def register(settings: Settings, tables: list[str], timeout: float = 180) -> None:
    create_topics(settings, tables)
    deadline = time.monotonic() + timeout
    while True:
        try:
            requests.put(f"{settings.connect}/connectors/{NAME}/config",
                         json=connector_config(settings, tables), timeout=30).raise_for_status()
            if is_running(settings):
                return
        except requests.RequestException:
            pass
        if time.monotonic() > deadline:
            raise TimeoutError(f"the connector did not start: {status(settings)}")
        time.sleep(3)


def status(settings: Settings) -> dict:
    try:
        return requests.get(f"{settings.connect}/connectors/{NAME}/status", timeout=10).json()
    except requests.RequestException as error:
        return {"error": str(error)}


def is_running(settings: Settings) -> bool:
    tasks = status(settings).get("tasks") or []
    return bool(tasks) and all(t["state"] == "RUNNING" for t in tasks)


def keep_running(settings: Settings) -> None:
    """Restart the connector's task if it failed, which is what an operator or a health check would do."""
    tasks = status(settings).get("tasks") or []
    if any(t["state"] == "FAILED" for t in tasks):
        requests.post(f"{settings.connect}/connectors/{NAME}/restart",
                      params={"includeTasks": "true", "onlyFailed": "true"}, timeout=10)
