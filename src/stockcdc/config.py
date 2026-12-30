"""Paths, endpoints and tuning, all overridable with environment variables."""

import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    lake: Path = field(default_factory=lambda: Path(_env("STOCKCDC_LAKE", str(ROOT / "data" / "lake"))))
    results: Path = field(default_factory=lambda: Path(_env("STOCKCDC_RESULTS", str(ROOT / "results"))))
    contracts: Path = field(default_factory=lambda: ROOT / "configs" / "tables.yaml")
    pg_dsn: str = field(
        default_factory=lambda: _env("STOCKCDC_PG", "postgresql://shop:shop@localhost:5432/shop"))
    kafka: str = field(default_factory=lambda: _env("STOCKCDC_KAFKA", "localhost:9092"))
    connect: str = field(default_factory=lambda: _env("STOCKCDC_CONNECT", "http://localhost:8083"))
    topic_prefix: str = "shop"
    cores: str = field(default_factory=lambda: _env("STOCKCDC_CORES", "4"))
    driver_memory: str = field(default_factory=lambda: _env("STOCKCDC_DRIVER_MEMORY", "4g"))
    # Bronze writes a file per batch, so it waits a little. Silver starts as soon as it is free.
    bronze_trigger: str = field(default_factory=lambda: _env("STOCKCDC_BRONZE_TRIGGER", "4 seconds"))
    silver_trigger: str = field(default_factory=lambda: _env("STOCKCDC_SILVER_TRIGGER", "1 second"))
    # Every N silver batches: compact small files and refresh every stock position, not only touched ones.
    housekeeping_every: int = field(default_factory=lambda: int(_env("STOCKCDC_HOUSEKEEPING_EVERY", "25")))

    def table(self, layer: str, name: str) -> str:
        return str(self.lake / layer / name)

    def checkpoint(self, name: str) -> str:
        return str(self.lake / "_checkpoints" / name)

    def topic(self, table: str) -> str:
        return f"{self.topic_prefix}.public.{table}"
