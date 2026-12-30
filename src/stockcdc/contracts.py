"""The table contracts in configs/tables.yaml."""

from dataclasses import dataclass
from pathlib import Path

import yaml


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    required: bool = False


@dataclass(frozen=True)
class Contract:
    table: str
    key: tuple[str, ...]
    columns: tuple[Column, ...]
    append_only: bool = False

    @property
    def names(self) -> list[str]:
        return [c.name for c in self.columns]


def load_contracts(path: Path) -> dict[str, Contract]:
    raw = yaml.safe_load(path.read_text())["tables"]
    contracts = {}
    for table, spec in raw.items():
        columns = tuple(Column(n, c["type"], c.get("required", False)) for n, c in spec["columns"].items())
        missing = set(spec["key"]) - {c.name for c in columns}
        if missing:
            raise ValueError(f"{table}: key columns {sorted(missing)} are not in the contract")
        contracts[table] = Contract(table, tuple(spec["key"]), columns, spec.get("append_only", False))
    return contracts
