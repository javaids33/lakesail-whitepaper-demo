"""Types shared by the Sail runner and the table-side runtime."""
from __future__ import annotations

import json
from dataclasses import dataclass, field

from pyiceberg.catalog import Catalog

from exectable.bundle import Bundle


class GateFailed(Exception):
    """The output broke a quality gate. Nothing was published."""

    def __init__(self, failures: list[str]):
        super().__init__("; ".join(failures))
        self.failures = failures


@dataclass
class RunResult:
    target: str
    version: str
    snapshot_id: int
    rows: int
    pins: dict[str, int]
    timings_ms: dict[str, int] = field(default_factory=dict)


def pin_inputs(catalog: Catalog, bundle: Bundle) -> dict[str, int]:
    """Fix each input to its current snapshot, so a run can be repeated exactly."""
    pins = {}
    for alias, name in bundle.inputs.items():
        snapshot = catalog.load_table(name).current_snapshot()
        if snapshot is None:
            raise ValueError(f"input {name} has no data")
        pins[alias] = snapshot.snapshot_id
    return pins


def blob_properties(signed: dict[str, str], pins: dict[str, int]) -> dict[str, str]:
    return {**signed, "inputs": json.dumps(pins, sort_keys=True)}


def read_pins(properties: dict[str, str]) -> dict[str, int]:
    return json.loads(properties["inputs"])
