"""Deterministic demo data."""
from __future__ import annotations

import datetime as dt
import random
from decimal import Decimal

import pyarrow as pa
from pyiceberg.catalog import Catalog

DAY0 = dt.date(2026, 12, 1)


def orders(n: int = 100_000, seed: int = 7) -> pa.Table:
    rng = random.Random(seed)
    status = rng.choices(["paid", "cancelled"], weights=[88, 12], k=n)
    return pa.table(
        {
            "order_id": pa.array(range(n), pa.int64()),
            "day": pa.array([DAY0 + dt.timedelta(days=rng.randrange(14)) for _ in range(n)]),
            "status": status,
            "amount": pa.array(
                [Decimal(rng.randrange(500, 50_000)) / 100 for _ in range(n)], pa.decimal128(10, 2)
            ),
        }
    )


def readings(n: int = 20_000, seed: int = 7, start: int = 0) -> pa.Table:
    rng = random.Random(seed)
    sensors = [f"pump-{i}" for i in range(5)]
    picked = [rng.choice(sensors) for _ in range(n)]
    values = [rng.gauss(50, 3) + (40 if rng.random() < 0.002 else 0) for _ in range(n)]
    return pa.table(
        {"reading_id": [f"r{start + i}" for i in range(n)], "sensor": picked, "value": values}
    )


def create(catalog: Catalog, name: str, data: pa.Table) -> None:
    catalog.create_namespace_if_not_exists(name.split(".")[0])
    if catalog.table_exists(name):
        catalog.drop_table(name)
    catalog.create_table(name, schema=data.schema).append(data)


def ids(start: int, n: int) -> pa.Array:
    return pa.array(range(start, start + n), pa.int64())
