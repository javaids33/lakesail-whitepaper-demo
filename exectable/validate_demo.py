"""Proof for checks after publishing. Every claim is an assertion.

    docker compose -f deploy/compose.yaml --profile demo run --build --rm demo \
        python -W ignore -m exectable.validate_demo
"""
from __future__ import annotations

import json
import time

import pyarrow.compute as pc
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from exectable import sail, seed, validate
from exectable.bundle import public_id, sign
from exectable.config import load_catalog, spark
from exectable.demo import ROOT, Proof
from exectable.schedule_demo import variant
from exectable.wake import stale_sql

TARGET, ORDERS = "checked.daily_revenue", "checked.orders"


def main() -> None:
    key, catalog, session = Ed25519PrivateKey.generate(), load_catalog(), spark()
    trusted = {public_id(key.public_key())}
    if catalog.table_exists(TARGET):
        catalog.drop_table(TARGET)
    seed.create(catalog, ORDERS, seed.orders())
    bundle = variant("daily_revenue/v1.0.0", target=TARGET, inputs={"orders": ORDERS},
                     after=[{"check": "max_change", "column": "revenue", "percent": 20}])

    def refresh() -> int:
        return sail.run(session, catalog, bundle, sign(bundle, key)).snapshot_id

    def live() -> int:
        return catalog.load_table(TARGET).current_snapshot().snapshot_id

    def problems() -> list[str]:
        return validate.problems(session, catalog, TARGET, trusted)

    p = Proof("Checks after publishing")
    refresh()
    catalog.load_table(ORDERS).append(seed.orders(5_000, seed=8))
    good = refresh()
    started = time.perf_counter()
    p.check("A normal refresh passes the checks", problems() == [],
            f"{round((time.perf_counter() - started) * 1000)} ms")

    session.sql(f"INSERT INTO {TARGET} VALUES (DATE'2030-01-01', 1, 1.00)").collect()
    found = problems()
    p.check("A row added by hand after publishing is caught", len(found) == 1, "; ".join(found))
    validate.undo(session, catalog, TARGET)
    p.check("Undoing it brings back the last version built by the code",
            live() == good and problems() == [])

    # A supplier sends cents instead of euros: every amount is 100 times too high.
    batch = seed.orders(5_000, seed=9)
    cents = pc.multiply(batch["amount"], 100).cast(batch.schema.field("amount").type)
    batch = batch.set_column(batch.schema.get_field_index("amount"), "amount", cents)
    catalog.load_table(ORDERS).append(batch)
    refresh()  # raises if a gate fails, so reaching the next line means that all passed
    found = problems()
    p.check("Wrong amounts pass every check before publishing, and are caught after",
            live() != good and len(found) == 1 and "moved" in found[0], "; ".join(found))
    started = time.perf_counter()
    validate.undo(session, catalog, TARGET)
    p.check("One call brings back the good version, rows and code", live() == good,
            f"{round((time.perf_counter() - started) * 1000)} ms")
    p.check("The next scheduled run leaves it alone until someone releases it",
            stale_sql(catalog, trusted, "checked") == ([], True))

    (ROOT / "docs" / "results" / "validate.json").write_text(
        json.dumps({"title": p.title, "steps": p.steps}, indent=2) + "\n")
    print(f"\n{len(p.steps)} checks passed")


if __name__ == "__main__":
    main()
