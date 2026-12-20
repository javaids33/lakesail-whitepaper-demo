"""Check a table again after it was published, and undo the release if it looks wrong.

Gates run before publishing and look at one result on its own. These checks look at what
readers see now, compared with the version before and with the table's own code.

A bundle can list them in its manifest, so they are signed with the code:

    "after": [{"check": "max_change", "column": "revenue", "percent": 20}]
"""
from __future__ import annotations

from pyiceberg.catalog import Catalog

from exectable import product, sail
from exectable import tablecode as tc
from exectable.bundle import validate_identifier


def problems(spark, catalog: Catalog, target: str, trusted: set[str]) -> list[str]:
    """What is wrong with the live version. Empty if nothing is."""
    table = catalog.load_table(target)
    live = table.current_snapshot()
    try:
        bundle = tc.find(table).verified(trusted)
    except tc.NoCode:
        return ["these rows were not written by the table's code"]
    found = []
    if not sail.reproduces(spark, catalog, target, live.snapshot_id, trusted):
        found.append("running the code again gives different rows")
    for rule in bundle.manifest.get("after", []):
        if rule["check"] != "max_change":
            raise ValueError(f"unknown check {rule['check']!r}")
        now = _total(spark, target, rule["column"], live.snapshot_id)
        before = _total(spark, target, rule["column"], live.parent_snapshot_id)
        if before:  # a first build has nothing to compare with
            # If a broken publish produced 0 rows or all-NULL values (`now is None`), treat as 100% drop.
            actual = 0.0 if now is None else now
            moved = round(abs(actual - before) / abs(before) * 100, 1)
            if moved > rule["percent"]:
                found.append(f"{rule['column']} moved {moved}%, and the limit is {rule['percent']}%")
    return found


def undo(spark, catalog: Catalog, target: str) -> int:
    """Go back to the last version built by code before this one, and pause refreshes."""
    table = catalog.load_table(target)
    snapshot = table.metadata.snapshot_by_id(table.current_snapshot().parent_snapshot_id)
    while snapshot and tc.SUMMARY_SHA not in snapshot.summary.additional_properties:
        snapshot = table.metadata.snapshot_by_id(snapshot.parent_snapshot_id)
    if snapshot is None:
        raise ValueError(f"{target} has no earlier version to go back to")
    product.hold(catalog, [target])
    sail.rollback(spark, target, snapshot.snapshot_id)
    return snapshot.snapshot_id


def _total(spark, target: str, column: str, snapshot_id: int | None) -> float | None:
    if snapshot_id is None:
        return None
    target = validate_identifier(target, allow_dotted=True)
    column = validate_identifier(column)
    total = spark.sql(f"SELECT SUM(`{column}`) AS t FROM {target} "
                      f"VERSION AS OF {int(snapshot_id)}").collect()[0].t
    return None if total is None else float(total)
