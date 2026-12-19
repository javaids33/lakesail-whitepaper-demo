"""One bundle, many tables: build, publish and roll back a whole schema on Sail.

Every table gets the same signed bundle, so any one of them can rebuild them all.

    pin inputs -> write every output to a branch -> attach the code -> check every gate
               -> only if all pass, fast-forward every `main`

Iceberg commits one table at a time. If a fast-forward fails part way, the tables that
already moved are moved back, so a reader can briefly see a mix but it does not last.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from pyiceberg.catalog import Catalog

from exectable import sail
from exectable import tablecode as tc
from exectable.bundle import Bundle
from exectable.common import GateFailed, blob_properties, pin_inputs, read_pins


@dataclass
class ProductRun:
    run: str
    version: str
    sha256: str
    pins: dict[str, int]
    snapshots: dict[str, int] = field(default_factory=dict)  # target -> snapshot
    rows: dict[str, int] = field(default_factory=dict)


def names(bundle: Bundle) -> dict[str, str]:
    """Every alias a query may use: external inputs, then the bundle's own outputs."""
    return {**bundle.inputs, **{o["name"]: o["target"] for o in bundle.outputs}}


def run(spark, catalog: Catalog, bundle: Bundle, signed: dict[str, str], run_id: str) -> ProductRun:
    from pyspark.sql.functions import lit

    pins, branch, failures = pin_inputs(catalog, bundle), f"run_{run_id}", []
    result = ProductRun(run_id, bundle.version, bundle.sha256, dict(pins))
    branched = []
    try:
        for output in bundle.outputs:
            target = output["target"]
            catalog.create_namespace_if_not_exists(target.split(".")[0])
            df = spark.sql(sail.bind(bundle.files[output["entrypoint"]].decode(), names(bundle), pins))
            sail.ensure_table(spark, catalog, target, df)
            spark.sql(f"ALTER TABLE {target} CREATE BRANCH {branch}").collect()
            branched.append(target)
            (
                df.writeTo(f"{target}.branch_{branch}")
                .option(f"snapshot-property.{tc.SUMMARY_SHA}", bundle.sha256)
                .option(f"snapshot-property.{tc.SUMMARY_VERSION}", bundle.version)
                .option(f"snapshot-property.{tc.SUMMARY_RUN}", run_id)
                .overwrite(lit(True))
            )
            table = catalog.load_table(target)
            snapshot = table.metadata.refs[branch].snapshot_id
            tc.attach(table, snapshot, bundle.packed,
                      {**blob_properties(signed, pins), "output": output["name"], "run": run_id})
            failures += [f"{target}: {f}" for f in sail.check_gates(
                spark, f"{target}.branch_{branch}", output.get("gates", []))]
            # Later outputs read exactly what this run wrote, not whatever `main` holds.
            pins[output["name"]] = result.snapshots[target] = snapshot
            result.rows[target] = spark.sql(
                f"SELECT COUNT(*) AS n FROM {target}.branch_{branch}").collect()[0].n
        if failures:
            raise GateFailed(failures)
        _publish(spark, catalog, bundle.targets, branch)
    finally:
        # A dropped branch leaves its snapshot readable by ID until snapshots are expired.
        for target in branched:
            spark.sql(f"ALTER TABLE {target} DROP BRANCH {branch}").collect()
    return result


def _publish(spark, catalog: Catalog, targets: list[str], branch: str) -> None:
    moved = []
    try:
        for target in targets:
            main = catalog.load_table(target).metadata.refs.get("main")
            spark.sql(f"CALL lake.system.fast_forward('{target}', 'main', '{branch}')").collect()
            moved.append((target, main))
    except Exception:
        for target, main in reversed(moved):
            if main:  # a table built for the first time has nothing to go back to
                sail.rollback(spark, target, main.snapshot_id)
        raise


def hold(catalog: Catalog, targets: list[str], on: bool = True) -> None:
    """Stop automatic refreshes, or allow them again."""
    for target in targets:
        with catalog.load_table(target).transaction() as tx:
            tx.set_properties({tc.HOLD: "true" if on else "false"})


def rollback(spark, catalog: Catalog, targets: list[str], run_id: str) -> None:
    """Put every table back to what one run built, and hold them there.

    Without the hold, the next refresh would recompute and undo the rollback.
    """
    to = {}
    for target in targets:
        found = [s.snapshot_id for s in catalog.load_table(target).metadata.snapshots
                 if s.summary and s.summary.additional_properties.get(tc.SUMMARY_RUN) == run_id]
        if not found:
            raise ValueError(f"{target} has no snapshot from run {run_id}")
        to[target] = found[-1]
    hold(catalog, targets)
    for target, snapshot in to.items():
        sail.rollback(spark, target, snapshot)


def reproduces(spark, catalog: Catalog, target: str, trusted: set[str]) -> bool:
    """Re-run the table's own code on its own pinned inputs and compare every row."""
    table = catalog.load_table(target)
    code = tc.find(table)
    bundle = code.verified(trusted)
    output = next(o for o in bundle.outputs if o["target"] == target)
    query = sail.bind(bundle.files[output["entrypoint"]].decode(), names(bundle),
                      read_pins(code.properties))
    return sail.same_rows(spark, query, target, table.current_snapshot().snapshot_id)
