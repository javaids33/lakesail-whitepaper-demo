"""Product 1: run table code on LakeSail, with nothing but stock Sail and Iceberg.

Write-audit-publish gives the guarantee that matters: `main` never points at a snapshot
whose code is missing or whose gates failed.

    pin inputs -> write to a branch -> attach the code -> check gates -> fast-forward main
"""
from __future__ import annotations

import re
import time
import uuid

from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError

from exectable import tablecode as tc
from exectable.bundle import Bundle, validate_identifier
from exectable.common import GateFailed, RunResult, blob_properties, pin_inputs, read_pins

PLACEHOLDER = re.compile(r"\{\{\s*(\w+)\s*\}\}")


def render(bundle: Bundle, pins: dict[str, int]) -> str:
    return bind(bundle.entrypoint.decode(), bundle.inputs, pins)


def bind(query: str, tables: dict[str, str], pins: dict[str, int]) -> str:
    """Bind `{{alias}}` to a pinned snapshot of the matching table."""

    def pinned(match: re.Match) -> str:
        alias = match.group(1)
        tbl = validate_identifier(tables[alias], allow_dotted=True)
        return f"{tbl} VERSION AS OF {int(pins[alias])}"

    query = PLACEHOLDER.sub(pinned, query)
    # As a subquery only a SELECT parses, so a bundle cannot smuggle in DDL or DML.
    return f"SELECT * FROM (\n{query}\n) AS transform"


def run(spark, catalog: Catalog, bundle: Bundle, signed: dict[str, str]) -> RunResult:
    branch = f"run_{uuid.uuid4().hex[:8]}"
    result = build(spark, catalog, bundle, signed, branch, pin_inputs(catalog, bundle))
    clock = _Clock(result.timings_ms)
    publish(spark, result.target, branch)
    clock.lap("publish")
    result.rows = spark.sql(f"SELECT COUNT(*) AS n FROM {result.target}").collect()[0].n
    return result


def build(spark, catalog: Catalog, bundle: Bundle, signed: dict[str, str], branch: str,
          pins: dict[str, int]) -> RunResult:
    """Build, attach the code and check, all on a branch. Readers of `main` see nothing."""
    from pyspark.sql.functions import lit

    target = validate_identifier(bundle.manifest["target"], allow_dotted=True)
    branch = validate_identifier(branch)
    timings: dict[str, int] = {}
    clock = _Clock(timings)

    df = spark.sql(render(bundle, pins))
    ensure_table(spark, catalog, target, df)
    spark.sql(f"ALTER TABLE {target} CREATE BRANCH {branch}").collect()
    clock.lap("prepare")

    (
        df.writeTo(f"{target}.branch_{branch}")
        .option(f"snapshot-property.{tc.SUMMARY_SHA}", bundle.sha256)
        .option(f"snapshot-property.{tc.SUMMARY_VERSION}", bundle.version)
        .overwrite(lit(True))
    )
    clock.lap("sail_write")

    table = catalog.load_table(target)
    snapshot_id = table.metadata.refs[branch].snapshot_id
    tc.attach(table, snapshot_id, bundle.packed, blob_properties(signed, pins))
    clock.lap("attach_code")

    failures = check_gates(spark, f"{target}.branch_{branch}", bundle.gates)
    clock.lap("gates")
    if failures:
        raise GateFailed(failures)  # the branch stays behind for inspection
    return RunResult(target, bundle.version, snapshot_id, 0, pins, timings)


def publish(spark, target: str, branch: str) -> None:
    """Point `main` at the branch. Refused if `main` has moved since the branch was made."""
    target = validate_identifier(target, allow_dotted=True)
    branch = validate_identifier(branch)
    spark.sql(f"CALL lake.system.fast_forward('{target}', 'main', '{branch}')").collect()
    spark.sql(f"ALTER TABLE {target} DROP BRANCH {branch}").collect()


def rollback(spark, target: str, snapshot_id: int) -> None:
    """One metadata commit. The code needs no separate step: it belongs to the snapshot."""
    target = validate_identifier(target, allow_dotted=True)
    spark.sql(
        f"CALL lake.system.rollback_to_snapshot('{target}', {int(snapshot_id)})"
    ).collect()


def reproduces(spark, catalog: Catalog, target: str, snapshot_id: int, trusted: set[str]) -> bool:
    """Re-run a snapshot's own code on its own pinned inputs and compare every row."""
    code = tc.find(catalog.load_table(target), snapshot_id)
    query = render(code.verified(trusted), read_pins(code.properties))
    return same_rows(spark, query, target, snapshot_id)


def same_rows(spark, query: str, target: str, snapshot_id: int) -> bool:
    stored = f"SELECT * FROM {target} VERSION AS OF {int(snapshot_id)}"
    diff = spark.sql(
        f"SELECT COUNT(*) AS n FROM ("
        f"(({query}) EXCEPT ALL ({stored})) UNION ALL (({stored}) EXCEPT ALL ({query})))"
    )
    return diff.collect()[0].n == 0


def check_gates(spark, table: str, gates: list[dict]) -> list[str]:
    table = validate_identifier(table, allow_dotted=True)
    failures = []
    for gate in gates:
        check, column = gate["check"], gate.get("column")
        if check == "min_rows":
            condition = f"COUNT(*) >= {int(gate['value'])}"
        elif check == "unique":
            column = validate_identifier(column)
            condition = f"COUNT(DISTINCT `{column}`) = COUNT(`{column}`)"
        elif check == "not_null":
            column = validate_identifier(column)
            condition = f"COUNT(`{column}`) = COUNT(*)"
        else:
            raise ValueError(f"unknown gate {check!r}")
        if not spark.sql(f"SELECT {condition} AS ok FROM {table}").collect()[0].ok:
            failures.append(f"{check}({column or gate.get('value')})")
    return failures


def maintain(spark, catalog: Catalog, target: str, keep: int) -> None:
    """Compact and expire without losing the code."""
    spark.sql(
        f"CALL lake.system.rewrite_data_files(table => '{target}', "
        "options => map('rewrite-all', 'true'))"
    ).collect()
    # Compaction adds a snapshot with no statistics file. Carry the code forward before
    # expiry removes the snapshot that still holds it.
    table = catalog.load_table(target)
    code = tc.find(table)
    current = table.current_snapshot().snapshot_id
    if code.snapshot_id != current:
        tc.attach(table, current, code.payload, code.properties)
    spark.sql(
        f"CALL lake.system.expire_snapshots(table => '{target}', "
        f"older_than => TIMESTAMP '{time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(time.time() + 60))}', "
        f"retain_last => {int(keep)})"
    ).collect()


def ensure_table(spark, catalog: Catalog, target: str, df) -> None:
    try:
        catalog.load_table(target)
    except NoSuchTableError:
        columns = ", ".join(f"`{name}` {dtype}" for name, dtype in df.dtypes)
        spark.sql(f"CREATE TABLE {target} ({columns}) USING iceberg").collect()


class _Clock:
    def __init__(self, timings: dict[str, int]):
        self.timings, self.last = timings, time.perf_counter()

    def lap(self, name: str) -> None:
        now = time.perf_counter()
        self.timings[name] = round((now - self.last) * 1000)
        self.last = now
