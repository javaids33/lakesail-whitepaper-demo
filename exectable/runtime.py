"""Product 2: the table-side runtime. Storage that keeps its own tables up to date.

It runs next to the object store and knows only the catalog and which keys to trust. It
has no job definitions, repository or scheduler database: it finds code on the tables,
re-runs it in a sandbox when an input moves, and commits rows and code together.

    python -m exectable.runtime --trust <public key> [--once]
"""
from __future__ import annotations

import argparse
import logging
import time

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
from pyiceberg.table import ALWAYS_TRUE

from exectable import cron, runner, sandbox
from exectable import tablecode as tc
from exectable.bundle import Bundle, UntrustedBundle, validate_identifier
from exectable.common import GateFailed, RunResult, blob_properties, pin_inputs, read_pins

log = logging.getLogger("exectable.runtime")


def compute(catalog: Catalog, bundle: Bundle, pins: dict[str, int]) -> pa.Table:
    inputs = {
        alias: _large_strings(
            catalog.load_table(name).scan(snapshot_id=pins[alias]).to_arrow()
        )
        for alias, name in bundle.inputs.items()
    }
    return runner.execute(bundle, inputs)


def _iceberg_type_to_spark(field_type):
    import re
    from pyspark.sql.types import (
        BinaryType, BooleanType, DateType, DecimalType, DoubleType,
        FloatType, IntegerType, LongType, StringType, TimestampType,
    )

    t = str(field_type).lower()
    simple = {
        "string": StringType(),
        "double": DoubleType(),
        "float": FloatType(),
        "int": IntegerType(),
        "long": LongType(),
        "boolean": BooleanType(),
        "date": DateType(),
        "timestamp": TimestampType(),
        "timestamptz": TimestampType(),
        "binary": BinaryType(),
    }
    if t in simple:
        return simple[t]
    if m := re.match(r"^decimal\((\d+),\s*(\d+)\)$", t):
        return DecimalType(int(m.group(1)), int(m.group(2)))
    raise TypeError(f"unsupported Iceberg column type for branch write: {field_type!r}")


def _align_arrow_to_table(table, result: pa.Table) -> pa.Table:
    """Evolve table schema with nullable new columns and pad missing columns for post-rollback runs."""
    existing = {f.name for f in table.schema().fields}
    new_cols = [f.name for f in result.schema if f.name not in existing]
    if new_cols:
        nullable_schema = pa.schema([f.with_nullable(True) for f in result.schema])
        with table.update_schema() as update:
            update.union_by_name(nullable_schema)
        table.refresh()

    iceberg_arrow_schema = table.schema().as_arrow()
    arrays = []
    for field in iceberg_arrow_schema:
        if field.name in result.column_names:
            arrays.append(result[field.name].cast(field.type))
        else:
            arrays.append(pa.nulls(result.num_rows, type=field.type))
    return pa.Table.from_arrays(arrays, schema=iceberg_arrow_schema)


def build_on_branch(
    spark, catalog: Catalog, bundle: Bundle, signed: dict[str, str], branch: str,
    pins: dict[str, int] | None = None,
) -> RunResult:
    """Run any non-SQL language (WASM, Python, Node, Bash) and publish onto an Iceberg branch.

    Uses LakeSail to manage the branch, run SQL quality gates, and fast-forward `main`.
    Note: Iceberg's `current-schema-id` is table-level, so additive schema evolution updates
    the table schema with nullable columns before branch write.
    """
    from pyspark.sql.functions import lit
    from pyspark.sql.types import StructField, StructType
    from exectable import sail

    pins = pins if pins is not None else pin_inputs(catalog, bundle)
    target = validate_identifier(bundle.manifest["target"], allow_dotted=True)
    branch = validate_identifier(branch)
    started = time.perf_counter()
    result = compute(catalog, bundle, pins)
    computed = time.perf_counter()

    try:
        tbl = catalog.load_table(target)
    except NoSuchTableError:
        tbl = catalog.create_table(target, schema=pa.schema([f.with_nullable(True) for f in result.schema]))
    else:
        _align_arrow_to_table(tbl, result)
    spark.sql(f"ALTER TABLE {target} CREATE BRANCH {branch}").collect()

    tbl_cols = [f.name for f in tbl.schema().fields]
    rows = result.to_pylist()
    if rows:
        padded = [{col: r.get(col, None) for col in tbl_cols} for r in rows]
        spark_schema = StructType([
            StructField(f.name, _iceberg_type_to_spark(f.field_type), True)
            for f in tbl.schema().fields
        ])
        df = spark.createDataFrame(padded, schema=spark_schema)
    else:
        df = spark.sql(f"SELECT * FROM {target} WHERE 1 = 0")
    (
        df.writeTo(f"{target}.branch_{branch}")
        .option(f"snapshot-property.{tc.SUMMARY_SHA}", bundle.sha256)
        .option(f"snapshot-property.{tc.SUMMARY_VERSION}", bundle.version)
        .overwrite(lit(True))
    )
    table = catalog.load_table(target)
    snapshot_id = table.metadata.refs[branch].snapshot_id
    tc.attach(table, snapshot_id, bundle.packed, blob_properties(signed, pins))

    failures = sail.check_gates(spark, f"{target}.branch_{branch}", bundle.gates)
    if failures:
        raise GateFailed(failures)

    timings = {
        "compute": round((computed - started) * 1000),
        "branch_write": round((time.perf_counter() - computed) * 1000),
    }
    return RunResult(target, bundle.version, snapshot_id, result.num_rows, pins, timings)


def run(catalog: Catalog, bundle: Bundle, signed: dict[str, str]) -> RunResult:
    """Compute, check, then publish rows and code in a single catalog commit."""
    target = bundle.manifest["target"]
    pins = pin_inputs(catalog, bundle)
    started = time.perf_counter()
    result = compute(catalog, bundle, pins)
    computed = time.perf_counter()
    failures = check_gates(result, bundle.gates)
    if failures:
        raise GateFailed(failures)

    try:
        table = catalog.load_table(target)
    except NoSuchTableError:
        table = catalog.create_table(target, schema=pa.schema([f.with_nullable(True) for f in result.schema]))
    else:
        result = _align_arrow_to_table(table, result)
    with table.transaction() as tx:
        tx.overwrite(
            result,
            overwrite_filter=ALWAYS_TRUE,
            snapshot_properties={
                tc.SUMMARY_SHA: bundle.sha256,
                tc.SUMMARY_VERSION: bundle.version,
            },
        )
        snapshot = tx.table_metadata.current_snapshot()
        stats = tc.build_stats(table, snapshot, bundle.packed, blob_properties(signed, pins))
        with tx.update_statistics() as update:
            update.set_statistics(stats)
    timings = {
        "compute": round((computed - started) * 1000),
        "commit": round((time.perf_counter() - computed) * 1000),
    }
    return RunResult(
        target, bundle.version, snapshot.snapshot_id, result.num_rows, pins, timings
    )


def reproduces(catalog: Catalog, target: str, trusted: set[str]) -> bool:
    table = catalog.load_table(target)
    code = tc.find(table)
    fresh = compute(catalog, code.verified(trusted), read_pins(code.properties))
    return _rows(fresh) == _rows(table.scan().to_arrow())


def check_gates(result: pa.Table, gates: list[dict]) -> list[str]:
    failures = []
    for gate in gates:
        check, column = gate["check"], gate.get("column")
        if check == "min_rows":
            ok = result.num_rows >= gate["value"]
        elif check == "unique":
            values = result[column].drop_null()
            ok = pc.count_distinct(values).as_py() == len(values)
        elif check == "not_null":
            ok = result[column].null_count == 0
        else:
            raise ValueError(f"unknown gate {check!r}")
        if not ok:
            failures.append(f"{check}({column or gate.get('value')})")
    return failures


def tick(
    catalog: Catalog, trusted: set[str], section: str | None = None, *, force: bool = False,
) -> list[RunResult]:
    """Visit every table once, or those in one namespace, and refresh the stale ones."""
    results, _ = tick_checked(catalog, trusted, section, force=force)
    return results


def tick_checked(
    catalog: Catalog, trusted: set[str], section: str | None = None, *, force: bool = False,
) -> tuple[list[RunResult], bool]:
    """Like tick(), also returning whether all candidate tables succeeded."""
    results, ok = [], True
    for namespace in [(section,)] if section else catalog.list_namespaces():
        for identifier in catalog.list_tables(namespace):
            name = ".".join(identifier)
            try:
                table = catalog.load_table(identifier)
                code = tc.find(table)
            except tc.NoCode:
                continue
            except Exception as exc:  # one unreadable table must not stop the others
                ok = False
                log.error("%s: cannot read table: %s", name, str(exc).splitlines()[0])
                continue
            if table.properties.get(tc.HOLD) == "true":
                continue  # rolled back on purpose: refreshing now would undo that
            try:
                # Verify signature BEFORE trusting `kind` or dispatching.
                bundle = code.verified(trusted)
                if bundle.kind not in ("wasm", "exec"):
                    continue  # SQL bundles belong to a query engine such as Sail
                if bundle.manifest["target"] != name:
                    raise UntrustedBundle(f"this code builds {bundle.manifest['target']}")
                inputs_moved = pin_inputs(catalog, bundle) != read_pins(code.properties)
                code_snap = table.metadata.snapshot_by_id(code.snapshot_id)
                due = bool(
                    bundle.schedule
                    and cron.is_due(bundle.schedule, code_snap.timestamp_ms if code_snap else None)
                )
                if not force and not inputs_moved and not due:
                    continue
                result = run(catalog, bundle, code.properties)
            except UntrustedBundle as exc:
                log.warning("%s: refused to run: %s", name, exc)
            except (GateFailed, sandbox.TransformFailed, CommitFailedException) as exc:
                ok = False
                log.warning("%s: kept the previous version: %s", name, exc)
            except Exception as exc:  # bad metadata on one table must not stop the others
                ok = False
                log.error("%s: failed: %s: %s", name, type(exc).__name__, exc)
            else:
                log.info("%s: refreshed, %d rows, %s", name, result.rows, result.timings_ms)
                results.append(result)
    return results, ok


def _large_strings(table: pa.Table) -> pa.Table:
    """Give transforms one string layout, whatever the reader chose."""
    fields = [
        f.with_type(pa.large_string())
        if pa.types.is_string(f.type) or pa.types.is_string_view(f.type)
        else f
        for f in table.schema
    ]
    return table.cast(pa.schema(fields))


def _rows(table: pa.Table) -> list[tuple]:
    return sorted(
        (tuple(row.values()) for row in table.to_pylist()),
        key=lambda row: tuple((v is None, "" if v is None else v) for v in row),
    )


def main() -> None:
    from exectable.config import load_catalog

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--trust", action="append", required=True, help="Ed25519 public key (hex)")
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    catalog = load_catalog()
    while True:
        tick(catalog, set(args.trust))
        if args.once:
            return
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
