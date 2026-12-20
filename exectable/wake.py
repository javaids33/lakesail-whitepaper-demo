"""One scheduled run: start, refresh stale or cron-due tables in one section, validate, exit.

Any scheduler (cron, GitHub Actions, AWS EventBridge Scheduler) can fire it. The scheduler
only knows a time and a section (namespace). What to run, its cron cadence, its quality gates,
and its post-publish checks all live inside the table's signed Puffin manifest.

    0 2 * * *  python -m exectable.wake --section sales --trust <public key>

Supports single-table SQL, multi-table SQL bundles (`shop_mart`), WASM, and polyglot `exec`
bundles (`python`, `node`, `bash`). Sail is started inside this process only when a SQL table
or post-publish SQL check actually needs it.
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import sys
import time
import uuid

from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError

from exectable import config, cron, product, runtime, sail, validate
from exectable import tablecode as tc
from exectable.bundle import Bundle, UntrustedBundle
from exectable.common import pin_inputs, read_pins


def say(event: str, **fields) -> None:
    print(json.dumps({"event": event, **fields}), flush=True)


@contextlib.contextmanager
def own_sail():
    """Sail inside this process, gone when the block ends."""
    os.environ.update({
        "AWS_ACCESS_KEY_ID": config.ACCESS_KEY,
        "AWS_SECRET_ACCESS_KEY": config.SECRET_KEY,
        "AWS_REGION": config.REGION,
        "AWS_ENDPOINT": config.S3_ENDPOINT,
        "AWS_ALLOW_HTTP": "true",
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        "SAIL_CATALOG__LIST":
            f'[{{type="iceberg-rest", name="lake", uri="{config.CATALOG_URI}"}}]',
        "SAIL_CATALOG__DEFAULT_CATALOG": "lake",
    })
    from pysail.spark import SparkConnectServer
    from pyspark.sql import SparkSession

    server = SparkConnectServer()
    server.start(background=True)
    session = SparkSession.builder.remote("sc://%s:%d" % server.listening_address).create()
    try:
        yield session
    finally:
        session.stop()
        server.stop()


def _reason_to_run(catalog: Catalog, table, bundle: Bundle, code: tc.AttachedCode, *, force: bool) -> str | None:
    if force:
        return "forced"
    pins = pin_inputs(catalog, bundle)
    stored = {alias: read_pins(code.properties).get(alias) for alias in bundle.inputs}
    if stored != pins:
        return "inputs_changed"
    if bundle.schedule:
        # Use the code snapshot's timestamp (not current_snapshot) so compaction does not reset freshness.
        code_snap = table.metadata.snapshot_by_id(code.snapshot_id)
        if cron.is_due(bundle.schedule, code_snap.timestamp_ms if code_snap else None):
            return f"schedule_due({bundle.schedule})"
    return None


def _any_target_held(catalog: Catalog, targets: list[str]) -> bool:
    for target in targets:
        try:
            if catalog.load_table(target).properties.get(tc.HOLD) == "true":
                return True
        except NoSuchTableError:
            continue
    return False


def stale_sql(
    catalog: Catalog, trusted: set[str], section: str, *, force: bool = False,
) -> tuple[list[tuple[Bundle, dict, str]], bool]:
    """Stale or cron-due SQL bundles (single-table or multi-table), deduplicated by bundle hash."""
    found: dict[str, tuple[Bundle, dict, str]] = {}
    ok = True
    for identifier in catalog.list_tables(section):
        name = ".".join(identifier)
        try:
            table = catalog.load_table(identifier)
            code = tc.find(table)
            if table.properties.get(tc.HOLD) == "true":
                continue
            # Verify signature BEFORE trusting `kind` or dispatching.
            bundle = code.verified(trusted)
            if bundle.kind != "sql":
                continue
            if name not in bundle.targets:
                say("refused", table=name, reason=f"this code builds {', '.join(bundle.targets)}")
                continue
            if _any_target_held(catalog, bundle.targets):
                say("skipped", table=name, reason="on hold")
                continue
            reason = _reason_to_run(catalog, table, bundle, code, force=force)
        except tc.NoCode:
            continue
        except UntrustedBundle as exc:
            say("refused", table=name, reason=str(exc))
            continue
        except Exception as exc:  # for example, this role may not read the table
            ok = False
            say("failed", table=name, reason=f"{type(exc).__name__}: {exc}".splitlines()[0][:300])
            continue
        if reason and bundle.sha256 not in found:
            found[bundle.sha256] = (bundle, code.properties, reason)
    return list(found.values()), ok


def wake(catalog: Catalog, trusted: set[str], section: str, *, force: bool = False) -> bool:
    """Returns False if a table could not be refreshed. It then keeps its previous version."""
    stale, ok = stale_sql(catalog, trusted, section, force=force)
    if stale:
        started = time.perf_counter()
        with own_sail() as spark:
            say("sail started", ms=round((time.perf_counter() - started) * 1000))
            for bundle, signed, reason in stale:
                try:
                    if len(bundle.outputs) > 1:
                        run_id = uuid.uuid4().hex[:12]
                        done = product.run(spark, catalog, bundle, signed, run_id)
                        for target in bundle.targets:
                            say("refreshed", table=target, engine="sail", version=done.version,
                                rows=done.rows[target], run=run_id, reason=reason)
                        if bundle.after:
                            for target in bundle.targets:
                                issues = validate.problems(spark, catalog, target, trusted)
                                if issues:
                                    restored = validate.undo(spark, catalog, target)
                                    ok = False
                                    say("rolled_back", table=target, snapshot=str(restored), problems=issues)
                    else:
                        done = sail.run(spark, catalog, bundle, signed)
                        say("refreshed", table=done.target, engine="sail", version=done.version,
                            rows=done.rows, ms=done.timings_ms, reason=reason)
                        if bundle.after:
                            issues = validate.problems(spark, catalog, done.target, trusted)
                            if issues:
                                restored = validate.undo(spark, catalog, done.target)
                                ok = False
                                say("rolled_back", table=done.target, snapshot=str(restored),
                                    problems=issues)
                except Exception as exc:  # one table must not stop the others
                    ok = False
                    say("failed", table=bundle.targets[0], reason=str(exc).splitlines()[0][:300])
        say("sail stopped")
    rt_results, rt_ok = runtime.tick_checked(catalog, trusted, section, force=force)
    if not rt_ok:
        ok = False
    for done in rt_results:
        code = tc.find(catalog.load_table(done.target))
        bundle = code.verified(trusted)
        say("refreshed", table=done.target, engine=bundle.runtime or bundle.kind,
            version=done.version, rows=done.rows, ms=done.timings_ms)
    return ok


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--section", required=True, help="namespace to refresh")
    parser.add_argument("--trust", action="append", required=True, help="Ed25519 public key (hex)")
    parser.add_argument("--force", action="store_true", help="refresh even if inputs and schedule are current")
    args = parser.parse_args()
    started = time.perf_counter()
    say("woke up", section=args.section)
    ok = wake(config.load_catalog(), set(args.trust), args.section, force=args.force)
    say("done", ms=round((time.perf_counter() - started) * 1000))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
