"""One scheduled run: start, refresh the stale tables in one section of the lake, exit.

Any scheduler can fire it. The scheduler knows a time and a section (a namespace, so a folder
in the bucket). What to run is on the tables. Sail is started inside this process, and only
if a table with SQL code needs it. WASM code runs in the sandbox without Sail.

    0 2 * * *  python -m exectable.wake --section sales --trust <public key>

Tables built by a bundle with several outputs are left to exectable.dispatcher.
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import sys
import time

from pyiceberg.catalog import Catalog

from exectable import config, runtime, sail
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


def stale_sql(catalog: Catalog, trusted: set[str], section: str) -> tuple[list[tuple[Bundle, dict]], bool]:
    """The stale tables, and whether every table could be read."""
    found, ok = [], True
    for identifier in catalog.list_tables(section):
        name = ".".join(identifier)
        try:
            table = catalog.load_table(identifier)
            code = tc.find(table)
            if code.properties["kind"] != "sql" or table.properties.get(tc.HOLD) == "true":
                continue
            bundle = code.verified(trusted)
        except tc.NoCode:
            continue
        except UntrustedBundle as exc:
            say("refused", table=name, reason=str(exc))
            continue
        except Exception as exc:  # for example, this role may not read the table
            ok = False
            say("failed", table=name, reason=f"{type(exc).__name__}: {exc}".splitlines()[0][:300])
            continue
        if bundle.targets != [name]:
            say("skipped", table=name, reason=f"this code builds {', '.join(bundle.targets)}")
        elif pin_inputs(catalog, bundle) != read_pins(code.properties):
            found.append((bundle, code.properties))
    return found, ok


def wake(catalog: Catalog, trusted: set[str], section: str) -> bool:
    """Returns False if a table could not be refreshed. It then keeps its previous version."""
    stale, ok = stale_sql(catalog, trusted, section)
    if stale:
        started = time.perf_counter()
        with own_sail() as spark:
            say("sail started", ms=round((time.perf_counter() - started) * 1000))
            for bundle, signed in stale:
                try:
                    done = sail.run(spark, catalog, bundle, signed)
                except Exception as exc:  # one table must not stop the others
                    ok = False
                    say("failed", table=bundle.targets[0], reason=str(exc).splitlines()[0][:300])
                else:
                    say("refreshed", table=done.target, engine="sail", version=done.version,
                        rows=done.rows, ms=done.timings_ms)
        say("sail stopped")
    for done in runtime.tick(catalog, trusted, section):
        say("refreshed", table=done.target, engine="wasm", version=done.version, rows=done.rows,
            ms=done.timings_ms)
    return ok


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--section", required=True, help="namespace to refresh")
    parser.add_argument("--trust", action="append", required=True, help="Ed25519 public key (hex)")
    args = parser.parse_args()
    started = time.perf_counter()
    say("woke up", section=args.section)
    ok = wake(config.load_catalog(), set(args.trust), args.section)
    say("done", ms=round((time.perf_counter() - started) * 1000))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
