"""End-to-end proof of both products. Every claim is an assertion.

    python -m exectable.demo [sail] [runtime]      (default: both)
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import pyarrow as pa
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from exectable import runtime, sail, seed
from exectable import tablecode as tc
from exectable.bundle import Bundle, public_id, sign
from exectable.common import GateFailed, blob_properties
from exectable.config import load_catalog, spark

ROOT = Path(__file__).resolve().parent.parent
TRANSFORMS = ROOT / "transforms"


class Proof:
    def __init__(self, title: str):
        self.title, self.steps = title, []
        print(f"\n== {title}")

    def check(self, claim: str, ok: bool, detail: str = "") -> None:
        self.steps.append({"claim": claim, "ok": bool(ok), "detail": detail})
        print(f"  {'PASS' if ok else 'FAIL'}  {claim}{f'  [{detail}]' if detail else ''}", flush=True)
        if not ok:
            raise SystemExit(f"proof failed: {claim}")


def ms(timings: dict[str, int]) -> str:
    return ", ".join(f"{k} {v} ms" for k, v in timings.items())


def prove_sail(catalog, key: Ed25519PrivateKey) -> Proof:
    p = Proof("Product 1: table code on LakeSail")
    session, trusted = spark(), {public_id(key.public_key())}
    target = "shop.daily_revenue"
    if catalog.table_exists(target):
        catalog.drop_table(target)
    seed.create(catalog, "shop.orders", seed.orders())

    def total() -> float:
        return float(session.sql(f"SELECT SUM(revenue) AS t FROM {target}").collect()[0].t)

    def load(version: str) -> Bundle:
        return Bundle.from_dir(TRANSFORMS / "daily_revenue" / version)

    def code_version() -> str:
        return tc.find(catalog.load_table(target)).verified(trusted).version

    v1, v2, v3 = load("v1.0.0"), load("v1.1.0"), load("v1.2.0")
    r1 = sail.run(session, catalog, v1, sign(v1, key))
    good = total()
    p.check("Sail builds the table and the snapshot carries its code",
            code_version() == "1.0.0", ms(r1.timings_ms))
    summary = catalog.load_table(target).current_snapshot().summary
    p.check("The code hash is in the same Sail commit as the data",
            summary.additional_properties[tc.SUMMARY_SHA] == v1.sha256, v1.sha256[:16])

    r2 = sail.run(session, catalog, v2, sign(v2, key))
    p.check("A bad release passes every gate and reaches main",
            code_version() == "1.1.0" and total() > good, f"revenue {good:,.2f} -> {total():,.2f}")

    metadata = catalog.load_table(target).metadata
    before, started = len(metadata.metadata_log), time.perf_counter()
    sail.rollback(session, target, r1.snapshot_id)
    took = round((time.perf_counter() - started) * 1000)
    commits = len(catalog.load_table(target).metadata.metadata_log) - before
    p.check("One rollback restores the data and the code together",
            code_version() == "1.0.0" and total() == good and commits == 1,
            f"{commits} metadata commit, {took} ms, no job re-run")
    p.check("The bad release is still there to inspect",
            tc.find(catalog.load_table(target), r2.snapshot_id).verified(trusted).version == "1.1.0")

    try:
        sail.run(session, catalog, v3, sign(v3, key))
        stopped = ""
    except GateFailed as exc:
        stopped = str(exc)
    p.check("A release that breaks a gate never reaches main",
            stopped == "not_null(revenue)" and total() == good and code_version() == "1.0.0", stopped)

    catalog.load_table("shop.orders").append(seed.orders(5_000, seed=8))
    p.check("After the input changed, the old snapshot still reproduces row for row",
            sail.reproduces(session, catalog, target, r1.snapshot_id, trusted))
    p.check("So does the bad one, which is what an audit needs",
            sail.reproduces(session, catalog, target, r2.snapshot_id, trusted))

    for ref in [r for r in catalog.load_table(target).metadata.refs if r != "main"]:
        session.sql(f"ALTER TABLE {target} DROP BRANCH {ref}").collect()  # rejected releases
    sail.maintain(session, catalog, target, keep=1)
    left = [s.snapshot_id for s in catalog.load_table(target).metadata.snapshots]
    p.check("The code survives compaction and expiry of the snapshot that first held it",
            code_version() == "1.0.0" and total() == good
            and len(left) == 1 and r1.snapshot_id not in left,
            "1 snapshot left, and it is not the original")

    session.sql(f"INSERT INTO {target} VALUES (DATE'2030-01-01', 1, 1.00)").collect()
    try:
        tc.find(catalog.load_table(target))
        caught = ""
    except tc.NoCode as exc:
        caught = str(exc)
    p.check("A manual write outside the code is detected", "without attached code" in caught)
    return p


def prove_runtime(catalog, key: Ed25519PrivateKey) -> Proof:
    p = Proof("Product 2: the table-side runtime")
    trusted = {public_id(key.public_key())}
    for name in ("iot.anomalies", "iot.ops_dashboard", "iot.intruder", "iot.greedy"):
        if catalog.table_exists(name):
            catalog.drop_table(name)
    seed.create(catalog, "iot.sensor_readings", seed.readings())

    detector = Bundle.from_dir(TRANSFORMS / "anomaly_detector")
    dashboard = Bundle.from_dir(TRANSFORMS / "ops_dashboard")
    first = runtime.run(catalog, detector, sign(detector, key))
    runtime.run(catalog, dashboard, sign(dashboard, key))
    table = catalog.load_table("iot.anomalies")
    p.check("A Rust transform compiled to WASM builds the table in a sandbox",
            first.rows > 0, f"{first.rows} rows, {len(detector.entrypoint) // 1024} KiB, {ms(first.timings_ms)}")
    p.check("Rows and code land in one catalog commit",
            len(table.metadata.metadata_log) == 1, "create + 1 commit")

    p.check("Nothing runs while the inputs are unchanged", runtime.tick(catalog, trusted) == [])
    catalog.load_table("iot.sensor_readings").append(seed.readings(5_000, seed=9, start=20_000))
    refreshed = runtime.tick(catalog, trusted) + runtime.tick(catalog, trusted)
    p.check("New data refreshes the whole chain, using only code found on the tables",
            [r.target for r in refreshed] == ["iot.anomalies", "iot.ops_dashboard"],
            " -> ".join(r.target for r in refreshed))
    p.check("The result reproduces row for row",
            runtime.reproduces(catalog, "iot.anomalies", trusted)
            and runtime.reproduces(catalog, "iot.ops_dashboard", trusted))

    def plant(name: str, bundle: Bundle, signed: dict[str, str]) -> None:
        """Put a bundle on a table with stale pins, so the runtime will want to run it."""
        data = pa.table({"reading_id": ["keep-me"]})
        planted = catalog.create_table(name, schema=data.schema)
        planted.append(data)
        tc.attach(planted, planted.current_snapshot().snapshot_id, bundle.packed,
                  blob_properties(signed, {"readings": 0}))

    def untouched(name: str) -> bool:
        runtime.tick(catalog, trusted)
        return catalog.load_table(name).scan().to_arrow()["reading_id"].to_pylist() == ["keep-me"]

    def variant(name: str, wat: str | None = None) -> Bundle:
        manifest = {**detector.manifest, "target": name}
        files = {**detector.files, "manifest.json": json.dumps(manifest).encode()}
        if wat:
            files["transform.wasm"] = wat.encode()
        return Bundle(files)

    intruder = variant("iot.intruder")
    plant("iot.intruder", intruder, sign(intruder, Ed25519PrivateKey.generate()))
    p.check("Code signed by an unknown key is refused", untouched("iot.intruder"))

    greedy = variant("iot.greedy", '(module (memory (export "memory") 1)'
                                   '(func (export "_start") (loop br 0)))')
    plant("iot.greedy", greedy, sign(greedy, key))
    started = time.perf_counter()
    p.check("An endless loop is cut off and the old data stays", untouched("iot.greedy"),
            f"{time.perf_counter() - started:.1f} s")
    for name in ("iot.intruder", "iot.greedy"):
        catalog.drop_table(name)
    return p


def main() -> None:
    wanted = sys.argv[1:] or ["sail", "runtime"]
    # A throwaway key. In production the private key lives with whoever releases code.
    key, catalog = Ed25519PrivateKey.generate(), load_catalog()
    started = time.perf_counter()
    proofs = [{"sail": prove_sail, "runtime": prove_runtime}[w](catalog, key) for w in wanted]
    seconds = round(time.perf_counter() - started, 1)
    print(f"\n{sum(len(p.steps) for p in proofs)} checks passed in {seconds} s")
    print("runtime key:", public_id(key.public_key()))
    out = ROOT / "docs" / "results"
    out.mkdir(parents=True, exist_ok=True)
    for name, proof in zip(wanted, proofs):
        (out / f"{name}.json").write_text(
            json.dumps({"title": proof.title, "steps": proof.steps}, indent=2) + "\n")


if __name__ == "__main__":
    main()
