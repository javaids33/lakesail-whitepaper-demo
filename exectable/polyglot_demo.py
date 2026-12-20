"""Proof for language-agnostic polyglot transforms on Iceberg branches + cron schedules.

Runs the exact same outlier-detection transform in five languages:
  1. SQL        -> executed natively on LakeSail
  2. Rust       -> compiled to WASI WASM, run in wasmtime sandbox
  3. Python     -> Arrow IPC sandboxed subprocess
  4. Node.js    -> JSONL sandboxed subprocess
  5. Bash / awk -> TSV sandboxed subprocess

Each language writes to its own Iceberg branch, attaches its signed Puffin bundle, passes
SQL quality gates on LakeSail, and is diffed row-for-row (EXCEPT ALL) against Rust WASM.

    docker compose -f deploy/compose.yaml --profile demo run --build --rm demo \
        python -W ignore -m exectable.polyglot_demo
"""
from __future__ import annotations

import datetime as dt
import json
import time

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from exectable import ab, cron, runner, runtime, sail, seed
from exectable import tablecode as tc
from exectable.bundle import Bundle, public_id, sign
from exectable.common import pin_inputs
from exectable.config import load_catalog, spark
from exectable.demo import ROOT, TRANSFORMS, Proof

READINGS = "polyglot.readings"
ANOMALIES = "polyglot.anomalies"


def load_lang_bundle(lang: str) -> Bundle:
    if lang == "rust_wasm":
        src = TRANSFORMS / "anomaly_detector"
    else:
        src = TRANSFORMS / "polyglot_anomalies" / lang
    files = dict(Bundle.from_dir(src).files)
    manifest = json.loads(files["manifest.json"])
    manifest["target"] = ANOMALIES
    manifest["inputs"] = {"readings": READINGS}
    manifest.setdefault("schedule", "cron(*/5 * * * ? *)")
    files["manifest.json"] = json.dumps(manifest).encode()
    return Bundle(files)


def main() -> None:
    key = Ed25519PrivateKey.generate()
    trust = public_id(key.public_key())
    catalog, session = load_catalog(), spark()

    for name in (ANOMALIES, READINGS):
        if catalog.table_exists(name):
            catalog.drop_table(name)
    seed.create(catalog, READINGS, seed.readings(2_000, seed=42))

    p = Proof("Language-agnostic polyglot transforms on Iceberg branches")
    avail = runner.available_runtimes()
    p.check("All five runtimes are available in the executor image",
            all(avail.get(k) for k in ("sql", "wasm", "python", "node", "bash")),
            json.dumps(avail))

    # Establish `main` with Rust WASM first (single commit)
    rust_bundle = load_lang_bundle("rust_wasm")
    rust_signed = sign(rust_bundle, key)
    rust_res = runtime.run(catalog, rust_bundle, rust_signed)
    pins = pin_inputs(catalog, rust_bundle)
    p.check("Rust WASM builds the baseline table and attaches its signed Puffin bundle",
            rust_res.rows > 0 and tc.find(catalog.load_table(ANOMALIES)).verified({trust}).kind == "wasm",
            f"{rust_res.rows} anomalies in {sum(rust_res.timings_ms.values())} ms")

    branches = []
    timings = {"rust_wasm": sum(rust_res.timings_ms.values())}
    for lang in ("sql", "python", "node", "bash"):
        bundle = load_lang_bundle(lang)
        signed = sign(bundle, key)
        branch = f"lang_{lang}"
        t0 = time.perf_counter()
        if bundle.kind == "sql":
            res = sail.build(session, catalog, bundle, signed, branch, pins)
            res.rows = session.sql(f"SELECT COUNT(*) AS n FROM {ANOMALIES}.branch_{branch}").collect()[0].n
        else:
            res = runtime.build_on_branch(session, catalog, bundle, signed, branch, pins)
        took = round((time.perf_counter() - t0) * 1000)
        timings[lang] = took
        diff = ab.changed(session, ANOMALIES, branch)
        code = tc.find(catalog.load_table(ANOMALIES), res.snapshot_id).verified({trust})
        branches.append((lang, branch, diff, code.version, took))
        p.check(f"{lang.upper()} produces bit-for-bit identical rows to Rust WASM on branch {branch}",
                diff == 0 and code.version == bundle.version,
                f"diff={diff}, rows={res.rows}, {took} ms, version={code.version}")

    # Fast-forward Python branch to main and drop the other language branches
    sail.publish(session, ANOMALIES, "lang_python")
    for lang, branch, *_ in branches:
        if branch != "lang_python":
            session.sql(f"ALTER TABLE {ANOMALIES} DROP BRANCH {branch}").collect()
    current_code = tc.find(catalog.load_table(ANOMALIES)).verified({trust})
    p.check("Fast-forwarding a language branch swaps the table's active runtime atomically",
            current_code.runtime == "python"
            and list(catalog.load_table(ANOMALIES).metadata.refs) == ["main"],
            f"main now runs {current_code.version} ({current_code.runtime})")

    # Verify table-level cron schedule status (materialized view cadence)
    snap = catalog.load_table(ANOMALIES).current_snapshot()
    future = dt.datetime.fromtimestamp(snap.timestamp_ms / 1000.0, tz=dt.timezone.utc) + dt.timedelta(minutes=6)
    st_now = cron.status(current_code.schedule, snap.timestamp_ms)
    st_later = cron.status(current_code.schedule, snap.timestamp_ms, now=future)
    p.check("Manifest cron schedule tracks freshness and maps to AWS EventBridge",
            st_now["configured"] and not st_now["due"] and st_later["due"]
            and st_now["eventbridge"] == "cron(*/5 * * * ? *)",
            f"now.due={st_now['due']}, +6m.due={st_later['due']}, eb={st_now['eventbridge']}")

    (ROOT / "docs" / "results" / "polyglot.json").write_text(
        json.dumps({"title": p.title, "steps": p.steps, "timings_ms": timings}, indent=2) + "\n")
    print(f"\n{len(p.steps)} checks passed")


if __name__ == "__main__":
    main()
