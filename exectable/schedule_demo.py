"""Proof for scheduled runs and A/B validation. Every claim is an assertion.

    docker compose -f deploy/compose.yaml --profile demo run --build --rm demo \
        python -W ignore -m exectable.schedule_demo
"""
from __future__ import annotations

import json
import subprocess
import sys
import time

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from exectable import ab, runtime, sail, seed
from exectable import tablecode as tc
from exectable.bundle import Bundle, public_id, sign
from exectable.config import load_catalog, spark
from exectable.demo import ROOT, TRANSFORMS, Proof

REVENUE, ANOMALIES = "sales.daily_revenue", "ops.anomalies"


def variant(path: str, **changes) -> Bundle:
    """A transform from the repo, pointed at this proof's own tables."""
    files = dict(Bundle.from_dir(TRANSFORMS / path).files)
    sql = changes.pop("sql", None)
    files["manifest.json"] = json.dumps({**json.loads(files["manifest.json"]), **changes}).encode()
    if sql:
        files["transform.sql"] = sql.encode()
    return Bundle(files)


def main() -> None:
    key, catalog, session = Ed25519PrivateKey.generate(), load_catalog(), spark()
    trust = public_id(key.public_key())
    for name in (REVENUE, ANOMALIES):
        if catalog.table_exists(name):
            catalog.drop_table(name)
    seed.create(catalog, "sales.orders", seed.orders())
    seed.create(catalog, "ops.readings", seed.readings())

    def revenue(path: str, **changes) -> Bundle:
        return variant(f"daily_revenue/{path}", target=REVENUE,
                       inputs={"orders": "sales.orders"}, **changes)

    def head(name: str) -> int:
        return catalog.load_table(name).current_snapshot().snapshot_id

    def version() -> str:
        return tc.find(catalog.load_table(REVENUE)).verified({trust}).version

    def total(where: str = "") -> float:
        return float(session.sql(f"SELECT SUM(revenue) AS t FROM {REVENUE}{where}").collect()[0].t)

    def fire(section: str) -> tuple[list[dict], float]:
        """What a scheduler does: start a process that knows a section and a key."""
        started = time.perf_counter()
        done = subprocess.run([sys.executable, "-W", "ignore", "-m", "exectable.wake", "--section",
                               section, "--trust", trust], capture_output=True, text=True, timeout=120)
        took = time.perf_counter() - started
        if done.returncode:
            raise SystemExit(done.stdout + done.stderr)
        return [json.loads(line) for line in done.stdout.splitlines() if line[:1] == "{"], took

    def engines(events: list[dict]) -> list[tuple[str, str]]:
        return [(e["table"], e["engine"]) for e in events if e["event"] == "refreshed"]

    live, detector = revenue("v1.0.0"), variant(
        "anomaly_detector", target=ANOMALIES, inputs={"readings": "ops.readings"})
    sail.run(session, catalog, live, sign(live, key))
    runtime.run(catalog, detector, sign(detector, key))

    p = Proof("Scheduled runs: start, work, stop")
    events, took = fire("sales")
    p.check("With nothing new, it exits without starting Sail",
            [e["event"] for e in events] == ["woke up", "done"], f"{took:.1f} s")

    catalog.load_table("sales.orders").append(seed.orders(5_000, seed=8))
    catalog.load_table("ops.readings").append(seed.readings(5_000, seed=9, start=20_000))
    before = head(ANOMALIES)
    events, took = fire("sales")
    started = next(e["ms"] for e in events if e["event"] == "sail started")
    p.check("With new orders, it starts its own Sail, runs the SQL found on the table and exits",
            engines(events) == [(REVENUE, "sail")] and events[-2]["event"] == "sail stopped",
            f"{took:.1f} s in all, {started} ms to start Sail")
    p.check("Only that section of the bucket was touched", head(ANOMALIES) == before)
    events, took = fire("ops")
    p.check("The other section has a WASM program, which runs without Sail",
            engines(events) == [(ANOMALIES, "wasm")]
            and not any(e["event"] == "sail started" for e in events), f"{took:.1f} s in all")
    p.check("Both results reproduce row for row from the code on the tables",
            sail.reproduces(session, catalog, REVENUE, head(REVENUE), {trust})
            and runtime.reproduces(catalog, ANOMALIES, {trust}))

    q = Proof("A/B validation on branches")
    good, main = total(), head(REVENUE)
    a = revenue("v1.1.0")  # drops the cancelled filter, and passes every gate
    b = revenue("v1.0.0", version="1.3.0", sql=live.entrypoint.decode().replace(
        "status <> 'cancelled'", "status = 'paid'"))  # a rewrite that should change nothing
    c = revenue("v1.2.0")
    ta, tb, tc_ = ab.trial(session, catalog, REVENUE, [(x, sign(x, key)) for x in (a, b, c)])
    q.check("Candidates are built next to the live table, which does not move",
            head(REVENUE) == main and total() == good)
    q.check("One passes every check, yet the comparison shows that every day changed",
            not ta.failures and ta.changed == 14,
            f"revenue {good:,.2f} -> {total(f'.branch_{ta.branch}'):,.2f}")
    q.check("One is a rewrite that gives exactly the same rows", not tb.failures and tb.changed == 0)
    q.check("One breaks a check and cannot be promoted", tc_.failures == ["not_null(revenue)"])
    ab.promote(session, REVENUE, tb, [ta, tc_])
    refs = list(catalog.load_table(REVENUE).metadata.refs)
    q.check("Promoting the winner makes its code live, and the other branches are gone",
            version() == "1.3.0" and total() == good and refs == ["main"])
    catalog.load_table("sales.orders").append(seed.orders(5_000, seed=10))
    events, _ = fire("sales")
    q.check("The next scheduled run uses the winner's code. Nobody told the scheduler",
            [e["version"] for e in events if e["event"] == "refreshed"] == ["1.3.0"])

    late, = ab.trial(session, catalog, REVENUE, [(live, sign(live, key))])
    catalog.load_table("sales.orders").append(seed.orders(5_000, seed=11))
    fire("sales")
    moved = head(REVENUE)
    try:
        ab.promote(session, REVENUE, late, [])
        refused = ""
    except Exception as exc:
        refused = str(exc).splitlines()[0]
    q.check("A candidate built before the latest refresh cannot overwrite it",
            bool(refused) and head(REVENUE) == moved, refused[:120])
    ab.drop(session, REVENUE, late)

    (ROOT / "docs" / "results" / "schedule.json").write_text(json.dumps(
        [{"title": x.title, "steps": x.steps} for x in (p, q)], indent=2) + "\n")
    print(f"\n{len(p.steps) + len(q.steps)} checks passed\nkey: {trust}")


if __name__ == "__main__":
    main()
