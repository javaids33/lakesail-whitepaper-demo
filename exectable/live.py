"""A page that drives product 1 on real Sail servers. Every number on it is queried live.

    docker compose -f deploy/compose.yaml --profile live up -d --build live
    open http://127.0.0.1:18090
"""
from __future__ import annotations

import json
import os
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from exectable import sail, seed
from exectable import tablecode as tc
from exectable.bundle import Bundle, public_id, sign
from exectable.common import GateFailed
from exectable.config import SAIL_REMOTE, load_catalog
from exectable.demo import TRANSFORMS

TARGET, ORDERS = "live.daily_revenue", "live.orders"
VERSIONS = ("1.0.0", "1.1.0", "1.2.0")
PATCHED_REMOTE = os.environ.get("EXT_SAIL_PATCHED_REMOTE")


class Recorder:
    """A Sail session that remembers the SQL it was sent, so the page can show it."""

    def __init__(self, session, log: list[str]):
        self.session, self.log = session, log

    def sql(self, query: str):
        self.log.append(query)
        return self.session.sql(query)

    def __getattr__(self, name: str):
        return getattr(self.session, name)


def connect(remote: str):
    from pyspark.sql import SparkSession

    return SparkSession.builder.remote(remote).create()


class Demo:
    page = Path(__file__).with_name("live.html")

    def __init__(self):
        self.actions = {"reset": self.reset, "release": self.release, "rollback": self.rollback,
                        "reproduce": self.reproduce, "orders": self.orders, "stats": self.stats}
        self.catalog = load_catalog()
        # A throwaway key, as in exectable.demo.
        self.key = Ed25519PrivateKey.generate()
        self.trusted = {public_id(self.key.public_key())}
        self.sails = {"stock": connect(SAIL_REMOTE)}
        if PATCHED_REMOTE:
            self.sails["patched"] = connect(PATCHED_REMOTE)
        self.reset([])

    def bundle(self, version: str) -> Bundle:
        """The repo's transform, pointed at this page's own tables."""
        files = dict(Bundle.from_dir(TRANSFORMS / "daily_revenue" / f"v{version}").files)
        manifest = json.loads(files["manifest.json"])
        manifest |= {"target": TARGET, "inputs": {"orders": ORDERS}}
        return Bundle({**files, "manifest.json": json.dumps(manifest).encode()})

    # Actions. Each returns one sentence about what happened.

    def reset(self, log: list[str]) -> str:
        if self.catalog.table_exists(TARGET):
            self.catalog.drop_table(TARGET)
        seed.create(self.catalog, ORDERS, seed.orders())
        self.appends = 0
        return "Fresh start: 100,000 orders, and no revenue table yet."

    def release(self, log: list[str], version: str) -> str:
        if version not in VERSIONS:
            raise ValueError(f"unknown version {version!r}")
        bundle = self.bundle(version)
        try:
            result = sail.run(Recorder(self.sails["stock"], log), self.catalog, bundle,
                              sign(bundle, self.key))
        except GateFailed as exc:
            return f"{version} broke the gate {exc}. It stayed on its branch and main did not move."
        return f"{version} is live: {result.rows} rows in {sum(result.timings_ms.values())} ms."

    def rollback(self, log: list[str], snapshot: str) -> str:
        started = time.perf_counter()
        sail.rollback(Recorder(self.sails["stock"], log), TARGET, int(snapshot))
        took = round((time.perf_counter() - started) * 1000)
        return f"One metadata commit, {took} ms, no job re-run. Rows and code moved together."

    def reproduce(self, log: list[str], snapshot: str) -> str:
        same = sail.reproduces(Recorder(self.sails["stock"], log), self.catalog, TARGET,
                               int(snapshot), self.trusted)
        return ("Re-ran the code found on that snapshot, on the inputs it was pinned to. "
                + ("Every row matches." if same else "The rows DIFFER."))

    def orders(self, log: list[str]) -> str:
        self.appends += 1
        self.catalog.load_table(ORDERS).append(seed.orders(5_000, seed=7 + self.appends))
        return "5,000 orders arrived. Old snapshots stay pinned to the orders they were built from."

    def stats(self, log: list[str], server: str) -> str:
        session = Recorder(self.sails[server], log)
        session.sql(f"CALL lake.system.compute_table_stats(table => '{TARGET}')").collect()
        try:
            found = tc.find(self.catalog.load_table(TARGET)).verified(self.trusted)
        except tc.NoCode:
            return "Statistics were computed, and the code was erased from the table."
        return f"Statistics were computed, and the table still carries code {found.version}."

    def state(self) -> dict:
        """Read everything back from the catalog and from Sail. Nothing is remembered here."""
        state = {"snapshots": [], "days": [], "servers": list(self.sails),
                 "orders": self.count(ORDERS)}
        if not self.catalog.table_exists(TARGET):
            return state
        try:
            table = self.catalog.load_table(TARGET)
        except Exception as exc:
            return {**state, "unreadable": str(exc).splitlines()[0][:300]}
        refs = {ref.snapshot_id: name for name, ref in table.metadata.refs.items()}
        main = table.metadata.refs.get("main")
        for snap in table.metadata.snapshots:
            total = self.sails["stock"].sql(
                f"SELECT SUM(revenue) AS t, COUNT(*) AS n, COUNT(revenue) = COUNT(*) AS ok "
                f"FROM {TARGET} VERSION AS OF {snap.snapshot_id}").collect()[0]
            if not total.n:
                continue  # the empty snapshot that creating the first branch leaves behind
            entry = {"id": str(snap.snapshot_id), "revenue": str(total.t) if total.ok else None,
                     "main": bool(main and main.snapshot_id == snap.snapshot_id),
                     "branch": refs.get(snap.snapshot_id),
                     "blobs": [b.type for b in tc.read_blobs(table, snap.snapshot_id)]}
            try:
                code = tc.find(table, snap.snapshot_id).verified(self.trusted)
                entry |= {"version": code.version, "sha": code.sha256[:12],
                          "sql": code.entrypoint.decode()}
            except tc.NoCode as exc:
                entry["missing"] = str(exc)
            state["snapshots"].append(entry)
        if main:
            state["days"] = [
                {"day": str(r.day), "revenue": str(r.revenue)} for r in self.sails["stock"].sql(
                    f"SELECT day, revenue FROM {TARGET} ORDER BY day").collect()]
        return state

    def count(self, name: str) -> int:
        return self.sails["stock"].sql(f"SELECT COUNT(*) AS n FROM {name}").collect()[0].n


def handler(demo) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/":
                self.reply(200, "text/html; charset=utf-8", demo.page.read_bytes())
            elif self.path == "/state":
                self.json(200, demo.state())
            else:
                self.json(404, {"error": "not found"})

        def do_POST(self):
            # A JSON content type makes a browser ask first, so other sites cannot post here.
            ctype = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
            if ctype != "application/json":
                return self.json(415, {"error": "send JSON"})
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            action = body.pop("action", None)
            if action not in demo.actions:
                return self.json(400, {"error": f"unknown action {action!r}"})
            log: list[str] = []
            try:
                said = demo.actions[action](log, **body)
                self.json(200, {"said": said, "sql": log, "state": demo.state()})
            except Exception as exc:
                self.json(500, {"said": f"Failed: {str(exc).splitlines()[0][:300]}", "sql": log})

        def json(self, status: int, body: dict) -> None:
            self.reply(status, "application/json", json.dumps(body).encode())

        def reply(self, status: int, kind: str, body: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args) -> None:
            pass

    return Handler


def serve(demo) -> None:
    address = (sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1", 8090)
    server = HTTPServer(address, handler(demo))  # one request at a time, on purpose
    print("ready on port", address[1], flush=True)
    server.serve_forever()


if __name__ == "__main__":
    serve(Demo())
