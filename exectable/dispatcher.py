"""Storage events start jobs on Sail. This is the local stand-in for the AWS dispatcher.

Two kinds of event matter:
  1. a signed job file lands in the jobs bucket    -> run it
  2. a table that bundled tables read has changed  -> re-run the code found on those tables

It keeps no state. What to run, and whether it has run already, is read from the tables.

    python -m exectable.dispatcher --trust-file <file with a public key> --log <file>
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import queue
import re
import threading
import time
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError

from exectable import cron, product, runtime, sail, validate
from exectable import tablecode as tc
from exectable.bundle import Bundle, UntrustedBundle, from_job, verify
from exectable.common import GateFailed, pin_inputs, read_pins
from exectable.config import SAIL_REMOTE, load_catalog, s3fs_client

JOBS = "jobs"
COMMIT = re.compile(r"^(?P<table>[^/]+/[^/]+)/metadata/[^/]+\.metadata\.json$")
MAX_WEBHOOK_BYTES = 10 * 1024 * 1024  # 10 MiB cap on incoming webhook bodies


class Log:
    """One JSON object per line."""

    def __init__(self, path: Path):
        self.path = path

    def __call__(self, event: str, **fields) -> None:
        now = dt.datetime.now(dt.timezone.utc).isoformat()
        line = json.dumps({"time": now, "event": event, **fields})
        print(line, flush=True)
        with self.path.open("a", encoding="utf-8") as f:
            f.write(line + "\n")


class Dispatcher:
    def __init__(self, catalog: Catalog, trust_file: Path, log: Log):
        self.catalog, self.trust_file, self.log = catalog, trust_file, log
        self._lock_guard = threading.Lock()
        self._locks: dict[str, threading.Lock] = {}

    def _lock_for(self, key: str) -> threading.Lock:
        with self._lock_guard:
            return self._locks.setdefault(key, threading.Lock())

    @property
    def trusted(self) -> set[str]:
        return set(self.trust_file.read_text().split()) if self.trust_file.exists() else set()

    def handle(self, records: list[dict]) -> None:
        """Handle a batch, so that a burst of commits leads to one look at the tables."""
        changed = {}
        for record in records:
            key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
            if record["s3"]["bucket"]["name"] == JOBS:
                self.guard(lambda: self.job(key, record), key=key)
            elif match := COMMIT.match(key):
                changed[match["table"].replace("/", ".")] = (key, record)
        for name, (key, record) in changed.items():
            self.guard(lambda: self.commit(name, key, record), table=name)

    def guard(self, work, **context) -> None:
        """One bad file or table must not stop the dispatcher."""
        try:
            work()
        except UntrustedBundle as exc:
            self.log("refused", reason=str(exc), **context)
        except Exception as exc:
            self.log("failed", reason=f"{type(exc).__name__}: {exc}".splitlines()[0][:300], **context)

    def job(self, key: str, record: dict) -> None:
        source = {"trigger": "job", "key": key, "s3_request": request_id(record),
                  "etag": record["s3"]["object"].get("eTag")}
        self.log("event", **source)
        data = s3fs_client().cat_file(f"{JOBS}/{key}")
        payload, signed = from_job(data)
        bundle = verify(payload, signed, self.trusted)
        if self.is_current(bundle):
            return self.log("skipped", reason="these tables already hold this build", **source)
        self.run(bundle, signed, source)

    def is_current(self, bundle: Bundle) -> bool:
        """True if every output was built by this code from the inputs as they are now."""
        pins = pin_inputs(self.catalog, bundle)
        for target in bundle.targets:
            try:
                code = tc.find(self.catalog.load_table(target))
            except (NoSuchTableError, tc.NoCode):
                return False
            if code.properties["sha256"] != bundle.sha256 or external(bundle, code) != pins:
                return False
        return True

    def commit(self, name: str, key: str, record: dict) -> None:
        """An input may have moved. Find the tables that read it and refresh them."""
        stale: dict[str, tuple[Bundle, dict]] = {}
        for table_name, table, code in self.bundled_tables():
            try:
                bundle = code.verified(self.trusted)
            except UntrustedBundle as exc:
                self.log("refused", reason=str(exc), table=table_name)
                continue
            if name not in bundle.inputs.values():
                continue
            if table_name not in bundle.targets:
                self.log("refused", table=table_name,
                         reason=f"this code builds {', '.join(bundle.targets)}, not this table")
                continue
            stale[bundle.sha256] = (bundle, code.properties)
        if not stale:
            return
        source = {"trigger": "commit", "key": key, "table": name, "s3_request": request_id(record)}
        if not self.visible(name, key):
            return self.log("skipped", reason="that metadata file was never committed", **source)
        for bundle, signed in stale.values():
            held = [t for t in bundle.targets
                    if self.catalog.load_table(t).properties.get(tc.HOLD) == "true"]
            if held:
                self.log("skipped", reason=f"on hold: {', '.join(held)}", **source)
            elif self.split(bundle):
                self.log("refused", reason="its tables do not all carry this code", **source)
            elif self.is_current(bundle):
                self.log("skipped", reason="inputs have not moved", **source)
            else:
                self.log("event", **source)
                keep = ("sha256", "version", "kind", "signer", "signature")
                self.run(bundle, {k: signed[k] for k in keep}, source)

    def bundled_tables(self):
        for namespace in self.catalog.list_namespaces():
            for identifier in self.catalog.list_tables(namespace):
                try:
                    table = self.catalog.load_table(identifier)
                    code = tc.find(table)
                except Exception:  # no code, or a table this client cannot read
                    continue
                yield ".".join(identifier), table, code

    def tick_schedules(self) -> int:
        """Evaluate cron schedules on every bundled table and run those that are due."""
        triggered = 0
        seen: set[str] = set()
        for table_name, table, code in self.bundled_tables():
            try:
                bundle = code.verified(self.trusted)
            except UntrustedBundle as exc:
                self.log("refused", reason=str(exc), table=table_name)
                continue
            if bundle.sha256 in seen or not bundle.schedule:
                continue
            seen.add(bundle.sha256)
            if table_name not in bundle.targets:
                continue
            held = False
            for t in bundle.targets:
                try:
                    if self.catalog.load_table(t).properties.get(tc.HOLD) == "true":
                        held = True
                        break
                except NoSuchTableError:
                    continue
            if held:
                continue
            code_snap = table.metadata.snapshot_by_id(code.snapshot_id)
            if not cron.is_due(bundle.schedule, code_snap.timestamp_ms if code_snap else None):
                continue
            source = {"trigger": "cron", "schedule": bundle.schedule, "table": table_name}
            self.log("event", **source)
            keep = ("sha256", "version", "kind", "signer", "signature")
            self.run(bundle, {k: code.properties[k] for k in keep if k in code.properties}, source)
            triggered += 1
        return triggered

    def split(self, bundle: Bundle) -> bool:
        """Putting an old bundle back on one table of a schema must not rebuild the others."""
        for t in bundle.targets:
            try:
                if tc.find(self.catalog.load_table(t)).properties["sha256"] != bundle.sha256:
                    return True
            except (NoSuchTableError, tc.NoCode):
                return True
        return False

    def visible(self, name: str, key: str) -> bool:
        """The file is written just before the catalog commits it, so wait for the commit."""
        for _ in range(50):
            try:
                table = self.catalog.load_table(name)
            except NoSuchTableError:
                time.sleep(0.1)
                continue
            files = [table.metadata_location, *(e.metadata_file for e in table.metadata.metadata_log)]
            if any(f.endswith("/" + key) for f in files):
                return True
            time.sleep(0.1)
        return False

    def run(self, bundle: Bundle, signed: dict, source: dict) -> None:
        lock_key = ",".join(sorted(bundle.targets))
        with self._lock_for(lock_key):
            self._run_locked(bundle, signed, source)

    def _run_locked(self, bundle: Bundle, signed: dict, source: dict) -> None:
        from pyspark.sql import SparkSession

        run_id = uuid.uuid4().hex[:12]
        common = {"run": run_id, "version": bundle.version, "sha256": bundle.sha256}
        if bundle.kind in ("wasm", "exec"):
            self.log("started", engine=bundle.runtime or bundle.kind, targets=bundle.targets, **common, **source)
            try:
                done = runtime.run(self.catalog, bundle, signed)
            except GateFailed as exc:
                self.log("stopped", reason=str(exc), **common)
            except Exception as exc:
                self.log("failed", reason=f"{type(exc).__name__}: {exc}".splitlines()[0][:300], **common)
            else:
                self.log("published", snapshots={done.target: str(done.snapshot_id)},
                         rows={done.target: done.rows}, **common)
            return

        # One Sail session per run, so that Sail's own job records can be tied to it.
        spark = SparkSession.builder.remote(SAIL_REMOTE).create()
        self.log("started", sail_session=spark.session_id, targets=bundle.targets, **common, **source)
        try:
            if len(bundle.outputs) > 1 or "output" in signed or "outputs" in bundle.manifest:
                result = product.run(spark, self.catalog, bundle, signed, run_id)
                snapshots = {k: str(v) for k, v in result.snapshots.items()}
                rows = result.rows
            else:
                done = sail.run(spark, self.catalog, bundle, signed)
                snapshots = {done.target: str(done.snapshot_id)}
                rows = {done.target: done.rows}
            if bundle.after:
                for target in bundle.targets:
                    issues = validate.problems(spark, self.catalog, target, self.trusted)
                    if issues:
                        restored = validate.undo(spark, self.catalog, target)
                        self.log("rolled_back", table=target, snapshot=str(restored),
                                 problems=issues, **common)
                        return
        except GateFailed as exc:
            self.log("stopped", reason=str(exc), **common)
        except Exception as exc:
            self.log("failed", reason=f"{type(exc).__name__}: {exc}".splitlines()[0][:300], **common)
        else:
            self.log("published", snapshots=snapshots, rows=rows, **common)
        finally:
            try:
                spark.stop()
            except Exception:
                pass


def request_id(record: dict) -> str | None:
    return record.get("responseElements", {}).get("x-amz-request-id")


def external(bundle: Bundle, code: tc.AttachedCode) -> dict[str, int]:
    pins = read_pins(code.properties)
    return {alias: pins.get(alias) for alias in bundle.inputs}


def serve(events: queue.Queue, port: int) -> None:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path == "/tick":
                events.put({"__tick__": True})
                self.send_response(200)
                self.end_headers()
                return
            try:
                length = int(self.headers.get("Content-Length", 0))
            except ValueError:
                self.send_response(400)
                self.end_headers()
                return
            if length < 0 or length > MAX_WEBHOOK_BYTES:
                self.send_response(413)
                self.end_headers()
                return
            body = self.rfile.read(length)
            try:
                payload = json.loads(body or "{}")
            except json.JSONDecodeError:
                self.send_response(400)
                self.end_headers()
                return
            self.send_response(200)
            self.end_headers()
            for record in payload.get("Records") or []:
                events.put(record)

        def do_HEAD(self):  # MinIO checks that the endpoint is up
            self.send_response(200)
            self.end_headers()

        do_GET = do_HEAD

        def log_message(self, *args) -> None:
            pass

    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--trust-file", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--port", type=int, default=8091)
    parser.add_argument("--schedule-interval", type=float, default=30.0)
    args = parser.parse_args()
    events: queue.Queue = queue.Queue()
    threading.Thread(target=serve, args=(events, args.port), daemon=True).start()
    log = Log(args.log)
    dispatcher = Dispatcher(load_catalog(), args.trust_file, log)
    log("ready")
    last_tick = time.monotonic()
    while True:
        wait = max(0.5, args.schedule_interval - (time.monotonic() - last_tick))
        try:
            first = events.get(timeout=wait)
        except queue.Empty:
            dispatcher.guard(dispatcher.tick_schedules, trigger="cron")
            last_tick = time.monotonic()
            continue
        batch = [first]
        time.sleep(0.3)
        while not events.empty():
            batch.append(events.get())
        records = [item for item in batch if not item.get("__tick__")]
        if records:
            dispatcher.handle(records)
        if any(item.get("__tick__") for item in batch) or (time.monotonic() - last_tick) >= args.schedule_interval:
            dispatcher.guard(dispatcher.tick_schedules, trigger="cron")
            last_tick = time.monotonic()


if __name__ == "__main__":
    main()
