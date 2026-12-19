"""A page that drops jobs in S3 and shows what each system recorded about them.

    docker compose -f deploy/compose.yaml -f deploy/trigger.yaml up -d --build triggered
    open http://127.0.0.1:18091
"""
from __future__ import annotations

import json
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from exectable import e2e, product, seed
from exectable import tablecode as tc
from exectable.bundle import Bundle, public_id, sign, to_job
from exectable.config import load_catalog, spark
from exectable.demo import TRANSFORMS, Proof
from exectable.live import serve

BAD = "SELECT order_id, day, amount FROM {{orders}}"


class Collect(Proof):
    """Keeps every result, so a failed check is shown instead of stopping the page."""

    def __init__(self):
        self.steps = []

    def check(self, claim: str, ok: bool, detail: str = "") -> None:
        self.steps.append({"claim": claim, "ok": bool(ok), "detail": detail})


class Triggered:
    page = Path(__file__).with_name("triggered.html")

    def __init__(self):
        self.catalog, self.session, self.s3 = load_catalog(), spark(), e2e.s3_client()
        self.key = Ed25519PrivateKey.generate()
        e2e.TRUST.write_text(public_id(self.key.public_key()))
        e2e.subscribe(self.s3)
        self.mart = Bundle.from_dir(TRANSFORMS / "shop_mart" / "v1.0.0")
        self.actions = {"reset": self.reset, "drop": self.drop, "orders": self.orders,
                        "rollback": self.rollback, "release_hold": self.release_hold}
        self.reset([])

    def reset(self, log: list[str]) -> str:
        for name in [*self.mart.targets, "mart.unrelated"]:
            if self.catalog.table_exists(name):
                self.catalog.drop_table(name)
        for item in self.s3.list_objects_v2(Bucket="jobs").get("Contents", []):
            self.s3.delete_object(Bucket="jobs", Key=item["Key"])
        watch = e2e.Watch()
        seed.create(self.catalog, "raw.orders", seed.orders())
        self.next_id, self.jobs, self.last = 100_000, {}, None
        watch.settle(1)
        self.since = len(e2e.read_log("dispatcher.ndjson"))
        return "Fresh start: 100,000 orders, an empty jobs bucket and no mart tables."

    def finish(self, watch: e2e.Watch) -> dict:
        done = watch.wait(lambda e: e["event"] in e2e.DONE, "the dispatcher")
        if done["event"] == "published":
            self.last = done
        return done

    def drop(self, log: list[str], kind: str) -> str:
        bundle, signer = self.mart, self.key
        if kind == "bad":
            manifest = json.dumps({**bundle.manifest, "version": "1.1.0"}).encode()
            bundle = Bundle({**bundle.files, "manifest.json": manifest, "clean_orders.sql": BAD.encode()})
        elif kind == "stranger":
            signer = Ed25519PrivateKey.generate()
        watch = e2e.Watch()
        key = f"inbox/{kind}.job"
        etag = self.s3.put_object(Bucket="jobs", Key=key, Body=to_job(bundle, sign(bundle, signer)))["ETag"]
        self.jobs[key] = {"key": key, "etag": etag.strip('"'), "sha256": bundle.sha256}
        done = self.finish(watch)
        return {"published": f"s3://jobs/{key} started run {done.get('run')} on Sail. Three tables published.",
                }.get(done["event"], f"The dispatcher {done['event']} it: {done.get('reason')}.")

    def orders(self, log: list[str]) -> str:
        watch = e2e.Watch()
        ids = seed.ids(self.next_id, 5_000)
        self.catalog.load_table("raw.orders").append(
            seed.orders(5_000, seed=self.next_id).set_column(0, "order_id", ids))
        self.next_id += 5_000
        if not self.catalog.table_exists(self.mart.targets[0]):
            return "5,000 orders committed. No table carries code that reads them yet."
        done = self.finish(watch)
        if done["event"] == "published":
            return f"The commit to raw.orders started run {done['run']}, from the code on the tables."
        return f"The commit was noticed, and the dispatcher {done['event']} it: {done.get('reason')}."

    def rollback(self, log: list[str], run: str) -> str:
        product.rollback(self.session, self.catalog, self.mart.targets, run)
        self.last = next(e for e in e2e.read_log("dispatcher.ndjson")
                         if e.get("run") == run and e["event"] == "published")
        return f"All three tables are back at run {run}, rows and code, and on hold."

    def release_hold(self, log: list[str]) -> str:
        product.hold(self.catalog, self.mart.targets, on=False)
        return "The hold is off. The next commit to the orders refreshes the schema again."

    def state(self) -> dict:
        tables = []
        for name in self.mart.targets:
            if not self.catalog.table_exists(name):
                continue
            table = self.catalog.load_table(name)
            snapshot = table.current_snapshot()
            try:
                version = tc.find(table).verified(
                    set(e2e.TRUST.read_text().split())).version
            except tc.NoCode:
                version = None
            summary = snapshot.summary.additional_properties if snapshot else {}
            tables.append({"name": name, "version": version, "run": summary.get(tc.SUMMARY_RUN),
                           "rows": int(summary.get("total-records", 0)),
                           "held": table.properties.get(tc.HOLD) == "true"})
        entries = e2e.read_log("dispatcher.ndjson")[self.since:]
        runs = [{"run": e["run"], "version": e["version"], "time": e["time"]}
                for e in entries if e["event"] == "published"]
        return {"tables": tables, "runs": runs, "evidence": self.evidence() if self.last else None,
                "log": [{k: e.get(k) for k in ("time", "event", "reason", "run", "trigger", "key")}
                        for e in entries][-12:],
                "objects": [o["Key"] for o in self.s3.list_objects_v2(Bucket="jobs").get("Contents", [])]}

    def evidence(self) -> dict:
        """The five records of the latest run, put on one clock, and the checks between them."""
        run, checks = self.last, Collect()
        started = next(e for e in e2e.read_log("dispatcher.ndjson")
                       if e.get("run") == run["run"] and e["event"] == "started")
        job = self.jobs.get(started["key"]) if started["trigger"] == "job" else None
        if job and job["etag"] != started["etag"]:
            job = None  # the file was replaced since
        e2e.cross_check(checks, self.catalog, self.session, run, self.mart.targets, job)
        begin, end = e2e.when(started["time"]), e2e.when(run["time"])
        events = [(begin, "Dispatcher", f"started run {run['run']}"),
                  (end, "Dispatcher", "published " + ", ".join(
                      f"{k.split('.')[1]} {v:,}" for k, v in run["rows"].items()) + " rows")]
        puts = []
        for e in e2e.read_log("s3.ndjson"):
            api = e.get("api", {})
            if api.get("name") != "PutObject" or api.get("statusCode") != 200:
                continue
            at, path = e2e.when(e["time"]), f"{api['bucket']}/{api['object']}"
            if e.get("requestID") == started["s3_request"]:
                events.append((at, "S3 log", f"PUT {path}, request {e['requestID']}"))
            elif begin <= at <= end and api["object"].startswith("mart/"):
                puts.append(at)
        if puts:
            events.append((min(puts), "S3 log", f"first of {len(puts)} files written under warehouse/mart/"))
        session = self.session.sql("SELECT session_id AS id FROM system.session.sessions "
                                   f"WHERE client_session_id = '{started['sail_session']}'").collect()
        if session:
            jobs = self.session.sql(
                "SELECT CAST(created_at AS DOUBLE) AS a, CAST(stopped_at AS DOUBLE) AS b "
                f"FROM system.execution.jobs WHERE session_id = '{session[0].id}'").collect()
            events.append((min(j.a for j in jobs), "Sail", f"first of {len(jobs)} jobs"))
            events.append((max(j.b for j in jobs), "Sail", "last job ended"))
        for name, snapshot_id in run["snapshots"].items():
            snapshot = self.catalog.load_table(name).metadata.snapshot_by_id(int(snapshot_id))
            events.append((snapshot.timestamp_ms / 1000, "Catalog", f"{name} snapshot {snapshot_id}"))
        zero = min(at for at, _, _ in events)
        return {"run": run["run"], "sha": run["sha256"], "checks": checks.steps, "timeline": [
            {"ms": round((at - zero) * 1000), "source": source, "text": text}
            for at, source, text in sorted(events)]}


if __name__ == "__main__":
    serve(Triggered())
