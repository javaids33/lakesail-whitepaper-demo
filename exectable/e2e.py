"""End to end: a job dropped in S3 runs on Sail, and five separate records of it must agree.

    docker compose -f deploy/compose.yaml -f deploy/trigger.yaml run --build --rm e2e

The records are S3's audit log, the dispatcher's log, Sail's system tables, the Iceberg
catalog, and the code stored in the table files.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import time
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from exectable import product, seed
from exectable import tablecode as tc
from exectable.bundle import Bundle, public_id, sign, to_job
from exectable.common import blob_properties
from exectable.config import ACCESS_KEY, REGION, S3_ENDPOINT, SECRET_KEY, load_catalog, spark
from exectable.demo import ROOT, TRANSFORMS, Proof

LOGS, TRUST = Path("/logs"), Path("/trust/keys")
DONE = {"published", "stopped", "failed", "refused", "skipped"}


def s3_client():
    import botocore.session

    return botocore.session.get_session().create_client(
        "s3", endpoint_url=S3_ENDPOINT, region_name=REGION,
        aws_access_key_id=ACCESS_KEY, aws_secret_access_key=SECRET_KEY)


def subscribe(s3) -> None:
    """Ask the store to announce new job files and new table commits."""
    arn = f"arn:minio:sqs:{REGION}:SAIL:webhook"
    for bucket, suffix in (("jobs", ".job"), ("warehouse", ".metadata.json")):
        s3.put_bucket_notification_configuration(
            Bucket=bucket, NotificationConfiguration={"QueueConfigurations": [{
                "QueueArn": arn, "Events": ["s3:ObjectCreated:*"],
                "Filter": {"Key": {"FilterRules": [{"Name": "suffix", "Value": suffix}]}}}]})


def read_log(name: str) -> list[dict]:
    path = LOGS / name
    lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
    return [json.loads(line) for line in lines if line.strip()]


def when(text: str) -> float:
    """Seconds since the epoch. MinIO writes nanoseconds, which Python cannot parse."""
    head, _, tail = text.replace("Z", "+00:00").partition(".")
    digits = tail.split("+")[0][:6].ljust(6, "0") if tail else "000000"
    return dt.datetime.fromisoformat(f"{head.split('+')[0]}.{digits}+00:00").timestamp()


class Watch:
    """Reads what the dispatcher wrote since a point in time."""

    def __init__(self):
        self.start = len(read_log("dispatcher.ndjson"))

    def entries(self) -> list[dict]:
        return read_log("dispatcher.ndjson")[self.start:]

    def wait(self, match, what: str, seconds: float = 60) -> dict:
        deadline = time.time() + seconds
        while time.time() < deadline:
            if found := next((e for e in self.entries() if match(e)), None):
                return found
            time.sleep(0.2)
        raise SystemExit(f"timed out waiting for {what}. Dispatcher said: {self.entries()}")

    def settle(self, quiet: float = 3) -> list[dict]:
        """Wait until nothing new is logged, so that "nothing ran" means something."""
        seen, since = -1, time.time()
        while time.time() - since < quiet:
            if len(now := self.entries()) != seen:
                seen, since = len(now), time.time()
            time.sleep(0.2)
        return self.entries()


def cross_check(p: Proof, catalog, session, run: dict, targets: list[str], job: dict | None) -> None:
    """Compare the five records of one run. `run` is the dispatcher's `published` entry."""
    ours = [e for e in read_log("dispatcher.ndjson") if e.get("run") == run["run"]]
    started = next(e for e in ours if e["event"] == "started")
    begin, end = when(started["time"]), when(run["time"])
    audit = [e for e in read_log("s3.ndjson") if e.get("api", {}).get("statusCode") == 200]
    puts = {f"s3://{e['api']['bucket']}/{e['api']['object']}": e for e in audit
            if e["api"]["name"] in ("PutObject", "CompleteMultipartUpload")}

    if job:
        put = puts[f"s3://jobs/{job['key']}"]
        p.check("S3's own log and the dispatcher name the same upload",
                put["requestID"] == started["s3_request"] and job["etag"] == started["etag"],
                f"request {started['s3_request']}, etag {job['etag'][:12]}")

    tables = {t: catalog.load_table(t) for t in targets}
    snaps = {t: table.current_snapshot() for t, table in tables.items()}
    summaries = {t: s.summary.additional_properties for t, s in snaps.items()}
    p.check("The catalog's current snapshots are the ones the dispatcher says it published",
            all(str(snaps[t].snapshot_id) == run["snapshots"][t]
                and summaries[t][tc.SUMMARY_RUN] == run["run"] for t in targets),
            f"{len(targets)} tables, run {run['run']}")

    codes = {t: tc.find(table) for t, table in tables.items()}
    hashes = {hashlib.sha256(c.payload).hexdigest() for c in codes.values()}
    hashes |= {s[tc.SUMMARY_SHA] for s in summaries.values()} | {run["sha256"]}
    hashes |= {job["sha256"]} if job else set()
    p.check("The code has one hash in the job, the dispatcher log, every snapshot and every table file",
            len(hashes) == 1, run["sha256"][:16])

    rows = session.sql(
        "SELECT s.session_id AS id FROM system.session.sessions s "
        f"WHERE s.client_session_id = '{started['sail_session']}'").collect()
    jobs = session.sql(
        "SELECT status, CAST(created_at AS DOUBLE) AS a, CAST(stopped_at AS DOUBLE) AS b "
        f"FROM system.execution.jobs WHERE session_id = '{rows[0].id}'").collect() if rows else []
    tasks = session.sql(
        "SELECT COUNT(*) AS n FROM system.execution.tasks "
        f"WHERE session_id = '{rows[0].id}'").collect()[0].n if rows else 0
    p.check("Sail recorded the work, all of it succeeded, and it falls inside the dispatcher's times",
            len(jobs) >= len(targets) and {j.status for j in jobs} == {"SUCCEEDED"}
            and all(begin - 0.05 <= j.a and j.b <= end + 0.05 for j in jobs),
            f"{len(jobs)} jobs, {tasks} tasks")

    used = set()
    for t, table in tables.items():
        snapshot = snaps[t]
        stats = tc.existing_stats(table, snapshot.snapshot_id)
        manifests = snapshot.manifests(table.io)
        used |= {snapshot.manifest_list, stats.statistics_path}
        used |= {m.manifest_path for m in manifests if m.added_snapshot_id == snapshot.snapshot_id}
        used |= {task.file.file_path for task in table.scan().plan_files()}
    missing = sorted(u for u in used if u not in puts)
    inside = [u for u in used if u in puts and begin - 0.05 <= when(puts[u]["time"]) <= end + 0.5]
    p.check("S3 logged a successful write for every file the new snapshots use, during the run",
            not missing and len(inside) == len(used), f"{len(used)} files{' missing ' + str(missing[:2]) if missing else ''}")

    counts = {t: (run["rows"][t], int(summaries[t]["total-records"]),
                  session.sql(f"SELECT COUNT(*) AS n FROM {t}").collect()[0].n,
                  tables[t].scan().to_arrow().num_rows) for t in targets}
    p.check("The dispatcher, the catalog, Sail and PyIceberg count the same rows",
            all(len(set(c)) == 1 for c in counts.values()),
            ", ".join(f"{t.split('.')[1]} {c[0]:,}" for t, c in counts.items()))
    trigger = when(puts[f"s3://{'jobs' if job else 'warehouse'}/{started['key']}"]["time"])
    commits = [s.timestamp_ms / 1000 for s in snaps.values()]
    p.check("The clocks agree on the order: upload, start, commits, published",
            trigger <= begin <= min(commits) and max(commits) <= end,
            f"upload to published {end - trigger:.1f} s")


class Silent(Proof):
    """Stops at the first failed check, like Proof, but prints nothing."""

    def __init__(self):
        self.steps = []

    def check(self, claim: str, ok: bool, detail: str = "") -> None:
        if not ok:
            raise SystemExit(claim)


def notices(change, *args) -> str:
    """Change what one log says and return the check that objects, or nothing if none does."""
    global read_log
    honest = read_log
    read_log = lambda name: change(name, honest(name))  # noqa: E731
    try:
        cross_check(Silent(), *args)
        return ""
    except SystemExit as exc:
        return str(exc)
    finally:
        read_log = honest


def main() -> None:
    key, stranger = Ed25519PrivateKey.generate(), Ed25519PrivateKey.generate()
    trusted = {public_id(key.public_key())}
    TRUST.write_text("\n".join(trusted))
    catalog, session, s3 = load_catalog(), spark(), s3_client()
    subscribe(s3)
    mart = Bundle.from_dir(TRANSFORMS / "shop_mart" / "v1.0.0")
    targets = mart.targets
    for name in [*targets, "mart.unrelated"]:
        if catalog.table_exists(name):
            catalog.drop_table(name)
    seed.create(catalog, "raw.orders", seed.orders())
    Watch().settle()

    def drop(bundle: Bundle, signer=key, name: str | None = None) -> dict:
        path = f"inbox/{name or bundle.version}.job"
        etag = s3.put_object(Bucket="jobs", Key=path, Body=to_job(bundle, sign(bundle, signer)))["ETag"]
        return {"key": path, "etag": etag.strip('"'), "sha256": bundle.sha256}

    def variant(version: str, **files: str) -> Bundle:
        manifest = {**mart.manifest, "version": version}
        changed = {name.replace("_sql", ".sql"): text.encode() for name, text in files.items()}
        return Bundle({**mart.files, "manifest.json": json.dumps(manifest).encode(), **changed})

    def heads() -> dict[str, int]:
        return {t: catalog.load_table(t).current_snapshot().snapshot_id for t in targets}

    def version() -> set[str]:
        return {tc.find(catalog.load_table(t)).verified(trusted).version for t in targets}

    def revenue() -> float:
        return float(session.sql("SELECT SUM(revenue) AS t FROM mart.daily_revenue").collect()[0].t)

    p = Proof("A job dropped in S3 builds a schema on LakeSail")
    watch = Watch()
    job = drop(mart)
    first = watch.wait(lambda e: e["event"] in DONE, "the first run")
    p.check("Dropping one signed file in a bucket built three tables", first["event"] == "published",
            first.get("reason", ", ".join(targets)))
    cross_check(p, catalog, session, first, targets, job)
    good, after_first = revenue(), heads()

    q = Proof("New data refreshes the schema, with the job file deleted")
    s3.delete_object(Bucket="jobs", Key=job["key"])
    watch.settle()
    watch = Watch()
    catalog.load_table("raw.orders").append(seed.orders(5_000, seed=8).set_column(
        0, "order_id", seed.ids(100_000, 5_000)))
    second = watch.wait(lambda e: e["event"] in DONE and e.get("run"), "the refresh")
    q.check("A commit to the input started one run, using only the code on the tables",
            second["event"] == "published" and second["sha256"] == mart.sha256 and revenue() > good)
    cross_check(q, catalog, session, second, targets, None)
    log = watch.settle()
    q.check("The run's own commits did not start another run",
            sum(e["event"] == "started" for e in log) == 1)
    q.check("Every table reproduces row for row from the code and inputs it names",
            all(product.reproduces(session, catalog, t, trusted) for t in targets))

    r = Proof("What must not happen does not happen")
    before, watch = heads(), Watch()
    drop(mart, name="again")
    skipped = watch.wait(lambda e: e["event"] in DONE, "the duplicate")
    r.check("The same job dropped twice does no work", skipped["event"] == "skipped" and heads() == before,
            skipped.get("reason", ""))
    watch = Watch()
    drop(variant("6.6.6"), signer=stranger)
    refused = watch.wait(lambda e: e["event"] in DONE, "the stranger's job")
    r.check("A job signed by a stranger never reaches Sail",
            refused["event"] == "refused" and heads() == before
            and not any(e["event"] == "started" for e in watch.settle()), refused["reason"])
    watch = Watch()
    s3.put_object(Bucket="jobs", Key="inbox/garbage.job", Body=b"not a job")
    garbage = watch.wait(lambda e: e["event"] in DONE, "the garbage file")
    r.check("A garbage file is refused and the dispatcher keeps running",
            garbage["event"] == "refused", garbage["reason"])
    watch = Watch()
    drop(variant("1.1.0", order_sizes_sql="SELECT 'all' AS size, COUNT(*) AS orders, "
                 "CAST(NULL AS DECIMAL(18, 2)) AS revenue FROM {{clean_orders}}"))
    stopped = watch.wait(lambda e: e["event"] in DONE, "the failing release")
    r.check("If one table of three breaks a gate, none of the three changes",
            stopped["event"] == "stopped" and heads() == before, stopped["reason"])
    watch = Watch()
    planted = catalog.create_table("mart.unrelated", schema=seed.orders(1).schema)
    planted.append(seed.orders(1))
    tc.attach(planted, planted.current_snapshot().snapshot_id, mart.packed,
              {**blob_properties(sign(mart, key), {"orders": 0}), "output": "clean_orders"})
    catalog.load_table("raw.orders").append(seed.orders(1).set_column(0, "order_id", seed.ids(105_000, 1)))
    third = watch.wait(lambda e: e["event"] in DONE and e.get("run"), "the refresh beside a planted table")
    log = watch.settle()
    r.check("Validly signed code copied to an unrelated table is refused",
            any(e["event"] == "refused" and e.get("table") == "mart.unrelated" for e in log)
            and third["event"] == "published"
            and sum(e["event"] == "started" for e in log) == 1,
            next((e["reason"] for e in log if e["event"] == "refused"), ""))
    catalog.drop_table("mart.unrelated")

    s = Proof("A whole schema rolls back, and stays rolled back")
    right, watch = revenue(), Watch()
    drop(variant("1.2.0", clean_orders_sql="SELECT order_id, day, amount FROM {{orders}}"))
    bad = watch.wait(lambda e: e["event"] in DONE, "the bad release")
    s.check("A bad release passes every gate and reaches all three tables",
            bad["event"] == "published" and version() == {"1.2.0"} and revenue() > right,
            f"revenue {right:,.2f} -> {revenue():,.2f}")
    watch.settle()
    started = time.perf_counter()
    product.rollback(session, catalog, targets, third["run"])
    took = round((time.perf_counter() - started) * 1000)
    s.check("One call returns rows and code of all three tables to the run before",
            version() == {"1.0.0"} and revenue() == right
            and {t: str(v) for t, v in heads().items()} == third["snapshots"], f"{took} ms")
    held, watch = heads(), Watch()
    catalog.load_table("raw.orders").append(seed.orders(1).set_column(0, "order_id", seed.ids(105_001, 1)))
    on_hold = watch.wait(lambda e: e["event"] in DONE, "the held refresh")
    watch.settle()
    s.check("New data does not undo the rollback while the schema is on hold",
            on_hold["event"] == "skipped" and "on hold" in on_hold["reason"] and heads() == held)
    watch = Watch()
    product.hold(catalog, targets, on=False)
    catalog.load_table("raw.orders").append(seed.orders(1).set_column(0, "order_id", seed.ids(105_002, 1)))
    resumed = watch.wait(lambda e: e["event"] in DONE and e.get("run"), "the resumed refresh")
    s.check("After release, refreshes continue with the restored code, not the bad one",
            resumed["event"] == "published" and resumed["version"] == "1.0.0" and version() == {"1.0.0"})
    cross_check(s, catalog, session, resumed, targets, None)

    t = Proof("The cross-check notices when a record is changed")
    args = (catalog, session, resumed, targets, None)
    file = catalog.load_table(targets[0]).current_snapshot().manifest_list.removeprefix("s3://warehouse/")

    def edit(**fields):
        return lambda name, log: [
            {**e, **fields} if e.get("run") == resumed["run"] and e["event"] == "started" else e for e in log]

    t.check("The untouched records agree", notices(lambda name, log: log, *args) == "")
    for what, found in {
        "One file write removed from the S3 log": notices(
            lambda name, log: [e for e in log if e.get("api", {}).get("object") != file], *args),
        "The dispatcher claims a different Sail session": notices(edit(sail_session="none"), *args),
        "The dispatcher claims it started a minute later": notices(
            edit(time=dt.datetime.fromtimestamp(when(resumed["time"]) + 60, dt.timezone.utc).isoformat()), *args),
        "The dispatcher reports one row too many": notices(
            lambda name, log: log, catalog, session,
            {**resumed, "rows": {**resumed["rows"], targets[0]: resumed["rows"][targets[0]] + 1}}, targets, None),
        "The dispatcher reports another code hash": notices(
            lambda name, log: log, catalog, session, {**resumed, "sha256": "0" * 64}, targets, None),
    }.items():
        t.check(f"{what}: caught", bool(found), found)

    proofs = [p, q, r, s, t]
    print(f"\n{sum(len(x.steps) for x in proofs)} checks passed")
    (ROOT / "docs" / "results" / "e2e.json").write_text(json.dumps(
        [{"title": x.title, "steps": x.steps} for x in proofs], indent=2) + "\n")


if __name__ == "__main__":
    main()
