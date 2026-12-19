"""Does the code survive other engines? One fresh table per operation, results measured.

    python -m exectable.interop sail pyiceberg
    python -m exectable.interop trino          (separate process: gRPC clients dislike fork)
    python -m exectable.interop spark
"""
from __future__ import annotations

import json
import subprocess
import sys
import urllib.request
import uuid
from pathlib import Path

import pyarrow as pa

from exectable import puffin
from exectable import tablecode as tc
from exectable.config import CATALOG_URI, load_catalog, s3fs_client, spark

ROOT = Path(__file__).resolve().parent.parent
PAYLOAD = b"code bundle stand-in"


def rest(method: str, path: str, body: dict | None = None) -> dict:
    request = urllib.request.Request(
        f"{CATALOG_URI}/v1/{path}", method=method,
        data=json.dumps(body).encode() if body else None,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request) as response:
        return json.loads(response.read() or "{}")


def make(catalog, listed: bool) -> str:
    """Table with code attached, plus a loose `binary/` file as in the original whitepaper.

    `listed` also names the blob in table metadata, not only in the Puffin footer.
    """
    name = f"t_{uuid.uuid4().hex[:8]}"
    data = pa.table({"id": pa.array([1, 2, 3], pa.int32()), "name": ["a", "b", "c"]})
    table = catalog.create_table(f"interop.{name}", schema=data.schema)
    table.append(data)
    table.append(data)
    snapshot = table.current_snapshot()
    stats = tc.build_stats(table, snapshot, PAYLOAD, {"sha256": "x"})
    entry = stats.model_dump(by_alias=True, exclude_none=True)
    if listed:
        entry["blob-metadata"] = [{
            "type": tc.BLOB_TYPE, "snapshot-id": snapshot.snapshot_id,
            "sequence-number": snapshot.sequence_number, "fields": [],
            "properties": {"sha256": "x"},
        }]
    rest("POST", f"namespaces/interop/tables/{name}", {
        "requirements": [],
        "updates": [{"action": "set-statistics", "snapshot-id": snapshot.snapshot_id,
                     "statistics": entry}],
    })
    s3fs_client().pipe(f"{table.location().removeprefix('s3://')}/binary/bin-demo", b"\x7fELF")
    return name


def inspect(name: str) -> dict[str, bool]:
    """Read state over plain REST, so no client's parser can hide or fail on it."""
    metadata = rest("GET", f"namespaces/interop/tables/{name}")["metadata"]
    fs = s3fs_client()
    fs.invalidate_cache()
    blobs: list[puffin.Blob] = []
    for entry in metadata.get("statistics", []):
        path = entry["statistics-path"].removeprefix("s3://")
        if fs.exists(path):
            blobs += puffin.read(fs.cat_file(path))
    return {
        "code_survives": any(b.type == tc.BLOB_TYPE and b.payload == PAYLOAD for b in blobs),
        "binary_dir_survives": fs.exists(
            f"{metadata['location'].removeprefix('s3://')}/binary/bin-demo"),
    }


def sail_ops() -> dict:
    session = spark()

    def call(query: str):
        return lambda t: session.sql(query.format(t=f"interop.{t}")).collect()

    return {
        "read": call("SELECT * FROM {t}"),
        "compute_table_stats": call("CALL lake.system.compute_table_stats(table => '{t}')"),
        "rewrite_data_files": call(
            "CALL lake.system.rewrite_data_files(table => '{t}', options => map('rewrite-all','true'))"),
        "expire_snapshots": call("CALL lake.system.expire_snapshots(table => '{t}', retain_last => 1)"),
    }


def trino_ops() -> dict:
    def call(query: str):
        def run(t: str) -> None:
            statement = query.format(t=f"lake.interop.{t}")
            done = subprocess.run(
                ["docker", "exec", "exectable-trino-1", "trino", "--execute", statement],
                capture_output=True, text=True)
            if done.returncode:
                output = (done.stderr or done.stdout).strip() or "no output"
                raise RuntimeError(f"exit {done.returncode}: {output.splitlines()[-1]}")
        return run

    return {
        "read": call("SELECT * FROM {t}"),
        "ANALYZE": call("ANALYZE {t}"),
        "optimize": call("ALTER TABLE {t} EXECUTE optimize"),
        "expire_snapshots": call("ALTER TABLE {t} EXECUTE expire_snapshots(retention_threshold => '0s')"),
        "remove_orphan_files": call(
            "ALTER TABLE {t} EXECUTE remove_orphan_files(retention_threshold => '0s')"),
    }


def spark_batch(names: dict[str, dict[str, str]]) -> dict[str, str | None]:
    """Run every Spark operation in one container, because a JVM start per call is slow."""
    script = ROOT / "deploy" / "spark_ops.py"
    done = subprocess.run(
        [str(ROOT / "scripts" / "spark.sh"), str(script), json.dumps(names)],
        capture_output=True, text=True)
    line = next((x for x in done.stdout.splitlines() if x.startswith("RESULT ")), None)
    if line is None:
        raise RuntimeError(done.stderr[-2000:])
    return json.loads(line.removeprefix("RESULT "))


SPARK_OPS = ["read", "compute_table_stats", "rewrite_data_files", "expire_snapshots",
             "remove_orphan_files"]


def pyiceberg_ops() -> dict:
    return {"load and read": lambda t: load_catalog().load_table(f"interop.{t}").scan().to_arrow()}


def measure(operation, name: str) -> dict:
    try:
        operation(name)
        error = None
    except Exception as exc:  # the failure is the measurement
        error = str(exc).strip().splitlines()[0][:200]
    return {"error": error, **inspect(name)}


def main() -> None:
    catalog = load_catalog()
    catalog.create_namespace_if_not_exists("interop")
    out = ROOT / "docs" / "results" / "interop.json"
    results = json.loads(out.read_text()) if out.exists() else {}
    for engine in sys.argv[1:]:
        if engine == "spark":
            names = {op: {"footer_only": make(catalog, False), "listed": make(catalog, True)}
                     for op in SPARK_OPS}
            errors = spark_batch(names)
            results[engine] = {
                op: {mode: {"error": errors[name], **inspect(name)} for mode, name in modes.items()}
                for op, modes in names.items()}
            for op, row in results[engine].items():
                print(f"{engine:10} {op:22} {json.dumps(row)}", flush=True)
            continue
        operations = {"sail": sail_ops, "trino": trino_ops, "pyiceberg": pyiceberg_ops}[engine]()
        results[engine] = {}
        for label, operation in operations.items():
            row = {}
            for mode, listed in (("footer_only", False), ("listed", True)):
                row[mode] = measure(operation, make(catalog, listed))
            results[engine][label] = row
            print(f"{engine:10} {label:22} {json.dumps(row)}", flush=True)
    for table in rest("GET", "namespaces/interop/tables")["identifiers"]:
        rest("DELETE", f"namespaces/interop/tables/{table['name']}")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(results, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
