"""Proof: copy tables to another site, and they keep themselves up to date there.

    python -m exectable.move --trust <public key>      (after `python -m exectable.demo runtime`)

Site B has its own catalog and bucket and is given nothing but the tables' files: no
repository, job definitions or build.
"""
from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path

from exectable import runtime, seed
from exectable import tablecode as tc
from exectable.config import CATALOG_B_URI, load_catalog, s3fs_client
from exectable.demo import ROOT, Proof

TABLES = ("iot.sensor_readings", "iot.anomalies", "iot.ops_dashboard")
SITE_B = "s3://othersite"


def move(source, destination) -> int:
    """Copy every table with Iceberg's `rewrite_table_path`; return the number of files."""
    moves = {}
    for name in TABLES:
        location = source.load_table(name).location()
        moves[name] = (location, f"{SITE_B}/{name.replace('.', '/')}")
    done = subprocess.run(
        [str(ROOT / "scripts" / "spark.sh"), "deploy/spark_move.py", json.dumps(moves)],
        capture_output=True, text=True)
    line = next((x for x in done.stdout.splitlines() if x.startswith("RESULT ")), None)
    if line is None:
        raise RuntimeError(done.stderr[-3000:])
    fs, copied = s3fs_client(), 0
    destination.create_namespace_if_not_exists("iot")
    for name, plan in json.loads(line.removeprefix("RESULT ")).items():
        for row in fs.cat_file(plan["files"]).decode().splitlines():
            staged, final = row.split(",")
            fs.copy(staged, final)
            copied += 1
        if destination.table_exists(name):
            destination.drop_table(name)
        destination.register_table(name, f"{moves[name][1]}/metadata/{Path(plan['latest']).name}")
    return copied


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--trust", required=True)
    trusted = {parser.parse_args().trust}
    site_a, site_b = load_catalog(), load_catalog(CATALOG_B_URI)
    p = Proof("Moving: data, code and compute contract travel together")

    files = move(site_a, site_b)
    a, b = site_a.load_table("iot.anomalies"), site_b.load_table("iot.anomalies")
    p.check("Three tables arrive at a site with a separate catalog and bucket",
            a.scan().to_arrow().num_rows == b.scan().to_arrow().num_rows, f"{files} files copied")
    p.check("Nothing at site B points back to site A",
            "s3://warehouse" not in b.metadata.model_dump_json())
    p.check("The code arrived intact, with a valid signature",
            tc.find(b).verified(trusted).sha256 == tc.find(a).verified(trusted).sha256)
    p.check("Site B reproduces the result from its own copy",
            runtime.reproduces(site_b, "iot.anomalies", trusted))

    before = a.current_snapshot().snapshot_id
    site_b.load_table("iot.sensor_readings").append(seed.readings(5_000, seed=11, start=90_000))
    refreshed = [r.target for r in runtime.tick(site_b, trusted) + runtime.tick(site_b, trusted)]
    p.check("New data at site B refreshes the chain there and leaves site A alone",
            refreshed == ["iot.anomalies", "iot.ops_dashboard"]
            and site_a.load_table("iot.anomalies").current_snapshot().snapshot_id == before,
            " -> ".join(refreshed))
    out = ROOT / "docs" / "results" / "move.json"
    out.write_text(json.dumps({"title": p.title, "steps": p.steps}, indent=2) + "\n")


if __name__ == "__main__":
    main()
