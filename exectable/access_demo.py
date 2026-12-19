"""Proof that storage access rules limit who can read, run and write bundled tables.

Each role is an IAM policy for temporary credentials, as on AWS. The local store enforces it.
The local catalog has no login, so this covers the files and not the catalog.

    docker compose -f deploy/compose.yaml --profile demo run --build --rm demo \
        python -W ignore -m exectable.access_demo
"""
from __future__ import annotations

import json
import os
import subprocess
import sys

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from exectable import config, runtime, sail, seed
from exectable.bundle import public_id, sign
from exectable.config import load_catalog, spark
from exectable.demo import ROOT, Proof
from exectable.schedule_demo import ANOMALIES, REVENUE, variant

READ, WRITE = ["s3:GetObject"], ["s3:GetObject", "s3:PutObject"]

# Runs as the viewer: read the rows and the code, then check one against the other.
CHECK = """
import sys
from exectable import sail, tablecode as tc
from exectable.config import load_catalog
from exectable.wake import own_sail
catalog, name, trust = load_catalog(), sys.argv[1], {sys.argv[2]}
table = catalog.load_table(name)
print("rows", table.scan().to_arrow().num_rows)
print("version", tc.find(table).verified(trust).version)
with own_sail() as spark:
    print("same", sail.reproduces(spark, catalog, name, table.current_snapshot().snapshot_id, trust))
"""
SCAN = """
import sys
from exectable.config import load_catalog
print("rows", load_catalog().load_table(sys.argv[1]).scan().to_arrow().num_rows)
"""
APPEND = """
import sys
from exectable.config import load_catalog
table = load_catalog().load_table(sys.argv[1])
table.append(table.scan().to_arrow())
"""


def policy(section: str, actions: list[str]) -> dict:
    """The local form. On S3 Tables this is a condition on `s3tables:namespace`."""
    return {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": actions, "Resource": f"arn:aws:s3:::warehouse/{section}/*"},
        {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::warehouse",
         "Condition": {"StringLike": {"s3:prefix": f"{section}/*"}}}]}


def assume(name: str, rules: dict) -> dict[str, str]:
    """Temporary credentials that can do only what the policy says."""
    from botocore.session import Session

    sts = Session().create_client(
        "sts", endpoint_url=config.S3_ENDPOINT, region_name=config.REGION,
        aws_access_key_id=config.ACCESS_KEY, aws_secret_access_key=config.SECRET_KEY)
    got = sts.assume_role(RoleArn="arn:aws:iam::123456789012:role/" + name, RoleSessionName=name,
                          Policy=json.dumps(rules))["Credentials"]
    return {"AWS_ACCESS_KEY_ID": got["AccessKeyId"], "AWS_SECRET_ACCESS_KEY": got["SecretAccessKey"],
            "AWS_SESSION_TOKEN": got["SessionToken"]}


def main() -> None:
    key, catalog, session = Ed25519PrivateKey.generate(), load_catalog(), spark()
    trust = public_id(key.public_key())
    for name in (REVENUE, ANOMALIES):
        if catalog.table_exists(name):
            catalog.drop_table(name)
    seed.create(catalog, "sales.orders", seed.orders())
    seed.create(catalog, "ops.readings", seed.readings())
    revenue = variant("daily_revenue/v1.0.0", target=REVENUE, inputs={"orders": "sales.orders"})
    detector = variant("anomaly_detector", target=ANOMALIES, inputs={"readings": "ops.readings"})
    sail.run(session, catalog, revenue, sign(revenue, key))
    runtime.run(catalog, detector, sign(detector, key))

    viewer = assume("sales-viewer", policy("sales", READ))
    runner = assume("sales-runner", policy("sales", WRITE))

    def python(role: dict[str, str], *args: str) -> subprocess.CompletedProcess:
        return subprocess.run([sys.executable, "-W", "ignore", *args], env={**os.environ, **role},
                              capture_output=True, text=True, timeout=60)

    def denied(done: subprocess.CompletedProcess) -> bool:
        """The store refused. Clients write it as Access Denied, AccessDenied or ACCESS_DENIED."""
        said = (done.stdout + done.stderr).lower().replace("_", "").replace(" ", "")
        return done.returncode != 0 and ("accessdenied" in said or "forbidden" in said)

    def head(name: str) -> int:
        return catalog.load_table(name).current_snapshot().snapshot_id

    p = Proof("Access rules on storage decide who can read, run and write")
    out = python(viewer, "-c", CHECK, REVENUE, trust)
    p.check("A sales viewer reads the rows and the code, and can re-run it to check every row",
            out.stdout.split() == ["rows", "14", "version", "1.0.0", "same", "True"],
            " ".join(out.stdout.split()) or out.stderr[-300:])
    out = python(viewer, "-c", SCAN, ANOMALIES)
    p.check("The same viewer cannot read the operations section", denied(out))
    before = head(REVENUE)
    out = python(viewer, "-c", APPEND, REVENUE)
    p.check("The viewer cannot write to the table", denied(out) and head(REVENUE) == before)

    catalog.load_table("sales.orders").append(seed.orders(5_000, seed=8))
    catalog.load_table("ops.readings").append(seed.readings(5_000, seed=9, start=20_000))
    out = python(viewer, "-m", "exectable.wake", "--section", "sales", "--trust", trust)
    p.check("The viewer cannot refresh it either", out.returncode != 0 and head(REVENUE) == before)
    other = head(ANOMALIES)
    out = python(runner, "-m", "exectable.wake", "--section", "ops", "--trust", trust)
    p.check("The sales runner cannot run the operations section",
            denied(out) and head(ANOMALIES) == other)
    out = python(runner, "-m", "exectable.wake", "--section", "sales", "--trust", trust)
    p.check("The sales runner refreshes the sales section",
            out.returncode == 0 and head(REVENUE) != before)

    (ROOT / "docs" / "results" / "access.json").write_text(
        json.dumps({"title": p.title, "steps": p.steps}, indent=2) + "\n")
    print(f"\n{len(p.steps)} checks passed")


if __name__ == "__main__":
    main()
