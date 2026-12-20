# Executable tables on Iceberg and LakeSail

An Iceberg table that carries the code that built it. Roll back the table and the code rolls back
with it. Copy the table somewhere else and it can rebuild itself there.

*The long-term idea, not built:* the table carries its code, its contract and the access it needs, and the
platform decides what to allow. See [the plan](docs/PLAN.md#where-this-could-go-contracts-first).

This repo turns the [rake](https://github.com/javaids33/rake) whitepaper idea ("Glaciers") into two
working products plus a language-agnostic executor and live control plane. Everything runs on unmodified Iceberg, Sail 0.8.0 and an S3-compatible store.

## See it running (8-scene narrated walkthrough across all 6 layers)

[![Executable Iceberg Tables 8-scene narrated walkthrough](docs/demo/walkthrough-preview.gif)](docs/demo/walkthrough.mp4)

**[Watch the full 2m 59s narrated 1280×720 HD video with voiceover (`docs/demo/walkthrough.mp4`, 7.3 MB)](docs/demo/walkthrough.mp4)** — recorded live against Docker (MinIO S3, Iceberg REST, LakeSail `local-cluster`, Wasmtime Rust-WASM, Python, Node.js, and Bash/awk). Every scene shows exact **S3 GET/PUT files**, **live LakeSail SQL query results**, **Git-style Iceberg branches**, **embedded cron schedules**, and the **active Puffin executable**:

1. **Planned deploy (`v1.0.0-py`, Python):** Deploys `story.anomalies` (3 cols) on a WAP branch, attaches signed Python code + `cron(*/5 * * * ? *)` in S3 Puffin `.stats`, fast-forwards `main`.
2. **Cron materialized-view refresh:** +400 readings land in MinIO -> scheduler reads the manifest cron schedule, **pulls `v1.0.0-py` directly from S3 Puffin `.stats`**, verifies Ed25519 signature, refreshes `main`.
3. **Gate failure isolated on a branch:** Buggy SQL release (`v1.1.0-bad-sql`) fails `not_null(value)` -> quarantined red on its branch while `main` and live queries stay untouched.
4. **A/B upgrade + table-shape validation (`Python -> Rust-WASM v2.0.0`):** Compiled Rust-WASM binary runs on branch `try_v2_rust`, evolving the Iceberg schema (`3 cols -> 4 cols: +z_score`). Pops up an interactive **Before vs After Approval Modal** asking whether to proceed & merge or reject.
5. **Approve & fast-forward merge:** Approving fast-forwards `main` -> live LakeSail SQL queries immediately return the new 4-column dataset with real `z_score` values.
6. **5-language agnostic parity:** SQL (LakeSail), Rust-WASM, Python, Node.js, and Bash/awk run on 5 parallel Iceberg branches -> **0 row differences (`EXCEPT ALL`)**.
7. **Production incident rollback (~29 ms):** Downstream users hit an issue -> 1-commit `rollback_to_snapshot` reverts `main` from Rust-WASM `v2.0.0` back to Python `v1.0.0-py` (**rows AND original Python executable restored together**).
8. **Post-rollback proof:** +400 more readings arrive -> the next cron tick **automatically pulls and runs the original Python `v1.0.0-py` executable from S3**, not the rolled-back Rust release.

| | Product 1: table code on LakeSail | Product 2: table-side runtime & polyglot runner |
| --- | --- | --- |
| For | Teams that already run Spark or Sail jobs | Whoever operates the storage or needs non-SQL code |
| Code | SQL, run by Sail | Rust (WASI WASM sandbox) plus container-isolated Python, Node.js, Bash/awk |
| Trigger | You, cron schedule in the manifest, or S3 events | An input table changed, or manifest cron schedule is due |
| Publishing | Write to a branch, check, fast-forward `main` | Branch WAP via Sail, or rows + code in one catalog commit |
| Source | [`exectable/sail.py`](exectable/sail.py) | [`exectable/runtime.py`](exectable/runtime.py), [`exectable/runner.py`](exectable/runner.py) |

## Run it

You need Docker with about 2 GB of memory. The run itself takes under a minute once images are built.

```bash
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo
```

It makes 17 checks and stops at the first failure. Results are saved in [`docs/results`](docs/results).

To click through product 1 on a live Sail server instead, start this and open http://127.0.0.1:18090.
It shows each snapshot, the code on it and the SQL that Sail received.

```bash
docker compose -f deploy/compose.yaml --profile live up -d --build live
```

To drop a signed job into S3 and watch Sail build three tables from it, start this and open
http://127.0.0.1:18091. The page compares five separate records of each run.

```bash
docker compose -f deploy/compose.yaml -f deploy/trigger.yaml --profile triggered up -d --build triggered
```

The same flow as an automatic proof with 38 checks:

```bash
docker compose -f deploy/compose.yaml -f deploy/trigger.yaml run --build --rm e2e
```

Scheduled runs and A/B validation, with 12 checks:

```bash
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.schedule_demo
```

Storage access rules for a viewer and a runner, with 6 checks:

```bash
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.access_demo
```

Checks after publishing, with undo, in 6 checks:

```bash
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.validate_demo
```

Language-agnostic polyglot proof (SQL on LakeSail, Rust WASM, Python, Node.js, Bash/awk on Iceberg branches) + manifest cron schedules, in 8 checks:

```bash
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.polyglot_demo
```

To explore every layer in one live control plane — UI, Cron/EventBridge schedules, Iceberg REST, LakeSail, the 5-language agnostic sandbox, Git-style Iceberg branches, and live MinIO S3 objects — start the Studio UI and open http://127.0.0.1:18092:

```bash
docker compose -f deploy/compose.yaml --profile studio up -d --build studio
```

## What is proven

**Product 1**
- A bad release that passes every quality gate reaches `main`. One metadata commit then restores the
  data and the code together, with no job re-run.
- A release that breaks a gate never reaches `main`.
- An old snapshot still reproduces row for row after its input table has changed.
- The code survives compaction and snapshot expiry. A manual write that bypasses the code is detected.

**Scheduled runs and A/B validation** ([`wake.py`](exectable/wake.py), [`ab.py`](exectable/ab.py))
- A schedule starts one process for one namespace. It finds stale tables, starts its own Sail only if needed,
  runs the code on the tables and exits. Also run once from real cron. WASM code runs beside Sail, not in it.
- Candidate versions are built on branches from the same inputs as the live table, compared with it, then
  promoted or dropped. The next scheduled run uses the winner's code.
- A candidate built before the latest refresh cannot be promoted.

**Checks after publishing** ([`validate.py`](exectable/validate.py))
- Rows added by hand, and a jump in a total that passed every gate, are caught on the live table. One call restores the
  last good version and pauses refreshes. Both `wake.py` and `dispatcher.py` now invoke this automatically when a bundle defines `after` rules.

**Access rules on storage** ([`access_demo.py`](exectable/access_demo.py))
- With IAM-style policies on the local store, a viewer of one section can read and check its tables but not write.
  A runner can refresh only its own section. The local catalog has no login, so this covers files only.

**Started by S3, one bundle for three tables**
- A signed file lands in a bucket, and the storage event starts a run on Sail. All three tables are built
  and checked before any is published.
- With that file deleted, a commit to the input table starts the next run from the code on the tables.
- S3's audit log, the dispatcher's log, Sail's job history, the catalog and the code in the table files
  agree on every run. Changing any one of five entries makes the comparison fail.
- Unsigned, repeated, broken and misplaced jobs change nothing.
- One call rolls back all three tables, and new data does not undo that until you release them.

**Product 2**
- New input data refreshes a two-step chain using only code found on the tables.
- Code signed by an unknown key is refused. An endless loop is cut off and the old data stays.
- Three tables copied to a second site, with its own catalog and bucket, refresh themselves there.

## How it works

Iceberg metadata can already point to one Puffin statistics file per snapshot. The code goes in that
file as an extra blob: a signed, content-addressed bundle holding a manifest, the source and any
compiled artifact. See [the format](docs/FORMAT.md).

## Where this could grow: AWS runs it

Today one small process polls the catalog and runs the code it finds. AWS already operates every part
needed to replace that process. **Nothing in this section is built yet.**

```mermaid
flowchart LR
  cron[EventBridge Scheduler<br/>cron] --> d[Dispatcher]
  commit[Commit to an input table] --> d
  d -->|reads code and checks signature| t[(Iceberg table<br/>data + code)]
  d --> l[Lambda<br/>sandbox + table code]
  l -->|rows and code, one commit| t
  l -.->|only if the operator allows it| v[Private network]
```

1. **A trigger fires.** Either a cron schedule in
   [EventBridge Scheduler](https://docs.aws.amazon.com/lambda/latest/dg/with-eventbridge-scheduler.md),
   or a commit to an input table. S3 Tables records `UpdateTableMetadataLocation` calls
   [in CloudTrail](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-logging.html),
   which can feed an EventBridge rule.
2. **A dispatcher reads the table.** It finds the code, checks the signature and skips the run if no
   input has changed.
3. **A Lambda runs the code.** The same WASM file runs unchanged inside a Lambda that contains the
   sandbox. Nobody deploys a function per table.
4. **The Lambda commits** rows and code together, as the runtime does now.

### What the table would declare

Two new manifest fields, both proposals:

```json
{
  "schedule": "cron(0 6 * * ? *)",
  "network": "orders-db"
}
```

`network` is a name, not a subnet or security group. The operator maps that name to
[real VPC settings](https://docs.aws.amazon.com/lambda/latest/dg/configuration-vpc.html) in their own
account. This keeps the table portable, and a table can never grant itself network access. The
sandbox has no network today, so this also needs a controlled way to open connections.

### Why AWS might want it

- It reuses the scheduler, Lambda fleet, networking and billing AWS already has.
- Storage customers start using compute without building a pipeline first.
- It covers code beyond SQL, which AWS's managed materialized views do not.

### What limits it

- [A Lambda run](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html) stops at
  30 minutes and 10 GB of memory. Larger tables need batching, or a container service such as Fargate.
- Two triggers can arrive together. Iceberg rejects a conflicting commit, but the dispatcher still
  needs a lock per table to avoid paying for the same work twice.
- The table stays portable only if the format stays open. On-premises, the same table would run from
  the operator's own scheduler.

## Known limits

- **`compute_table_stats` erases the code** in Spark (Iceberg 1.12) and Sail 0.8.0, and so does
  Trino's `ANALYZE` unless table metadata lists the blob. Listing it makes the table unreadable in
  PyIceberg 0.12. Fixes are in [`upstream`](upstream). Until they ship, a stripped table is reported
  as missing its code rather than run.
- The runtime is a single process that holds inputs in memory. It is a proof, not a service to deploy.
- Several tables are published one commit at a time, so a reader can briefly see a mix.
- An old result can only be rebuilt while its input snapshots still exist.
- The demo creates a throwaway signing key on each run. Real key management is not built.

## More

- [The paper](docs/article/paper.md) and [a shorter article](docs/article/substack.md)
- [Pick up the work here: status, plan and next steps](HANDOFF.md)
- [The pattern: name, diagrams and how it compares to Databricks Asset Bundles](docs/PATTERN.md)
- [Review of the original rake implementation](docs/REVIEW.md)
- [Product plan, competitors and upstream strategy](docs/PLAN.md)
- [Which engines keep the code, measured](docs/INTEROP.md)

## Development

```bash
python3.12 -m venv .venv && .venv/bin/pip install -r deploy/requirements.txt pytest
.venv/bin/python -m pytest tests                                  # no services needed
docker compose -f deploy/compose.yaml up -d --build --wait sail iceberg-rest-b
.venv/bin/python -m exectable.demo                                # prints a public key
.venv/bin/python -m exectable.move --trust <public key>           # second-site proof, uses Spark
scripts/build-wasm.sh                                             # rebuild the Rust transforms
```
