# Handoff, 19 December 2026

Everything needed to continue is in this repo or in the pull requests below.

## Status

| Piece | State |
| --- | --- |
| Product 1, table code on LakeSail | Works. 10 of 10 checks |
| S3 starts a job, one bundle builds three tables | Works. 38 of 38 checks, comparing five separate records of each run |
| Scheduled runs and A/B validation | Works. 12 of 12 checks. Also fired once from real cron |
| Checks after publishing | Works. 6 of 6 checks. Wired into `exectable/wake.py` and `exectable/dispatcher.py` for bundles with `after` rules |
| Access rules on storage | Works. 6 of 6 checks. Covers files, not the catalog |
| Product 2, table-side runtime | Works as a proof. 7 of 7 checks, plus 5 of 5 for the second site |
| Language-agnostic polyglot executor & cron | Works. 8 of 8 checks (`exectable.polyglot_demo`) + 18 unit tests. SQL (LakeSail), Rust-WASM, Python, Node.js, and Bash/awk match row-for-row on Iceberg branches; manifest `schedule` maps to AWS EventBridge `cron(...)` |
| Unified Studio UI & HD walkthrough video | Live at `http://127.0.0.1:18092` (`--profile studio`). Video recorded in [`docs/demo/walkthrough.mp4`](docs/demo/walkthrough.mp4) |
| PyIceberg fix | **Merged** (`2026-12-20`): [apache/iceberg-python#4936](https://github.com/apache/iceberg-python/pull/4936) |
| Sail fix | Open: [lakehq/sail#3374](https://github.com/lakehq/sail/pull/3374). The three points from the bot review are fixed, answered, and resolved. A maintainer has to allow CI to run |
| Iceberg fix | Open (ready for review): [apache/iceberg#19609](https://github.com/apache/iceberg/pull/19609). All Spark/Java CI checks green |
| Paper and Substack article | Written, in [`docs/article`](docs/article). The article is [live on Substack](https://javas33.substack.com/p/your-table-should-know-how-to-rebuild) |
| AWS version | An idea. No code |

## Run everything

You need Docker and git.

```bash
# The original 17 checks
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo
# S3 starts jobs on Sail: 38 checks
docker compose -f deploy/compose.yaml -f deploy/trigger.yaml run --build --rm e2e
# Scheduled runs and A/B validation: 12 checks
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.schedule_demo
# Access rules for a viewer and a runner: 6 checks
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.access_demo
# Checks after publishing: 6 checks
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.validate_demo
# Language-agnostic polyglot proof (SQL, Rust-WASM, Python, Node.js, Bash) + cron schedules: 8 checks
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.polyglot_demo
# Unified Full-Stack Studio UI: http://127.0.0.1:18092
docker compose -f deploy/compose.yaml --profile studio up -d --build studio
# Re-record HD walkthrough video (docs/demo/walkthrough.mp4)
python scripts/record_demo.py
# The S3 flow as a page: http://127.0.0.1:18091
docker compose -f deploy/compose.yaml -f deploy/trigger.yaml --profile triggered up -d --build triggered
# Product 1 as a page: http://127.0.0.1:18090
docker compose -f deploy/compose.yaml --profile live up -d --build live
```

Do not add `--no-deps`. The first command recreates MinIO without storage events, and the second needs
them. Without `--no-deps`, Compose puts them back.

## Plan

1. Answer reviews on the Sail and PyIceberg pull requests.
2. Get the PyIceberg fix released before the Iceberg one lands. The reason is in [`upstream`](upstream/README.md).
3. Find out whether anyone needs this: compare it with a commit ID on each snapshot, and ask five data teams.
4. Run one bundled table on real S3 Tables for a month. Its maintenance may remove the code.
5. Only then: contracts in the manifest, and an AWS prototype. See [the plan](docs/PLAN.md).
6. Propose a standard blob type on the Iceberg dev list.

## Things that cost time to find out

- Sail fills `system.execution` only with `SAIL_MODE=local-cluster`.
- On S3 Tables, any user-defined branch stops snapshot clean-up for that table. Drop trial branches.
- IAM for S3 Tables has no condition for a branch, so it cannot stop a branch writer from moving `main`.
- The catalog is called `lake`, so a namespace must not be. Sail then reports an empty namespace.

## Not tested yet

- Anything on AWS, including Sail inside a Lambda.
- The `runtime` service in `deploy/compose.yaml`, which runs product 2 continuously.
- Sail's own orphan-file cleanup.
- The Iceberg fix on Spark versions other than 4.2.

## Waiting on the owner

- Product name ("table bundle" is recommended), first customer and licence. See
  [the plan](docs/PLAN.md#decisions-for-you) and [the pattern](docs/PATTERN.md).
