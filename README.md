# Executable tables on Iceberg and LakeSail

An Iceberg table that carries the code that built it. Roll back the table and the code rolls back
with it. Copy the table somewhere else and it can rebuild itself there.

This repo turns the [rake](https://github.com/javaids33/rake) whitepaper idea ("Glaciers") into two
working products. Both run on unmodified Iceberg, Sail 0.8.0 and an S3-compatible store.

| | Product 1: table code on LakeSail | Product 2: table-side runtime |
| --- | --- | --- |
| For | Teams that already run Spark or Sail jobs | Whoever operates the storage |
| Code | SQL, run by Sail | Rust compiled to WASM, run in a sandbox |
| Trigger | You, or your scheduler | An input table changed |
| Publishing | Write to a branch, check, fast-forward `main` | Rows and code in one catalog commit |
| Source | [`exectable/sail.py`](exectable/sail.py) | [`exectable/runtime.py`](exectable/runtime.py) |

## Run it

You need Docker with about 2 GB of memory. The run itself takes under a minute once images are built.

```bash
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo
```

It makes 17 checks and stops at the first failure. Results are saved in [`docs/results`](docs/results).

## What is proven

**Product 1**
- A bad release that passes every quality gate reaches `main`. One metadata commit then restores the
  data and the code together, with no job re-run.
- A release that breaks a gate never reaches `main`.
- An old snapshot still reproduces row for row after its input table has changed.
- The code survives compaction and snapshot expiry. A manual write that bypasses the code is detected.

**Product 2**
- New input data refreshes a two-step chain using only code found on the tables.
- Code signed by an unknown key is refused. An endless loop is cut off and the old data stays.
- Three tables copied to a second site, with its own catalog and bucket, refresh themselves there.

## How it works

Iceberg metadata can already point to one Puffin statistics file per snapshot. The code goes in that
file as an extra blob: a signed, content-addressed bundle holding a manifest, the source and any
compiled artifact. See [the format](docs/FORMAT.md).

## Known limits

- **`compute_table_stats` erases the code** in Spark (Iceberg 1.12) and Sail 0.8.0, and so does
  Trino's `ANALYZE` unless table metadata lists the blob. Listing it makes the table unreadable in
  PyIceberg 0.12. Fixes are in [`upstream`](upstream); until they ship, a stripped table is reported
  as missing its code rather than run.
- The runtime is a single process that holds inputs in memory. It is a proof, not a service to deploy.
- The demo creates a throwaway signing key on each run. Real key management is not built.

## More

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
