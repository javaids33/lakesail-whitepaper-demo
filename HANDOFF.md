# Handoff, 19 December 2026

Everything needed to continue is in this repo or in the pull request below. Nothing is running.

## Status

| Piece | State |
| --- | --- |
| Product 1, table code on LakeSail | Works. 10 of 10 checks |
| Product 2, table-side runtime | Works as a proof. 7 of 7 checks, plus 5 of 5 for the second site |
| Iceberg fix | Draft pull request [apache/iceberg#19609](https://github.com/apache/iceberg/pull/19609). Read it fully before marking it ready |
| PyIceberg fix | Tested. Patch in `upstream/`, no pull request opened |
| Sail fix | **Unfinished.** Patch in `upstream/`, not compiled since its last edit |
| AWS version | An idea in the README. No code |

## Plan

1. Finish the Sail fix (steps below).
2. Open the PyIceberg and Sail pull requests, once you approve them.
3. Get the Iceberg pull request reviewed.
4. Prototype the AWS flow locally: add `schedule` and `network` to the manifest, then a dispatcher that
   runs each refresh as a separate short-lived job.
5. Make the runtime sturdier: stream data in batches, lock per table, manage keys.
6. Propose a standard blob type on the Iceberg dev list, showing two engines on one table.
7. Take it to one on-premises storage vendor.

## Set up the new computer

You need Docker and git. This repeats the 17 main checks:

```bash
git clone https://github.com/javaids33/lakesail-whitepaper-demo && cd lakesail-whitepaper-demo
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo
```

All runs so far were on an Apple silicon Mac. Local development was tested with Python 3.11, not the
3.12 shown in the README.

## Finish the Sail fix

Sail needs Rust 1.99.1 and compiles about 950 crates, so this is the step that wants the faster computer.
Run this from the folder that contains this repo:

```bash
git clone https://github.com/lakehq/sail && cd sail
git checkout -b iceberg-preserve-puffin-blobs da64249b745057df4ad1b565ff0bb0633f55153c
git apply ../lakesail-whitepaper-demo/upstream/sail-preserve-puffin-blobs-WIP.patch
cargo test -p sail-iceberg --lib -- puffin stats
cargo build -p sail-cli
```

The first build failed because `ObjectStoreExt` was not imported in `procedure/stats/table.rs`. The
import is now in the patch, but other errors may follow.

Then:

1. Start the built `sail` with the settings of the `sail` service in `deploy/compose.yaml`, and check
   that `compute_table_stats` keeps the code. `exectable/interop.py` does this when `EXT_SAIL_REMOTE`
   points at that server. It overwrites `docs/results/interop.json`, which records stock Sail 0.8.0, so
   restore that file afterwards.
2. Run the changed Python test, `test_iceberg_stats.py`. It needs a `maturin develop` build.
3. Run `cargo clippy` and `cargo fmt` as Sail's contributing guide asks.

## Not tested yet

- The `runtime` service in `deploy/compose.yaml`, which runs product 2 continuously.
- Sail's own orphan-file cleanup.
- The Iceberg fix on Spark versions other than 4.2.

## Waiting on you

- May the PyIceberg and Sail pull requests be opened from your account?
- Product name, first customer and licence. See [the plan](docs/PLAN.md#decisions-for-you).
