# Upstream changes

| Patch | Project | Status |
| --- | --- | --- |
| [`pyiceberg-unknown-blob-types.patch`](pyiceberg-unknown-blob-types.patch) | apache/iceberg-python | Open: [#4936](https://github.com/apache/iceberg-python/pull/4936). New test fails before and passes after. The unit tests and lint hooks pass on `bc49d990` |
| [`sail-preserve-puffin-blobs.patch`](sail-preserve-puffin-blobs.patch) | lakehq/sail | Open: [#3374](https://github.com/lakehq/sail/pull/3374). On `da64249b`: 18 Rust tests for Puffin and statistics, all 31 tests in `test_iceberg_stats.py`, formatting and clippy pass. The full Sail suite was not run |
| [`iceberg-preserve-puffin-blobs.patch`](iceberg-preserve-puffin-blobs.patch) | apache/iceberg | Draft: [#19609](https://github.com/apache/iceberg/pull/19609). New test fails before and passes after. All 80 tests in `TestComputeTableStatsAction` pass on Spark 4.2, with style checks |

The Iceberg fix covers Spark 4.2 only. Iceberg takes the newest version first and backports afterwards.

**Order matters.** From reading it, the Iceberg fix names carried-over blobs in table metadata even if they
were not named there before. PyIceberg 0.12 cannot open such a table, so the PyIceberg fix should be
released first. The Sail fix avoids this by leaving unnamed blobs unnamed.

`deploy/sail-patched.Dockerfile` builds Sail with the fix and runs its tests. Its stages include `test`,
`fmt`, `clippy`, `pytest` and `server`. The first build compiles Sail and is slow.
