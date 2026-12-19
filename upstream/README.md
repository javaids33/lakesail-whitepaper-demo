# Upstream changes

| Patch | Project | Status |
| --- | --- | --- |
| [`iceberg-preserve-puffin-blobs.patch`](iceberg-preserve-puffin-blobs.patch) | apache/iceberg | New test fails before and passes after. All 80 tests in `TestComputeTableStatsAction` pass on Spark 4.2, with style checks |
| [`pyiceberg-unknown-blob-types.patch`](pyiceberg-unknown-blob-types.patch) | apache/iceberg-python | New test fails before and passes after. 601 related tests pass |
| [`sail-preserve-puffin-blobs-WIP.patch`](sail-preserve-puffin-blobs-WIP.patch) | lakehq/sail | **Unfinished.** The first build failed on a missing import. That line is added, but the patch has not been compiled or tested since. Next steps are in [`HANDOFF.md`](../HANDOFF.md) |

The Iceberg fix covers Spark 4.2 only. Iceberg takes the newest version first and backports afterwards.
