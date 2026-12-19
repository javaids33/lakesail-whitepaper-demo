# Which engines keep the code

Measured on 19 December 2026 with a fresh table for every cell. Raw output:
[`results/interop.json`](results/interop.json).

"Footer only" means that only the Puffin file names the code blob. "Listed" means that table metadata
names it too.

| Engine | Operation | Footer only | Listed |
| --- | --- | --- | --- |
| Sail 0.8.0 | read, compact, expire | kept | kept |
| Sail 0.8.0 | `compute_table_stats` | **lost** | **lost** |
| Sail `da64249b` with [our fix](../upstream/README.md) | read, compact, expire, `compute_table_stats` | kept | kept |
| Spark 4.1.1, Iceberg 1.12.0 | read, compact, expire, remove orphans | kept | kept |
| Spark 4.1.1, Iceberg 1.12.0 | `compute_table_stats` | **lost** | **lost** |
| Trino 484 | read, optimize, expire, remove orphans | kept | kept |
| Trino 484 | `ANALYZE` | **lost** | kept |
| PyIceberg 0.12.0 | load the table | works | **fails** |
| PyIceberg 0.12.0 with our fix | load the table | not run | works |

The demo uses "footer only", so that PyIceberg can open the tables. "Listed" is the better long-term
choice, and needs the PyIceberg fix first.

A statistics fix must not turn "footer only" into "listed", because PyIceberg 0.12 could then no longer
open the table. The Sail fix keeps a blob unlisted if it was unlisted before. From reading the code, the
Iceberg fix for Spark (apache/iceberg#19609) does list the blobs it carries over. This has not been
tested, and is a reason to get the PyIceberg fix released first.

The rows marked "our fix" are not in the raw output, which records released versions only.

**The whitepaper's `binary/` folder.** Orphan cleanup deleted it in both engines tested, Spark and
Trino.

Reproduce:

```bash
python -m exectable.interop sail pyiceberg
docker compose -f deploy/compose.yaml --profile trino up -d --wait trino
python -m exectable.interop trino
python -m exectable.interop spark
```
