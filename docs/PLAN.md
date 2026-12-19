# Plan: two products, one format

The format is the asset. Product 1 gets it adopted, and product 2 is what a storage vendor would buy.

## Is anyone else doing this?

Parts of it, yes. I did not find anyone attaching general, executable code to Iceberg snapshots.

| Who | What they have | What is missing |
| --- | --- | --- |
| [Iceberg materialized view spec](https://github.com/apache/iceberg/pull/11041) | SQL definition plus input snapshot IDs on each refresh. Open since August 2024 and active this week | SQL only. The code is in a separate view object, and a table rollback does not touch it |
| [AWS materialized views on S3 Tables](https://aws.amazon.com/about-aws/whats-new/2026/10/system-managed-iceberg-materialized-views/) | Managed refresh, results stored as Iceberg. Writes locked to AWS Glue | SQL only, inside AWS |
| [Bauplan](https://docs.bauplanlabs.com/concepts/git-for-data) | Versions code, data and environment together over Iceberg, with branches | A proprietary platform. Versioning is in the platform, not in the table |
| [F3](https://github.com/future-file-format/f3) and [AnyBlox](https://www.vldb.org/pvldb/vol18/p4017-gienieczko.pdf) | WASM decoders shipped inside data files | The code reads the data. It does not produce it |

**AWS is the main risk as well as the target.** It already ships managed SQL refresh on S3 Tables. The
opening is everything that product does not cover: code beyond SQL, rollback of code with data, and
tables that keep working outside AWS.

Two more things to watch, found later on 19 December 2026. The vote on the Iceberg materialized view spec
opened on 16 November, and Iceberg has a spec for SQL user-defined functions. Bauplan also publishes
several tables from one run.

## Where this could go: contracts first

**An idea, not a feature. None of it is built.**

> The table carries its code, its contract and the access it needs. The platform decides what to allow.

1. **Contract.** Schema, freshness, owner and quality gates, signed with the code. Only the gates exist.
2. **Access request.** The table names what it needs, such as "read `raw.orders`". It must never choose its
   own role, because then anyone who can write to the table could grant themselves access.
3. **Platform adapter.** On AWS, the operator maps requests to IAM roles and Lake Formation grants, KMS
   vouches for signatures, and EventBridge starts runs.

The open format should hold the code, contract and access request. Adapters can belong to a platform.
Permissions must not roll back with the data: going back to last month's rows must not bring back last
month's access.

## Expected impact

**Measured here, on small demo tables**

| Change | Result |
| --- | --- |
| Undoing a bad release | 1 metadata commit, 32 to 65 ms over several runs, no job re-run |
| Undoing a bad release of three tables | One call, 3 commits, 237 to 289 ms |
| From a file landing in S3 to three published tables | 3.0 to 6.0 s |
| Reproducing an old result after its input changed | Row for row |
| Moving tables to a second site | 3 tables refreshed there from the code they carried |
| Storage cost | About 220 KiB per refresh for a Rust transform. Hourly refreshes add about 2 GB per table per year if snapshots are never expired |

**Judgement, not measured**

| Who | Impact | Why |
| --- | --- | --- |
| Data teams | High for audits and bad releases | The answer to "what built this?" is in the table |
| Storage vendors | High if adopted | Storage starts doing compute work, which S3-compatible vendors lack |
| Iceberg users in general | Small but real | The statistics fix helps anyone who stores extra blobs |
| Teams happy with dbt or Airflow plus git | Low | They can already find the code. The gain is rollback and portability |

Rollback covers one table, or all tables of one bundle. Tables built from them refresh on the next run,
and anything already sent to another system stays sent.

The biggest unknown is demand: no customer has been asked yet. The biggest technical risk is trust,
because running code found in storage needs key management that is not built.

## An independent review disagreed with parts of this

A separate agent reviewed the repo on 19 December 2026. Its advice was to **narrow**: land the upstream
fixes, keep product 1 small, and pause product 2 and AWS until someone asks for them.

- **Git may be enough.** Writing a commit ID into each snapshot gives most of the traceability.
- **S3 Tables may lose the code.** Its default compaction and snapshot expiry probably remove the code from
  a table that is rarely refreshed. Nobody has tested this.
- **Old inputs expire.** Input snapshots are not protected, so reproducibility ends when they are removed.
- **The signature covers the code only**, not the recorded inputs or the rows.

It also found three bugs that are now fixed: a refresh could undo a rollback, signed code could be copied
to another table, and a malformed signature crashed the runtime.

Its suggested next steps: compare against a commit-ID-only version, ask five teams, and test S3 Tables.

## Product 1: table code on LakeSail

Works today on stock Sail 0.8.0. Sail already has branches, snapshot properties, pinned reads and
fast-forward, so no Sail change is required to start.

| Step | Done when |
| --- | --- |
| Now | The 10 checks in this repo pass |
| Done | One bundle builds, publishes and rolls back several tables. Storage events start runs on Sail |
| Next | Sail keeps existing Puffin blobs (fix in `upstream/`) |
| Then | Discuss with LakeSail: `CALL system.attach_code` and `CALL system.run_code`, so the branch and attach steps happen inside Sail in one commit |
| Done | Scheduled runs that start Sail, refresh one namespace and exit. A/B runs on branches, with the winner fast-forwarded |

## Product 2: table-side runtime

A service beside the object store that keeps tables fresh. It needs a catalog address and a list of
trusted keys, and nothing else.

| Step | Done when |
| --- | --- |
| Now | The 7 runtime checks and 5 second-site checks pass on a laptop |
| Next | Streams data in batches, runs several workers with leases, handles keys and access per table |
| Then | A pilot with one on-premises operator |
| Later | A vendor embeds it. The [README](../README.md#where-this-could-grow-aws-runs-it) sketches the AWS version |

**On selling to AWS.** Lead with on-premises S3-compatible storage instead. Those vendors lack an
answer to S3 Tables, and the timing helps: MinIO's images can no longer be pulled from Docker Hub or
Quay, so its users are already reviewing options. An acquisition is an outcome of adoption, not a
first step.

## Upstream

| Project | Change | Needs a spec vote? |
| --- | --- | --- |
| apache/iceberg | `compute_table_stats` keeps blobs it did not recompute | No. It is a bug fix that also helps ordinary users |
| apache/iceberg-python | Load tables that contain unknown blob types | No |
| lakehq/sail | Same `compute_table_stats` fix | No |
| apache/iceberg | Standard blob type for table code | **Yes** |

The full list, by repository and file, is in [the paper](article/paper.md#what-has-to-change-and-where).

The standard blob type is the real goal, and it cannot start as a pull request. Iceberg requires a
[proposal issue, a dev-list discussion and a vote](https://iceberg.apache.org/contribute/) for changes
under `format/`. Best order: land the fixes, show two engines running the same table, then propose.
Align it with the materialized view spec, whose reviewers have already settled how to record inputs.

## Decisions for you

1. **Name.** "Glacier" collides with AWS.
2. **First customer for product 2.** An on-premises storage vendor (recommended) or AWS directly.
3. **Licence.** The format and product 1 should be Apache-2.0 to be adoptable. Product 2 could stay
   commercial. This repo has no licence file yet.
