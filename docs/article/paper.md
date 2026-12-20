# Table bundles: keeping an Iceberg table and its code together

Syed Javaid · 19 December 2026 · [Code and results](https://github.com/javaids33/lakesail-whitepaper-demo)

## Summary

An Iceberg snapshot records which rows a table held. It does not record what produced them. We attach the
signed code, its quality gates and the versions of its inputs to the snapshot itself, and call the result
a *table bundle*. It needs no change to the Iceberg format.

We tested it with LakeSail's Sail engine, an S3-compatible store and a standard Iceberg catalog:

- A file dropped in a bucket started a run that built, checked and published three tables.
- With that file deleted, new input data started the next run from the code found on the tables.
- A scheduled process started Sail, ran the code it found on a table, and exited in about two seconds.
- Candidate versions were built beside a live table, compared with it, and promoted or dropped.
- One call rolled back the rows and the code of all three tables.
- Five separate records of every run agreed with each other.

The tests were small and ran on one PC. The AWS design at the end is a proposal. None of it is built.

## The problem

A table, its code, its schedule and its permissions usually live in four systems. Iceberg can roll a table
back, but the code stays where it was. The table can then hold last week's rows while the job that feeds it
runs this week's logic, and nothing reports the mismatch.

## Design

Iceberg lets each snapshot point to a Puffin file, which normally holds statistics. A table bundle is one
more blob in that file.

| Part | What it holds |
| --- | --- |
| Manifest | Name, version, inputs, target tables and quality gates |
| Code | SQL, or a program compiled to WebAssembly with its source |
| Signature | An Ed25519 signature over the hash of the manifest and code |
| Inputs | The snapshot ID of every input the run read |

### What is added to Iceberg

![Iceberg's layers, with our additions in yellow: a hold property in the table metadata, three entries in the snapshot summary, one blob in the statistics file, and a dispatcher and runner outside the table](what-we-add.png)

| Layer | Iceberg today | Added |
| --- | --- | --- |
| Catalog | Standard REST catalog | Nothing |
| Table metadata | Schema, branches, snapshots, properties | Property `table-code.hold` |
| Snapshot | Files plus a free-form summary | Summary keys `table-code.sha256`, `.version` and `.run` |
| Manifests and data files | Parquet rows | Nothing |
| Statistics file | Puffin blobs, tied to a snapshot by its ID | One blob of type `rustlake-table-code-v1` |
| Outside the table | Engines and schedulers | A runner and a stateless dispatcher |

The entries on one real table, with long values shortened and `inputs` unfolded from its stored text string:

```json
{
  "snapshot summary": {
    "operation": "overwrite",
    "total-records": "14",
    "table-code.sha256": "d5b4e6188c1dd46b...",
    "table-code.version": "1.0.0",
    "table-code.run": "5bedb70be1f1"
  },
  "statistics file blob": {
    "type": "rustlake-table-code-v1",
    "snapshot-id": 344641330652517433,
    "compression-codec": "zstd",
    "length": 678,
    "properties": {
      "version": "1.0.0", "kind": "sql", "sha256": "d5b4e6188c1dd46b...",
      "signer": "b1a2d2ab21e05e06...", "signature": "8ad88a276bb8e968...",
      "inputs": {"orders": 5539025228445931025, "clean_orders": 2134541803180406686},
      "output": "daily_revenue", "run": "5bedb70be1f1"
    }
  },
  "table property": {"table-code.hold": "false"}
}
```

The format version does not change, and engines that know nothing about bundles read the table normally.

The cost is small but not zero. The three-table bundle adds about 1.4 KB per table per refresh, and one with
a compiled Rust program about 220 KB. Publishing through a branch takes five metadata commits per table
(create branch, write, attach, fast-forward, drop branch) where a plain overwrite takes one.

### How it behaves

Because the bundle belongs to the snapshot, existing table operations apply to it. Rollback restores it,
expiry removes it with its snapshot, and orphan-file cleanup leaves it alone.

**Publishing.** A run writes to a branch, attaches the bundle, checks the gates and only then moves `main`.

**One bundle, many tables.** A manifest can list several outputs. All of them are built and checked before
any is published, and each carries the whole bundle. Iceberg commits one table at a time, so a reader can
briefly see a mix of old and new tables.

**Triggers.** A small dispatcher listens to storage events. A new job file starts a run. So does a commit to
any table that a bundled table reads. The dispatcher keeps no state. It reads what to run, and whether it
has already run, from the tables.

![A signed job file or a commit to the orders table starts the dispatcher, which starts LakeSail, which publishes three tables. Later runs read the code from the tables](s3-trigger.png)

**Scheduled runs.** A schedule holds a time and a section of the lake (a namespace). It starts one process, which
finds the stale tables in that section, runs the code on them and exits. Sail is started inside that process, and
only if a table with SQL code needs it. WebAssembly code runs in a sandbox beside Sail.

![A schedule starts one short process. It pulls the code from the table, runs it on Sail or in a WASM sandbox, commits the new rows with the same code, and closes](wake-run-close.png)

**A/B validation.** Each candidate version is built on its own branch from the input snapshots the live table used,
so any difference in the rows comes from the code. The winner is fast-forwarded to `main`, and the next scheduled run
uses its code. This compares outputs. It does not split live traffic.

![Three candidate versions are built from the same orders. One changes all 14 days and is dropped, one gives identical rows and is promoted, and one fails its checks and is dropped](ab-validation.png)

**Checks after publishing.** Gates look at one result before it is published. A second set of checks looks at the live
version. It re-runs the attached code and compares every row, confirms that the code wrote the latest version, and compares a
column's total with the previous version. The limits are part of the signed manifest. In the test, amounts sent in cents
instead of euros passed every gate, and the comparison then caught a 481.5% jump in revenue. One call restored the last good
version and put the table on hold. These checks are a separate step today. The scheduled runner does not call them yet.

![Before going live, a trial beside the real table asks what would change, and checks ask if it breaks a rule. After going live, the result is compared with last time and with the recipe. If it is fine it stays. If it is wrong it is undone and paused](before-after.png)

**Access.** Storage rules decide who can read, run and write. We tested two roles with IAM-style policies on the local
store. A viewer of one section could read the rows and the code and re-run the code to check every row, but could not
write. A runner for that section could refresh it. Both were refused in another section. The local catalog has no login,
so this covers the files and not the catalog.

![A viewer can read the rows and recipe in the sales section but cannot change anything. A runner can read and refresh the sales section. Both are refused in the operations section](access.png)

## Test setup

| Part | Used |
| --- | --- |
| Machine | AMD Ryzen 5 5600X (6 cores, 12 threads), 32 GB memory, NVMe SSD, Windows 10 |
| Containers | Docker 29.1 with 12 CPUs and 15.6 GB available |
| Engine | Sail 0.8.0, unmodified, in local cluster mode, with the PySpark Connect 4.1.4 client |
| Catalog | Apache Iceberg REST test image 1.10.1, format version 2 tables |
| Store | MinIO `RELEASE.2026-12-14`, with event and audit webhooks |
| Libraries | PyIceberg 0.12.0, wasmtime 51, Python 3.12 |
| Engine comparison | Spark 4.1.1 with Iceberg 1.12.0, Trino 484, PyIceberg 0.12.0. Run earlier on an Apple silicon Mac |
| Data | 100,000 generated orders over 14 days, about 12% cancelled, then batches of 5,000 |
| Bundle | Three SQL files: `clean_orders` (about 88,000 rows), `daily_revenue` (14), `order_sizes` (3) |

A run used 30 to 36 Sail jobs and 58 to 64 tasks. The timings below show that the design works at this size.
They are not a benchmark.

## Results

### The records agree

Any one log can be wrong, so each run was checked against five: the store's audit log, the dispatcher's
log, Sail's own job history, the Iceberg catalog, and the code inside the table files.

| Compared | Must match |
| --- | --- |
| Upload | Request ID and file hash, in the audit log and the dispatcher's log |
| Code | One hash in the job file, the dispatcher's log, every snapshot and every table file |
| Work | Every Sail job succeeded, between the dispatcher's start and end times |
| Files | The audit log shows a successful write for every file in the new snapshots |
| Rows | The dispatcher, the catalog, Sail and PyIceberg report the same counts |
| Order | Upload, start, commits, published |

To test the comparison itself, we altered the records in five ways, one at a time. All five were caught.

### Behaviour

| Test | Result |
| --- | --- |
| File lands in the bucket, three tables published | 3.0 to 6.0 s |
| Scheduled run with new data, start to exit | 1.6 to 3.3 s, or 5.8 s with another test running. 0.2 to 0.7 s of that starts Sail |
| Scheduled run with nothing new | 1.1 to 1.2 s. Sail is not started |
| Scheduled run for one section | Other sections unchanged |
| Candidate that passes its gates but is wrong | The comparison shows all 14 rows changed |
| Candidate built before the latest refresh | Promotion refused |
| Roll back three tables, rows and code | 237 to 289 ms |
| Roll back one table | 32 to 65 ms, no job re-run |
| Re-run an old snapshot after its input changed | Every row matches |
| One of three tables fails a gate | None of the three changes |
| Job signed by an unknown key | Refused before it reaches Sail |
| Same job delivered twice | The second does nothing |
| Signed code copied to a table it does not name | Refused |
| New data after a rollback | Rollback stays until someone releases it |
| Three tables copied to a second site | They refresh there from the code they carry |
| Same outlier detector in 5 languages on Iceberg branches | SQL (198 ms), Rust-WASM (533 ms), Python (729 ms), Node.js (368 ms), Bash/awk (191 ms) — 0 row differences |
| Manifest cron schedule (`cron(*/5 * * * ? *)`) | Evaluates freshness locally and maps 1:1 to AWS EventBridge Scheduler |

In total 92 integration checks + 18 unit tests pass: 38 for the storage-triggered flow, 12 for scheduled runs and A/B validation, 8 for 5-language polyglot branches and manifest cron schedules, 6 for access, 6 for checks after publishing, 10 for a single table on Sail, 7 for a
WebAssembly runtime and 5 for the second site.

### A bug found on the way

Computing table statistics erased the bundle, because the new statistics file replaced the old one. This
happens in Sail 0.8.0 and in Spark with Iceberg 1.12, and in Trino 484 unless table metadata lists the blob.
It also erases ordinary statistics computed earlier for other columns, at least in Sail and Spark. Separately,
PyIceberg 0.12 cannot open a table whose metadata lists a blob type it does not know.

We proposed fixes for [Sail](https://github.com/lakehq/sail/pull/3374),
[Spark](https://github.com/apache/iceberg/pull/19609) and [PyIceberg](https://github.com/apache/iceberg-python/pull/4936). With the Sail fix, the bundle survives reading, compaction,
expiry and statistics.

## What this means for an engine

With the code on the table, an engine no longer needs jobs defined in it. It opens a table much as an
operating system opens an .exe: the program, its inputs and its checks arrive together. The engine can then be
stopped, scaled or replaced without losing anything.

Sail already has the primitives: branches, pinned reads, fast-forward and rollback. A built-in command to run a
table's code could also replace the five commits per table with fewer. That is a suggestion, not something on
LakeSail's roadmap.

## Why AWS is the natural home

**This section is a proposal.** Each stand-in in the demo matches a service AWS already runs.

| Job | In the demo | On AWS |
| --- | --- | --- |
| Hold the table | Iceberg on an S3-compatible store | S3 Tables |
| Notice a change | Storage events | CloudTrail events through EventBridge |
| Run on a schedule | cron | EventBridge Scheduler |
| Run the code | Sail | Lambda, or containers for larger jobs |
| Vouch for the code | A throwaway key | KMS |
| Decide what it may touch | IAM-style policies on the store | IAM roles and Lake Formation |
| Prove what happened | The store's audit log | CloudTrail |

![On AWS, a schedule or a commit would start a dispatcher that reads the code from the table, checks it, and starts a Lambda that commits rows and code together](aws-idea.png)

An S3 table bucket is divided into namespaces, so each can act as a section with its own tables, code and
schedule:

![An idea: schedules for sales, finance and operations each start a short Lambda, which reads the code from its section of one S3 table bucket, commits the result and shuts down](aws-sections.png)

Sail inside a Lambda has not been tried. Lambda allows
[30 minutes and 10 GB of memory](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html), so larger
tables would need containers.

Access could then be handled by AWS itself, instead of by a separate policy engine. IAM can limit a role to
[a namespace or a table](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-setting-up.html). Four
details from the AWS documentation shape the design:

- `s3tables:GetTableData` covers all of a table's files, so whoever can read the files can read the code. A bundle
  must never hold secrets.
- There is no condition key for a branch. A role that can write a trial branch can also move `main`, so developers
  should hand in signed bundles and only the runner should write.
- [A user-defined branch stops snapshot management](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-maintenance.html)
  for the whole table, so trial branches must be short-lived.
- Column and row filters need Lake Formation, and only engines it trusts can apply them.

If AWS adopted this, scheduling, compute, access and audit would attach to the table instead of to a
pipeline beside it. S3 Tables would then be a place to run and manage Iceberg tables, not only to store
them. A whole schema could be released and rolled back as one unit.

AWS already sells [managed materialized views on S3 Tables](https://aws.amazon.com/about-aws/whats-new/2026/10/system-managed-iceberg-materialized-views/).
They cover SQL inside AWS. Table bundles would add compiled code, rollback of code together with data, and
tables that keep working elsewhere.

Two rules would keep this safe and open:

1. **The table asks and the platform decides.** A table may name the access it needs. It must never choose
   its own role, and rolling back data must not bring back old permissions.
2. **The bundle format stays open.** Only the machinery around it belongs to a cloud.

On AWS, refreshes could start when data arrives instead of on a clock, and there would be no pipeline to
register. How fast that is depends on event delays and start-up times, which have not been measured.

## Fit with Iceberg's direction

Iceberg began by describing data and now also describes logic:

| Step in the [spec](https://iceberg.apache.org/spec/) | What it describes |
| --- | --- |
| Versions 1 to 3 | Tables and snapshots, then row-level changes, then richer types and row lineage |
| View spec | Queries shared between engines |
| [SQL function spec](https://github.com/apache/iceberg/blob/main/format/udf-spec.md), 2026 | Shared SQL logic |
| [Materialized views](https://github.com/apache/iceberg/pull/11041), under discussion | Stored results that remember their query and inputs |
| Version 4, in development | Constraints on a table's data, relative file locations and cheaper small commits |

What is missing is the link between a version of the data and the exact program that made it, in any language.
Version 4 would help: constraints are close to the gates in a bundle, relative locations make moving tables
simpler, and cheaper commits suit branch-based publishing.

## What has to change, and where

The spec calls statistics files informational, so an engine may drop what they hold. A dependable version of this
pattern needs the changes below. Iceberg itself would never run code. It would define where a table's code is kept, how to
recognise it, and that tools must not lose it.

| Where | Change | State |
| --- | --- | --- |
| apache/iceberg, `format/puffin-spec.md` | A blob type for table code, such as `table-code-v1`: package layout, signature, recorded inputs | Not proposed. Needs a vote |
| apache/iceberg, `format/spec.md` | Writers that replace a statistics file or compact a table carry the code forward. Reading a table never runs it | Not proposed. Needs a vote |
| apache/iceberg, `StandardBlobTypes.java` | Add the type | After the vote |
| apache/iceberg, Spark statistics action | Keep blobs it did not recompute | Open (ready for review) [#19609](https://github.com/apache/iceberg/pull/19609), Spark 4.2, all CI green |
| apache/iceberg, compaction | Copy the code to the new snapshot | Not started |
| apache/iceberg-python | Open tables with unknown blob types | **Merged** [#4936](https://github.com/apache/iceberg-python/pull/4936) |
| apache/iceberg-python | Functions to attach and read table code | Not started |
| lakehq/sail | Keep blobs when computing statistics | Open [#3374](https://github.com/lakehq/sail/pull/3374), bot review fixed, awaiting maintainer CI approval |
| lakehq/sail | Keep the code through compaction. Commands to attach and run it | Not started |
| trinodb/trino | `ANALYZE` already keeps blobs listed in table metadata. Compaction needs the same rule | Not started |
| S3 Tables | Managed maintenance follows the same rule | AWS only, not open source |

The table format version, data files, REST catalog API and read-only engines need no change.

Spec changes follow Iceberg's [improvement process](https://iceberg.apache.org/contribute/): an issue, a design
document, a dev-list discussion and a vote with three positive votes from the project management committee. The
[deletion vector blob](https://github.com/apache/iceberg/pull/11238) shows that Puffin can hold more than
statistics. An [HLL sketch blob](https://github.com/apache/iceberg/pull/18513) is going through these steps now, and a
[KLL one](https://github.com/apache/iceberg/pull/8202) has been open since 2023.

## Related work

| Work | How it differs |
| --- | --- |
| [Iceberg materialized view proposal](https://github.com/apache/iceberg/pull/11041) | SQL only. The definition is a separate object, so rolling back the table does not move it |
| [Bauplan](https://docs.bauplanlabs.com/concepts/git-for-data) | Versions code and data together, in its own platform and not in the table |
| [Databricks bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/) | Deploy whole projects to a workspace. The code stays in source control |
| [F3](https://github.com/future-file-format/f3) and [AnyBlox](https://www.vldb.org/pvldb/vol18/p4017-gienieczko.pdf) | Put WebAssembly in data files, to read the data and not to produce it |

We found no project that attaches general, runnable code to Iceberg snapshots. That was a search, not a proof.

## Limits and the case against

An independent review of this work, done by a separate AI agent, advised narrowing it. Its main points stand:

- **Git may be enough.** Writing a commit ID into each snapshot gives most of the traceability. A bundle
  helps when the repository is out of reach, the exact compiled program matters, or tables move.
- **Managed maintenance may remove the code.** Compaction followed by expiry probably strips the bundle from
  a table that is rarely refreshed on S3 Tables. This has not been tested.
- **Inputs expire.** An old result can be rebuilt only while its input snapshots exist.
- **The signature covers the code**, not the rows or the recorded inputs.
- **Running code from storage needs real key management.** Issuing, rotating and revoking keys is not built.
- **Nobody has asked for it yet.** There are no users, and no test at production scale.

## What would settle it

1. Compare bundles with the simplest alternative, a commit ID on each snapshot, on a real incident.
2. Ask five data teams when git plus a table rollback was not enough.
3. Run one bundled table on S3 Tables for a month and see whether its code survives.

If those hold up, the next step is a standard blob type for table code, proposed to the Iceberg community.

## Reproduce it

You need Docker. The first command runs the 38 checks, and the second opens the same flow as a page at
`http://127.0.0.1:18091`. The last three run the 12 checks for scheduled runs and A/B
validation, the 6 for access and the 6 for checks after publishing.

```bash
docker compose -f deploy/compose.yaml -f deploy/trigger.yaml run --build --rm e2e
docker compose -f deploy/compose.yaml -f deploy/trigger.yaml --profile triggered up -d --build triggered
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.schedule_demo
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.access_demo
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.validate_demo
docker compose -f deploy/compose.yaml --profile demo run --build --rm demo python -W ignore -m exectable.polyglot_demo
docker compose -f deploy/compose.yaml --profile studio up -d --build studio  # http://127.0.0.1:18092
```
