# Your table should know how to rebuild itself

*Introducing table bundles: Iceberg tables that carry the code that built them. What that changes for data teams, what we tested on LakeSail, and why it points to AWS.*

Pick any number on a dashboard and ask what produced it. The rows are in a table. The code is in a git
repository, if you can find the right one. The schedule is in an orchestrator. The permissions are
somewhere else again. Nothing ties them together except people's memory.

Apache Iceberg already fixed half of this. Every change to a table is a snapshot, and you can go back
to any of them. But going back only moves the rows. The code that made them stays wherever it was, so a
table can be on last week's data and this week's logic, and nothing will tell you.

So we tried something simple: **attach the code to the snapshot.**

## Introducing the table bundle

Iceberg lets each snapshot point to a small side file, normally used for statistics. We put one more
thing in it: a signed package with the SQL or compiled program that built that snapshot, its quality
checks, and the exact version of every input it read.

We call it a *table bundle*. It needs no change to the Iceberg format.

Today a pipeline owns its tables. With a bundle, the table owns its pipeline. It can say what built it, it
can be rebuilt from what it carries, and it can go back in time as a whole.

## What it changes for a team

**A bad release becomes one step to undo.** Today someone restores the table, someone else reverts the code,
and the next scheduled run may still bring the problem back. With a bundle, rows and code go back together,
and automatic refreshes wait until you release them.

**"Where does this number come from?" has an answer.** The code, its version and its exact inputs are on the
table. An analyst or auditor does not need access to the repository, or the person who wrote it.

**Handovers get smaller.** When a team changes or someone leaves, the table still explains itself. There is
less to write down and less to lose.

**Related tables ship as one release.** One bundle can own a group of tables. They are checked together, and
if one fails, none is published. This can cover a whole schema.

**Less plumbing for every new table.** In our demo nobody registered a pipeline. Dropping one file was the
deployment, and new data started the next run. A platform team could run one shared service instead of
looking after a job per table.

**Tables can move.** We copied three tables to a second site with its own catalog, and they kept themselves
up to date there.

We tested the rollback, the rebuild, the grouped release and the move. The effect on a real team's week is
our expectation, not something we have measured. It should matter most to teams with audits, many
hand-offs or data in several places. If you have a few tables and a tidy repository, you will gain less.

## What we add to Iceberg

Very little. Yellow is ours, and everything else is Iceberg as it is today.

![Iceberg's layers, with our additions in yellow: a hold property in the table metadata, three entries in the snapshot summary, one blob in the statistics file, and a dispatcher and runner outside the table](what-we-add.png)

**Inside the table, three additions:**

- **One blob in the statistics file.** It holds the manifest, the SQL or compiled code, the signature and the
  snapshot ID of every input.
- **Three entries in the snapshot summary:** the code's hash, its version and the run ID. Any engine can show
  them with a normal query.
- **One table property, `table-code.hold`.** It stops automatic refreshes after a rollback.

**Outside the table, two small programs:**

- **A runner**, which builds on a branch, attaches the code, runs the checks and then publishes.
- **A dispatcher**, which listens for storage events and starts the runner. It keeps no state of its own.

**What stays the same:** the table format version, data files, manifests, the catalog and its API. An engine
that knows nothing about bundles still reads the table normally.

**What it costs:** the bundle for our three tables adds about 1.4 KB per table per refresh. A refresh also
makes five small metadata commits per table where a plain overwrite makes one, because it goes through a
branch. A compiled Rust program is larger, about 220 KB each time.

## What we ran

This runs on one desktop PC with [LakeSail's Sail](https://github.com/lakehq/sail), an open source engine
written in Rust that speaks Spark's language, next to an S3-compatible store and a standard Iceberg
catalog.

We dropped one signed file into a bucket. The storage event started a job on Sail, which built three
related tables, checked all of them, and only then published them.

Then we deleted the job file and added new orders. The commit to the orders table started a refresh by
itself, **using only the code it found on the tables**.

![A signed job file or a commit to the orders table starts the dispatcher, which starts LakeSail, which publishes three tables. Later runs read the code from the tables](s3-trigger.png)

We did not want to take our own word for it. So we compared five records of each run: the storage
system's access log, the dispatcher's log, Sail's own job history, the Iceberg catalog, and the code
inside the table files. The same upload, the same code hash, the same files and the same row counts had
to appear in each one that records them.

We also tried to break it:

- **A job signed by a stranger.** Refused before it reached the engine.
- **The same job twice.** The second one did nothing.
- **One bad table out of three.** None of the three changed.
- **Valid code copied onto an unrelated table.** Refused.
- **A bad release that passed every check.** We rolled all three tables back, rows and code.
- **New data arriving after that rollback.** The rollback stayed in place until we released it.

## Why LakeSail

Sail already had every piece we needed: branches, reading a table at a pinned snapshot, fast-forward and
rollback. We added no engine features to make this work.

We did find a bug. Computing statistics on a table erased the attached code, in Sail, Spark and Trino.
We proposed fixes for [Sail](https://github.com/lakehq/sail/pull/3374) and for
[Iceberg's Spark integration](https://github.com/apache/iceberg/pull/19609), plus one that lets
[PyIceberg](https://github.com/apache/iceberg-python/pull/4936) open tables holding blobs it does not
recognise. They help anyone who stores more than one kind of statistic, whether or not they like this idea.

## Where the bigger impact is: AWS

On one PC this is a useful trick. Built into the place where tables already live, it could change how data
teams work, because nobody would have to assemble the parts.

Everything around the table in our demo is a stand-in for something AWS already runs.

- **Holding the table:** S3 Tables.
- **Noticing a change:** S3 and CloudTrail events through EventBridge. We used storage events.
- **Running on a schedule:** EventBridge Scheduler. We have not built this part.
- **Running the code:** Lambda, or containers for larger jobs. We used Sail.
- **Deciding what it may touch:** IAM roles and Lake Formation. We have not built this part.
- **Vouching for the code:** KMS. We used a throwaway signing key.
- **Proving what happened:** CloudTrail. We used the storage access log.

![On AWS, a schedule or a commit would start a dispatcher that reads the code from the table, checks it, and starts a Lambda that commits rows and code together](aws-idea.png)

**We have not built the AWS version.** But look at what it would mean. Today S3 Tables stores a table
and keeps it tidy. With this, a table would arrive with its own logic, and the platform would supply the
rest: when to run, where to run, and what it may touch. Scheduling, compute, access and audit would
attach to the table instead of to a pipeline beside it.

The unit does not have to be one table either. In our demo one bundle owns three, published and rolled
back as a group. A whole schema can be a single release.

AWS has already started down this road with managed materialized views on S3 Tables. They cover SQL. The
opening is everything else: compiled code, other languages, and tables that still work when they leave.

That last part matters for the rest of us. The bundle format should stay open, and only the machinery
around it should belong to a cloud. The table says what it needs. The platform decides what to allow. A
table must never be able to grant itself access.

## What is not solved

- **Git gets you a long way.** Writing a commit ID into each snapshot gives you much of the traceability.
  A bundle earns its place when you cannot reach the repository, need the exact compiled program, or move
  tables between sites.
- **Several tables do not change at one instant.** Iceberg commits them one at a time, so a reader can
  briefly see a mix.
- **Running code found in storage is a serious thing to allow.** We check signatures. Managing and
  revoking keys is not built.
- **Managed maintenance may remove the code.** S3 Tables compacts and expires snapshots by itself. On a table
  that rarely refreshes, that could strip the bundle. We have not tested it.
- **Old inputs expire.** Once an input snapshot is cleaned up, that old result cannot be rebuilt.
- **This was a small test.** One PC, about 100,000 rows, no production use.

Others are close. [Bauplan](https://docs.bauplanlabs.com/concepts/git-for-data) versions code and data
together in its own platform. The Iceberg community is working on a
[materialized view standard](https://github.com/apache/iceberg/pull/11041) for SQL. We have not found
anyone attaching general code to the snapshot itself. If you know of someone, please tell us.

## The exact setup

**Machine:** AMD Ryzen 5 5600X (6 cores, 12 threads), 32 GB of memory, NVMe SSD, Windows 10. Everything ran in
Docker 29.1 with 12 CPUs and 15.6 GB available.

**Software:**

- Sail 0.8.0, the released version, unmodified, in local cluster mode
- PySpark Connect client 4.1.4, to send SQL to Sail
- Apache Iceberg REST catalog, the 1.10.1 test image, with Iceberg format version 2 tables
- PyIceberg 0.12.0, to attach and read the bundle
- MinIO, December 2026 build, as the S3-compatible store
- Python 3.12, with Ed25519 signatures and zstd compression
- For the engine comparison, run earlier on an Apple silicon Mac: Spark 4.1.1 with Iceberg 1.12.0, and Trino 484

**Data:** 100,000 generated orders over 14 days, about 12% of them cancelled. One bundle with three SQL files
builds `clean_orders` (about 88,000 rows), `daily_revenue` (14 rows) and `order_sizes` (3 rows).

**Measured:**

- File lands in the bucket to three tables published: 4.8 to 6.0 seconds
- Work inside Sail for one run: 30 to 36 jobs and 58 to 64 tasks, all successful
- Rolling back all three tables, rows and code: 237 milliseconds
- Rolling back a single table: 43 to 65 milliseconds, with no job re-run

**Checks:** 60 in total, all passing. 38 cover the flow above, 10 a single table, 7 a WebAssembly version and
5 a copy of the tables moved to a second site. These numbers show that it works. They are not a benchmark.

## What we would like from you

**Tell us about a time that git plus a table rollback was not enough.** A bad release, an audit, a
handover between teams, a table nobody could rebuild. Those stories will decide whether this becomes a
standard or stays a demo.

The code, the checks and the failures are all here:
[github.com/javaids33/lakesail-whitepaper-demo](https://github.com/javaids33/lakesail-whitepaper-demo)
