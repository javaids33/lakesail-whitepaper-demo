# Your table should know how to rebuild itself

*Introducing table bundles: like an .exe for an Iceberg table. What it means for LakeSail, what AWS could take off your hands, and what Iceberg would need to change.*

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

## Like an .exe, but for a table

An .exe is easy to run because everything it needs to start comes in one file. You do not ask which folder
the code is in or what to run first. You open it, and the operating system does the rest.

A bundled table works the same way. The table is the program and its data together. **LakeSail's Sail is what
opens it.**

That changes what an engine is for:

- **The workload arrives complete.** What to run, which inputs, which checks and where to publish all come with
  the table. Nobody sets up a job in the engine first.
- **The engine can be started, stopped or replaced.** It holds nothing that would be lost. In our demo the
  service that starts Sail keeps no state either. It reads what to do from the tables.
- **Every bundled table is work the engine can pick up.** For LakeSail, that is a new way in: point Sail at a
  catalog, and the tables explain how to keep themselves fresh.
- **Existing Spark SQL is a good fit.** Sail speaks Spark's language, so teams can keep the SQL they have.

Sail already had every piece we needed: branches, reading a table at a fixed snapshot, fast-forward and
rollback. We ran the released version without changing it.

It could go further. Today our own program does the steps around Sail, and each refresh takes five small
commits per table. If Sail had a built-in "run this table's code" command, it could do the same in fewer. That
is our suggestion, not something on LakeSail's roadmap.

### Wake up, run, close

An .exe does not sit in memory all night waiting for you. A bundled table does not need to either. A schedule
knows two things: a time, and a section of the lake. Everything else is on the tables.

![A schedule starts one short process. It pulls the code from the table, runs it on Sail or in a WASM sandbox, commits the new rows with the same code, and closes](wake-run-close.png)

We ran this with plain cron:

1. Cron started one small process and told it only "sales" and which signer to trust.
2. It looked at the sales tables and found one whose orders had changed.
3. It started its own copy of Sail, in about half a second, and ran the SQL it found on that table.
4. It checked the result, published it and shut down.

The whole thing took about two seconds, and nothing was left running. When there was nothing new, it left without
starting Sail at all. A table whose code is a compiled WebAssembly program went through the same steps. That
program runs in a small sandbox next to Sail, not inside it.

The comparison with an .exe has limits. A bundle with SQL still needs an engine that understands that SQL. Our compiled
version, which uses WebAssembly, is closer to a real .exe. And as with any .exe, you should not run one from a
stranger, so every bundle is signed and unknown signers are refused.

## What it changes for a team

**A bad release becomes one step to undo.** Today someone restores the table, someone else reverts the code,
and the next scheduled run may still bring the problem back. With a bundle, rows and code go back together,
and automatic refreshes wait until you release them.

**"Where does this number come from?" has an answer.** The code, its version and its exact inputs are on the
table. An analyst or auditor does not need access to the repository, or the person who wrote it.

**You can try a change next to the real thing.** More on this below.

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

## Testing two versions side by side

Teams often test a pipeline change in a copy of production that is never quite the same. With bundles, a team
can build the new version inside the real table, on a branch that readers do not see.

We tried three changes to a live revenue table at once:

![Three candidate versions are built from the same orders. One changes all 14 days and is dropped, one gives identical rows and is promoted, and one fails its checks and is dropped](ab-validation.png)

- **A looked fine and was wrong.** It passed every check. But it counted cancelled orders, so the comparison
  showed that all 14 days had changed.
- **B was a safe rewrite.** Every row was identical, so we promoted it.
- **C broke a check** and could not be promoted.

All three read the same fixed version of the orders, so any difference had to come from the code. Readers kept
seeing the live table the whole time.

For the team, the working day would look like this:

1. Write the change and sign it.
2. Build it on a branch of the real table.
3. Compare it with what is live.
4. Promote it or drop it. If it turns out badly later, roll back.

There is no separate deployment. After we promoted B, the next scheduled run picked up B's code by itself. And a
version built before the latest refresh was refused, so an old test cannot overwrite newer data.

This compares the data two versions produce. It does not split live users between them, as a website A/B test does.

## What gets added to the metadata

Very little. Yellow is ours, and everything else is Iceberg as it is today.

![Iceberg's layers, with our additions in yellow: a hold property in the table metadata, three entries in the snapshot summary, one blob in the statistics file, and a dispatcher and runner outside the table](what-we-add.png)

These are real entries from our `mart.daily_revenue` table. Long values are shortened, and `inputs`, which is
stored as a text string, is unfolded.

**1. The snapshot says what built it.** The last three lines are ours:

```
"snapshot-id": 344641330652517433,
"summary": {
  "operation": "overwrite",
  "total-records": "14",
  "table-code.sha256": "d5b4e6188c1dd46b...",
  "table-code.version": "1.0.0",
  "table-code.run": "5bedb70be1f1"
}
```

**2. The statistics file carries the code.** Iceberg already lets a snapshot have one such file, in a format
called Puffin. We add one entry to it:

```
{
  "type": "rustlake-table-code-v1",
  "snapshot-id": 344641330652517433,
  "compression-codec": "zstd",
  "length": 678,
  "properties": {
    "version": "1.0.0",
    "kind": "sql",
    "sha256": "d5b4e6188c1dd46b...",
    "signer": "b1a2d2ab21e05e06...",
    "signature": "8ad88a276bb8e968...",
    "inputs": {
      "orders": 5539025228445931025,
      "clean_orders": 2134541803180406686
    },
    "output": "daily_revenue",
    "run": "5bedb70be1f1"
  }
}
```

Those 678 bytes are the whole program: three SQL files and a manifest. The `inputs` are the exact versions of
the tables it read, which is what makes an old result repeatable.

**3. The manifest says what to build and what to check.** This is one of its three outputs:

```
{
  "name": "daily_revenue",
  "target": "mart.daily_revenue",
  "entrypoint": "daily_revenue.sql",
  "gates": [
    {"check": "unique", "column": "day"},
    {"check": "not_null", "column": "revenue"}
  ]
}
```

**4. One table property pauses refreshes** after a rollback:

```
"table-code.hold": "true"
```

Any engine can already show which code built each version:

```
SELECT snapshot_id, summary['table-code.version']
FROM mart.daily_revenue.snapshots
```

**What stays the same:** the format version, data files, manifests, the catalog and its API. An engine that
knows nothing about bundles still reads the table normally.

**What it costs:** about 1.4 KB per table per refresh here, or about 220 KB with a compiled Rust program.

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

We also found a bug. Computing statistics on a table erased the attached code, in Sail, Spark and Trino. We
proposed fixes for [Sail](https://github.com/lakehq/sail/pull/3374) and
[Iceberg's Spark integration](https://github.com/apache/iceberg/pull/19609), and one that lets
[PyIceberg](https://github.com/apache/iceberg-python/pull/4936) open tables holding entries it does not
recognise. They help anyone who stores more than one kind of statistic.

## What AWS could take off your hands

LakeSail shows that the table can bring its own work. To use it today, you still have to run the parts around
it. AWS already runs a version of every one of them:

- **Storing and tidying the table:** S3 Tables. We used an S3-compatible store.
- **Noticing new data:** EventBridge. We wrote a small service.
- **Running the code:** Lambda, or containers for larger jobs. We ran Sail ourselves.
- **Starting on time:** EventBridge Scheduler. We used cron.
- **Vouching for the code:** KMS. We used a throwaway key.
- **Deciding what it may touch:** IAM and Lake Formation. We have not built this.
- **Recording what happened:** CloudTrail. We kept our own logs.

**We have not built the AWS version.** This is how we picture it:

![An idea: schedules for sales, finance and operations each start a short Lambda, which reads the code from its section of one S3 table bucket, commits the result and shuts down](aws-sections.png)

S3 Tables already lets you divide one bucket into named sections. Picture one for sales, one for finance and one
for operations. Each section holds its tables, and the tables hold their own business logic.

The schedule only knows when to look and where. It starts a Lambda, the Lambda reads the code from that section,
runs it, commits and shuts down. Between runs, no server is waiting and nothing is billed for compute. **The bucket
stops being a place where data is kept and becomes a data lake that runs itself.**

This is the same wake, run and close we tested with cron, and our test also refreshed one section without touching
another. What we have not tried is Sail inside a Lambda. A Lambda can run for
[up to 30 minutes with 10 GB of memory](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html),
so larger tables would need a container.

If AWS built this in, we would expect:

- **Setup mostly disappears.** You would put a signed table in a bucket and approve what it may touch. There
  would be no pipeline to register and no servers to look after.
- **Data gets fresher.** An hourly job can leave data up to an hour old. A refresh that starts when data
  arrives does not wait for the clock. In our demo it took about 3 to 6 seconds from new file to three
  published tables. On AWS it would depend on event delays and start-up times, which we have not measured.
- **Connecting gets easier.** Any engine that reads Iceberg can read the table. Any team given the table gets its
  logic, its checks and its history too.
- **You manage tables, not pipelines.** Scheduling, compute, access and audit would attach to the table. A
  whole schema could be one release.

AWS already offers managed materialized views on S3 Tables, which do this for SQL inside AWS. The opening is
everything else: compiled code, rolling back code together with data, and tables that still work when they
leave.

So two rules matter. **The table asks, and the platform decides:** a table must never be able to grant itself
access. And **the bundle format stays open**, so only the machinery around it belongs to a cloud.

## The natural next step for Iceberg

This may sound like a leap. Looking at
[Iceberg's own spec](https://iceberg.apache.org/spec/), it looks more like the next step on a road it is
already on:

- **Version 1** made files behave like a table, with snapshots you can go back to.
- **Version 2** added changing and deleting single rows.
- **Version 3** added richer data types and row lineage, which tracks rows as they change.
- **Views** got their own spec, so a saved query can be shared between engines.
- **SQL functions** got [a spec](https://github.com/apache/iceberg/blob/main/format/udf-spec.md) this year, so
  logic can be shared too.
- **Materialized views** are [being discussed now](https://github.com/apache/iceberg/pull/11041): stored results
  that remember the query and the inputs behind them.

First Iceberg described data. Then it began to describe logic. **The missing piece is the link between a version
of the data and the exact program that made it,** in any language. That is what a table bundle adds.

Version 4, still being developed, points the same way. It adds constraints, which are rules a table's data
should meet. It adds relative file locations, which make tables easier to move. And it aims to make small commits
cheaper, which would help a pattern that makes several.

## What has to change, and where

Everything above runs today without changing Iceberg. But it is not safe to rely on yet. Iceberg treats statistics
files as optional information, so any tool may drop what we put there.

What we would ask for is small. **Iceberg would not run any code.** It would only agree on where a table's code is
kept, how to recognise it, and that tools must not lose it. Running it stays a choice for each engine.

**1. The Iceberg specification** ([apache/iceberg](https://github.com/apache/iceberg), the `format` folder). This is
the change that makes it official:

- In `puffin-spec.md`, add an entry type for table code, for example `table-code-v1`. It would define what is in the
  package, how it is signed and how its inputs are recorded.
- In `spec.md`, add a rule: a tool that rewrites a statistics file or compacts a table must carry the code forward.
- Also state that reading a table never runs its code.

**2. Iceberg's Java library** (the same repository). Spark and Trino build on it:

- Add the new type to `StandardBlobTypes.java`.
- Stop the statistics job from erasing other entries. [Our fix](https://github.com/apache/iceberg/pull/19609) is a
  draft for the newest Spark version, and older versions would follow.
- Carry the code forward when a table is compacted. Not started.

**3. PyIceberg** ([apache/iceberg-python](https://github.com/apache/iceberg-python)):

- Open tables that contain entry types it does not know. [Our fix](https://github.com/apache/iceberg-python/pull/4936)
  has been approved by a reviewer and is waiting to be merged.
- Add simple functions to attach and read a table's code. Today we use our own.

**4. LakeSail's Sail** ([lakehq/sail](https://github.com/lakehq/sail)):

- Keep the code when statistics are computed. [Our fix](https://github.com/lakehq/sail/pull/3374) is waiting for review.
- Keep it through compaction too. Not started.
- Add commands to attach a table's code and to run it. This is what would turn Sail into the thing that opens the .exe.

**5. Trino** ([trinodb/trino](https://github.com/trinodb/trino)). Probably nothing for statistics. It already keeps
other entries when the table's metadata lists them, which becomes safe to do once the PyIceberg fix is released.
Compaction needs the same rule as everyone else.

**6. S3 Tables.** This one is not open source. AWS would have to make sure its automatic maintenance follows the
same rule.

**What does not need to change:** the table format version, the data files, the catalog API, and every engine that
only reads.

The order matters. First the small fixes, which help people who never use bundles. Then two engines running the
same bundled table. Then the proposal: an issue, a design document, a discussion on the developer mailing list, and
a vote that needs [three votes in favour](https://iceberg.apache.org/contribute/) from the project's management
committee.

There is a precedent. In 2024, Iceberg added an entry type for
[marking deleted rows](https://github.com/apache/iceberg/pull/11238), so these files already hold more than
statistics. A proposal for [a new kind of sketch](https://github.com/apache/iceberg/pull/18513) is going through the
same steps now. It can also stall: [one from 2023](https://github.com/apache/iceberg/pull/8202) is still open.

Code is a bigger thing to ask for than a statistic. We expect hard questions about security, and about whether this
should be part of the materialized view work instead. Those are the right questions to ask.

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

- File lands in the bucket to three tables published: 3.0 to 6.0 seconds
- Work inside Sail for one run: 30 to 36 jobs and 58 to 64 tasks, all successful
- Scheduled run with new data, from start to exit: 1.6 to 3.3 seconds
- Rolling back all three tables, rows and code: 237 to 289 milliseconds
- Rolling back a single table: 32 to 65 milliseconds, with no job re-run

**Checks:** 72 in total, all passing. 38 cover the flow started by S3, 12 scheduled runs and side-by-side versions, 10 a
single table, 7 a WebAssembly version and 5 a copy of the tables moved to a second site. These numbers show that it works. They are not a benchmark.

## What we would like from you

**Tell us about a time that git plus a table rollback was not enough.** A bad release, an audit, a
handover between teams, a table nobody could rebuild. Those stories will decide whether this becomes a
standard or stays a demo.

The code, the checks and the failures are all here:
[github.com/javaids33/lakesail-whitepaper-demo](https://github.com/javaids33/lakesail-whitepaper-demo)
