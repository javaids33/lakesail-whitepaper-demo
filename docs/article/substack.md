# Where Apache Iceberg should go next

*My opinion: a table should carry the code that made it and know how to rebuild itself. Explained one block at a time, no background needed.*

I think the next big step for Apache Iceberg is this: **a table should carry the code that made it.**

Iceberg is a free, shared way to store large tables, and many companies and tools already use it. It made tables easy to
share and gave them a memory. I think the next level is a table that knows how to rebuild itself.

Today it can't. Think about a cake someone left on your kitchen table. You can see it. You can eat it. But you have no
idea how it was made.

Most company data works like that. There is a table of numbers, and a dashboard that shows them. Ask what produced those
numbers, and people start searching: a code folder somewhere, a timer in another system, a person who left last year.

I want the recipe to stay with the cake.

## Why I think this is Iceberg's next step

Iceberg has been heading this way for years:

1. First it described **the data**: which files make up a table, and what it looked like before.
2. Then it added ways to describe **saved queries** and **shared functions**, so different tools can use the same logic.
3. Now its community is discussing **saved results that remember the query behind them**.

The missing piece is the link between *this exact data* and *the exact code that made it*, whatever language that code is
in. Once a table has that, a lot more becomes possible. It can refresh itself, test its own changes, undo its own mistakes
and move somewhere new without losing its history.

This is my opinion, not a plan from the Iceberg project. So I built a small version to see if it holds up.

I don't have a good name for the whole thing yet. Let me lay out the blocks, and we can build it together.

![Seven blocks stacked up. From the bottom: a table with a memory, the recipe inside, something to open it, wake up run close, try before you swap, house rules, and at the top a lake that runs itself](blocks.png)

## Block 1: a table with a memory

Companies keep huge amounts of data as plain files in cheap online storage. Amazon's version is called **S3**, and
a storage area in it is called a **bucket**. A big collection of data kept this way is a **data lake**.

Loose files are hard to work with. **Apache Iceberg** organises them so they behave like one table, and many different
tools can read it.

Iceberg also remembers. Every time the table changes, it keeps a **snapshot**, like a save point in a game. If
something goes wrong, you can go back.

There is one gap. Going back brings back the old *rows*. It does not bring back the *code* that made them. You get
yesterday's cake with today's recipe, and nothing tells you they don't match.

## Block 2: put the recipe inside

So I put the code into the save point itself.

Here is what an Iceberg table looks like if you open its folder, and what changes. Yellow is what I add, and the file names
are shortened:

![Two folder listings side by side. Today an Iceberg table has data files and metadata files. With the recipe, two small entries are added to metadata.json and one .stats file holds the code, checks, signature and inputs](files.png)

- **data** holds the rows.
- **metadata** is the table's memory: which files belong to which save point.
- **The .stats file** is something Iceberg already allows, normally for statistics. I use it to carry the recipe.

The recipe has four parts: the code, the checks the result must pass, a signature showing who approved it, and the
exact version of every table it read.

I call this a **table bundle**. This is what one save point says in a real table from my tests. The last three lines
are the new ones:

```
"summary": {
  "operation": "overwrite",
  "total-records": "14",
  "table-code.version": "1.0.0",
  "table-code.sha256": "d5b4e6188c1dd46b...",
  "table-code.run": "5bedb70be1f1"
}
```

Now going back brings back the rows *and* the recipe, in one step. And anyone can ask the table, "What made you?"

It is small. With ordinary SQL code, it added about 1.4 KB each time a table was refreshed.

## Block 3: something to open it

A recipe needs a cook. On your computer, you double-click an .exe and the system runs it. For a table, the thing
that opens it is an **engine**: software that reads tables and runs code on them.

I used **Sail**, a free, open source engine from a company called **LakeSail**. With the recipe on the table, Sail
doesn't need anyone to set up a job first. It opens the table and finds what to run, what to read and what to check.

### Why LakeSail?

- **It starts fast.** In my tests Sail was ready in under a second. That matters for the next block, where it
  starts, does one job and leaves.
- **It speaks a language teams already use.** Sail runs the same SQL as Apache Spark, one of the most common data
  tools. People can keep the code they have.
- **It adds variety.** Much of the Iceberg world grew up around one programming language, Java. Sail is written from
  scratch in another one, Rust. If the idea works there too, it belongs to the table and not to one tool. Spark and
  Trino, two of the well-known Java engines, could still read these tables in my tests.

### And why Rust and WASM?

Not every recipe is SQL. Some need a real program. But running a stranger's program on your data is scary.

**WebAssembly**, or WASM, is a way to pack a program into a sealed box. It was made for web browsers. The same box runs
on almost any computer, and it can only touch what you hand it. Mine get the input data and nothing else: no internet
and no other files.

I wrote the first compiled programs in **Rust** because it packs into a small box with nothing extra to install, about
870 KB here. To prove the recipe truly doesn't care about the language, I later built a language-agnostic runner and ran
the **exact same anomaly detector in five languages** — SQL on LakeSail, Rust in WASM, Python (Arrow IPC), Node.js, and
Bash/awk — each on its own Iceberg branch. All five produced bit-for-bit identical rows (`0` differences).

That is the point of both choices. No single company, engine or language should own the idea.

![Full-stack Studio control plane showing all 5 languages matching with 0 differences across Iceberg branches, live S3 objects, and decoded Puffin blobs](../demo/studio-preview.png)

*A full walkthrough video of all six layers running live (UI, Cron, Iceberg REST, LakeSail, the 5-language sandbox, Git-style branches, and MinIO S3) is in the repo at [`docs/demo/walkthrough.mp4`](../demo/walkthrough.mp4).*

## Block 4: wake up, run, close

Many data systems keep a machine running all day, waiting for work. This doesn't need one.

![A timer says do sales at 2 a.m. A small program wakes, reads the recipe on the table, cooks with Sail or in a sandbox, serves if the checks pass, and leaves. The whole visit takes about two seconds](wake-run-close.png)

The timer knows two things: *when* to check and *which part* of the lake to visit. Everything else — including the
table's own cron refresh cadence (e.g. `cron(*/5 * * * ? *)`, the same syntax AWS EventBridge uses) — lives inside the
table's manifest, just like a materialized view refresh schedule.

I tested this with a basic timer. A small program woke up, found a sales table with new orders (or a due cron schedule),
started Sail, ran the recipe it found there, checked the result, published it and left. **It took about two seconds, and
nothing was left running.** When nothing was stale or due, it left without starting Sail at all.

It also works without a timer. In another test, new data arriving in storage started the work by itself.

## Block 5: try before you swap

Say someone wants to improve a recipe. How do you know the new one is right?

You bake it beside the old one, with the same ingredients, and compare. Nobody eats the test cake. Iceberg has
**branches** for this: private copies that normal readers don't see.

![Three trial versions made from the same orders. Version A passes its checks but all 14 days differ, so it is dropped. Version B is identical and is promoted. Version C fails its checks and is dropped](ab-validation.png)

I tried three new versions of a sales table at once:

- **Version A looked fine and was wrong.** It passed every check. But the comparison showed that all 14 days had
  changed, because it was counting cancelled orders.
- **Version B was a safe tidy-up.** Every row matched, so I made it the real one.
- **Version C failed a check** and could not be used.

There was no separate release step. The next scheduled run simply used version B's recipe, because that was now the
one on the table.

### Then check again once it's live

Some mistakes get past every test. The recipe is fine, but the ingredients are bad. Or someone edits the table by hand
a week later. So it helps to look a second time, after people are already using the numbers.

![Before going live, a trial beside the real table asks what would change, and checks ask if it breaks a rule. After going live, the result is compared with last time and with the recipe. If it is fine it stays. If it is wrong it is undone and paused](before-after.png)

I tried two bad days:

- **A supplier sent prices in cents instead of euros.** Nothing looked broken, and every check before going live passed.
  Afterwards, a simple rule noticed that revenue had jumped 481% when the limit was 20%.
- **Someone added a row by hand.** The table's recipe never made that row, so it stood out straight away.

Both times, one command brought back the last good version, rows and recipe. It also paused automatic updates, so the next
scheduled run would not bring the mistake back. That post-publish check is now wired into the scheduled runner and the
dispatcher whenever a table's manifest declares `after` rules.

### What a team could get out of this

I haven't measured these with a real team. They are what I would expect from the tests:

- **Quiet mistakes get caught.** The dangerous number is not the one that crashes. It is the one that looks normal and is
  wrong, like version A.
- **Reviews get easier.** "This changes all 14 days" is easier to discuss than 40 lines of code.
- **No second copy of everything.** The trial happens inside the real table, with the real data, where readers can't see
  it.
- **Trying things feels safer.** If undoing takes one step, people are less afraid to improve things.
- **Bad data stays around for less time.** You find it at the next check, not when a customer calls.
- **There is a trail.** Each version keeps its recipe and the exact data it used, so you can go back and see why a number
  changed.

Two limits. Each trial does the work again, so big tables cost more to test. And the comparison shows you *what* changed, not
which answer is right. A person still decides that.

## Block 6: house rules

Now the table can run code, so who is allowed to do what?

Many teams run a separate system just for these rules. On AWS, Amazon's cloud, there is already one built in, called
**IAM**. It gives each person or program a role, and each role a list of what it may touch. S3 has a version made for
Iceberg tables, called **S3 Tables**, and IAM can give out access to a whole section or a single table there.

![A viewer can read the rows and recipe in the sales section but cannot change anything. A runner can read and refresh the sales section. Both are refused in the operations section](access.png)

This is the heart of such a rule, adapted from [Amazon's own example](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-resource-based-policies.html).
It lets a role read the sales section:

```
{
  "Effect": "Allow",
  "Action": [
    "s3tables:GetTableData",
    "s3tables:GetTableMetadataLocation"
  ],
  "Resource": "arn:aws:s3tables:us-east-1:111122223333:bucket/lake/table/*",
  "Condition": {
    "StringLike": { "s3tables:namespace": "sales" }
  }
}
```

I haven't run that on AWS. I tested the same idea with similar rules on an S3-style store on my PC:

- **The viewer** could read the sales rows and the recipe. They could even re-run the recipe and confirm that every
  row was right, without being able to change anything.
- **The runner**, the program that wakes up, could refresh sales. It was refused in the operations section.

I like the first one most. An auditor could check a number for themselves with read-only access.

Reading Amazon's documentation also turned up some things to plan for:

- **Anyone who can read the files can read the recipe.** So never put a password in one.
- **IAM has no rule for a single branch.** A developer who may write a trial version could also change the real table.
  So developers should hand in a signed recipe, and only the runner should write.
- **Leftover branches stop S3 Tables from cleaning up old save points.** Trials must be deleted when they are done.
- **Hiding single columns or rows** needs another service, Lake Formation, and only works in engines it trusts.

One rule stays the same everywhere: **the table may ask for access, but it never gives itself access.**

## Block 7: a lake that runs itself

Stack the blocks up and you get the thing I have in my head.

![Timers for sales, finance and operations each start a short Lambda, which reads the recipe from its section of one S3 bucket, updates the tables and disappears. This is an idea and is not built yet](aws-sections.png)

One bucket, split into sections. Sales, finance and operations each keep their own tables, and each table carries its
own business rules. A timer fires a **Lambda**, which is a small program Amazon runs for you and only charges for
while it works. It opens the section, follows the recipes, updates the tables and disappears.

No server sits waiting. No separate system has to remember how each table is made. The storage stops being a place
where data sits and becomes something that looks after itself.

**This last block is not built.** The blocks under it work on my PC. I chose AWS for the picture because it already
has the storage, the timers, the short-lived programs and the access rules. What is missing is the recipe.

It doesn't have to be AWS, though. The table stays the same, and the parts around it change:

- **On your own servers:** S3-style storage, an ordinary timer, and your own access rules, with a tool such as Open
  Policy Agent. This is closest to what I tested.
- **On AWS:** S3 Tables, EventBridge for the timers, Lambda, and IAM.
- **On another cloud:** its own storage, timers and access rules. I haven't looked into these yet.

## What would have to change

All of this works today without changing Iceberg. But it is fragile. Iceberg treats that .stats file as optional, so a
tool may throw the recipe away. I found three engines that did, including Sail.

Iceberg would not have to run any code. It would only have to agree on where the recipe lives, and that tools must
not lose it. In short:

- **Iceberg's rulebook** ([apache/iceberg](https://github.com/apache/iceberg)) needs an official entry for table code.
  This is the big one. It takes a public proposal and a vote.
- **Iceberg's Java code** (same place) must stop erasing it. [My fix](https://github.com/apache/iceberg/pull/19609)
  is open for review with all CI checks passing.
- **PyIceberg**, the Python version, must open tables with entries it doesn't recognise.
  **[My fix](https://github.com/apache/iceberg-python/pull/4936) is now merged!**
- **Sail** must keep the recipe too. [My fix](https://github.com/lakehq/sail/pull/3374) is open and waiting for a
  maintainer to run CI. After that, a built-in "run this table" command would make it a true cook.
- **Amazon** would have to make S3 Tables' automatic clean-up respect the recipe. Only Amazon can do that.

The full list, file by file, is in
[the paper](https://github.com/javaids33/lakesail-whitepaper-demo/blob/main/docs/article/paper.md).

## What I don't know yet

- **You may not need this.** If your code is tidy and easy to find, writing its version number on each save point gets
  you most of the way.
- **Running code found in storage is serious.** I check signatures, but managing the keys properly is not built.
- **Old ingredients get thrown away.** Once an old version of the input data is deleted, that result can't be rebuilt.
- **My tests were small.** One desktop PC and about 100,000 orders. Nobody uses this for real work.

Others are close. [Bauplan](https://docs.bauplanlabs.com/concepts/git-for-data) keeps code and data together inside its
own platform, and the Iceberg community is working on
[a standard for saved query results](https://github.com/apache/iceberg/pull/11041). I haven't found anyone putting
general code inside the table's own save points. If you have, please tell me.

## For the technical readers

Everything ran in Docker on one PC (Ryzen 5 5600X, 32 GB of memory) with unmodified Sail 0.8.0, PyIceberg 0.12.0, the
standard Iceberg REST catalog and MinIO as the S3-style store.

- **Timer to finished table:** 1.6 to 3.3 seconds with new data, or 5.8 with another test running at the same time
- **New file in storage to three published tables:** 3 to 6 seconds
- **Undoing a bad release, rows and recipe:** 32 to 65 milliseconds for one table
- **Checks:** 92 integration checks + 18 unit tests (110 total), including 5-language equivalence (SQL, Rust-WASM, Python, Node.js, Bash/awk) and manifest cron schedules, all passing

These numbers show that it works. They are not a speed contest.

## Help me build it, and name it

The blocks, the tests and the failures are all here:
[github.com/javaids33/lakesail-whitepaper-demo](https://github.com/javaids33/lakesail-whitepaper-demo)

I would love to hear two things:

1. **Has a number ever gone wrong, and nobody could say what made it?** Tell me what happened.
2. **What would you call this?** "Table bundle" is my name for one block. The whole stack still needs one.
