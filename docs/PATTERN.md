# The pattern: name, diagrams and how it compares to DABs

## Name

**Recommended: "table bundle".** A table bundle is signed code attached to an Iceberg snapshot. A table
that has one is a *bundled table*. This is a proposal. The owner decides.

| Candidate | For | Against |
| --- | --- | --- |
| **Table bundle** | Says what it is. Anyone who knows Databricks bundles gets it at once. A web and GitHub search on 19 December 2026 found no product using it | Invites the comparison below, so the difference has to be explained |
| Executable table | The name used in this repo so far | ClickHouse already has an [`Executable` table engine](https://clickhouse.com/docs/engines/table-engines/special/executable) that means something else: a script run on each query |
| Glacier | The whitepaper's name | An Amazon product |

"Iceberg" is an Apache trademark, so a product should be "Table Bundles for Apache Iceberg", not
"Iceberg Bundles". This was a quick search, not a trademark check.

## On LakeSail (built, 10 of 10 checks pass)

```mermaid
flowchart LR
  dev[Signed bundle<br/>manifest + SQL] --> pin[Pin inputs to<br/>their snapshots]
  subgraph sail[Sail]
    pin --> branch[Write rows<br/>to a branch]
    gates{Quality<br/>gates}
    ff[Fast-forward main]
    gates -->|pass| ff
    gates -->|fail| stay[Branch stays,<br/>main unchanged]
  end
  branch --> attach[Attach bundle to<br/>the snapshot]
  attach --> gates
  ff --> main[(main: rows + code)]
```

What one table looks like afterwards. A rollback moves one pointer, so rows and code cannot disagree:

```mermaid
flowchart TB
  main([main]) -->|after rollback| s1
  main -.->|before rollback| s2
  subgraph s1[Snapshot 1]
    r1[Rows<br/>22,254,442.77] --- c1[Code 1.0.0]
  end
  subgraph s2[Snapshot 2, bad release]
    r2[Rows<br/>25,258,566.79] --- c2[Code 1.1.0]
  end
```

## On AWS (an idea, nothing built)

The diagram and its limits are in the [README](../README.md#where-this-could-grow-aws-runs-it). In
short, the table stays the same and the parts around it change:

| Job | LakeSail today | AWS idea |
| --- | --- | --- |
| Start a run | You, your scheduler, or a storage event | EventBridge: a schedule, or a commit to an input |
| Run the code | Sail, SQL | Lambda with the WASM sandbox |
| Publish | Branch, gates, fast-forward | Rows and code in one commit |
| Control network access | Not needed | The operator maps a name to a VPC |

## Do Databricks Asset Bundles make this redundant?

No, but they shape how people will understand it. DABs are now called
[Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/). They answer
"how do I ship this project to a workspace?". A table bundle answers "what built this data, and can I
get it back?".

| | DABs | Table bundle |
| --- | --- | --- |
| Unit | A project: jobs, pipelines, dashboards, schemas | One table, or several tables built together |
| Where the code lives | In source control, deployed to a workspace | In the table, on each snapshot |
| What records the state | [A state file](https://docs.databricks.com/aws/en/dev-tools/bundles/direct) of the deployed configuration | Iceberg table metadata |
| Undo a bad release | Deploy the old version, and restore the table as a separate step. The docs we read describe no rollback of both together | One metadata commit per table, for both |
| Runs on | Databricks workspaces | Sail today. Any engine, once it has a runner |
| Licence | The CLI has Databricks' own licence | Still to be chosen. Apache-2.0 is recommended |

**Is it easier on Iceberg?** Partly.

- *Easier:* Iceberg already gives versions, branches, atomic commits and a record of the current state.
  A bundle tool normally has to build those itself.
- *Not easier:* DABs also handle permissions, compute, environments and everything that is not a table.
  Rebuilding that would be a large product, and a worse one.

**So copy the authoring, not the scope.** A `table-bundle.yaml` listing several tables, with
`validate`, `plan` and `deploy --target prod`, would feel familiar to DABs users and fits this format.
The manifest can already list several tables. The commands do not exist yet. The two also work together: a DAB could deploy the job that publishes a table
bundle.

## What to worry about

| Risk | How serious | What to do |
| --- | --- | --- |
| AWS or Databricks adds the same thing to managed tables | High. AWS already sells managed SQL refresh | Stay open and cross-engine, and cover code beyond SQL |
| People hear "another DABs" and stop listening | Medium | Lead with the rollback demo, which is the part DABs do not describe |
| Running code found in storage | High until key management exists | Signed code only, a sandbox, and no network by default |
| Engines that erase the code when computing statistics | Real today in Spark, Sail and Trino | The upstream fixes in [`upstream`](../upstream) |
| Nobody has asked for it | Unknown, and the largest | Show it to five teams before building more |

## Benefits

| Benefit | Evidence |
| --- | --- |
| Undo a bad release without re-running a job | Measured: one metadata commit, 32 to 65 ms on demo data |
| Answer "what built this number?" from the table itself | Measured: old snapshots reproduce row for row after their input changed |
| Move a table and keep it working | Measured: three tables refreshed at a second site |
| Detect writes that bypass the code | Measured |
| Fewer separate systems to keep in step | Judgement, not measured |
