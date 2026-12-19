# For the next agent

Read [HANDOFF.md](HANDOFF.md) first. It has the status, the plan and the exact commands. Start with
"Finish the Sail fix".

## Ask the owner first

- Opening the PyIceberg or Sail pull requests. They have been asked and have not answered.
- Marking apache/iceberg#19609 ready for review. They need to read and understand it first.

## Things that cost time to find out

- Do not list the code blob in table metadata. PyIceberg 0.12 then cannot load the table. See
  [docs/INTEROP.md](docs/INTEROP.md).
- MinIO images no longer pull from Docker Hub or Quay. `deploy/compose.yaml` uses Chainguard's image.
- Sail 0.8.0 recognises `rewrite_table_path` but does not implement it, so the second-site proof uses Spark.
- `exectable/interop.py` overwrites `docs/results/interop.json`, which records stock Sail 0.8.0.
- Iceberg changes under `format/` need a proposal, a dev-list discussion and a vote, not just a pull request.

## Keep true

- The README and docs separate what was measured from what is an idea. The AWS section is an idea.
- Update HANDOFF.md when a step is finished.
