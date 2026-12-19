# Table code format, version 1 (draft)

## Where the code lives

Each snapshot produced by code has a Puffin statistics file with one blob of type
`rustlake-table-code-v1`. Table metadata already references that file, so standard maintenance treats
it as part of the table:

| Operation | Effect on the code |
| --- | --- |
| Roll back | The restored snapshot's code is current again |
| Expire snapshots | Code is deleted together with the snapshot it produced |
| Remove orphan files | Kept, because metadata references it |
| Rewrite table path | Copied with the table |

A loose folder next to `data/`, as in the original whitepaper, has none of these properties. Orphan
cleanup deletes it.

## The blob

The payload is a tar, compressed with zstd. Entries are sorted and carry no timestamps or owners, so
equal content always gives an equal hash.

```
manifest.json     name, version, kind, entrypoint, target, inputs, gates
transform.sql     for kind "sql"
transform.wasm    for kind "wasm", with its Rust source beside it
```

| Blob property | Meaning |
| --- | --- |
| `sha256` | Hash of the uncompressed tar. This is the identity of the code |
| `version`, `kind` | Copied from the manifest |
| `signer`, `signature` | Ed25519 public key, and its signature over the hash |
| `inputs` | Snapshot ID of each input that the run read |

The snapshot summary repeats `table-code.sha256` and `table-code.version`, so any engine can show
which code built each snapshot:

```sql
SELECT snapshot_id, summary['table-code.version'] FROM shop.daily_revenue.snapshots
```

## Finding the code for a snapshot

1. If the snapshot has the blob, use it.
2. Otherwise, if the operation is `replace` (compaction), look at the parent. Rows did not change.
3. Otherwise stop. Someone wrote to the table without the code.

The proposed materialized view spec uses the same walk for its `refresh-state`.

Tools that compact and then expire must first copy the blob to the new snapshot. `maintain` in
`exectable/sail.py` does this.

## One bundle, many tables

A manifest can list `outputs` instead of one `target`. Each output names its table, its SQL file and its
gates. See [`shop_mart`](../transforms/shop_mart/v1.0.0/manifest.json), which builds three tables.

Every table gets the whole bundle, so any one of them can answer for the group. A run builds all outputs
on branches and checks all gates before it publishes any. Publishing is one commit per table, so a
reader can briefly see some tables new and some old.

| Recorded as | Meaning |
| --- | --- |
| Snapshot summary `table-code.run` | Which run wrote this snapshot. Rolling back a group means going to the same run on every table |
| Table property `table-code.hold` | `true` after a rollback. Automatic refreshes skip the table until it is released |

A runner must refuse a bundle found on a table that the bundle does not name. Otherwise, validly signed
code could be copied onto another table.

## Job files

A job file is the same bundle and signature, outside a table. The local dispatcher runs one when it lands
in the `jobs` bucket. Once the run is published the file is no longer needed.

## The WASM contract

Inputs are Arrow IPC streams at `/in/<alias>.arrow`, opened read-only. The result is an Arrow IPC
stream on stdout. There is no network, environment or other file access. Fuel and memory are capped.

## Security

Running code found in a bucket is remote code execution unless you decide whom to trust. A runtime
must check the hash, then the signer against its own list, then the signature, before unpacking.
`inputs` is recorded by the runner and is not covered by the signature yet.
