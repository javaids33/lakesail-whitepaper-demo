# Review: executable tables in rake

Reviewed at commit `a7115db`. The idea holds up. The implementation does not yet do what the whitepaper
says, and four of its central claims should be withdrawn until it does.

## The idea is right

Tying each snapshot to the exact code that made it, with immutable versions, gates and one-step
rollback, is useful. I found no open implementation that stores general transform code on the Iceberg
snapshot itself.

## Claims that do not hold

**1. "Readable by any Iceberg engine, verified against Trino, Spark and DuckDB."**
Iceberg manifests must be Avro. `iceberg_writer.rs` writes a JSON manifest list whose entries point
straight at Parquet files. I ran that file unchanged and registered its output:

| Engine | Result |
| --- | --- |
| Sail 0.8.0 | `Avro read error: wrong magic in header` |
| Trino 484 | `Error accessing metadata file for table` |
| PyIceberg 0.12.0 | fails while decoding the manifest list |

**2. "Every snapshot links to the code version that produced it."**
The handler records `Utc::now()` after the write instead of the ID it committed (`routes.rs`,
`s3_snapshot_id`). In my run the table held snapshot `1797710481028` and the recorded ID was
`1797710481030`. The link points to a snapshot that does not exist.

**3. "The `binary/` directory is safe beside Iceberg data."**
Nothing in the metadata references it, so orphan cleanup deletes it. Spark and Trino both did.

**4. "Metadata is stored as Iceberg table properties."**
`to_iceberg_properties` only feeds API responses. The metadata writer uses a fixed property list. Source,
versions and history live in the server's own state, so a copied table arrives without its code.

## Other problems

| Problem | Why it matters | In this repo |
| --- | --- | --- |
| Native binaries run unsandboxed from the bucket | Anyone who can write to the bucket can run code on the server | Signed bundles, WASM sandbox |
| The cache key is a 64-bit FNV-1a hash of the source | Not collision resistant, and ignores compiler and CPU | SHA-256 of the whole bundle |
| Gates run after data and metadata are written | Bad data is already published when a gate fails | Gates run on a branch or before the commit |
| Metadata is written with a plain PUT | Two writers can overwrite each other | Catalog commits |
| Each run is logged as an append, but its manifest list holds only the new files | The recorded row totals grow while the contents do not | A real overwrite |
| Rollback changes the code only | Data needs a separate step or a re-run | One commit restores both |
| Upload looks up the hash of the raw source, but the cache uses the wrapped source | Transforms without `fn main` are never stored beside the table | One hash |

## The name

"Glacier" is already Amazon's name for S3 archive storage. If AWS is the intended buyer, pick another
name before any pitch. This repo says "executable tables".
