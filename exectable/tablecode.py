"""Attach code bundles to Iceberg snapshots and find them again.

The bundle is a blob in the snapshot's Puffin statistics file, which table metadata
already references. Snapshot expiry, orphan cleanup, path rewrites and catalog moves
therefore treat the code like any other file of the table.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass

from pyiceberg.table import Table
from pyiceberg.table.snapshots import Operation, Snapshot
from pyiceberg.table.statistics import BlobMetadata, StatisticsFile

from exectable import puffin
from exectable.bundle import Bundle, verify

BLOB_TYPE = "rustlake-table-code-v1"
CREATED_BY = "exectable 0.1"
# Snapshot summary keys, written by the engine in the same commit as the data.
SUMMARY_SHA = "table-code.sha256"
SUMMARY_VERSION = "table-code.version"
SUMMARY_INPUTS = "table-code.inputs"
SUMMARY_RUN = "table-code.run"
# Table property. While it is "true", nothing refreshes the table automatically.
HOLD = "table-code.hold"


class NoCode(Exception):
    """The snapshot was not produced by attached code."""


@dataclass(frozen=True)
class AttachedCode:
    payload: bytes
    properties: dict[str, str]
    snapshot_id: int  # the snapshot the code was found on

    def verified(self, trusted: set[str]) -> Bundle:
        return verify(self.payload, self.properties, trusted)


def existing_stats(table: Table, snapshot_id: int) -> StatisticsFile | None:
    return next((s for s in table.metadata.statistics if s.snapshot_id == snapshot_id), None)


def read_blobs(table: Table, snapshot_id: int) -> list[puffin.Blob]:
    stats = existing_stats(table, snapshot_id)
    if stats is None:
        return []
    with table.io.new_input(stats.statistics_path).open() as f:
        return puffin.read(f.read())


def build_stats(
    table: Table, snapshot: Snapshot, payload: bytes, properties: dict[str, str]
) -> StatisticsFile:
    """Write a statistics file holding the code plus any blobs the snapshot already has."""
    kept = [b for b in read_blobs(table, snapshot.snapshot_id) if b.type != BLOB_TYPE]
    code = puffin.Blob(
        type=BLOB_TYPE,
        snapshot_id=snapshot.snapshot_id,
        sequence_number=snapshot.sequence_number or 0,
        payload=payload,
        codec="zstd",
        properties=properties,
    )
    data, footer_size = puffin.write([*kept, code], CREATED_BY)
    path = f"{table.location()}/metadata/{snapshot.snapshot_id}-{uuid.uuid4()}.stats"
    with table.io.new_output(path).create() as f:
        f.write(data)
    return StatisticsFile(
        **{
            "snapshot-id": snapshot.snapshot_id,
            "statistics-path": path,
            "file-size-in-bytes": len(data),
            "file-footer-size-in-bytes": footer_size,
            # The code blob is listed in the Puffin footer but not here: PyIceberg 0.12
            # cannot load a table whose metadata names a blob type it does not know.
            "blob-metadata": [
                BlobMetadata(
                    **{
                        "type": b.type,
                        "snapshot-id": b.snapshot_id,
                        "sequence-number": b.sequence_number,
                        "fields": list(b.fields),
                        "properties": b.properties,
                    }
                )
                for b in kept
            ],
        }
    )


def attach(table: Table, snapshot_id: int, payload: bytes, properties: dict[str, str]) -> None:
    snapshot = table.metadata.snapshot_by_id(snapshot_id)
    if snapshot is None:
        raise ValueError(f"no snapshot {snapshot_id}")
    stats = build_stats(table, snapshot, payload, properties)
    with table.update_statistics() as update:
        update.set_statistics(stats)
    table.refresh()


def find(table: Table, snapshot_id: int | None = None) -> AttachedCode:
    """Return the code that produced a snapshot (default: the current one).

    Maintenance snapshots (operation `replace`, such as compaction) do not change the
    rows, so the search continues with their parent. Any other snapshot without code is
    an unmanaged write, which is an error rather than something to look past.
    """
    if snapshot_id is None:
        current = table.current_snapshot()
        if current is None:
            raise NoCode("table has no snapshots")
        snapshot_id = current.snapshot_id
    while snapshot_id is not None:
        for blob in read_blobs(table, snapshot_id):
            if blob.type == BLOB_TYPE:
                return AttachedCode(blob.payload, blob.properties, snapshot_id)
        snapshot = table.metadata.snapshot_by_id(snapshot_id)
        if snapshot is None:
            raise NoCode("the snapshot that carried the code has been expired")
        if snapshot.summary and SUMMARY_SHA in snapshot.summary.additional_properties:
            raise NoCode(
                f"snapshot {snapshot_id} was written by attached code, but the code is gone: "
                "another tool replaced its statistics file"
            )
        if snapshot.summary is None or snapshot.summary.operation != Operation.REPLACE:
            raise NoCode(f"snapshot {snapshot_id} was written without attached code")
        snapshot_id = snapshot.parent_snapshot_id
    raise NoCode("no snapshot in this history carries code")
