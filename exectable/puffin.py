"""Minimal Puffin v1 reader and writer (https://iceberg.apache.org/puffin-spec/)."""
from __future__ import annotations

import json
from dataclasses import dataclass, field

import zstandard

MAGIC = b"PFA1"
MAX_DECOMPRESSED_BYTES = 64 * 1024 * 1024  # 64 MiB cap against decompression bombs


@dataclass(frozen=True)
class Blob:
    type: str
    snapshot_id: int
    sequence_number: int
    payload: bytes
    fields: tuple[int, ...] = ()
    codec: str | None = None
    properties: dict[str, str] = field(default_factory=dict)


def write(blobs: list[Blob], created_by: str) -> tuple[bytes, int]:
    """Return (file bytes, footer size in bytes)."""
    out = bytearray(MAGIC)
    metas = []
    for b in blobs:
        raw = _compress(b.codec, b.payload)
        meta = {
            "type": b.type,
            "fields": list(b.fields),
            "snapshot-id": b.snapshot_id,
            "sequence-number": b.sequence_number,
            "offset": len(out),
            "length": len(raw),
            "properties": b.properties,
        }
        if b.codec:
            meta["compression-codec"] = b.codec
        metas.append(meta)
        out += raw
    payload = json.dumps(
        {"blobs": metas, "properties": {"created-by": created_by}}, separators=(",", ":")
    ).encode()
    footer = MAGIC + payload + len(payload).to_bytes(4, "little", signed=True) + bytes(4) + MAGIC
    return bytes(out) + footer, len(footer)


def read(data: bytes) -> list[Blob]:
    if len(data) < 20 or data[:4] != MAGIC or data[-4:] != MAGIC:
        raise ValueError("not a Puffin file")
    if data[-8] & 1:
        raise ValueError("LZ4-compressed Puffin footers are not supported")
    size = int.from_bytes(data[-12:-8], "little", signed=True)
    start = len(data) - 12 - size
    if size < 0 or start < 8 or data[start - 4 : start] != MAGIC:
        raise ValueError("corrupt Puffin footer")
    blobs = []
    blob_area_end = start - 4
    for m in json.loads(data[start:-12])["blobs"]:
        offset, length = int(m["offset"]), int(m["length"])
        if offset < 4 or length < 0 or offset + length > blob_area_end:
            raise ValueError(f"corrupt Puffin blob range: offset={offset}, length={length}")
        raw = data[offset : offset + length]
        codec = m.get("compression-codec")
        blobs.append(
            Blob(
                type=m["type"],
                snapshot_id=m["snapshot-id"],
                sequence_number=m["sequence-number"],
                payload=_decompress(codec, raw),
                fields=tuple(m["fields"]),
                codec=codec,
                properties=m.get("properties") or {},
            )
        )
    return blobs


def _compress(codec: str | None, data: bytes) -> bytes:
    if codec is None:
        return data
    if codec == "zstd":
        return zstandard.ZstdCompressor(write_content_size=True).compress(data)
    raise ValueError(f"unsupported codec {codec!r}")


def _decompress(codec: str | None, data: bytes) -> bytes:
    if codec is None:
        return data
    if codec == "zstd":
        dctx = zstandard.ZstdDecompressor()
        with dctx.stream_reader(data) as reader:
            out = reader.read(MAX_DECOMPRESSED_BYTES + 1)
        if len(out) > MAX_DECOMPRESSED_BYTES:
            raise ValueError(f"Puffin blob exceeds {MAX_DECOMPRESSED_BYTES} byte limit")
        return out
    raise ValueError(f"unsupported codec {codec!r}")
