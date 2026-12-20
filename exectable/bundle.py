"""A code bundle: the transform that produces a table, packed to travel with it.

A bundle is a deterministic tar of a manifest plus source and artifacts. Its identity
is the SHA-256 of that tar, so the same inputs always give the same version hash. It is
signed, because a runtime that executes code found in a bucket must know who wrote it.
"""
from __future__ import annotations

import base64
import hashlib
import io
import json
import re
import tarfile
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

MANIFEST = "manifest.json"
KINDS = ("sql", "wasm", "exec")
_IDENT_PART = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ALIAS_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")


def validate_identifier(name: str, *, allow_dotted: bool = False) -> str:
    """Reject SQL/branch/column names containing quotes, semicolons, spaces, or traversal."""
    parts = name.split(".") if allow_dotted else [name]
    if not parts or any(not _IDENT_PART.match(p) for p in parts):
        raise ValueError(f"invalid identifier: {name!r}")
    return name


def validate_alias(alias: str) -> str:
    """Reject input aliases that could escape the sandbox input directory."""
    if not _ALIAS_RE.match(alias):
        raise ValueError(f"invalid input alias: {alias!r}")
    return alias


class UntrustedBundle(Exception):
    """The bundle is unsigned, tampered with, or signed by a key we do not trust."""


@dataclass(frozen=True)
class Bundle:
    files: dict[str, bytes]

    @cached_property
    def manifest(self) -> dict:
        return json.loads(self.files[MANIFEST])

    @property
    def version(self) -> str:
        return self.manifest["version"]

    @property
    def kind(self) -> str:
        return self.manifest["kind"]

    @property
    def inputs(self) -> dict[str, str]:
        """Alias used by the code -> table identifier."""
        return self.manifest.get("inputs", {})

    @property
    def gates(self) -> list[dict]:
        return self.manifest.get("gates", [])

    @property
    def after(self) -> list[dict]:
        """Post-publish checks declared in the manifest."""
        return self.manifest.get("after", [])

    @property
    def schedule(self) -> str | None:
        """Optional cron / AWS EventBridge schedule expression carried by the table."""
        return self.manifest.get("schedule")

    @property
    def runtime(self) -> str | None:
        """Language runtime for `kind == 'exec'` (e.g. python, node, bash)."""
        return self.manifest.get("runtime")

    @property
    def protocol(self) -> str:
        """I/O wire protocol for `kind == 'exec'` (arrow, jsonl, tsv)."""
        return self.manifest.get("protocol", "arrow")

    @property
    def entrypoint(self) -> bytes:
        return self.files[self.manifest["entrypoint"]]

    @property
    def outputs(self) -> list[dict]:
        """Tables this bundle builds, in order. A manifest with a `target` builds just that one."""
        return self.manifest.get("outputs") or [self.manifest]

    @property
    def targets(self) -> list[str]:
        return [output["target"] for output in self.outputs]

    @cached_property
    def packed(self) -> bytes:
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w", format=tarfile.USTAR_FORMAT) as tar:
            for name in sorted(self.files):
                info = tarfile.TarInfo(name)
                info.size = len(self.files[name])
                info.mode = 0o644
                tar.addfile(info, io.BytesIO(self.files[name]))
        return buf.getvalue()

    @cached_property
    def sha256(self) -> str:
        return hashlib.sha256(self.packed).hexdigest()

    @classmethod
    def from_dir(cls, path: str | Path) -> "Bundle":
        root = Path(path)
        files = {
            p.relative_to(root).as_posix(): p.read_bytes()
            for p in sorted(root.rglob("*"))
            if p.is_file() and "target" not in p.relative_to(root).parts
        }
        bundle = cls(files)
        if bundle.kind not in KINDS:
            raise ValueError(f"unknown bundle kind {bundle.kind!r}")
        for output in bundle.outputs:
            if output["entrypoint"] not in files:
                raise ValueError(f"missing entrypoint {output['entrypoint']!r}")
        return bundle

    @classmethod
    def unpack(cls, data: bytes) -> "Bundle":
        files = {}
        with tarfile.open(fileobj=io.BytesIO(data)) as tar:
            for member in tar:
                if member.isfile():  # read in memory only: nothing is extracted to disk
                    files[member.name] = tar.extractfile(member).read()
        return cls(files)


def public_id(key: Ed25519PublicKey) -> str:
    return key.public_bytes(Encoding.Raw, PublicFormat.Raw).hex()


def sign(bundle: Bundle, key: Ed25519PrivateKey) -> dict[str, str]:
    """Blob properties that identify and authenticate a bundle."""
    return {
        "sha256": bundle.sha256,
        "version": bundle.version,
        "kind": bundle.kind,
        "signer": public_id(key.public_key()),
        "signature": key.sign(bytes.fromhex(bundle.sha256)).hex(),
    }


def verify(payload: bytes, properties: dict[str, str], trusted: set[str]) -> Bundle:
    """Unpack a bundle only after checking its hash, signer and signature."""
    digest = hashlib.sha256(payload).hexdigest()
    if digest != properties.get("sha256"):
        raise UntrustedBundle("bundle bytes do not match the recorded SHA-256")
    signer = properties.get("signer", "")
    if signer not in trusted:
        raise UntrustedBundle(f"signer {signer[:12] or 'none'} is not trusted")
    try:
        Ed25519PublicKey.from_public_bytes(bytes.fromhex(signer)).verify(
            bytes.fromhex(properties.get("signature", "")), bytes.fromhex(digest)
        )
    except (InvalidSignature, ValueError) as exc:  # ValueError: not hex, or the wrong length
        raise UntrustedBundle("bad signature") from exc
    bundle = Bundle.unpack(payload)
    # Cross-check unsigned Puffin properties against the verified signed manifest so a
    # tampered footer cannot downgrade or misroute execution.
    if "kind" in properties and properties["kind"] != bundle.kind:
        raise UntrustedBundle(f"property kind {properties['kind']!r} does not match manifest {bundle.kind!r}")
    if "version" in properties and properties["version"] != bundle.version:
        raise UntrustedBundle(
            f"property version {properties['version']!r} does not match manifest {bundle.version!r}"
        )
    return bundle


def to_job(bundle: Bundle, signed: dict[str, str]) -> bytes:
    """One object that can be dropped in a bucket: the bundle and its signature together."""
    return json.dumps(
        {"properties": signed, "payload": base64.b64encode(bundle.packed).decode()}).encode()


def from_job(data: bytes) -> tuple[bytes, dict[str, str]]:
    """The payload and properties for `verify`. Nothing here has been checked yet."""
    try:
        job = json.loads(data)
        properties = {str(k): str(v) for k, v in job["properties"].items()}
        return base64.b64decode(job["payload"], validate=True), properties
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise UntrustedBundle("not a job file") from exc
