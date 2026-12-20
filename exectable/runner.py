"""Language-agnostic executor for executable table bundles.

Every non-SQL language follows the same contract:
  - Inputs are materialized read-only under `$IN_DIR` (`/in/<alias>.<ext>`)
  - Output table is written to stdout
  - Host credentials are stripped and execution time is capped

Security boundary:
  - `wasm`:   WASI binary run in `wasmtime` — strict zero-trust sandbox (no network,
              no host filesystem, read-only `/in`, deterministic fuel + 512 MB memory cap).
  - `exec`:   Isolated subprocess executor (`python`, `node`, `bash`) with stripped env,
              timeout, and POSIX memory/CPU rlimits. For untrusted multi-tenant workloads,
              run `exec` inside a dedicated `--network=none --read-only` container/microVM;
              only `wasm` is a language-level kernel-independent sandbox on its own.
"""
from __future__ import annotations

import csv
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.ipc as ipc

from exectable import sandbox
from exectable.bundle import Bundle, validate_alias

TIMEOUT_SECONDS = 30
EXEC_MEMORY_LIMIT_BYTES = 1024 * 1024 * 1024  # 1 GiB virtual address space cap on POSIX

ARROW_TYPES = {
    "string": pa.string(),
    "large_string": pa.large_string(),
    "int64": pa.int64(),
    "long": pa.int64(),
    "int32": pa.int32(),
    "int": pa.int32(),
    "float64": pa.float64(),
    "double": pa.float64(),
    "float32": pa.float32(),
    "float": pa.float32(),
    "bool": pa.bool_(),
    "boolean": pa.bool_(),
    "date32": pa.date32(),
    "date": pa.date32(),
    "timestamp": pa.timestamp("us"),
    "binary": pa.binary(),
}


def available_runtimes() -> dict[str, bool]:
    """Runtimes present on this host/container."""
    return {
        "sql": True,
        "wasm": True,
        "python": bool(sys.executable),
        "node": shutil.which("node") is not None,
        "bash": shutil.which("bash") is not None and shutil.which("awk") is not None,
    }


def execute(bundle: Bundle, inputs: dict[str, pa.Table], timeout: int = TIMEOUT_SECONDS) -> pa.Table:
    """Execute a `wasm` or `exec` bundle on pinned Arrow inputs and return the output table."""
    if bundle.kind == "wasm":
        normalized = {alias: _large_strings(tbl) for alias, tbl in inputs.items()}
        return sandbox.execute(bundle.entrypoint, normalized)
    if bundle.kind != "exec":
        raise ValueError(f"runner.execute only handles 'wasm' or 'exec', got {bundle.kind!r}")

    runtime = bundle.runtime
    protocol = bundle.protocol
    cmd_prefix = _runtime_command(runtime)
    entry_name = bundle.manifest["entrypoint"]
    if ".." in Path(entry_name).parts or Path(entry_name).is_absolute():
        raise sandbox.TransformFailed(f"invalid entrypoint path: {entry_name!r}")

    with tempfile.TemporaryDirectory(prefix="exectable_run_") as tmp:
        root = Path(tmp)
        in_dir = root / "in"
        code_dir = root / "code"
        in_dir.mkdir()
        code_dir.mkdir()

        code_root = code_dir.resolve()
        for name, content in bundle.files.items():
            target = (code_dir / name).resolve()
            if not target.is_relative_to(code_root):
                raise sandbox.TransformFailed(f"path escapes sandbox: {name!r}")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)

        for alias, table in inputs.items():
            validate_alias(alias)
            _write_input(in_dir, alias, table, protocol)

        # Strip every credential and secret from the child environment.
        minimal_env = {
            "IN_DIR": str(in_dir),
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "LANG": "C.UTF-8",
            "LC_ALL": "C.UTF-8",
            "PYTHONNOUSERSITE": "1",
        }
        if os.name == "nt" and "SYSTEMROOT" in os.environ:
            minimal_env["SYSTEMROOT"] = os.environ["SYSTEMROOT"]

        entry_path = (code_dir / entry_name).resolve()
        if not entry_path.is_relative_to(code_root):
            raise sandbox.TransformFailed(f"entrypoint escapes sandbox: {entry_name!r}")
        preexec = _posix_limits(timeout) if os.name == "posix" else None
        try:
            proc = subprocess.run(
                [*cmd_prefix, str(entry_path)],
                cwd=str(code_dir),
                env=minimal_env,
                capture_output=True,
                timeout=timeout,
                preexec_fn=preexec,
            )
        except subprocess.TimeoutExpired as exc:
            raise sandbox.TransformFailed(f"{runtime} timed out after {timeout}s") from exc

        if proc.returncode != 0:
            err = proc.stderr.decode("utf-8", errors="replace")[-500:].strip()
            raise sandbox.TransformFailed(f"{runtime} exit code {proc.returncode}: {err}")

        schema = _output_schema(bundle.manifest.get("output_schema"))
        return _read_output(proc.stdout, protocol, schema)


def _posix_limits(timeout: int):
    import resource

    def apply() -> None:
        resource.setrlimit(resource.RLIMIT_CPU, (timeout, timeout + 1))
        try:
            resource.setrlimit(resource.RLIMIT_AS, (EXEC_MEMORY_LIMIT_BYTES, EXEC_MEMORY_LIMIT_BYTES))
        except (OSError, ValueError):
            pass

    return apply


def _runtime_command(runtime: str | None) -> list[str]:
    if runtime == "python":
        return [sys.executable, "-I"]
    if runtime == "node":
        node = shutil.which("node")
        if not node:
            raise sandbox.TransformFailed("node runtime is not installed")
        return [node]
    if runtime == "bash":
        bash = shutil.which("bash")
        if not bash:
            raise sandbox.TransformFailed("bash runtime is not installed")
        return [bash]
    raise sandbox.TransformFailed(f"unsupported exec runtime {runtime!r}")


def _write_input(in_dir: Path, alias: str, table: pa.Table, protocol: str) -> None:
    if protocol == "arrow":
        path = in_dir / f"{alias}.arrow"
        normalized = _large_strings(table)
        with pa.OSFile(str(path), "wb") as f, ipc.new_stream(f, normalized.schema) as writer:
            writer.write_table(normalized)
    elif protocol == "jsonl":
        path = in_dir / f"{alias}.jsonl"
        with path.open("w", encoding="utf-8", newline="\n") as f:
            for row in table.to_pylist():
                f.write(json.dumps(row, default=str) + "\n")
    elif protocol == "tsv":
        path = in_dir / f"{alias}.tsv"
        cols = table.column_names
        with path.open("w", encoding="utf-8", newline="\n") as f:
            writer = csv.writer(f, delimiter="\t", lineterminator="\n")
            writer.writerow(cols)
            for row in table.to_pylist():
                writer.writerow(["" if row[c] is None else row[c] for c in cols])
    else:
        raise sandbox.TransformFailed(f"unknown io protocol {protocol!r}")
    try:
        path.chmod(0o444)
    except OSError:
        pass


def _output_schema(spec: dict[str, str] | None) -> pa.Schema | None:
    if not spec:
        return None
    return pa.schema([(name, ARROW_TYPES[dtype]) for name, dtype in spec.items()])


def _read_output(data: bytes, protocol: str, schema: pa.Schema | None) -> pa.Table:
    if protocol == "arrow":
        if not data:
            raise sandbox.TransformFailed("empty Arrow IPC output")
        with ipc.open_stream(data) as reader:
            tbl = reader.read_all()
        return tbl.cast(schema) if schema else tbl

    text = data.decode("utf-8")
    if protocol == "jsonl":
        rows = [json.loads(line) for line in text.splitlines() if line.strip()]
        if not rows:
            if schema is None:
                raise sandbox.TransformFailed("empty JSONL output with no output_schema")
            return pa.Table.from_pylist([], schema=schema)
        return pa.Table.from_pylist(rows, schema=schema)

    if protocol == "tsv":
        reader = csv.DictReader(io.StringIO(text), delimiter="\t")
        rows = []
        for raw in reader:
            if schema is not None:
                cast_row = {}
                for field in schema:
                    val = raw.get(field.name)
                    if val is None or val == "":
                        cast_row[field.name] = None
                    elif pa.types.is_floating(field.type):
                        cast_row[field.name] = float(val)
                    elif pa.types.is_integer(field.type):
                        cast_row[field.name] = int(val)
                    elif pa.types.is_boolean(field.type):
                        cast_row[field.name] = val.lower() in ("true", "1", "yes")
                    else:
                        cast_row[field.name] = val
                rows.append(cast_row)
            else:
                rows.append(dict(raw))
        if not rows and schema is not None:
            return pa.Table.from_pylist([], schema=schema)
        return pa.Table.from_pylist(rows, schema=schema)

    raise sandbox.TransformFailed(f"unknown io protocol {protocol!r}")


def _large_strings(table: pa.Table) -> pa.Table:
    fields = [
        f.with_type(pa.large_string())
        if pa.types.is_string(f.type) or pa.types.is_string_view(f.type)
        else f
        for f in table.schema
    ]
    return table.cast(pa.schema(fields))
