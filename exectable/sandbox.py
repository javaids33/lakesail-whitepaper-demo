"""Run a WASM transform that can see its pinned inputs and nothing else."""
from __future__ import annotations

import tempfile
from functools import lru_cache
from pathlib import Path

import pyarrow as pa
import pyarrow.ipc as ipc
import wasmtime

from exectable.bundle import validate_alias

FUEL = 5_000_000_000  # instructions; stops runaway code on any host, at the same point
MEMORY_LIMIT = 512 * 1024 * 1024


class TransformFailed(Exception):
    """The transform trapped, ran out of fuel or memory, or exited with an error."""


@lru_cache(maxsize=1)
def _engine() -> wasmtime.Engine:
    config = wasmtime.Config()
    config.consume_fuel = True
    return wasmtime.Engine(config)


@lru_cache(maxsize=32)
def _module(wasm: bytes) -> wasmtime.Module:
    return wasmtime.Module(_engine(), wasm)


def execute(wasm: bytes, inputs: dict[str, pa.Table], fuel: int = FUEL) -> pa.Table:
    module = _module(wasm)
    with tempfile.TemporaryDirectory() as tmp:
        in_dir, out, err = Path(tmp, "in"), Path(tmp, "stdout"), Path(tmp, "stderr")
        in_dir.mkdir()
        for alias, table in inputs.items():
            validate_alias(alias)
            path = str(in_dir / f"{alias}.arrow")
            with pa.OSFile(path, "wb") as file, ipc.new_stream(file, table.schema) as writer:
                writer.write_table(table)

        wasi = wasmtime.WasiConfig()  # no environment, arguments, network or host files
        wasi.preopen_dir(str(in_dir), "/in", fs_mutable=False)
        wasi.stdout_file = str(out)
        wasi.stderr_file = str(err)
        store = wasmtime.Store(_engine())
        store.set_wasi(wasi)
        store.set_fuel(fuel)
        store.set_limits(memory_size=MEMORY_LIMIT)
        linker = wasmtime.Linker(_engine())
        linker.define_wasi()
        try:
            instance = linker.instantiate(store, module)
            instance.exports(store)["_start"](store)
        except wasmtime.ExitTrap as exc:
            if exc.code != 0:
                raise TransformFailed(f"exit code {exc.code}: {_tail(err)}") from exc
        except (wasmtime.Trap, wasmtime.WasmtimeError) as exc:
            raise TransformFailed(f"{str(exc).strip().splitlines()[-1]} {_tail(err)}") from exc
        finally:
            store.close()  # Windows cannot delete the folder while the store holds its files
        with ipc.open_stream(out.read_bytes()) as reader:
            return reader.read_all()


def _tail(path: Path) -> str:
    return path.read_text(errors="replace")[-500:].strip() if path.exists() else ""
