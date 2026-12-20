"""Fast checks that need no services."""
import pyarrow as pa
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from pyiceberg.table.puffin import PuffinFile

from exectable import cron, product, puffin, runner, runtime, sail, sandbox
from exectable.bundle import (
    Bundle, UntrustedBundle, from_job, public_id, sign, to_job,
    validate_alias, validate_identifier, verify,
)
from exectable.demo import TRANSFORMS

KEY = Ed25519PrivateKey.generate()
TRUSTED = {public_id(KEY.public_key())}


@pytest.fixture
def revenue() -> Bundle:
    return Bundle.from_dir(TRANSFORMS / "daily_revenue" / "v1.0.0")


@pytest.fixture
def detector() -> Bundle:
    return Bundle.from_dir(TRANSFORMS / "anomaly_detector")


def test_puffin_round_trip_and_pyiceberg_agrees():
    blobs = [puffin.Blob("a-v1", 1, 2, b"plain", (3,)),
             puffin.Blob("b-v1", 1, 2, b"squeezed" * 50, codec="zstd", properties={"k": "v"})]
    data, footer_size = puffin.write(blobs, "test")
    assert puffin.read(data) == blobs
    assert data[-footer_size:][:4] == puffin.MAGIC
    theirs = PuffinFile(data)
    assert [theirs.get_blob_payload(b) for b in theirs.footer.blobs] == [b.payload for b in blobs]


@pytest.mark.parametrize("data", [b"", b"PFA1", b"PFA1" + bytes(20), b"x" * 40])
def test_puffin_rejects_garbage(data):
    with pytest.raises(ValueError):
        puffin.read(data)


def test_bundle_hash_is_stable_and_content_addressed(revenue):
    reordered = Bundle(dict(reversed(revenue.files.items())))
    assert reordered.sha256 == revenue.sha256
    assert Bundle({**revenue.files, "transform.sql": b"SELECT 1"}).sha256 != revenue.sha256
    assert Bundle.unpack(revenue.packed) == revenue


def test_verify_accepts_only_trusted_and_untouched_bundles(revenue):
    signed = sign(revenue, KEY)
    assert verify(revenue.packed, signed, TRUSTED) == revenue
    with pytest.raises(UntrustedBundle, match="SHA-256"):
        verify(revenue.packed + b"\0", signed, TRUSTED)
    with pytest.raises(UntrustedBundle, match="not trusted"):
        verify(revenue.packed, signed, set())
    with pytest.raises(UntrustedBundle, match="not trusted"):
        verify(revenue.packed, {"sha256": revenue.sha256}, TRUSTED)
    forged = {**sign(revenue, Ed25519PrivateKey.generate()), "signer": signed["signer"]}
    with pytest.raises(UntrustedBundle, match="bad signature"):
        verify(revenue.packed, forged, TRUSTED)


def test_sql_is_pinned_and_wrapped(revenue):
    query = sail.render(revenue, {"orders": 42})
    assert "FROM shop.orders VERSION AS OF 42" in query
    assert query.startswith("SELECT * FROM (")


def readings() -> pa.Table:
    return pa.table({
        "reading_id": pa.array([f"r{i}" for i in range(21)], pa.large_string()),
        "sensor": pa.array(["s"] * 21, pa.large_string()),
        "value": [10.0, 11.0] * 10 + [90.0],
    })


def test_wasm_transform_finds_the_outlier(detector):
    out = sandbox.execute(detector.entrypoint, {"readings": readings()})
    assert out["reading_id"].to_pylist() == ["r20"]


def test_wasm_failure_is_reported(detector):
    with pytest.raises(sandbox.TransformFailed):
        sandbox.execute(detector.entrypoint, {})  # no input file


def test_sandbox_limits():
    loop = b'(module (memory (export "memory") 1) (func (export "_start") (loop br 0)))'
    with pytest.raises(sandbox.TransformFailed, match="fuel"):
        sandbox.execute(loop, {}, fuel=1_000_000)
    grow = (b'(module (memory (export "memory") 1) (func (export "_start")'
            b' (if (i32.eq (memory.grow (i32.const 16384)) (i32.const -1)) (then unreachable))))')
    with pytest.raises(sandbox.TransformFailed, match="unreachable"):
        sandbox.execute(grow, {})


def test_sandbox_cannot_write_its_input_or_see_the_host():
    """Opens `name` under the only preopened directory (fd 3) and exits with the WASI errno."""
    template = '''(module
      (import "wasi_snapshot_preview1" "path_open" (func $open
        (param i32 i32 i32 i32 i32 i64 i64 i32 i32) (result i32)))
      (import "wasi_snapshot_preview1" "proc_exit" (func $exit (param i32)))
      (memory (export "memory") 1) (data (i32.const 0) "%s")
      (func (export "_start") (call $exit (call $open (i32.const 3) (i32.const 0)
        (i32.const 0) (i32.const %d) (i32.const %d) (i64.const %d) (i64.const 0)
        (i32.const 0) (i32.const 100)))))'''
    create, fd_read, fd_write = 1, 2, 64
    for name, flags, rights in (("new.txt", create, fd_write), ("../stdout", 0, fd_read),
                                ("/etc/passwd", 0, fd_read)):
        wat = template % (name, len(name), flags, rights)
        with pytest.raises(sandbox.TransformFailed, match="exit code"):
            sandbox.execute(wat.encode(), {})


def test_malformed_signature_is_untrusted_not_a_crash(revenue):
    for signature in ("zz", "", "00"):
        with pytest.raises(UntrustedBundle, match="bad signature"):
            verify(revenue.packed, {**sign(revenue, KEY), "signature": signature}, TRUSTED)


def test_job_file_round_trip_and_garbage(revenue):
    payload, signed = from_job(to_job(revenue, sign(revenue, KEY)))
    assert verify(payload, signed, TRUSTED) == revenue
    for data in (b"", b"[]", b"{}", b'{"properties": 1, "payload": ""}', b'{"properties": {}, "payload": "*"}'):
        with pytest.raises(UntrustedBundle, match="not a job file"):
            from_job(data)


def test_one_bundle_can_build_many_tables(revenue):
    mart = Bundle.from_dir(TRANSFORMS / "shop_mart" / "v1.0.0")
    assert mart.targets == ["mart.clean_orders", "mart.daily_revenue", "mart.order_sizes"]
    assert revenue.targets == ["shop.daily_revenue"]
    query = sail.bind(mart.files["daily_revenue.sql"].decode(), product.names(mart),
                      {"orders": 1, "clean_orders": 2})
    assert "FROM mart.clean_orders VERSION AS OF 2" in query


def test_cron_schedules_unix_and_eventbridge():
    import datetime as dt

    now = dt.datetime(2026, 12, 20, 14, 17, 30, tzinfo=dt.timezone.utc)
    assert cron.previous_fire("*/5 * * * *", now) == dt.datetime(2026, 12, 20, 14, 15, tzinfo=dt.timezone.utc)
    assert cron.next_fire("*/5 * * * *", now) == dt.datetime(2026, 12, 20, 14, 20, tzinfo=dt.timezone.utc)
    assert cron.parse("0 6 * * *").eventbridge == "cron(0 6 * * ? *)"
    assert cron.previous_fire("cron(0 6 * * ? *)", now) == dt.datetime(2026, 12, 20, 6, 0, tzinfo=dt.timezone.utc)
    assert cron.next_fire("cron(0 6 * * ? *)", now) == dt.datetime(2026, 12, 21, 6, 0, tzinfo=dt.timezone.utc)
    assert cron.parse("rate(15 minutes)").eventbridge == "rate(15 minutes)"

    # Last ran at 14:10 -> missed 14:15 fire -> due
    last_1410 = int(dt.datetime(2026, 12, 20, 14, 10, tzinfo=dt.timezone.utc).timestamp() * 1000)
    last_1416 = int(dt.datetime(2026, 12, 20, 14, 16, tzinfo=dt.timezone.utc).timestamp() * 1000)
    assert cron.is_due("*/5 * * * *", last_1410, now) is True
    assert cron.is_due("*/5 * * * *", last_1416, now) is False
    assert cron.is_due("*/5 * * * *", None, now) is True
    st = cron.status("cron(*/5 * * * ? *)", last_1410, now)
    assert st["due"] is True and st["eventbridge"] == "cron(*/5 * * * ? *)"


def test_polyglot_runtimes_produce_identical_rows(detector):
    sample = readings()
    wasm_out = runner.execute(detector, {"readings": sample}).to_pylist()
    avail = runner.available_runtimes()
    for name in ("python", "node", "bash"):
        if not avail.get(name):
            continue
        bundle = Bundle.from_dir(TRANSFORMS / "polyglot_anomalies" / name)
        out = runner.execute(bundle, {"readings": sample}).to_pylist()
        assert out == wasm_out, f"{name} differed from Rust WASM: {out} != {wasm_out}"


def test_polyglot_runner_strips_host_secrets(monkeypatch):
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "super-secret-value")
    bundle = Bundle({
        "manifest.json": (
            b'{"name":"envcheck","version":"1.0.0","kind":"exec","runtime":"python",'
            b'"protocol":"jsonl","entrypoint":"t.py","target":"t.x",'
            b'"output_schema":{"leaked":"string"}}'
        ),
        "t.py": (
            b'import json, os\n'
            b'print(json.dumps({"leaked": os.environ.get("AWS_SECRET_ACCESS_KEY", "")}))\n'
        ),
    })
    out = runner.execute(bundle, {}).to_pylist()
    assert out == [{"leaked": ""}]


def test_security_hardening_regressions(revenue):
    # 1. Unsigned Puffin properties cannot spoof kind or version
    signed = sign(revenue, KEY)
    with pytest.raises(UntrustedBundle, match="kind"):
        verify(revenue.packed, {**signed, "kind": "wasm"}, TRUSTED)
    with pytest.raises(UntrustedBundle, match="version"):
        verify(revenue.packed, {**signed, "version": "9.9.9"}, TRUSTED)

    # 2. Identifier & alias validation blocks SQL injection and path traversal
    for bad_ident in ("shop.orders; DROP TABLE x", "a`b", "x y", "../evil", ""):
        with pytest.raises(ValueError):
            validate_identifier(bad_ident, allow_dotted=True)
    for bad_alias in ("../code/pwn", "a/b", "a b", ""):
        with pytest.raises(ValueError):
            validate_alias(bad_alias)

    # 3. Prefix-confusion path traversal (../code_evil/pwn.py) is rejected by is_relative_to
    evil = Bundle({
        "manifest.json": b'{"name":"x","version":"1","kind":"exec","runtime":"python","entrypoint":"t.py","target":"t.x"}',
        "t.py": b"print('{}')",
        "../code_evil/pwn.py": b"evil",
    })
    with pytest.raises(sandbox.TransformFailed, match="escapes"):
        runner.execute(evil, {})

    # 4. Puffin reader rejects corrupt blob ranges overlapping header/footer magic
    valid, _ = puffin.write([puffin.Blob("a-v1", 1, 1, b"hello")], "test")
    corrupt_offset = valid.replace(b'"offset":4', b'"offset":0')
    with pytest.raises(ValueError, match="corrupt Puffin blob range"):
        puffin.read(corrupt_offset)

    # 5. runtime._rows handles NULLs without crashing on comparison
    tbl = pa.table({"a": ["x", "y"], "b": [None, 1.5]})
    assert len(runtime._rows(tbl)) == 2


def test_cron_edge_cases_and_eventbridge_shift():
    import datetime as dt

    # UNIX Sunday = 7 -> {0} only, NOT all 7 days; 5-7 -> Fri, Sat, Sun ({5, 6, 0})
    assert cron.parse("0 0 * * 7").dows == frozenset({0})
    assert cron.parse("0 0 * * 5-7").dows == frozenset({5, 6, 0})
    assert cron.parse("@weekly").eventbridge == "cron(0 0 ? * 1 *)"
    assert cron.parse("0 9 * * 1-5").eventbridge == "cron(0 9 ? * 2-6 *)"
    assert cron.parse("cron(0 0 ? * */2 *)").dows == frozenset({0, 2, 4, 6})
    assert cron.parse("@every 30s").eventbridge == ""  # sub-minute unsupported by EventBridge

    # rate() compares elapsed since last_run, not epoch-bucket boundaries
    last = int(dt.datetime(2026, 12, 20, 14, 14, 59, tzinfo=dt.timezone.utc).timestamp() * 1000)
    two_secs_later = dt.datetime(2026, 12, 20, 14, 15, 1, tzinfo=dt.timezone.utc)
    sixteen_mins_later = dt.datetime(2026, 12, 20, 14, 31, 0, tzinfo=dt.timezone.utc)
    assert cron.is_due("rate(15 minutes)", last, two_secs_later) is False
    assert cron.is_due("rate(15 minutes)", last, sixteen_mins_later) is True
