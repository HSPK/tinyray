"""One test per public name, so nothing ships undocumented or unexercised."""

from __future__ import annotations

import asyncio
import inspect
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest
import tinyray

ROOT = Path(__file__).resolve().parents[2]


def test_public_rust_sdk_has_no_python_runtime_dependency():
    manifest = (ROOT / "crates/tinyray/Cargo.toml").read_text()
    service_path = ROOT / "crates/tinyray/src/service.rs"
    transport = ROOT / "crates/tinyray/src/transport"
    source = service_path.read_text() + (ROOT / "crates/tinyray/src/transport.rs").read_text()
    source += "".join(path.read_text() for path in transport.glob("*.rs"))
    assert "pyo3" not in manifest.lower()
    assert "Python::" not in source
    assert "spawn_blocking" not in source


def test_rust_workspace_keeps_core_membership_and_sdk_layers_separate():
    workspace = (ROOT / "Cargo.toml").read_text()
    core = ROOT / "crates/tinyray-core"
    membership_manifest = (ROOT / "crates/tinyray-membership/Cargo.toml").read_text()
    membership = (ROOT / "crates/tinyray-membership/src/lib.rs").read_text()
    membership_dir = ROOT / "crates/tinyray-membership/src"
    sdk = (ROOT / "crates/tinyray/src/lib.rs").read_text()
    member = (ROOT / "crates/tinyray/src/member.rs").read_text()
    discovery = (ROOT / "crates/tinyray/src/discovery.rs").read_text()

    assert '"crates/tinyray-core"' in workspace
    assert core.is_dir()
    assert 'tinyray-core = { path = "../tinyray-core" }' in membership_manifest
    assert "use tinyray_core::FdTable;" in membership
    assert "pub(crate) use tinyray_core::{FdTable, RawFd};" in sdk
    assert not (ROOT / "crates/tinyray-membership/src/fds.rs").exists()
    assert len(member.splitlines()) <= 600
    assert len(discovery.splitlines()) <= 500
    assert {
        "cache.rs",
        "heartbeat.rs",
        "shared.rs",
        "wait.rs",
    } <= {path.name for path in membership_dir.glob("*.rs")}
    assert len(membership.splitlines()) <= 100
    assert len((membership_dir / "cache.rs").read_text().splitlines()) <= 750
    assert len((membership_dir / "heartbeat.rs").read_text().splitlines()) <= 500

    transport = ROOT / "crates/tinyray/src/transport"
    assert {"client.rs", "server.rs"} == {path.name for path in transport.glob("*.rs")}
    assert len((ROOT / "crates/tinyray/src/transport.rs").read_text().splitlines()) <= 500
    assert len((transport / "client.rs").read_text().splitlines()) <= 2000
    assert len((transport / "server.rs").read_text().splitlines()) <= 1300


def test_rust_member_registration_waits_on_one_event_deadline():
    source = (ROOT / "crates/tinyray/src/member.rs").read_text()
    assert "shared.wait_registered(remaining())" in source
    assert "left.min(Duration::from_millis(100))" not in source


SERVER = textwrap.dedent(
    """
    import sys, tinyray
    class S:
        def echo(self, x: int) -> int: return x
        def boom(self): raise ValueError("nope")
    with tinyray.join("svc", slot=0, serves=S()) as me:
        me.publish(dict(v=1), ready=True)
        print("READY", flush=True)
        sys.stdin.readline()
    """
)


@pytest.fixture
def svc(registry):
    p = subprocess.Popen(
        [sys.executable, "-c", SERVER], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    assert p.stdout.readline().strip() == "READY"
    me = tinyray.join("driver", slot=0)
    me.publish(ready=True)
    tinyray.pool("svc").wait(count=1, timeout=15)
    try:
        yield me
    finally:
        try:
            p.stdin.write("\n")
            p.stdin.flush()
            p.wait(timeout=5)
        except Exception:
            p.kill()
        me.leave()


# ---- the exported surface ------------------------------------------------


def test_all_exports_exist_and_are_documented():
    for name in tinyray.__all__:
        obj = getattr(tinyray, name, None)
        assert obj is not None, f"{name} is exported but missing"
        assert obj.__doc__, f"{name} has no docstring"


def test_nothing_public_is_missing_from_all():
    public = {
        n
        for n in dir(tinyray)
        if not n.startswith("_") and not inspect.ismodule(getattr(tinyray, n))
    }
    # `Any`/`annotations` are typing imports Python leaves in the namespace.
    undeclared = public - set(tinyray.__all__) - {"annotations", "Any"}
    assert not undeclared, f"public but not in __all__: {sorted(undeclared)}"


def test_removed_rpc_framework_dependencies_stay_absent():
    metadata = (ROOT / "pyproject.toml").read_text().lower()
    assert "pydantic" not in metadata
    assert "httpx" not in metadata
    assert not (ROOT / "python/tinyray/_models.py").exists()
    workflow = (ROOT / ".github/workflows/release.yml").read_text().lower()
    assert "pydantic" not in workflow
    assert "httpx" not in workflow


# ---- module level --------------------------------------------------------


def test_join_returns_a_member(registry):
    me = tinyray.join("env", slot=0)
    assert isinstance(me, tinyray.Member)
    assert me.pool == "env" and me.slot == 0
    me.leave()


def test_join_accepts_only_the_pool_as_a_positional_argument():
    with pytest.raises(TypeError):
        tinyray.join("env", 0)
    for obsolete in ({"policy": "serving"}, {"id": 0}, {"exclusive": False}):
        with pytest.raises(TypeError):
            tinyray.join("env", slot=0, **obsolete)
    with pytest.raises(TypeError, match="exclusive"):
        tinyray._tinyray.Client("127.0.0.1:1", "env", 0, 1, exclusive=False)


def test_registration_does_not_accept_a_pool_size():
    with pytest.raises(TypeError, match="size"):
        tinyray.join("env", slot=0, size=1)
    with pytest.raises(TypeError, match="size"):
        tinyray._tinyray.Client("127.0.0.1:1", "env", 0, 1, size=1)


def test_pool_and_apool_return_the_right_views(svc):
    assert isinstance(tinyray.pool("svc"), tinyray.Pool)
    assert isinstance(tinyray.apool("svc"), tinyray.AsyncPool)
    assert isinstance(tinyray.pool("svc").slot(0), tinyray.Handle)
    assert isinstance(tinyray.apool("svc").slot(0), tinyray.AsyncHandle)


# ---- Member --------------------------------------------------------------


def test_member_ready_merges_state(registry):
    me = tinyray.join("env", slot=0)
    me.publish({"a": 1}, ready=True)
    me.publish({"b": 2}, ready=True)
    assert me.state == {"a": 1, "b": 2}
    me.leave()


def test_member_unready_hides_it_from_pick(registry):
    me = tinyray.join("env", slot=0)
    me.publish(ready=True)
    assert len(tinyray.pool("env").wait(count=1, timeout=10)) == 1
    me.publish(ready=False)
    deadline = time.monotonic() + 5
    while tinyray.pool("env").all() and time.monotonic() < deadline:
        time.sleep(0.02)
    with pytest.raises(tinyray.NotFound):
        tinyray.pool("env").pick()
    me.leave()


def test_member_leave_is_idempotent(registry):
    me = tinyray.join("env", slot=0)
    me.publish(ready=True)
    me.leave()
    me.leave()


def test_member_works_as_a_context_manager(registry):
    with tinyray.join("env", slot=0) as me:
        me.publish(ready=True)
        assert tinyray.pool("env").wait(count=1, timeout=10)
    assert tinyray._client is None


def test_member_accepted_and_silence_and_stats(svc):
    assert svc.accepted is True
    assert svc.silence_ms >= 0
    stats = svc.stats()
    # 钉的是精确集合，不是"至少包含"。多出一个键没人会发现，而它一旦出现就是
    # 公开接口的一部分 —— 加键要在这里过一遍，是故意的摩擦。
    assert set(stats) == {
        "beats_ok",
        "beats_failed",
        "interval_ms",
        "coalesce_ms",
        "effective_coalesce_ms",
        "silence_ms",
        "watch_wakeups",
        "short_polls",
        "state_bytes",
        "pool_revision",
        "watched_pools",
        # 这个 fixture 交出来的是 driver，它没有 serves=，所以没有服务端那一半。
        # 服务端计数器由 tests/rpc/test_stats.py 单独盯。
    }
    assert stats["beats_ok"] >= 1
    assert stats["coalesce_ms"] == stats["effective_coalesce_ms"] == 50


# ---- Pool ----------------------------------------------------------------


def test_pool_pick_slot_all_and_len(svc):
    pool = tinyray.pool("svc")
    assert pool.pick().slot == 0
    assert pool.slot(0).slot == 0
    assert isinstance(pool.all(), list)
    assert len(pool.all()) == 1
    assert len(pool) == 1
    assert "svc" in repr(pool)


def test_pool_filters_by_published_state(svc):
    assert len(tinyray.pool("svc").all(v=1)) == 1
    assert tinyray.pool("svc").all(v=2) == []


def test_pool_wait_times_out_with_a_useful_message(svc):
    with pytest.raises(TimeoutError, match="nobody-here"):
        tinyray.pool("nobody-here").wait(count=1, timeout=0.5)


def test_retired_discovery_interfaces_are_absent():
    assert not hasattr(tinyray, "Epoch")
    assert not hasattr(tinyray.Pool, "epoch")
    assert not hasattr(tinyray.Pool, "wait_replacement")
    assert not hasattr(tinyray.AsyncPool, "await_replacement")
    assert not hasattr(tinyray._tinyray.Client, "frozen")
    assert not hasattr(tinyray._tinyray.NativeSnapshot, "roster")
    assert not hasattr(tinyray._tinyray.NativeSnapshot, "fingerprint")
    assert not hasattr(tinyray._tinyray.NativeSnapshot, "size")


# ---- Handle --------------------------------------------------------------


def test_handle_fields_and_calling(svc):
    h = tinyray.pool("svc").slot(0)
    assert h.pool == "svc" and h.slot == 0
    assert h.incarnation > 0 and h.ready is True
    assert h.url and "://" not in h.url and ":" in h.url and h.state == {"v": 1}
    assert h.identity == f"svc/0#{h.incarnation}"
    assert h.label.startswith("svc/0#") and len(h.label) < 20
    assert h.echo(7) == 7
    assert h.echo.timeout(5)(8) == 8
    assert h == tinyray.pool("svc").slot(0)
    assert hash(h) == hash(tinyray.pool("svc").slot(0))


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_both_handle_flavours_call(svc, kind):
    if kind == "sync":
        assert tinyray.pool("svc").slot(0).echo(3) == 3
    else:
        assert asyncio.run(tinyray.apool("svc").slot(0).echo(3)) == 3


# ---- exceptions ----------------------------------------------------------


def test_every_exception_is_reachable(svc):
    h = tinyray.pool("svc").slot(0)
    with pytest.raises(tinyray.RemoteError):
        h.boom()
    with pytest.raises(tinyray.NotFound):
        tinyray.pool("svc").slot(9)
    with pytest.raises(tinyray.Unreachable):
        tinyray.Handle(
            "svc",
            {
                "id": 0,
                "slot": 0,
                "incarnation": h.incarnation,
                "url": "127.0.0.1:1",
                "ready": True,
            },
            ("echo",),
        ).echo(1)
    with pytest.raises(tinyray.Fenced):
        tinyray.Handle(
            "svc",
            {"id": 0, "slot": 0, "incarnation": h.incarnation - 1, "url": h.url, "ready": True},
            ("echo",),
        ).echo(1)
    # SeatTaken needs a process that has not joined yet; it is covered on its
    # own in test_seats.py.
    assert issubclass(tinyray.SeatTaken, tinyray.TinyrayError)
    assert issubclass(tinyray.Unreachable, tinyray.TinyrayError)
    assert issubclass(tinyray.Stale, tinyray.TinyrayError)
