"""The registry fixtures own both their child and their environment override."""

import os
import subprocess
import sys
from textwrap import dedent

import pytest

import bench
from examples._harness import Fleet
from tests.support import registry_wire
from tests.support.registry import RegistryProc
from tests.support.registry_wire import health


def test_restart_refuses_an_endpoint_owned_by_another_registry(registry):
    endpoint = registry.endpoint
    registry.stop()
    occupant = RegistryProc(registry.ttl_ms)
    occupant.port = registry.port
    occupant.start()
    try:
        with pytest.raises(RuntimeError, match="tinyray:"):
            registry.start()
        assert registry.proc is None
        assert health(endpoint)["status"] == "ok"  # The occupant was left alone.
    finally:
        occupant.stop()
    registry.start()
    assert registry.endpoint == endpoint
    assert health(endpoint)["status"] == "ok"


@pytest.fixture
def outer_env(request):
    # This fixture is set up before the registry fixture (including its monkeypatch)
    # and thus checks the environment *after* registry teardown.
    with pytest.MonkeyPatch.context() as patch:
        original = request.param
        if original is None:
            patch.delenv("TINYRAY_REGISTRY", raising=False)
        else:
            patch.setenv("TINYRAY_REGISTRY", original)
        yield
        assert os.environ.get("TINYRAY_REGISTRY") == original


@pytest.mark.parametrize(
    ("name", "outer_env"),
    [("registry", None), ("long_lease", "outer:9876")],
    indirect=["outer_env"],
)
def test_registry_environment_is_scoped(outer_env, name, request):
    registry = request.getfixturevalue(name)
    assert os.environ["TINYRAY_REGISTRY"] == registry.endpoint


@pytest.mark.parametrize(
    ("launcher", "child_attr"), [(bench.Registry, "proc"), (Fleet, "registry")]
)
def test_tool_launchers_never_adopt_another_registry(monkeypatch, launcher, child_attr):
    monkeypatch.setenv("TINYRAY_REGISTRY", "original:9876")
    tool = launcher()
    with tool:
        child = getattr(tool, child_attr)
        endpoint = tool.endpoint
        assert child.args[child.args.index("--listen") + 1] == "127.0.0.1:0"
        assert health(endpoint)["status"] == "ok"
        if isinstance(tool, Fleet):
            assert tool.env["TINYRAY_REGISTRY"] == endpoint
            assert os.environ["TINYRAY_REGISTRY"] == "original:9876"
        else:
            assert os.environ["TINYRAY_REGISTRY"] == endpoint
    assert child.returncode is not None

    occupant = RegistryProc(ttl_ms=2000)
    occupant.port = tool.port
    occupant.start()
    try:
        with pytest.raises(RuntimeError, match="tinyray:.*[Aa]ddress already in use"), tool:
            pytest.fail("accepted a registry owned by another process")
        assert getattr(tool, child_attr) is None
        assert not bench._registries
        assert os.environ["TINYRAY_REGISTRY"] == "original:9876"
        assert health(endpoint)["status"] == "ok"
    finally:
        occupant.stop()

    with tool:
        assert tool.endpoint == endpoint
        assert health(endpoint)["status"] == "ok"


def test_fleet_reaps_roles_on_driver_failure():
    with pytest.raises(RuntimeError, match="driver failed"), Fleet() as fleet:
        child = fleet.spawn("-c", "import time; time.sleep(60)")
        registry = fleet.registry
        raise RuntimeError("driver failed")
    assert child.returncode is not None and registry.returncode is not None


def test_leaked_server_is_closed_between_tests(tmp_path):
    suite = tmp_path / "test_leak.py"
    suite.write_text(
        dedent("""\
        import socket, tinyray

        class Echo:
            def echo(self, value):
                return value

        def test_leak(registry):
            global port
            member = tinyray.join("leaked", slot=0, serves=Echo())
            port = member._server.port
            leave = member.leave

            def leave_before_registry_stops():
                assert registry.proc is not None and registry.proc.poll() is None
                leave()

            member.leave = leave_before_registry_stops

        def test_port_closed():
            with socket.socket() as sock:
                assert sock.connect_ex(("127.0.0.1", port)) != 0
        """)
    )
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "tests.conftest", str(suite)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_fragmented_frame_shares_one_read_budget(monkeypatch):
    clock = 0.0
    frame = iter(b"\x00\x00\x00\x03xyz")

    class Trickle:
        def settimeout(self, value):
            self.timeout = value

        def recv(self, count):
            nonlocal clock
            if self.timeout < 0.1:
                raise TimeoutError
            clock += 0.1
            return bytes([next(frame)])

    monkeypatch.setattr(registry_wire.time, "monotonic", lambda: clock)
    with pytest.raises(TimeoutError):
        registry_wire.read_frame(Trickle(), deadline=0.55)
