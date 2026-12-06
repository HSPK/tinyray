"""Configuration and lease safety; exact pacing uses Rust's paused clock tests."""

from __future__ import annotations

import inspect
import time

import pytest
import tinyray
from tinyray._tinyray import Client

from tests.support.registry import RegistryProc


@pytest.mark.parametrize(
    "bad", [-1, -100, 0.0, 1.5, float("nan"), float("inf"), -float("inf"), True, False, "50", None]
)
def test_coalescing_rejects_invalid_values_before_starting_a_client(monkeypatch, bad):
    def unexpected_client(*args, **kwargs):
        pytest.fail("invalid coalescing configuration reached the runtime")

    monkeypatch.setattr(tinyray, "_Client", unexpected_client)
    with pytest.raises(ValueError, match="coalesce_ms.*nonnegative integer"):
        tinyray.join("invalid", slot=0, coalesce_ms=bad)
    assert tinyray._client is None


def test_python_and_native_coalescing_defaults_remain_fifty_milliseconds():
    assert inspect.signature(tinyray.join).parameters["coalesce_ms"].default == 50
    client = Client("127.0.0.1:1", "default", 1, 1)
    assert client.stats()["coalesce_ms"] == 50
    assert client.stats()["effective_coalesce_ms"] == 50


@pytest.mark.parametrize("requested", [0, 7, 50, 10**100])
def test_join_forwards_coalescing_and_bounds_it_to_the_lease(registry, requested):
    with tinyray.join("configured", slot=0, coalesce_ms=requested) as me:
        me.publish({"value": 1}, ready=True).flush(timeout=3)
        stats = me.stats()
        assert stats["coalesce_ms"] == min(requested, 2**64 - 1)
        assert stats["effective_coalesce_ms"] == min(requested, registry.ttl_ms // 4)
        for value in range(2, 5):
            me.publish({"value": value}, ready=True).flush(timeout=3)
            assert tinyray.pool("configured").pick().state["value"] == value


@pytest.mark.parametrize("requested", [0, 50, 10**9])
def test_large_coalescing_cannot_expire_a_short_healthy_lease(requested):
    registry = RegistryProc(ttl_ms=200)
    registry.start()
    try:
        with tinyray.join(
            "short", slot=0, registry_url=registry.endpoint, coalesce_ms=requested
        ) as me:
            me.publish({"step": 0}, ready=True).flush(timeout=3)
            pool = tinyray.pool("short")
            identity = pool.pick().identity
            for step in range(1, 7):
                me.publish({"step": step}, ready=True).flush(timeout=3)
                assert pool.pick().identity == identity
                assert pool.pick().state["step"] == step
                assert me.stats()["effective_coalesce_ms"] <= registry.ttl_ms // 4

            native = pool._c
            target = native.stats()["beats_ok"] + 4
            deadline = time.monotonic() + 3
            while native.stats()["beats_ok"] < target:
                revision = native.debug_beat_revision()
                assert time.monotonic() < deadline, "idle renewal stopped behind coalescing"
                native.debug_wait_beat_revision(revision, 3000)
            assert native.accepted
            assert pool.pick().identity == identity
    finally:
        registry.stop()
