"""Shared fixtures for every Python subsystem suite."""

from __future__ import annotations

from contextlib import ExitStack

import pytest
import tinyray

from tests.support.registry import RegistryProc


@pytest.fixture(autouse=True)
def _test_resources():
    """Release even a leaked member while its registry is still reachable."""
    with ExitStack() as resources:
        try:
            yield resources
        finally:
            if tinyray._member is not None:
                tinyray._member.leave()


def _start_registry(ttl_ms, resources, monkeypatch):
    r = RegistryProc(ttl_ms=ttl_ms)
    r.start()
    resources.callback(r.stop)
    monkeypatch.setenv("TINYRAY_REGISTRY", r.endpoint)
    return r


@pytest.fixture
def registry(_test_resources, monkeypatch):
    return _start_registry(2000, _test_resources, monkeypatch)


@pytest.fixture
def long_lease(_test_resources, monkeypatch):
    """A registry whose lease is long enough that one heartbeat interval is a
    visible amount of time. Anything measuring the cost of *not* being woken
    needs it: at the default 2s lease the bell rings every 500ms, which papers
    over mistakes that would cost seconds in a real deployment."""
    return _start_registry(20000, _test_resources, monkeypatch)
