"""Slot validation, sparse membership, and methods contributed by later members."""

from __future__ import annotations

import subprocess
import sys
import textwrap

import pytest
import tinyray

from tests.support.registry_wire import beat


def test_sparse_pool_requires_an_explicit_minimum_to_wait_for_all(registry):
    with tinyray.join("sparse", slot=8) as member:
        member.publish({"tag": "local"}, ready=True).flush()
        assert beat(
            registry.endpoint,
            {
                "pool": "sparse",
                "slot": 21,
                "incarnation": 1,
                "ready": True,
                "state": {"tag": "peer"},
            },
        )["accepted"]
        pool = tinyray.pool("sparse")
        peers = pool.wait(count=2, timeout=5)
        assert [(h.slot, h.id) for h in peers] == [(8, 8), (21, 21)]
        assert pool.pick(tag="peer") == pool.slot(21)
        assert pool.snapshot().slot(8).identity == member.identity
        with pytest.raises(TypeError, match="requires an explicit min"):
            pool.all(wait=True, timeout=1)
        assert [h.slot for h in pool.all(wait=True, min=2, timeout=5)] == [8, 21]


SERVELESS = textwrap.dedent(
    """
    import sys, tinyray
    with tinyray.join("s", slot=0) as m:
        m.publish(ready=True); print("READY", flush=True); sys.stdin.readline()
    """
)


def test_the_first_member_through_does_not_decide_the_pool_serves_nothing(registry):
    """只有一部分成员传 serves= 是常态。"""
    p = subprocess.Popen(
        [sys.executable, "-c", SERVELESS], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    try:
        assert p.stdout.readline().strip() == "READY"

        class S:
            def ping(self) -> str:
                return "pong"

        with tinyray.join("s", slot=1, serves=S()) as m:
            m.publish(ready=True).flush()
            assert "ping" in tinyray.pool("s")._c.pool_info("s")[2], "后来者带来的方法被丢了"
    finally:
        try:
            p.stdin.write("\n")
            p.stdin.flush()
            p.wait(timeout=5)
        except Exception:
            p.kill()


def test_a_negative_seat_is_refused(registry):
    with pytest.raises(tinyray.PolicyError, match="between 0 and"):
        tinyray.join("w", slot=-1)


@pytest.mark.parametrize("slot", [False, True, 1.5])
def test_non_integer_seats_are_not_coerced(slot):
    with pytest.raises(TypeError, match="slot"):
        tinyray.join("w", slot=slot)


@pytest.mark.parametrize("rank", ["-1", "99999999999999999999"])
def test_a_launcher_variable_that_cannot_be_a_seat_says_which_one(registry, monkeypatch, rank):
    """报的要是"哪个变量、什么值"，不是一个转换错误。

    以前这些值一路走到 Rust 边界，回来的是
    `OverflowError: can't convert negative int to unsigned` —— 既不提变量名
    也不提值，还来自一次应用根本没发起的调用。
    """
    monkeypatch.delenv("TINYRAY_SLOT", raising=False)
    monkeypatch.setenv("RANK", rank)
    with pytest.raises(ValueError, match="RANK") as caught:
        tinyray.join("w")
    assert rank in str(caught.value)
