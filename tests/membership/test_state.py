"""state 会被复制给每个订阅者，所以它的大小要乘上观众人数。"""

from __future__ import annotations

import json

import msgspec
import pytest
import tinyray

from tests.support.registry_wire import RegistryWireError
from tests.support.registry_wire import beat as registry_beat


def _beat(registry, **kw):
    body = dict(
        pool="p",
        id=1,
        incarnation=100,
        policy="churn",
        ready=True,
        leaving=False,
        exclusive=False,
        methods=[],
        watch=[],
        seen={},
        state={},
    )
    body.update(kw)
    return registry_beat(registry.endpoint, body, timeout=30)


def test_the_registry_refuses_to_carry_a_large_state(registry):
    """实测：一个成员 6MB 的 state 在 0.9s 内变成推给 20 个订阅者的 120MB。"""
    with pytest.raises(RegistryWireError, match="frame_too_large"):
        _beat(registry, state={"blob": "z" * (6 << 20)})
    assert _beat(registry, id=2, state={"blob": "z" * (17 << 10)})["accepted"] is False
    assert _beat(registry, id=3, state={"blob": "z" * (8 << 10)})["accepted"] is True


def test_the_registry_refuses_oversized_urls_and_method_lists(registry):
    """url 和 methods 同样是照抄给每个订阅者的。"""
    assert _beat(registry, id=4, url="x" * 600 + ":1")["accepted"] is False
    assert _beat(registry, id=5, methods=[f"m{i}" for i in range(300)])["accepted"] is False
    assert _beat(registry, id=6, methods=["z" * 600])["accepted"] is False
    assert _beat(registry, id=7, url="10.0.0.1:9000", methods=["ok"])["accepted"]


def test_an_oversized_state_fails_at_the_call_that_did_it(registry):
    """注册中心也会拒，但那是在后台线程里悄悄发生的。"""
    with tinyray.join("c", "churn") as me:
        me.ready(host="h1", gpu="a100")
        with pytest.raises(ValueError, match="over the .* limit"):
            me.ready(blob="z" * (1 << 20))


def test_one_oversized_call_does_not_poison_the_member(registry):
    """先改 state 再检查，会把超限的内容留在原地，之后每次 ready() 都失败。"""
    with tinyray.join("c", "churn") as me:
        me.ready(host="h1")
        with pytest.raises(ValueError):
            me.ready(blob="z" * (1 << 20))
        me.ready(step=7)
        assert me.state == {"host": "h1", "step": 7}, me.state
        me.unready()


@pytest.mark.parametrize("method", ["set_ready", "replace"])
def test_state_budget_matches_the_registry_without_fencing_the_publisher(registry, method):
    with tinyray.join("budget", "stateful", slot=0) as me:
        # The registry counts compact UTF-8 bytes, not Python's ASCII escapes.
        good = {"v": "é" * 8000}
        me.replace(good).flush()
        version = me._c.publish_versions()
        # Python prints 1e-05, but serde_json prints 0.00001.
        bad = {"v": [1e-5] * 2300}
        with pytest.raises(ValueError, match="over the .* limit"):
            getattr(me, method)(bad)
        with pytest.raises(ValueError, match="over the .* limit"):
            raw = msgspec.msgpack.encode(bad)
            if method == "set_ready":
                me._c.set_state(raw, True)
            else:
                me._c.set_state_only(raw)
        me.flush()
        assert me._c.publish_versions() == version
        assert me.state == good and me.accepted and not me.is_ready
        occupant = tinyray.pool(me.pool).slot(0)
        assert occupant.identity == me.identity and occupant.state == good and not occupant.ready


def _publish(member, method, state):
    if method in ("ready", "update"):
        return getattr(member, method)(**state)
    return getattr(member, method)(state)


@pytest.mark.parametrize("method", ["ready", "update", "set_ready", "replace"])
def test_published_state_does_not_share_nested_objects(registry, method):
    with tinyray.join("private-state") as me:
        original = {"config": {"rates": [1]}}
        _publish(me, method, original).flush()
        original["config"]["rates"].append(2)
        me.state["config"]["rates"].append(3)
        assert me.state == {"config": {"rates": [1]}}
        me.update(tick=1).flush()
        snap = tinyray.pool(me.pool).snapshot()
        assert snap.get(me.identity).state == {"config": {"rates": [1]}, "tick": 1}


@pytest.mark.parametrize("method", ["ready", "update", "set_ready", "replace"])
@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf")])
def test_nonfinite_state_is_rejected_without_poisoning_the_member(registry, method, value):
    with tinyray.join("finite") as me:
        me.ready(good=1).flush()
        before = me._c.publish_versions()
        with pytest.raises(ValueError, match="JSON"):
            _publish(me, method, {"bad": [value]})
        assert me.state == {"good": 1}
        assert me._c.publish_versions() == before
        assert me.is_ready
        me.update(step=2).flush()
        me.unready().flush()
        handle = tinyray.pool(me.pool).snapshot().get(me.identity)
        assert handle.state == {"good": 1, "step": 2} and not handle.ready


@pytest.mark.parametrize("method", ["ready", "update", "set_ready", "replace"])
def test_native_state_rejection_also_preserves_python_state(registry, method):
    nested = {}
    for _ in range(150):
        nested = {"nested": nested}
    assert len(json.dumps(nested)) < tinyray.MAX_STATE
    with tinyray.join("native-validation") as me:
        me.ready(good=1).flush()
        with pytest.raises(RuntimeError, match="recursion limit"):
            _publish(me, method, nested)
        assert me.state == {"good": 1}
        me.unready().flush()
        assert not me.is_ready
