"""Publishing state preserves readiness unless the caller explicitly changes it."""

from __future__ import annotations

import threading
import time

import msgspec
import pytest
import tinyray


def _published(m, pool):
    """peers 看到的样子，从 pool 读而不是从自己读。"""
    m.flush()
    h = pool.snapshot().slot(m.slot)
    assert h is not None
    return h.ready, h.state


def test_update_publishes_without_touching_readiness(registry):
    with tinyray.join("p", slot=0) as m:
        pool = tinyray.pool("p")
        m.publish({"role": "trainer"}, replace=True, ready=True)
        assert _published(m, pool)[0] is True

        m.publish(ready=False)
        assert _published(m, pool)[0] is False

        m.publish({"step": 1})
        ready, state = _published(m, pool)
        assert ready is False, "只报进度的调用把暂停掀掉了"
        assert state["step"] == 1, "状态没发出去"
        assert state["role"] == "trainer", "update 应该合并而不是替换"


def test_publish_controls_are_separate_from_state_keys(registry):
    with tinyray.join("p", slot=0) as m:
        pool = tinyray.pool("p")
        m.publish({"ready": False, "replace": "keep", "cfg": {"old": 1}}, ready=True)
        m.publish({"cfg": {"new": 2}})
        assert _published(m, pool) == (True, {"ready": False, "replace": "keep", "cfg": {"new": 2}})
        m.publish({"paused": True}, replace=True, ready=False)
        assert _published(m, pool) == (False, {"paused": True})
        m.publish(replace=True)
        assert _published(m, pool) == (False, {})


@pytest.mark.parametrize("args", [{"state": []}, {"replace": 1}, {"ready": "yes"}])
def test_invalid_publication_keeps_state_and_readiness(registry, args):
    with tinyray.join("invalid-publish", slot=0) as m:
        m.publish({"step": 1}, ready=True)
        with pytest.raises(TypeError):
            m.publish(**args)
        assert _published(m, tinyray.pool(m.pool)) == (True, {"step": 1})


def test_replace_takes_keys_back_without_touching_readiness(registry):
    with tinyray.join("p", slot=0) as m:
        pool = tinyray.pool("p")
        m.publish({"stale": True, "keep": 1}, replace=True, ready=True)
        m.publish(ready=False)
        m.publish({"keep": 1}, replace=True)
        ready, state = _published(m, pool)
        assert ready is False
        assert "stale" not in state, "replace 应该整体替换"
        assert state == {"keep": 1}


def test_member_ready_reports_local_publications(registry):
    with tinyray.join("p", slot=0) as m:
        assert m.ready is False
        with pytest.raises(AttributeError):
            m.ready = True
        m.publish(ready=True)
        assert m.ready is True
        m.publish({"step": 1})
        assert m.ready is True
        m.publish(ready=False)
        assert m.ready is False
        m.publish({"step": 2})
        assert m.ready is False


def test_two_publishers_do_not_lose_each_others_keys(registry):
    """合并是读-改-写。MAX_STATE 把窗口卡得很窄，今天打不中，但一旦窗口里
    多出任何工作就会开始丢数据 —— 把窗口撑开 0.5ms 测过，丢了 420 个 key。"""
    with tinyray.join("p", slot=0) as m:
        m.publish({}, replace=True, ready=True)
        writers = 8
        gate = threading.Barrier(writers)

        def w(i: int) -> None:
            gate.wait()
            m.publish({f"w{i}": 1})

        ts = [threading.Thread(target=w, args=(i,)) for i in range(writers)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        missing = [f"w{i}" for i in range(writers) if f"w{i}" not in m.state]
        assert not missing, f"并发合并丢了这些 key: {missing}"


def test_going_ready_again_is_never_deduplicated_away(registry):
    """同值去重必须把就绪位算进去。

    只比 state 的话，暂停后用同一份 state 再声明 `ready=True` 会被当成"没变"
    丢掉 —— 成员从此停在不可用状态，而调用方以为自己已经宣告可用了。这是去重
    能造成的最坏后果，比多花一次请求严重得多。
    """
    with tinyray.join("p", slot=0) as m:
        pool = tinyray.pool("p")
        m.publish({"a": 1, "b": 2}, replace=True, ready=True)
        assert _published(m, pool)[0] is True
        m.publish(ready=False)
        assert _published(m, pool)[0] is False
        m.publish(ready=True)  # 一个字节都没改，只有就绪位变了
        assert _published(m, pool)[0] is True, "重新 ready 被当成同值丢掉了"


def test_key_order_is_not_a_change(registry):
    """比的是解析后的值，不是字节。

    `{"b": 2, "a": 1}` 和 `{"a": 1, "b": 2}` 是同一件事。按字节比会把它当成
    两次改动，于是 dict 的构造顺序一变就白跑一趟 —— 而那个顺序调用方通常都
    不知道自己在控制。
    """
    with tinyray.join("p", slot=0) as m:
        m.publish({"a": 1, "b": 2, "cfg": {"x": 1, "y": 2}}, replace=True, ready=True)
        pack = msgspec.msgpack.encode
        assert m._c.set_state(pack({"a": 1, "b": 2, "cfg": {"x": 1, "y": 2}}), True) is False
        assert m._c.set_state(pack({"b": 2, "a": 1, "cfg": {"x": 1, "y": 2}}), True) is False
        assert m._c.set_state(pack({"a": 1, "b": 2, "cfg": {"y": 2, "x": 1}}), True) is False
        assert m._c.set_state(pack({"a": 1, "b": 3, "cfg": {"x": 1, "y": 2}}), True) is True


def test_republishing_the_same_thing_costs_nothing(registry):
    """同值发布既不该抬 pool 版本，也不该花掉一次请求。

    以前每次 set_ready 都会敲醒心跳、取消挂起的请求、把注册表已经拿着的东西
    再送一遍 —— 而注册表连版本都不会抬。
    """
    with tinyray.join("p", slot=0) as m:
        pool = tinyray.pool("p")
        m.publish({"same": 1}, replace=True, ready=True)
        m.flush()
        before_version = pool.snapshot().revision
        before_beats = m.stats()["beats_ok"]
        # 岔开来发：挤在一起的话它们只合成一次唤醒，这条测试就什么也证明不了。
        for _ in range(20):
            m.publish({"same": 1}, replace=True, ready=True)
            time.sleep(0.05)
        m.flush()
        assert pool.snapshot().revision == before_version, "同值发布抬高了 pool 版本"
        # flush() 自己要等两拍，所以基线是 2，不是 0。
        # 这 1 秒里本来就会有约两拍（ttl/4），flush() 自己再要两拍。
        spent = m.stats()["beats_ok"] - before_beats
        assert spent <= 6, f"20 次同值发布花了 {spent} 次心跳"
