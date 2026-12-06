"""A lease protects its holder; a stale process is fenced after a handoff."""

from __future__ import annotations

import subprocess
import sys
import textwrap
import time
from contextlib import ExitStack

import pytest
import tinyray

from tests.support.ordering_proxy import OrderingProxy
from tests.support.registry_wire import debug_pools, handoff, release_tenure

HOLDER = textwrap.dedent(
    """
    import sys, tinyray
    with tinyray.join("seat", slot=0) as me:
        me.publish(dict(who=sys.argv[1]), ready=True).flush()
        print("HELD", flush=True)
        sys.stdin.readline()
    """
)


def _hold(who: str) -> subprocess.Popen:
    p = subprocess.Popen(
        [sys.executable, "-c", HOLDER, who],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    assert p.stdout.readline().strip() == "HELD"
    return p


def _release(p: subprocess.Popen) -> None:
    try:
        p.communicate(input="\n", timeout=5)
    except subprocess.TimeoutExpired:
        p.kill()
        p.communicate()
        raise
    assert p.returncode == 0


def test_orderly_leave_allows_immediate_replacement(long_lease):
    with tinyray.join("watch", slot=0):
        pool = tinyray.pool("seat")
        first = _hold("first")
        try:
            (held,) = pool.wait(count=1, timeout=5)
            assert held.state["who"] == "first"
        finally:
            _release(first)
        second = _hold("second")
        try:
            (successor,) = pool.wait(count=1, timeout=5, who="second")
            assert successor.incarnation > held.incarnation
            assert pool.snapshot().get(held.identity) is None
        finally:
            _release(second)


def test_join_refuses_an_occupied_seat(long_lease):
    first = _hold("first")
    try:
        started = time.monotonic()
        with pytest.raises(tinyray.SeatTaken, match="seat 0 of 'seat' is already held"):
            tinyray.join("seat", slot=0, timeout=10)
        assert time.monotonic() - started < 5, "a definitive refusal must not exhaust join's budget"
    finally:
        _release(first)


def test_a_crashed_holders_seat_is_released_only_on_expiry(registry):
    first = _hold("first")
    first.kill()  # no farewell, so only expiry frees the seat
    first.wait(timeout=5)
    with pytest.raises(tinyray.SeatTaken):
        tinyray.join("seat", slot=0)
    deadline = time.monotonic() + registry.ttl_ms / 1000 * 3 + 3
    while debug_pools(registry.endpoint)["seat"]["members"]:
        assert time.monotonic() < deadline, "the seat never expired"
        time.sleep(0.05)
    with tinyray.join("seat", slot=0) as took:
        took.publish({"who": "second"}, ready=True).flush()


def test_the_short_label_stays_readable(registry):
    me = tinyray.join("engine", slot=3)
    me.publish(ready=True)
    h = tinyray.pool("engine").wait(count=1, timeout=10)[0]
    assert h.label.startswith("engine/3#")
    assert len(h.label) < 24, f"{h.label} is not a label a human reads"
    # identity stays exact: it is the fencing token, not a display string.
    assert h.identity == f"engine/3#{h.incarnation}"
    me.leave()


SURVIVOR = textwrap.dedent(
    """
    import sys, time, tinyray
    class W:
        def whoami(self) -> str:
            return sys.argv[1]
    me = tinyray.join("ghost", slot=0, serves=W())
    me.publish(dict(gen=sys.argv[1]), ready=True)
    print(f"HELD {tinyray.pool('ghost').slot(0).url}", flush=True)
    # Deliberately keeps running and listening after being replaced.
    sys.stdin.readline()
    """
)


def test_a_superseded_process_stops_answering(long_lease):
    """The registry refuses a ghost's heartbeat, but nothing stops the ghost
    itself: it keeps running with its port open, and a caller holding the old
    handle would get a cheerful reply from the wrong process. The identity
    header cannot catch this -- the ghost's identity is exactly what the stale
    handle asks for -- so the process has to notice it lost the seat.
    """
    with ExitStack() as cleanup:

        def serve(generation: str) -> None:
            p = subprocess.Popen(
                [sys.executable, "-c", SURVIVOR, generation],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )
            cleanup.callback(_release, p)
            assert p.stdout.readline().startswith("HELD")

        serve("gen-1")
        cleanup.enter_context(tinyray.join("watch", slot=0)).publish(ready=True)
        pool = tinyray.pool("ghost")
        (stale,) = pool.wait(count=1, timeout=5, gen="gen-1")
        assert stale.whoami() == "gen-1"

        # A goodbye wakes the ghost's parked beat. Measure that wake, not how
        # long it takes to import the SDK and launch the next process.
        started = time.monotonic()
        release_tenure(long_lease.endpoint, stale.pool, stale.slot, stale.incarnation)
        with pytest.raises(tinyray.Fenced):
            while time.monotonic() - started < 5:
                stale.whoami()
        assert time.monotonic() - started < 1.0, "the ghost waited for its next heartbeat"

        serve("gen-2")
        (successor,) = pool.wait(count=1, timeout=5, gen="gen-2")
        assert successor.incarnation > stale.incarnation
        assert successor.whoami() == "gen-2"
        with pytest.raises(tinyray.Fenced):
            stale.whoami()


def test_flush_says_the_seat_was_taken_rather_than_blaming_the_registry(registry):
    with tinyray.join("seat", slot=0) as me:
        me.publish({"who": "mine"}, ready=True).flush()
        handoff(registry.endpoint, me)
        assert me.wait_fenced(timeout=5)
        with pytest.raises(tinyray.SeatTaken, match="taken while publishing"):
            me.flush(timeout=0)


def test_refused_member_cannot_publish_or_read_a_new_snapshot(registry):
    with tinyray.join("seat", slot=0) as me:
        me.publish({"step": 1}, ready=True).flush()
        pool = tinyray.pool("seat")
        frozen = pool.until(lambda s: any(h.state.get("step") == 1 for h in s.ready()), timeout=5)
        versions = me._c.publish_versions()
        handoff(registry.endpoint, me)
        assert me.wait_fenced(timeout=5)

        with pytest.raises(tinyray.SeatTaken):
            me.publish({"step": 2})
        with pytest.raises(tinyray.SeatTaken):
            me.publish(ready=False)
        assert me.state == {"step": 1} and me.ready
        assert me._c.publish_versions() == versions
        with pytest.raises(tinyray.SeatTaken):
            pool.snapshot()
        with pytest.raises(tinyray.SeatTaken):
            tinyray.apool("never-registered").snapshot()
        assert frozen.slot(0).identity == me.identity


def test_a_superseded_member_stops_beating_instead_of_hammering_the_registry(registry):
    """被顶替之后再拍下去，只是在等接任者死掉好把座位抢回来。

    这条一直没人钉，而少了它不是"慢一点"：实测 ttl 2000（间隔 500ms），
    被顶替后 6 秒内

        有 `if !alive { return }`   beats_ok +0
        没有                        beats_ok +117

    每秒约 19.5 个请求，而且已经不受心跳间隔约束了 —— 注册表对一个不被接受的
    成员不会 park 它，于是循环退化成一个不会停的压测器。
    """
    me = tinyray.join("seat", slot=0)
    try:
        me.publish({"who": "mine"}, ready=True)
        me.flush()
        c = tinyray._client
        assert c is not None

        handoff(registry.endpoint, me)
        assert me.wait_fenced(timeout=5)
        assert not c.accepted, "座位没有被接管，这条测试没测到东西"

        before = c.stats()
        time.sleep(2.0)  # 至少四个心跳间隔
        after = c.stats()

        sent = (after["beats_ok"] - before["beats_ok"]) + (
            after["beats_failed"] - before["beats_failed"]
        )
        assert sent == 0, f"被顶替后两秒里还发了 {sent} 次心跳"
    finally:
        me.leave()


def test_every_wait_says_it_was_fenced_rather_than_blaming_the_pool(registry):
    """`until()` 的文档把"让 Fenced 透出去、而不是当成条件还没满足"列为每个
    等待必须做对的四件事之一。`wait()` 从前自己手写循环，是全库唯一做不到的
    那个。实测（被围栏的进程要五个成员，预算 4 秒）：

        wait()        TimeoutError 4000ms，"saw 0"
        await_ready() Fenced 1ms
        until()       Fenced 0ms

    而且那句 "saw 0" 是双重误导：池子里有接任者，只是这个进程的缓存被冻住了。
    池子空和"你看不见了"是两件事。
    """
    with tinyray.join("seat", slot=0) as me:
        me.publish({"who": "mine"}, ready=True).flush()
        handoff(registry.endpoint, me)
        assert me.wait_fenced(timeout=5)
        pool = tinyray.pool("seat")
        t0 = time.monotonic()
        with pytest.raises(tinyray.Fenced, match="lost its seat"):
            pool.wait(count=5, timeout=4.0)
        assert time.monotonic() - t0 < 2.0, "被围栏了还等满超时"

        with pytest.raises(tinyray.Fenced):
            pool.wait(count=0, timeout=0)
        with pytest.raises(tinyray.Fenced):
            pool.until(lambda s: len(s) >= 5, timeout=4.0)

        import asyncio

        with pytest.raises(tinyray.Fenced):
            asyncio.run(tinyray.apool("seat").await_ready(count=5, timeout=4.0))


def test_a_refused_beat_confirms_nothing(registry):
    """Deliver the new publication only after its sender has lost the lease."""
    proxy = OrderingProxy(registry.endpoint, hold_request=lambda b: b.get("state") == {"step": 2})
    try:
        with tinyray.join("seat", slot=0, registry_url=proxy.endpoint) as me:
            me.publish({"step": 1}, ready=True).flush()
            previous, _ = me._c.publish_versions()
            me.publish({"step": 2})
            assert proxy.request_held.wait(5)
            handoff(registry.endpoint, me)
            proxy.release.set()
            assert me.wait_fenced(timeout=5)
            published, confirmed = me._c.publish_versions()
            assert published > previous
            assert confirmed == previous, "a refused publication was marked as confirmed"
    finally:
        proxy.close()
