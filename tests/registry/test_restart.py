"""A restarted registry counts from zero again.

Losing the registry is meant to be a gap rather than an outage, and mostly it
is. But its change counter restarts with it, and a client holding a higher
number asks for changes since a version the new process has never reached --
gets told there are none, and keeps a stale roster forever with nothing
anywhere to say so.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import textwrap
import time

import pytest
import tinyray

from tests.support.registry_wire import beat, debug_pools

BUMP = textwrap.dedent(
    """
    import sys, time, tinyray
    with tinyray.join("w", "churn") as m:
        for i in range(int(sys.argv[1])):
            m.ready(n=i)
            time.sleep(0.002)
        print("DONE", flush=True)
        sys.stdin.readline()
    """
)

NEWCOMER = textwrap.dedent(
    """
    import sys, tinyray
    with tinyray.join("w", "churn") as m:
        m.ready(who="newcomer")
        print("READY", flush=True)
        sys.stdin.readline()
    """
)

NAMED = textwrap.dedent(
    """
    import sys, tinyray
    with tinyray.join("w", "churn") as m:
        m.ready(who=sys.argv[1])
        print("READY", flush=True)
        sys.stdin.readline()
    """
)

# Answers only when asked, so nothing accumulates in the pipe while the process
# is stopped.
OBSERVER = textwrap.dedent(
    """
    import json, sys, time, tinyray
    with tinyray.join("obs", "churn") as me:
        me.ready()
        w = tinyray.pool("w")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and len(w.all()) != 1:
            time.sleep(0.02)
        print(json.dumps({"n": len(w.all())}), flush=True)
        for line in sys.stdin:
            if line.strip() == "q":
                break
            info = w._c.pool_info("w")
            print(
                json.dumps(
                    {
                        "revision": None if info is None else info[0],
                        "who": sorted(x for x in (h.state.get("who") for h in w.all()) if x),
                    }
                ),
                flush=True,
            )
    """
)


def _stop(p: subprocess.Popen) -> None:
    try:
        p.stdin.write("\n")
        p.stdin.flush()
        p.wait(timeout=10)
    except Exception:
        p.kill()


def test_a_restart_does_not_freeze_the_cache(registry):
    """The client's position has to be read against the registry that issued
    it, or a restart with fewer changes than before is invisible."""
    me = tinyray.join("obs", "churn")
    me.ready()
    watched = tinyray.pool("w")

    # Push the pool's counter well past what a fresh registry will reach.
    bumper = subprocess.Popen(
        [sys.executable, "-c", BUMP, "200"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert bumper.stdout.readline().strip() == "DONE"
        old = watched.until(lambda snap: any(h.state.get("n") == 199 for h in snap), timeout=20)
        high = _await_version(registry.endpoint, "w", 6)
    finally:
        _stop(bumper)

    time.sleep(0.5)
    registry.stop()
    registry.start()

    newcomer = subprocess.Popen(
        [sys.executable, "-c", NEWCOMER],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert newcomer.stdout.readline().strip() == "READY"
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            if any(h.state.get("who") == "newcomer" for h in watched.all()):
                break
            time.sleep(0.1)
        else:
            server_side = debug_pools(registry.endpoint).get("w")
            raise AssertionError(
                f"never saw the newcomer; registry has {server_side}, client is "
                f"stuck at version {watched._c.pool_info('w')}"
            )
        assert _server_version(registry.endpoint, "w") < high, "the wire counter did not restart"
        assert watched.snapshot().revision > old.revision, "the observer cursor went backwards"
    finally:
        _stop(newcomer)
        me.leave()


def test_membership_regrows_after_a_restart(registry):
    """The plain case: soft state means nothing has to be recovered.

    The tail of this used to poll until `len(all()) == 3` and then assert it,
    which a cache that never shrank satisfies from the first look -- measured:
    with both the client's epoch clear and the registry's position check
    disabled, it still passed. "It grew back" and "it never moved" cannot be
    told apart by a number that is the same either way.

    So the roster has to *grow past* where it was. A newcomer that joins only
    after the restart cannot be in anybody's stale cache.
    """
    peers = []
    for _ in range(3):
        p = subprocess.Popen(
            [sys.executable, "-c", NEWCOMER],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        assert p.stdout.readline().strip() == "READY"
        peers.append(p)

    me = tinyray.join("obs", "churn")
    me.ready()
    try:
        assert len(tinyray.pool("w").wait(count=3, timeout=20)) == 3
        registry.stop()
        time.sleep(registry.ttl_ms / 1000 * 1.5)
        # Still resolvable from cache while it is gone.
        assert len(tinyray.pool("w").all()) == 3
        registry.start()

        peers.append(_spawn(NEWCOMER))
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            if len(tinyray.pool("w").all()) == 4 and me.silence_ms < 2000:
                break
            time.sleep(0.1)
        assert len(tinyray.pool("w").all()) == 4, (
            "重启之后新来的成员没有出现 —— 名单没有真的重新建立起来"
        )
    finally:
        for p in peers:
            _stop(p)
        me.leave()


def _spawn(script: str, *args: str) -> subprocess.Popen:
    p = subprocess.Popen(
        [sys.executable, "-c", script, *args],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    assert p.stdout.readline().strip() == "READY", "member never came up"
    return p


def _ask(observer: subprocess.Popen) -> dict:
    observer.stdin.write("?\n")
    observer.stdin.flush()
    return json.loads(observer.stdout.readline())


def _server_version(endpoint: str, pool: str) -> int | None:
    got = debug_pools(endpoint).get(pool)
    return None if got is None else got["version"]


def _await_version(endpoint: str, pool: str, at_least: int, timeout: float = 20) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        v = _server_version(endpoint, pool)
        if v is not None and v >= at_least:
            return v
        time.sleep(0.02)
    raise AssertionError(f"{pool} never reached version {at_least}")


def test_collective_recovers_when_rank_without_explicit_size_returns_first(registry, monkeypatch):
    for variable in tinyray._SIZE_VARS:
        monkeypatch.delenv(variable, raising=False)
    name = "reverse-recovery"
    first = dict(pool=name, policy="collective", id=0, slot=0, size=2, incarnation=1, ready=True)
    assert beat(registry.endpoint, first)["accepted"]
    with tinyray.join(name, "collective", slot=1) as second:
        second.ready().flush()
        pool = tinyray.pool(name)
        initial = pool.epoch(timeout=2)
        registry.stop()
        registry.start()
        _await_version(registry.endpoint, name, 1, timeout=5)
        assert beat(registry.endpoint, first)["accepted"], "size=2 must still be compatible"
        second.update(recovered=True).flush()
        assert [h.slot for h in pool.epoch(timeout=5)] == [h.slot for h in initial] == [0, 1]


@pytest.mark.skipif(not hasattr(signal, "SIGSTOP"), reason="needs SIGSTOP to remove the race")
def test_a_restart_whose_counter_climbs_past_ours_still_leaves_a_whole_roster(registry):
    """The other direction, and the dangerous one.

    When the fresh registry stays *below* the position we are holding it sends
    an empty delta, the pool is left out of the ack entirely, no cache entry is
    made, and the next beat -- asking with no position at all -- gets a full
    roster. That is the case the test above covers, and it recovers by itself.

    When the fresh registry climbs *past* that position, the delta is not empty.
    It lists what changed since a version number this process has never used,
    which is nobody's idea of a question: every member placed at or below that
    number is simply absent from the answer. Applying it on top of the cleared
    cache leaves a roster with a hole in it and a version that says we are up to
    date, so nothing ever asks again.

    Measured before the fix: two members present, the client holding one, and
    -- worst of it -- the client's roster fingerprint equal to the registry's,
    so an epoch would freeze on it and every rank would agree it was fine while
    holding different member lists.

    The observer is stopped outright rather than raced against: at ttl/4 it
    would otherwise usually beat once before the new members were placed, take
    the recovering path, and hide the bug about nine times in ten.
    """
    endpoint = registry.endpoint
    first = _spawn(NAMED, "m1")
    held = _await_version(endpoint, "w", 2)

    placed: list[subprocess.Popen] = []
    observer = subprocess.Popen(
        [sys.executable, "-c", OBSERVER], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    try:
        synced = json.loads(observer.stdout.readline())
        assert synced["n"] == 1, f"the observer never synced to begin with: {synced}"

        # Freeze it, so its next beat is the first one against the new process.
        os.kill(observer.pid, signal.SIGSTOP)

        _stop(first)
        registry.stop()
        registry.start()

        # Land one member at or below the position the observer still holds,
        # then keep going until the fresh counter is past it -- that overtaking
        # is the whole point, and how many members it takes depends on how far
        # the observer had got before the restart. Two was enough while a
        # watcher lagged a beat behind; it syncs to the latest now, so it can
        # be holding a higher number than two members will reach.
        placed.append(_spawn(NAMED, "mA"))
        _await_version(endpoint, "w", 1)
        extra = 0
        while _server_version(endpoint, "w") <= held:
            extra += 1
            assert extra <= 8, (
                f"eight members did not take the fresh counter past {held}; "
                f"it is at {_server_version(endpoint, 'w')}"
            )
            placed.append(_spawn(NAMED, f"m{extra}"))
        assert extra >= 1, "nothing was placed above the observer's position"
        expected = {"mA"} | {f"m{i}" for i in range(1, extra + 1)}

        os.kill(observer.pid, signal.SIGCONT)

        deadline = time.monotonic() + 30
        view = _ask(observer)
        while time.monotonic() < deadline:
            view = _ask(observer)
            if set(view["who"]) == expected:
                break
            time.sleep(0.1)

        assert set(view["who"]) == expected, (
            f"the observer holds {view['who']} at revision {view['revision']}, but the "
            f"registry has {_server_version(endpoint, 'w')} with both members; it was "
            f"holding version {held} from the previous registry process"
        )
    finally:
        try:
            os.kill(observer.pid, signal.SIGCONT)
        except ProcessLookupError:
            pass
        _stop(observer)
        for p in placed:
            _stop(p)


FROZEN_OWNER = textwrap.dedent(
    """
    import os, sys, time, tinyray
    class S:
        def whoami(self) -> str: return sys.argv[1]
    m = tinyray.join("seat", "stateful", slot=0, size=1, serves=S())
    m.ready(who=sys.argv[1])
    print("UP " + m.identity, flush=True)
    while True:
        print("ACC " + str(m.accepted), flush=True)   # 自己认为还持不持有座位
        time.sleep(0.2)
    """
)


@pytest.mark.skipif(not hasattr(signal, "SIGSTOP"), reason="needs SIGSTOP to freeze a process")
def test_a_frozen_owner_waking_after_a_restart_does_not_take_the_seat_back(registry):
    """重启抹掉了"这个座位最后归谁"的记忆，独占却不能跟着一起丢。

    最坏的一种情形：座位的主人被冻住（GC 停顿、被换出、SIGSTOP），久到租约过期，
    别人顶上来 —— 而它**从没机会知道自己被顶掉了**。这时注册中心再重启一次，
    高水位记忆归零。它醒过来，还以为自己是主人。

    对一个围栏层来说，两个活着的成员同时认定自己独占同一个座位是最坏的结局。

    挡住它的是**客户端的锁存**，不是注册中心那边的检查 —— 这一条是量出来的，
    不是读出来的：把"当前占用者在场就拒绝"和"任期低于高水位就拒绝"两条**都**
    拆掉，这个场景的结果一点不变；而把锁存改成不锁（`accepted` 还能变回 true），
    A 立刻就把座位抢了回去，3/3 复现。

    也就是说：一个成员一旦被告知失去了座位，就再也不会忘记这件事，而注册中心
    重启**收不回**这句话。座位记忆丢在服务端，判断留在客户端手里。
    """
    watcher = tinyray.join("obs", "churn")
    watcher.ready()
    first = subprocess.Popen(
        [sys.executable, "-c", FROZEN_OWNER, "A"], stdout=subprocess.PIPE, text=True
    )
    second = None
    try:
        was = first.stdout.readline().split()[1]
        tinyray.pool("seat").wait(count=1, timeout=15)

        os.kill(first.pid, signal.SIGSTOP)  # 冻住：错过接下来发生的一切
        time.sleep(registry.ttl_ms / 1000 + 1.0)  # 租约过期

        second = subprocess.Popen(
            [sys.executable, "-c", FROZEN_OWNER, "B"], stdout=subprocess.PIPE, text=True
        )
        now = second.stdout.readline().split()[1]
        assert now != was
        tinyray.pool("seat").until(
            lambda s: s.slot(0) is not None and s.slot(0).identity == now,
            timeout=20,
            describe="B 接手座位",
        )

        registry.stop()
        registry.start()  # 高水位记忆归零
        os.kill(first.pid, signal.SIGCONT)  # A 醒了，还以为自己是主人
        time.sleep(3.0)

        held = tinyray.pool("seat").snapshot().slot(0)
        assert held is not None and held.identity == now, (
            f"注册中心重启之后座位被抢回去了：现在是 {held and held.identity!r}，应该是 {now!r}"
        )
    finally:
        first.kill()
        first.wait(timeout=5)
        if second is not None:
            second.kill()
            second.wait(timeout=5)
        watcher.leave()

    said = [ln.split()[1] for ln in first.stdout.read().splitlines() if ln.startswith("ACC")]
    assert said and said[-1] == "False", f"A 醒来之后仍然认为自己持有座位；它报的是 {said[-6:]}"


def _raw_beat(registry, seen: dict[str, int]) -> dict:
    """一个手写的心跳，绕开客户端。老客户端看到的就是这个。"""
    return beat(
        registry.endpoint,
        {
            "pool": "probe",
            "id": 987654321,
            "incarnation": (int(time.time() * 1000) << 20) | 1,
            "policy": "churn",
            "ttl_ms": registry.ttl_ms,
            "ready": True,
            "state": {},
            "methods": [],
            "watch": ["future"],
            "seen": seen,
            "hold_ms": 0,
            "leaving": False,
            "exclusive": False,
        },
        timeout=10,
    )


def test_asking_from_a_version_the_registry_never_issued_gets_the_whole_roster(registry):
    """问一个"未来"的版本号，只可能是因为注册中心在你脚下重启过。

    重启之后池子的计数从 0 重来，而新池子的日志是空的 —— 空日志会让"你的位置还
    在日志覆盖范围内吗"这个判断对**任何**数字都说是。于是客户端问"第 500 版之后
    有什么变化"，得到的答复是"没有变化"，然后就一直守着上辈子的名册。

    实测修之前：从 version+500 问，那个池子干脆不出现在答复里，读起来就是"没变
    化"。

    我们自己的客户端靠 epoch 认出重启并清空缓存，所以这是第二道锁而不是第一道。
    它值得存在，是因为注册中心自己就能判断，而一个早于 epoch 的老客户端不能。
    """
    with tinyray.join("future", "churn") as me:
        me.ready(tag="here")
        current = _raw_beat(registry, {})["pools"]["future"]["version"]

        ahead = _raw_beat(registry, {"future": current + 500})["pools"].get("future")
        assert ahead is not None, (
            "从一个从没发出过的版本号问过去，答复里连这个池子都没有 —— "
            "对调用方来说就是没有任何变化，于是陈旧名册永远留着"
        )
        assert ahead["full"], f"应该重发整份名册，拿到的却是增量：{ahead}"
        assert len(ahead["changed"]) == 1, ahead

        # 落后一点仍然走增量 —— 这个修复不该把每次落后都变成全量。
        behind = _raw_beat(registry, {"future": max(0, current - 1)})["pools"].get("future")
        assert behind is not None and not behind["full"], (
            f"普通的落后一版被当成了全量重发：{behind}"
        )


def test_a_member_that_died_while_the_registry_was_down_is_gone_when_it_returns(registry):
    """ "名单长回来了"和"名单从来没缩过"，用数目是分不开的。

    上面那条测试轮询到 `len(all()) == 3` 为止 —— 而一份陈旧的缓存**一开始**
    就满足它，所以它对着 bug 也一样绿。

    杀掉一个成员就把时序从判据里拿掉了：它再也不会回来。陈旧缓存会永远显示
    三个，而一个真的把位置读对了的客户端会收敛到两个。

    **没有为它准备变异体，这一点需要说明。** 陈旧名单要两道锁同时失效才会
    出现：客户端靠 epoch 察觉重启、清空缓存（第一道），注册表拒绝回答一个
    自己从没发过的位置（第二道，state.rs 里的注释也这么写）。两道各自都够，
    所以任何**单点**改动都被另一道兜住 —— 实测分别关掉其中一道，这条测试
    三次全绿。两道一起关掉时它才变红，而原来那条 `test_membership_regrows_
    after_a_restart` 即便如此仍然是绿的。

    也正因为两道锁各自都够，v0.12.0 —— 只有第一道 —— 跑这条测试三次全过。
    我一度以为 examples/07 在 v0.12.0 上是靠陈旧名单蒙混过关的，这条测试
    证明不是。那个示例的检查在两个版本上都是竞态，只是输赢频率不同。
    """
    peers = [_spawn(NEWCOMER) for _ in range(3)]
    me = tinyray.join("obs", "churn")
    me.ready()
    try:
        assert len(tinyray.pool("w").wait(count=3, timeout=20)) == 3

        registry.stop()
        time.sleep(registry.ttl_ms / 1000 * 1.5)
        # 停机期间照样能从缓存里查到 —— 这本来就是设计
        assert len(tinyray.pool("w").all()) == 3

        doomed = peers.pop()
        doomed.kill()  # 没有告别：注册表都不在，它也没处说
        doomed.wait(timeout=10)

        registry.start()
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if len(tinyray.pool("w").all()) == 2 and me.silence_ms < 2000:
                break
            time.sleep(0.1)
        assert len(tinyray.pool("w").all()) == 2, (
            "重启之后名单还是三个 —— 那是重启前的缓存，不是注册表现在知道的东西"
        )
    finally:
        for p in peers:
            _stop(p)
        me.leave()
