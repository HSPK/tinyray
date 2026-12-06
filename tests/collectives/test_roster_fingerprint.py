"""两个数字回答两个问题：version 说"要不要更新缓存"，roster 说"这份名单还作数吗"。

设计文档用「以后往 Member 里加个 last_error」当假设，论证名单指纹必须算出来
而不是数出来。这一轮真的加了 last_error，所以这条不变式该被钉住。
"""

from __future__ import annotations

import random
import subprocess
import sys
import textwrap
import time

import pytest
import tinyray

from tests.support.registry_wire import beat as registry_beat


class _Wire:
    """直接说协议，因为要固定任期号 —— SDK 每次 join 都会生成新的。"""

    def __init__(self, endpoint: str):
        self.endpoint = endpoint
        self.seen: dict[str, int] = {}
        # 没有变化的池子根本不出现在 ack 里，所以"没提到"就是"和上次一样"。
        self.last: dict = {}

    def beat(self, *, slot: int, **kw) -> dict:
        body = dict(
            pool="t",
            slot=slot,
            incarnation=1,
            ready=True,
            leaving=False,
            methods=[],
            watch=["t"],
            seen=dict(self.seen),
            state={},
        )
        body.update(kw)
        j = registry_beat(self.endpoint, body, timeout=30)
        assert j["accepted"], j
        d = j.get("pools", {}).get("t")
        if d:
            self.seen["t"] = d["version"]
            self.last = d
        return self.last

    def observe(self) -> dict:
        return self.beat(pool="obs", slot=0)


@pytest.fixture
def wire(registry):
    yield _Wire(registry.endpoint)


def test_publishing_state_moves_version_and_leaves_the_roster_alone(wire):
    """训练时每个 step 都在报进度。要是它动了指纹，128 张卡就白跑一轮。"""
    base = (int(time.time() * 1000)) << 20
    wire.beat(slot=0, incarnation=base)
    d = wire.beat(slot=1, incarnation=base + 1)
    roster, version = d["roster"], d["version"]

    for step in (1, 2, 3):
        d = wire.beat(slot=0, incarnation=base, state={"step": step})
        assert d["roster"] == roster, f"报 step={step} 动了名单指纹"
        assert d["version"] > version, f"报 step={step} 没有推进 version"
        version = d["version"]


def test_occupancy_changes_do_move_the_roster(registry, wire):
    """反过来也要成立，否则指纹就是个常数。"""
    base = (int(time.time() * 1000)) << 20
    wire.beat(slot=0, incarnation=base)
    wire.beat(slot=1, incarnation=base + 1)
    obs = _Wire(registry.endpoint)
    before = obs.observe()["roster"]
    wire.beat(slot=1, incarnation=base + 1, leaving=True)
    after = obs.observe()["roster"]
    assert after != before, "有人离开，名单指纹却没动"

    wire.beat(slot=1, incarnation=base + 9000)  # 新任期回来
    again = obs.observe()["roster"]
    assert again != after, "有人以新任期回来，名单指纹却没动"


def test_readiness_does_not_move_the_roster(registry, wire):
    """ready/unready 是"能不能用"，不是"是不是同一批人"。"""
    base = (int(time.time() * 1000)) << 20
    wire.beat(slot=0, incarnation=base)
    d = wire.beat(slot=1, incarnation=base + 1)
    roster = d["roster"]
    d = wire.beat(slot=0, incarnation=base, ready=False)
    assert d["roster"] == roster, "unready 动了名单指纹"
    d = wire.beat(slot=0, incarnation=base, ready=True)
    assert d["roster"] == roster, "重新 ready 动了名单指纹"


def _fnv(seat: int, tenure: int) -> int:
    """独立重算一遍指纹。故意抄一份而不是调用实现 —— 要比对的就是两者是否一致。"""
    h = 1469598103934665603
    for b in seat.to_bytes(8, "little") + tenure.to_bytes(8, "little"):
        h = ((h ^ b) * 1099511628211) & 0xFFFFFFFFFFFFFFFF
    return h


def test_the_maintained_fingerprint_matches_a_fresh_one(registry, wire):
    """XOR 是增量维护的，散列函数是另写的，没有任何东西强制两者一致：
    把 state 加进 roster_hash 后，指纹会悄悄跑偏而不报错、不失败。
    这条测试就是那个强制。"""
    base = (int(time.time() * 1000)) << 20
    ids = [(0, base), (1, base + 1), (2, base + 2)]
    for i, inc in ids:
        d = wire.beat(slot=i, incarnation=inc)

    def expected(members: list[tuple[int, int]]) -> int:
        acc = 0
        for seat, tenure in members:
            acc ^= _fnv(seat, tenure)
        return acc

    assert d["roster"] == expected(ids), "三人到齐后，维护的指纹与重算的不一致"

    # 报 state：成员没变，两边都不该动
    d = wire.beat(slot=1, incarnation=base + 1, state={"step": 42})
    assert d["roster"] == expected(ids), "报 state 之后指纹跑偏了"

    # 有人走
    wire.beat(slot=2, incarnation=base + 2, leaving=True)
    obs = _Wire(registry.endpoint)
    assert obs.observe()["roster"] == expected(ids[:2]), "有人离开后指纹与重算的不一致"


CHURNER = textwrap.dedent(
    """
    import sys, tinyray
    m = tinyray.join("r", slot=int(sys.argv[1]))
    m.publish(dict(who=sys.argv[1], n=0), ready=True)
    print("UP", flush=True)
    n = 0
    while True:
        line = sys.stdin.readline()
        if not line or line.strip() == "bye":
            break
        n += 1
        m.publish(dict(who=sys.argv[1], n=n))
    m.leave()
    """
)


def test_cached_occupants_agree_with_the_wire_roster(registry):
    """Recompute the wire checksum from all occupants at the same observer revision."""
    me = tinyray.join("watch", slot=0)
    me.publish(ready=True)
    pool = tinyray.pool("r")

    peers: list[subprocess.Popen] = []

    def spawn(slot: int) -> None:
        p = subprocess.Popen(
            [sys.executable, "-c", CHURNER, str(slot)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        assert p.stdout.readline().strip() == "UP"
        peers.append(p)

    def farewell(p: subprocess.Popen) -> None:
        try:
            p.stdin.write("bye\n")
            p.stdin.flush()
            p.wait(timeout=5)
        except Exception:
            p.kill()

    checks = 0
    rng = random.Random(7)
    try:
        for i in range(14):
            act = rng.random()
            if act < 0.4 or not peers:
                spawn(i)
            elif act < 0.6:
                farewell(peers.pop(rng.randrange(len(peers))))
            elif act < 0.85:
                p = peers[rng.randrange(len(peers))]
                try:
                    p.stdin.write("x\n")
                    p.stdin.flush()
                except Exception:
                    pass
            else:
                p = peers.pop(rng.randrange(len(peers)))
                p.kill()  # 没有告别，只能靠租约过期
                p.wait(timeout=5)
            for _ in range(8):
                snapshot = pool.snapshot()
                info = pool._c.pool_info("r")
                if info is not None and snapshot.revision == info[0]:
                    checksum = 0
                    for handle in snapshot:
                        checksum ^= _fnv(handle.slot, handle.incarnation)
                    checks += 1
                    assert checksum == info[1], (i, snapshot.revision)
                time.sleep(0.02)
        assert checks >= 50, f"只对上了 {checks} 次账，这条测试没测到东西"
    finally:
        for p in peers:
            farewell(p)
        me.leave()
