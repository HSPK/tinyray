"""Many threads on one client at once.

One process is one member, but nothing stops that process from having dozens
of threads looking peers up, publishing state and calling methods at the same
time -- which is what any asyncio or worker-pool application looks like.
"""

from __future__ import annotations

import subprocess
import sys
import textwrap
import threading
import time

import pytest
import tinyray

SERVER = textwrap.dedent(
    """
    import sys, threading, time, tinyray
    class S:
        def __init__(self): self.n = 0; self.lock = threading.Lock()
        def fast(self, x: int) -> int:
            with self.lock: self.n += 1
            return x
        def slow(self) -> str:
            time.sleep(0.02); return "ok"
        def boom(self): raise ValueError("expected")
        def count(self) -> int: return self.n
        def echo(self, tag: str) -> str: return tag
        def sized(self, tag: str, n: int) -> str: return tag + "." + "z" * n
    with tinyray.join("s", slot=0, serves=S()) as me:
        me.publish(ready=True)
        print("READY", flush=True)
        sys.stdin.readline()
    """
)


@pytest.fixture
def served(registry):
    p = subprocess.Popen(
        [sys.executable, "-c", SERVER], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    assert p.stdout.readline().strip() == "READY"
    me = tinyray.join("c", slot=0)
    me.publish({"v": 0}, ready=True)
    tinyray.pool("s").wait(count=1, timeout=15)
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


def hammer(fn, threads: int, seconds: float) -> tuple[int, list[str], int]:
    errors: list[str] = []
    calls = [0]
    stop = time.monotonic() + seconds

    def worker() -> None:
        while time.monotonic() < stop:
            try:
                fn()
                calls[0] += 1
            except BaseException as exc:  # noqa: BLE001 - anything counts
                errors.append(f"{type(exc).__name__}: {exc}")

    ts = [threading.Thread(target=worker) for _ in range(threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=seconds + 30)
    return calls[0], errors, sum(1 for t in ts if t.is_alive())


@pytest.mark.parametrize(
    "what",
    ["lookup", "publish", "introspect", "call", "mixed"],
)
def test_one_client_under_many_threads(served, what):
    h = tinyray.pool("s").slot(0)
    fns = {
        "lookup": lambda: tinyray.pool("s").all(),
        "publish": lambda: served.publish({"v": int(time.time() * 1000) % 997}, ready=True),
        "introspect": lambda: (served.stats(), served.accepted, served.silence_ms),
        "call": lambda: h.fast(1),
        "mixed": lambda: (tinyray.pool("s").all(), served.publish({"v": 1}, ready=True), h.fast(2)),
    }
    calls, errors, stuck = hammer(fns[what], threads=16, seconds=2.0)
    assert calls > 0
    assert not errors, f"{what}: {sorted(set(errors))[:3]}"
    assert stuck == 0, f"{what}: {stuck} threads never finished"


def test_business_failures_do_not_poison_pooled_connections(served):
    """A method that raises leaves a live connection behind it; the next call
    on that connection has to still work."""
    h = tinyray.pool("s").slot(0)
    before = h.count()

    def mix() -> None:
        for i in range(12):
            if i % 3 == 0:
                with pytest.raises(tinyray.RemoteError):
                    h.boom()
            else:
                assert h.fast(1) == 1

    calls, errors, stuck = hammer(mix, threads=12, seconds=2.0)
    assert not errors and stuck == 0
    assert h.count() > before


def test_blocking_all_is_safe_to_call_from_many_threads(registry):
    me = tinyray.join("t", slot=0)
    me.publish(ready=True)
    try:
        calls, errors, stuck = hammer(
            lambda: tinyray.pool("t").all(wait=True, min=1, timeout=5), threads=32, seconds=2.0
        )
        assert calls > 0 and not errors and stuck == 0
    finally:
        me.leave()


def test_leave_racing_other_calls_says_what_happened(registry):
    """Threads outliving leave() is normal, and the message they get has to
    tell them apart from a process that never joined -- the two need opposite
    reactions and used to look identical."""
    me = tinyray.join("a", slot=0)
    me.publish(ready=True)
    seen: list[str] = []
    stop = threading.Event()

    def spin() -> None:
        while not stop.is_set():
            try:
                tinyray.pool("a").all()
            except RuntimeError as exc:
                seen.append(str(exc))
            except Exception:
                pass

    ts = [threading.Thread(target=spin, daemon=True) for _ in range(8)]
    for t in ts:
        t.start()
    time.sleep(0.1)
    me.leave()
    time.sleep(0.1)
    stop.set()
    for t in ts:
        t.join(timeout=5)

    assert seen, "leaving did not stop lookups at all"
    assert all("has left" in m for m in seen), f"misleading message: {seen[0]}"


def test_a_watchdog_thread_survives_shutdown(registry):
    """leave() must not hold an exclusive PyO3 borrow while a watchdog reads the client."""
    from concurrent.futures import ThreadPoolExecutor

    for _ in range(6):
        with tinyray.join("trainer", slot=0) as me, ThreadPoolExecutor(max_workers=1) as threads:
            reads = threads.submit(hammer, lambda me=me: me.accepted, threads=4, seconds=0.1)
            time.sleep(0.02)
            me.leave()
            calls, errors, stuck = reads.result(timeout=5)
            assert calls > 0 and not errors and not stuck, errors


def test_rapid_join_and_leave_cycles(registry):
    for slot in range(60):
        me = tinyray.join("q", slot=slot)
        me.publish(ready=True)
        me.leave()
    me = tinyray.join("q", slot=60)
    me.publish(ready=True)
    assert len(tinyray.pool("q").wait(count=1, timeout=10)) == 1
    me.leave()


def test_concurrent_calls_each_get_their_own_answer(served):
    """每个调用者拿回的必须是**自己**那次调用的结果。

    上面几条并发测试全都调 fast(1)，参数永远一样 —— 应答就算串了线（这个线程
    收到另一个线程的回复），返回值也还是 1，看不出来。而答复串线正是这套代码
    出过一次的那一类：分块请求把 body 留在 socket 里，keep-alive 从残渣继续
    解析，下一个请求拿到的就是上一个的答复。

    所以这里每次调用都带一个全局唯一的标签，并且长度不一 —— 长度不同才会让
    content-length 各不相同，framing 一旦错位就对不上。
    """
    h = tinyray.pool("s").slot(0)
    mismatches: list[str] = []
    lock = threading.Lock()
    counter = [0]

    def worker(worker_id: int) -> None:
        for i in range(60):
            with lock:
                counter[0] += 1
                seq = counter[0]
            tag = f"w{worker_id}-i{i}-s{seq}"
            # 长度在 0..4095 之间变化，让每次的 content-length 都不一样。
            pad = (seq * 37) % 4096
            got = h.sized(tag, pad)
            want = tag + "." + "z" * pad
            if got != want:
                with lock:
                    mismatches.append(f"{tag}: got {got[:60]!r} ({len(got)} bytes)")

    ts = [threading.Thread(target=worker, args=(w,)) for w in range(16)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=90)

    assert not any(t.is_alive() for t in ts), "有线程没跑完"
    assert not mismatches, f"{len(mismatches)} 次调用拿到了别人的答复: {mismatches[:3]}"


def test_concurrent_calls_do_not_cross_between_pools_of_connections(served):
    """同一条连接被复用时，上一次的答复不能溢到下一次。

    串行地在一条复用连接上交替长短回复：如果 framing 有残留，短回复之后紧跟的
    读取会拿到上一次的尾巴。
    """
    h = tinyray.pool("s").slot(0)
    for i in range(200):
        big = h.sized(f"big{i}", 8192)
        assert big == f"big{i}." + "z" * 8192, f"第 {i} 次长回复对不上（{len(big)} 字节）"
        small = h.echo(f"small{i}")
        assert small == f"small{i}", f"第 {i} 次短回复拿到了 {small[:60]!r}"


def test_a_fleet_connecting_at_once_does_not_wait_out_a_syn_retransmit(served):
    """一整队 worker 同时打第一通 RPC，不能撞死在 accept 队列上。

    `socketserver` 的默认 backlog 是 5。accept 队列满了之后内核是**丢包**而不是
    拒绝，于是发起方安静地等一次 SYN 重传 —— 一秒起步。实测 64 个同时连接：
    64 个里 55 个超过 100ms，p50 1013.70ms，最坏 2038ms；队列够用时是 5.47ms。

    膝点正好落在"backlog ≥ 同时连上来的人数"上：accept 一次就要起一个线程，循环
    根本排空不过来，所以 400 个 peer 撞 128 的 backlog 一样塌（p50 1089.84ms）。
    这里量的是首次连接本身，不是 RPC —— 慢在握手上，跟服务端算得多快无关。
    """
    import socket as _socket

    host, port = tinyray.pool("s").slot(0).url.rsplit(":", 1)
    n = 400
    gate = threading.Barrier(n + 1)
    took: list[float] = []
    errs: list[str] = []

    def connect_once() -> None:
        gate.wait()
        t0 = time.monotonic()
        try:
            s = _socket.create_connection((host, int(port)), timeout=15)
        except OSError as exc:
            errs.append(repr(exc))
            return
        took.append((time.monotonic() - t0) * 1000)
        s.close()

    ts = [threading.Thread(target=connect_once, daemon=True) for _ in range(n)]
    for t in ts:
        t.start()
    gate.wait()
    for t in ts:
        t.join(timeout=30)

    assert not errs, f"连接失败：{errs[:3]}"
    assert len(took) == n, f"只有 {len(took)}/{n} 个连接回来了"
    worst = max(took)
    # 失败模式是一次 1s 的 SYN 重传，正常是几十毫秒。800ms 两边都离得很远，
    # 又给 400 个本地线程一起调度留下余量。
    assert worst < 800, (
        f"最慢的一次连接花了 {worst:.0f}ms，像是在等 SYN 重传；"
        f"超过 100ms 的有 {sum(1 for x in took if x > 100)}/{n} 个"
    )
