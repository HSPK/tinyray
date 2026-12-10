"""Serving load counters and application-owned method concurrency."""

from __future__ import annotations

import threading
import time

import pytest
import tinyray


class Slow:
    def quick(self) -> int:
        return 1

    def slow(self, ms: int) -> int:
        time.sleep(ms / 1000)
        return ms

    def boom(self) -> None:
        raise ValueError("business problem")


def test_stats_counts_what_was_served(registry):
    with tinyray.join("svc", slot=0, serves=Slow()) as me:
        me.publish(ready=True)
        h = tinyray.pool("svc").slot(0)
        before = me.stats()
        assert before["calls"] == 0
        for _ in range(5):
            h.quick()
        with pytest.raises(tinyray.RemoteError):
            h.boom()
        got = me.stats()
        assert got["calls"] == 6, got
        assert got["failed"] == 1, "抛异常的那次没被算成失败"
        assert got["in_flight"] == 0, "调用都结束了，在飞的却不是 0"
        assert got["busy_ms"] >= 0


def test_method_owned_limit_does_not_block_control_calls(registry):
    entered = threading.Semaphore(0)
    release = threading.Event()
    slots = threading.Semaphore(2)
    lock = threading.Lock()
    active = peak = 0

    class Limited(Slow):
        def slow(self, ms: int) -> int:
            nonlocal active, peak
            with slots:
                with lock:
                    active += 1
                    peak = max(peak, active)
                try:
                    entered.release()
                    assert release.wait(5), "the test did not release its blocked methods"
                    return ms
                finally:
                    with lock:
                        active -= 1

    with tinyray.join("svc", slot=0, serves=Limited()) as me:
        me.publish(ready=True)
        h = tinyray.pool("svc").slot(0)
        errors: list = []

        def hog() -> None:
            try:
                h.slow(600)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        holders = [threading.Thread(target=hog) for _ in range(4)]
        for t in holders:
            t.start()
        try:
            assert entered.acquire(timeout=5)
            assert entered.acquire(timeout=5)
            deadline = time.monotonic() + 5
            while me.stats()["in_flight"] != 4:
                assert time.monotonic() < deadline
                time.sleep(0.005)
            assert h.quick() == 1
            assert me.stats()["peak_in_flight"] == 5
        finally:
            release.set()
            for t in holders:
                t.join(timeout=10)
        got = me.stats()
        assert not errors, errors
        assert not any(t.is_alive() for t in holders)
        assert peak == 2
        assert got["calls"] == 5
        assert got["in_flight"] == 0


def test_stats_reports_what_this_member_publishes(registry):
    with tinyray.join("p", slot=0) as me:
        me.publish(ready=True)
        me.flush()
        small = me.stats()["state_bytes"]
        me.publish({"blob": "x" * 4096})
        me.flush()
        big = me.stats()["state_bytes"]
        assert big > small + 4000, f"state_bytes 没跟着走: {small} -> {big}"
        assert me.stats()["watched_pools"] >= 1


def test_stats_counts_the_wakeups_watching_costs(registry):
    with tinyray.join("p", slot=0) as me:
        me.publish(ready=True)
        pool = tinyray.pool("p")
        pool.snapshot()
        before = me.stats()["watch_wakeups"]
        for i in range(5):
            me.publish({"step": i})
            time.sleep(0.05)
        me.flush()
        after = me.stats()["watch_wakeups"]
        assert after > before, "发布了五次，一次唤醒都没记上"


def test_a_member_without_serves_has_no_serving_counters(registry):
    """不提供服务的成员不该凭空多出一堆恒为零的键 —— 那会让人以为量过了。"""
    with tinyray.join("p", slot=0) as me:
        me.publish(ready=True)
        got = me.stats()
        assert "calls" not in got
        assert "beats_ok" in got


def test_a_call_you_have_the_answer_to_is_already_counted(registry):
    """应答到了调用方手里，那次调用就必须已经在 `stats()` 里。

    原来计数发生在应答**写出去之后**：服务端把字节推上 socket，然后才更新计数器。
    于是调用方先拿到答案、再去读 `stats()`，就可能读到一个还没算上自己的数字。
    实测普通调用 0.2%、抛异常的调用 0.8% —— 对断言它的东西是抛硬币，对读它的
    东西是个错数。CI 上就是这么红的：五次 quick 加一次 boom，`calls` 报 5。

    改法是把 `calls`/`failed` 挪到写之前。`in_flight` 和 `busy_ns` 留在写之后，
    因为它们问的是"有几个 handler 在跑、跑了多久"，而写一个 16 MiB 的应答确实
    占着那条线程。

    次数是算出来的，不是拍的。单次撞上那个窗口的概率约 0.8%，250 次全踩空的概率
    是 13% —— 实测就这么漏过一次：隔离跑 13 次全抓到，整轮门禁里漏了一次。900 次
    把它压到千分之几，代价是 1.29 秒。**会飘的门禁条目和没牙的测试一样糟**：两者
    都会在你需要它说话的时候保持沉默。
    """
    with tinyray.join("svc", slot=0, serves=Slow()) as me:
        me.publish(ready=True)
        h = tinyray.pool("svc").slot(0)
        rounds, late = 900, []
        for i in range(rounds):
            # 抛异常那条路上原来最容易漏（0.8% 对 0.2%）。
            with pytest.raises(tinyray.RemoteError):
                h.boom()
            seen = me.stats()["calls"]
            if seen != i + 1:
                late.append((i + 1, seen))
        assert not late, f"{rounds} 次调用里有 {len(late)} 次拿到答案时还没被算上：{late[:4]}"
