"""Blocking all() counts ready matches in the observer's cache, not valid leases."""

import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import tinyray
from tinyray._tinyray import Client

from tests.support.faulty_net import FaultyProxy
from tests.support.registry_wire import beat, debug_pools


def test_blocking_all_waits_for_the_requested_minimum(long_lease):
    with tinyray.join("trainer", slot=0) as me:
        me.publish(ready=True).flush()
        pool = tinyray.pool(me.pool)
        assert [h.slot for h in pool.all(wait=False)] == [0]
        with ThreadPoolExecutor(max_workers=1) as threads:
            waiting = threads.submit(pool.all, wait=True, min=2, timeout=5)
            with pytest.raises(TimeoutError):
                waiting.result(timeout=0.1)
            peer = dict(pool=me.pool, slot=1, incarnation=1, ready=True)
            assert beat(long_lease.endpoint, peer)["accepted"]
            handles = waiting.result(timeout=5)
        assert type(handles) is list
        assert [h.slot for h in handles] == [0, 1]
        handles.clear()
        assert [h.slot for h in pool.all()] == [0, 1]


def test_blocking_all_counts_and_returns_only_ready_matches(long_lease):
    with tinyray.join("trainer", slot=0) as me:
        me.publish({"role": "a"}, ready=True).flush()
        pool = tinyray.pool(me.pool)

        def publish(slot, role, ready):
            peer = dict(pool=me.pool, slot=slot, incarnation=1, ready=ready, state={"role": role})
            assert beat(long_lease.endpoint, peer)["accepted"]

        publish(1, "a", True)
        publish(2, "b", True)
        publish(3, "b", False)
        pool.until(lambda snap: len(snap) == 4, timeout=5)

        assert [h.slot for h in pool.all(wait=True, min=1, timeout=1, role="a")] == [0, 1]
        with pytest.raises(TimeoutError):
            pool.all(wait=True, min=2, timeout=0.1, role="b")
        with pytest.raises(TypeError, match="requires an explicit min"):
            pool.all(wait=True)
        with pytest.raises(TypeError, match="requires an explicit min"):
            tinyray.pool("not-registered").all(wait=True, min=None, timeout=0)
        with pytest.raises(ValueError, match="min"):
            pool.all(min=1)

        publish(3, "b", True)
        assert [h.slot for h in pool.all(wait=True, min=2, timeout=5, role="b")] == [2, 3]
        with pytest.raises(TimeoutError):
            pool.all(wait=True, min=3, timeout=0.1, role="a")


def test_a_departed_rank_stays_in_the_returned_list_but_not_in_a_fresh_lookup(registry):
    with tinyray.join("trainer", slot=0) as me:
        me.publish(ready=True).flush()
        pool = tinyray.pool(me.pool)
        # A single heartbeat with no farewell: only lease expiry can remove this rank.
        peer_beat = dict(pool=me.pool, slot=1, incarnation=1, ready=True)
        assert beat(registry.endpoint, peer_beat)["accepted"]
        handles = pool.all(wait=True, min=2, timeout=5)
        local, peer = handles
        assert local.identity == me.identity and peer.slot == 1
        pool.until(lambda s: s.get(peer.identity) is None, timeout=2 * registry.ttl_ms / 1000 + 1)
        assert [h.identity for h in pool.all(wait=True, min=1, timeout=1)] == [me.identity]
        assert [h.slot for h in handles] == [0, 1]


def test_blocking_all_uses_cached_members_until_the_observer_is_fenced(registry):
    proxy = FaultyProxy(registry.endpoint)
    try:
        with tinyray.join("owner", slot=0, registry_url=proxy.endpoint) as me:
            me.publish(ready=True).flush()
            pool = tinyray.pool(me.pool)
            cached = pool.all(wait=True, min=1, timeout=5)
            proxy.reset_rate = 1.0
            me.publish({"step": 1})
            deadline = time.monotonic() + 3 * registry.ttl_ms / 1000 + 2
            while debug_pools(registry.endpoint)[me.pool]["members"]:
                assert time.monotonic() < deadline, "the partitioned owner's lease never expired"
                time.sleep(0.02)
            assert [h.identity for h in pool.all(wait=True, min=1, timeout=1)] == [me.identity]
            with pytest.raises(TimeoutError):
                tinyray.pool("no-first-answer").all(wait=True, min=1, timeout=0.1)

            replacement = Client(
                endpoint=registry.endpoint,
                pool=me.pool,
                incarnation=me.incarnation + 1,
                slot=0,
            )
            try:
                assert replacement.start(2000) and replacement.accepted
                proxy.reset_rate = 0.0
                assert me.wait_fenced(timeout=10)
                assert cached[0].identity == me.identity
                with pytest.raises(tinyray.Fenced, match="owner"):
                    pool.all(wait=True, min=1, timeout=0.1)
                with pool.watch() as watch, pytest.raises(tinyray.Fenced):
                    next(watch)
            finally:
                replacement.leave()
    finally:
        proxy.close()
