"""Native immutable roster views keep Python compatibility without eager Handles."""

from __future__ import annotations

import asyncio
import os
import time

import pytest
import tinyray
from tinyray._tinyray import Client

from tests.support.faulty_net import FaultyProxy
from tests.support.registry_wire import beat


class CountingHandle(tinyray.Handle):
    built = 0
    state_reads = 0

    @classmethod
    def _from_native(cls, *args):
        cls.built += 1
        return super()._from_native(*args)

    def __getattr__(self, name):
        if name == "state":
            type(self).state_reads += 1
        return super().__getattr__(name)


def test_snapshot_identity_is_exact_before_and_after_materialization(registry):
    with tinyray.join("exact/identity", slot=0) as me:
        me.publish(ready=True).flush()
        view = tinyray.pool(me.pool).snapshot()
        aliases = [
            f"{me.pool}/00#{me.incarnation}",
            f"{me.pool}/0#0{me.incarnation}",
            f"{me.pool}/+0#{me.incarnation}",
        ]
        assert view.get(me.identity).identity == me.identity
        assert all(view.get(alias) is None for alias in aliases)
        assert view.members == (view.get(me.identity),)
        assert all(view.get(alias) is None for alias in aliases)


def test_handles_preserve_falsy_wire_state_in_direct_and_batched_reads(registry):
    states = [False, 0, "", [], None]
    with tinyray.join("reader", slot=0):
        pool = tinyray.pool("scalar")
        for i, value in enumerate(states):
            raw = dict(slot=i, incarnation=1, ready=True)
            assert tinyray.Handle("scalar", dict(id=i, **raw)).state == {}
            raw["state"] = value
            direct = tinyray.Handle("scalar", dict(id=i, **raw))
            assert direct.state == value and type(direct.state) is type(value)
            assert beat(registry.endpoint, dict(pool="scalar", **raw))["accepted"]
        pool.wait(count=len(states), timeout=3)
        view = pool.snapshot()
        picked = [view.get(f"scalar/{i}#1") for i in range(len(states))]
        for handles in (picked, view.members):
            for handle in handles:
                expected = states[handle.id]
                assert handle.state == expected and type(handle.state) is type(expected)


def test_native_handles_keep_fields_and_state_lazy_while_proxying_methods(registry):
    class Service:
        def echo(self, value):
            return value

    with tinyray.join(
        "lazy-handle",
        slot=0,
        serves=Service(),
    ) as me:
        me.publish({"step": 1, "nested": {"values": [1]}}, ready=True).flush()
        pool = tinyray.pool(me.pool)
        handle = pool.slot(0)

        assert handle._native is not None
        assert getattr(handle, "_state", tinyray._STATE_UNMATERIALIZED) is (
            tinyray._STATE_UNMATERIALIZED
        )
        assert (handle.pool, handle.id, handle.slot, handle.incarnation, handle.ready) == (
            me.pool,
            0,
            0,
            me.incarnation,
            True,
        )
        assert handle.identity == me.identity
        assert handle.label.startswith(f"{me.pool}/0#")
        assert repr(handle).startswith("<Handle ")
        assert hash(handle) == hash(pool.slot(0))
        assert handle == pool.slot(0)
        assert handle.echo("ok") == "ok"
        assert getattr(handle, "_state", tinyray._STATE_UNMATERIALIZED) is (
            tinyray._STATE_UNMATERIALIZED
        )

        state = handle.state
        assert state == {"step": 1, "nested": {"values": [1]}}
        assert handle.state is state
        state["nested"]["values"].append(99)
        assert pool.slot(0).state == {"step": 1, "nested": {"values": [1]}}

        original_url = handle.url
        handle.url = "127.0.0.1:1"
        assert handle.url == "127.0.0.1:1"
        handle.url = original_url
        assert handle.echo("again") == "again"

        async def async_check():
            async_handle = tinyray.apool(me.pool).slot(0)
            assert isinstance(async_handle, tinyray.AsyncHandle)
            assert async_handle._native is not None
            assert getattr(async_handle, "_state", tinyray._STATE_UNMATERIALIZED) is (
                tinyray._STATE_UNMATERIALIZED
            )
            assert await async_handle.echo("async") == "async"
            assert getattr(async_handle, "_state", tinyray._STATE_UNMATERIALIZED) is (
                tinyray._STATE_UNMATERIALIZED
            )

        asyncio.run(async_check())


def test_snapshot_materializes_handles_only_when_requested(registry):
    with tinyray.join("native-view", slot=0) as me:
        me.publish({"step": 1}, ready=True).flush()
        pool = tinyray.Pool(me.pool, me._c)
        pool._handle_cls = CountingHandle
        CountingHandle.built = 0
        CountingHandle.state_reads = 0

        snapshot = pool.snapshot()
        assert CountingHandle.built == 0
        assert len(snapshot) == 1
        assert "members=1" in repr(snapshot)
        assert len(pool) == 1
        assert CountingHandle.built == 0

        selected = snapshot.slot(0)
        state = selected.state
        assert state == {"step": 1}
        assert selected.state is state
        assert CountingHandle.state_reads == 1
        assert snapshot.get(me.identity).identity == me.identity
        assert [handle.identity for handle in snapshot.ready()] == [me.identity]
        assert CountingHandle.built == 3

        members = snapshot.members
        assert isinstance(members, tuple)
        assert snapshot.members is members
        assert tuple(snapshot) == members
        assert getattr(members[0], "_state", tinyray._STATE_UNMATERIALIZED) is (
            tinyray._STATE_UNMATERIALIZED
        )
        assert CountingHandle.built == 4


def test_a_snapshot_cannot_be_edited(registry):
    with tinyray.join("p", slot=0) as me:
        me.publish(ready=True).flush()
        snap = tinyray.pool("p").snapshot()
        with pytest.raises(AttributeError):
            snap.members.append("not a Handle")  # type: ignore[attr-defined]
        with pytest.raises(TypeError):
            snap.members[0] = "replacement"  # type: ignore[index]


def test_roster_paths_use_native_refs_without_eager_state(registry):
    with tinyray.join("no-roster-codec", slot=0) as me:
        me.publish({"role": "trainer"}, ready=True).flush()
        pool = tinyray.pool(me.pool)
        handles = [
            pool.all(role="trainer")[0],
            pool.snapshot().members[0],
            pool.wait(count=1, timeout=1, role="trainer")[0],
            pool.all(wait=True, min=1, timeout=1)[0],
        ]
        assert all(handle.identity == me.identity for handle in handles)
        assert all(handle._native is not None for handle in handles)
        assert all(
            getattr(handle, "_state", tinyray._STATE_UNMATERIALIZED)
            is tinyray._STATE_UNMATERIALIZED
            for handle in handles
        )
        assert all(handle.state == {"role": "trainer"} for handle in handles)


def test_native_views_remain_frozen_and_state_copies_stay_isolated(registry):
    with tinyray.join("frozen-native", slot=0) as me:
        me.publish({"step": 1, "nested": {"values": [1]}}, ready=True).flush()
        pool = tinyray.pool(me.pool)
        before = pool.snapshot()
        selected = before.slot(0)
        selected.state["nested"]["values"].append(99)

        me.publish({"step": 2, "nested": {"values": [2]}}, ready=True).flush()
        after = pool.until(lambda snap: snap.slot(0).state["step"] == 2, timeout=5)

        assert len(before) == len(after) == 1
        assert after.revision > before.revision
        assert before.members[0].state == {"step": 1, "nested": {"values": [1]}}
        assert after.members[0].state == {"step": 2, "nested": {"values": [2]}}
        assert pool.snapshot().slot(0).state == {"step": 2, "nested": {"values": [2]}}


def test_native_views_remain_frozen_across_a_registry_restart(registry):
    with tinyray.join("restart-view", slot=0) as me:
        me.publish({"step": 1}, ready=True).flush()
        pool = tinyray.pool(me.pool)
        before = pool.snapshot()

        registry.stop()
        me.publish({"step": 2})
        registry.start()
        me.flush(timeout=10)
        after = pool.until(lambda snap: snap.slot(0).state["step"] == 2, timeout=10)

        assert before.slot(0).state == {"step": 1}
        assert before.members[0].state == {"step": 1}
        assert after.slot(0).state == {"step": 2}


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_a_cold_watch_timeout_includes_the_first_answer(registry, flavour):
    proxy = FaultyProxy(registry.endpoint)
    try:
        with tinyray.join("observer", slot=0, registry_url=proxy.endpoint, coalesce_ms=0):
            proxy.reset_rate = 1.0
            pool = tinyray.apool("unseen")

            async def consume():
                tick = asyncio.Event()
                asyncio.get_running_loop().call_later(0.01, tick.set)
                async with pool.awatch(timeout=0.1) as watch:
                    assert await anext(watch, None) is None
                    assert tick.is_set(), "waiting for the first roster blocked the event loop"

            start = time.monotonic()
            if flavour == "sync":
                with pool.watch(timeout=0.1) as watch:
                    assert next(watch, None) is None
            else:
                asyncio.run(consume())
            assert 0.09 <= time.monotonic() - start < 0.5
            proxy.reset_rate = 0.0
    finally:
        proxy.close()


@pytest.mark.parametrize("occupied", [False, True])
def test_a_cold_watch_does_not_report_the_first_answer_as_a_change(registry, occupied):
    proxy = FaultyProxy(registry.endpoint)
    try:
        with tinyray.join("observer", slot=0, registry_url=proxy.endpoint, coalesce_ms=0):
            proxy.reset_rate = 1.0
            peer = dict(pool="unseen", slot=0, incarnation=1, ready=True)
            if occupied:
                assert beat(registry.endpoint, peer)["accepted"]
            pool = tinyray.pool("unseen")
            with pool.watch(timeout=10) as watch:
                assert pool._c.pool_info("unseen") is None
                proxy.reset_rate = 0.0
                pool.wait(count=int(occupied), timeout=5)
                snapshot, remaining = watch._step()
                assert snapshot is None and remaining > 0
                assert beat(registry.endpoint, dict(peer, state={"step": 1}))["accepted"]
                assert next(watch).slot(0).state["step"] == 1
    finally:
        proxy.close()


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_a_string_watches_one_whole_field(registry, flavour):
    with tinyray.join("fields", slot=0) as me:
        me.publish({"step": 0}, ready=True).flush()
        pool = tinyray.apool(me.pool)
        watch = (pool.watch if flavour == "sync" else pool.awatch)(fields="step", timeout=3)
        try:
            me.publish({"s": 1}).flush()
            pool.wait(s=1, timeout=2)
            assert watch._step()[0] is None
            me.publish({"step": 1}).flush()
            snap = next(watch) if flavour == "sync" else asyncio.run(anext(watch))
            assert snap.slot(0).state["step"] == 1
        finally:
            watch.close()


def test_watch_resumes_when_a_new_registry_reuses_a_wire_version(long_lease):
    name = "reused-position"

    def publish(tenure, step):
        ack = beat(
            long_lease.endpoint,
            dict(
                pool=name,
                slot=0,
                incarnation=tenure,
                ready=True,
                state={"step": step},
                watch=[name],
                seen={},
            ),
        )
        return ack["pools"][name]["version"]

    with tinyray.join("observer", slot=0, coalesce_ms=0):
        pool = tinyray.pool(name)
        publish(1, 0)
        old_wire = publish(1, 1)
        pool.wait(timeout=5, step=1)
        old = pool.snapshot()

        with pool.watch(fields=["step"], timeout=15) as filtered:
            long_lease.stop()
            long_lease.start()
            publish(2, 0)
            assert publish(2, 1) == old_wire
            pool.until(lambda s: s.get(f"{name}/0#2") is not None, timeout=10)
            pool.wait(timeout=5, step=1)

            # Subscribe only after the new version is cached. No further beat
            # changes the pool, so it is the old cursor alone that must wake us.
            with pool.watch(since=old.revision, timeout=5) as watch:
                new = next(watch)
                assert new.slot(0).incarnation == 2
                assert new.revision > old.revision
                assert next(filtered).revision == new.revision
                assert pool._c.pool_info(name)[0] == new.revision

                async def resume():
                    async with tinyray.apool(name).awatch(since=old.revision, timeout=5) as aw:
                        assert (await aw.__anext__()).revision == new.revision
                        assert publish(2, 2) > old_wire
                        return await aw.__anext__()

                later = asyncio.run(resume())
                assert later.slot(0).state == {"step": 2}
                assert next(watch).revision == later.revision > new.revision
                assert next(filtered).revision == later.revision


def test_built_in_waits_bypass_python_predicate_and_roster_loops(registry, monkeypatch):
    with tinyray.join("native-wait", slot=0) as me:
        me.publish({"role": "ready"}, ready=True).flush()
        pool = tinyray.pool(me.pool)
        async_pool = tinyray.apool(me.pool)

        def no_until(*_args, **_kwargs):
            pytest.fail("a built-in wait fell back to the Python predicate loop")

        monkeypatch.setattr(tinyray.Pool, "until", no_until)
        monkeypatch.setattr(tinyray.AsyncPool, "auntil", no_until)
        monkeypatch.setattr(tinyray.Pool, "_members", no_until)

        assert pool.wait(count=1, timeout=1, role="ready")[0].identity == me.identity
        with pytest.raises(TimeoutError):
            pool.wait(count=2, timeout=0.05, role="ready")

        async def ready():
            found = await async_pool.await_ready(count=1, timeout=1, role="ready")
            with pytest.raises(TimeoutError):
                await async_pool.await_ready(count=2, timeout=0.05, role="ready")
            return found

        assert asyncio.run(ready())[0].identity == me.identity


def test_native_wait_thresholds_preserve_arbitrary_python_integers(registry):
    with tinyray.join("large-threshold", slot=0) as me:
        me.publish(ready=True).flush()
        pool = tinyray.pool(me.pool)
        assert len(pool.wait(count=-(10**100), timeout=1)) == 1
        with pytest.raises(TimeoutError):
            pool.wait(count=10**100, timeout=0.05)
        assert len(pool.all(wait=True, min=-(10**100), timeout=1)) == 1
        with pytest.raises(TimeoutError):
            pool.all(wait=True, min=10**100, timeout=0.05)


def test_until_observes_the_unready_occupant_before_its_departure(registry):
    with tinyray.join("departure-observer", slot=0, coalesce_ms=0):
        peer = Client(
            endpoint=registry.endpoint,
            pool="cold-departure",
            incarnation=1,
            slot=0,
            coalesce_ms=0,
        )
        try:
            assert peer.start() and peer.accepted
            pool = tinyray.pool("cold-departure")

            def absent(snap):
                return snap.get("cold-departure/0#1") is None

            with pytest.raises(TimeoutError):
                pool.until(absent, timeout=0.2)
            peer.leave()
            assert len(pool.until(absent, timeout=5)) == 0
        finally:
            peer.leave()


@pytest.mark.parametrize("flavour", ["sync", "async"])
def test_until_only_checks_real_snapshots_within_its_timeout(registry, flavour):
    proxy = FaultyProxy(registry.endpoint)
    try:
        with tinyray.join(
            f"departure-budget-{flavour}",
            slot=0,
            registry_url=proxy.endpoint,
            coalesce_ms=0,
        ):
            proxy.reset_rate = 1.0
            started = time.monotonic()
            pool = tinyray.apool("unseen-departure")

            def unexpected(_snap):
                pytest.fail("predicate called before the first roster arrived")

            def wait(predicate, timeout):
                if flavour == "sync":
                    return pool.until(predicate, timeout=timeout)
                return asyncio.run(pool.auntil(predicate, timeout=timeout))

            with pytest.raises(TimeoutError, match="no roster received"):
                wait(unexpected, 0.1)
            elapsed = time.monotonic() - started
            assert elapsed < 0.5, f"the first pool answer escaped the budget: {elapsed:.2f}s"
            proxy.reset_rate = 0.0
            assert len(wait(lambda s: len(s) == 0, 5)) == 0
    finally:
        proxy.close()


def test_snapshot_survives_leave_without_retaining_a_live_client(registry):
    me = tinyray.join("detached-view", slot=0)
    me.publish({"step": 1}, ready=True).flush()
    snapshot = tinyray.pool(me.pool).snapshot()
    me.leave()
    assert len(snapshot) == 1
    assert snapshot.slot(0).state == {"step": 1}
    assert snapshot.members[0].state == {"step": 1}


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires fork")
def test_forked_children_can_read_an_already_frozen_native_view(registry):
    with tinyray.join("forked-view", slot=0) as me:
        me.publish({"step": 1}, ready=True).flush()
        snapshot = tinyray.pool(me.pool).snapshot()
        handle = snapshot.members[0]
        assert getattr(handle, "_state", tinyray._STATE_UNMATERIALIZED) is (
            tinyray._STATE_UNMATERIALIZED
        )
        read_fd, write_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(read_fd)
            try:
                result = (len(snapshot), handle.state, handle.identity)
                os.write(write_fd, repr(result).encode())
            finally:
                os._exit(0)
        os.close(write_fd)
        result = os.read(read_fd, 4096).decode()
        _, status = os.waitpid(pid, 0)
        assert os.waitstatus_to_exitcode(status) == 0
        assert result == repr((1, {"step": 1}, me.identity))
