"""Async watch ownership, rejoining and notification races."""

from __future__ import annotations

import asyncio
import time

import pytest
import tinyray
from tinyray._tinyray import Client


def test_leave_from_worker_drains_waiters_on_their_own_loop(registry):
    async def run():
        with tinyray.join("off-loop") as member:
            member.ready().flush()
            watch = tinyray.apool(member.pool).achanges()
            task = asyncio.create_task(anext(watch))
            await asyncio.sleep(0)
            bell = tinyray._loop_bell(member._c)
            assert bell._waiters
            await asyncio.to_thread(member.leave)
            with pytest.raises(StopAsyncIteration):
                await asyncio.wait_for(task, timeout=1)
            assert bell._reader.closed and bell._writer.closed

    asyncio.run(run(), debug=True)


def test_async_rejoin_replaces_the_bell_and_releases_old_waiters(long_lease):
    async def run():
        first = tinyray.join("first")
        first.ready().flush()
        old_watch = tinyray.apool("first").achanges(timeout=20)
        old_task = asyncio.create_task(anext(old_watch))
        try:
            await asyncio.sleep(0)
            old_bell = tinyray._loop_bell(first._c)
            first.leave()
            with tinyray.join("second") as second:
                second.ready(step=0).flush()
                # Replace before yielding, so the old pipe has not been read.
                new_bell = tinyray._loop_bell(second._c)
                assert new_bell is not old_bell
                assert new_bell._client is second._c
                with pytest.raises(StopAsyncIteration):
                    await asyncio.wait_for(old_task, timeout=1)
                pool = tinyray.apool("second")
                async with pool.achanges(timeout=20) as watch:
                    task = asyncio.create_task(anext(watch))
                    await asyncio.sleep(0)
                    second.update(step=1).flush()
                    snapshot = await asyncio.wait_for(task, timeout=1)
                    assert snapshot.get(second.identity).state["step"] == 1
        finally:
            first.leave()
            old_watch.close()
            if not old_task.done():
                old_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await old_task

    asyncio.run(run())


def test_retired_async_operations_cannot_replace_the_current_bell(long_lease):
    async def run():
        with tinyray.join("retired") as first:
            first.ready().flush()
            old_pool = tinyray.apool(first.pool)
            old_watch = old_pool.achanges()
        with tinyray.join("current") as current:
            current.ready(step=0).flush()
            pool = tinyray.apool(current.pool)
            async with pool.achanges(timeout=20) as watch:
                for step in (1, 2):
                    task = asyncio.create_task(anext(watch))
                    try:
                        await asyncio.sleep(0)
                        with pytest.raises(StopAsyncIteration):
                            await anext(old_watch)
                        with pytest.raises(RuntimeError, match="has left"):
                            await first.await_fenced(timeout=1)
                        with pytest.raises(RuntimeError, match="membership that has left"):
                            old_pool.achanges(timeout=1)
                        current.update(step=step).flush()
                        snapshot = await asyncio.wait_for(task, timeout=1)
                        assert snapshot.get(current.identity).state["step"] == step
                    finally:
                        if not task.done():
                            task.cancel()
                            with pytest.raises(asyncio.CancelledError):
                                await task

    asyncio.run(run())


@pytest.mark.parametrize("flavour", ["fence", "watch"])
def test_first_async_subscription_cannot_miss_fencing(registry, monkeypatch, flavour):
    with tinyray.join("first-bell", "stateful", slot=0) as me:
        me.ready().flush()
        pool = tinyray.apool(me.pool)
        replacement = Client(
            endpoint=registry.endpoint,
            pool=me.pool,
            id=0,
            incarnation=me.incarnation + 1,
            policy="stateful",
            slot=0,
        )
        original = tinyray._loop_bell
        registered = False

        def register(client):
            nonlocal registered
            if not registered:
                registered = True
                assert replacement.start(2000)
                assert me.wait_fenced(timeout=5)
            return original(client)

        monkeypatch.setattr(tinyray, "_loop_bell", register)

        async def run():
            if flavour == "fence":
                assert await asyncio.wait_for(me.await_fenced(timeout=20), timeout=1)
            else:
                async with pool.achanges(timeout=20) as watch:
                    with pytest.raises(tinyray.Fenced):
                        await asyncio.wait_for(anext(watch), timeout=1)

        try:
            asyncio.run(run())
            assert registered
        finally:
            replacement.leave()


def test_idle_heartbeats_do_not_wake_async_watchers(registry, monkeypatch):
    with tinyray.join("quiet-async-bell", coalesce_ms=0) as me:
        me.ready(step=0).flush()
        pool = tinyray.apool(me.pool)
        tinyray.pool(me.pool).snapshot()
        calls = 0
        original = tinyray._Watching._step

        def counted(watch):
            nonlocal calls
            calls += 1
            return original(watch)

        monkeypatch.setattr(tinyray._Watching, "_step", counted)

        async def run():
            nonlocal calls
            watch = pool.achanges(timeout=20)
            task = asyncio.create_task(anext(watch))
            bell = tinyray._loop_bell(me._c)
            while not bell._waiters:
                await asyncio.sleep(0)
            calls = 0
            target = me.stats()["beats_ok"] + 4

            def wait_for_beats():
                deadline = time.monotonic() + 5
                while me.stats()["beats_ok"] < target:
                    revision = me._c.debug_beat_revision()
                    left = deadline - time.monotonic()
                    assert left > 0
                    me._c.debug_wait_beat_revision(revision, int(left * 1000) + 1)

            await asyncio.to_thread(wait_for_beats)
            await asyncio.sleep(0)
            assert calls == 0
            assert not task.done()
            watch.close()
            with pytest.raises(StopAsyncIteration):
                await task

        asyncio.run(run())
