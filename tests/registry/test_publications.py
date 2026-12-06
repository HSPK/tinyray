"""Publication ordering across cancellation and metadata changes."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import tinyray

from tests.support.ordering_proxy import OrderingProxy
from tests.support.registry import RegistryProc
from tests.support.registry_wire import beat


def _member(registry: RegistryProc, pool: str) -> dict:
    ack = beat(
        registry.endpoint,
        {
            "pool": "__native_review_observer",
            "slot": 999,
            "incarnation": 1,
            "watch": [pool],
        },
        timeout=2,
    )
    return ack["pools"][pool]["changed"][0]


def test_canceled_startup_cannot_undo_a_flushed_publication(registry):
    for attempt in range(12):
        proxy = OrderingProxy(registry.endpoint, hold_startup=True)
        me = None
        try:
            me = tinyray.join(f"ordered_{attempt}", slot=0, registry_url=proxy.endpoint, timeout=2)
            if not proxy.canceled.wait(0.15):
                # The loop won the delayed connection this time, rather than
                # the one-shot that join cancels when the loop registers.
                continue
            assert proxy.startup is not None
            assert proxy.startup["state"] == {} and not proxy.startup["ready"]
            me.publish({"value": "new"}, ready=True).flush(timeout=2)
            versions = me._c.publish_versions()
            assert versions == (1, 1)
            before = _member(registry, me.pool)
            assert before["state"] == {"value": "new"} and before["ready"]

            proxy.release.set()
            assert proxy.forwarded.wait(1), "the old body never reached the registry"
            deadline = time.monotonic() + 0.2
            samples = 0
            while time.monotonic() < deadline:
                observed = _member(registry, me.pool)
                assert observed["state"] == {"value": "new"} and observed["ready"], (
                    f"canceled startup rolled back a flushed publication: {observed}"
                )
                samples += 1
                time.sleep(0.002)
            assert samples > 1
            assert proxy.reset_forwarded.wait(1)
            assert me._c.publish_versions() == versions
            assert proxy.startup["publication"] == 0
            return
        finally:
            proxy.release.set()
            if me is not None:
                me.leave()
            proxy.close()
    pytest.fail("could not exercise a canceled one-shot startup request")


def test_url_changes_advance_the_publication_sequence(registry):
    with tinyray.join("url_sequence", slot=0) as me:
        before = me._c.publish_versions()[0]
        me._c.set_url("127.0.0.1:12345")
        me.flush(timeout=2)
        assert me._c.publish_versions() == (before + 1, before + 1)
        assert _member(registry, me.pool)["url"] == "127.0.0.1:12345"
        me._c.set_url("127.0.0.1:12345")
        assert me._c.publish_versions() == (before + 1, before + 1)


def test_leaving_interrupts_an_unconfirmed_flush(registry, monkeypatch):
    proxy = OrderingProxy(registry.endpoint)
    with tinyray.join("closing_publication", slot=0, registry_url=proxy.endpoint) as me:
        proxy.close()
        me.publish({"unconfirmed": True})
        waiting = threading.Event()
        native = type(me._c).wait_publication

        def wait(client, version, timeout):
            waiting.set()
            return native(client, version, timeout)

        monkeypatch.setattr(type(me._c), "wait_publication", wait)
        with ThreadPoolExecutor(max_workers=1) as threads:
            flush = threads.submit(me.flush, 4)
            assert waiting.wait(1)
            me.leave()
            with pytest.raises(RuntimeError, match="has left"):
                flush.result(timeout=1)
