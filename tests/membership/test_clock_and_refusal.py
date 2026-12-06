"""Releasing a lease does not erase its tenure watermark."""

import time

import pytest
import tinyray

from tests.support.registry_wire import beat, release_tenure


def test_a_clock_that_goes_backwards_cannot_take_a_seat_back(registry):
    now = int(time.time() * 1000)

    def arrive(ms):
        return beat(registry.endpoint, dict(pool="p", slot=0, incarnation=(ms << 20) | 1))[
            "accepted"
        ]

    assert arrive(now)
    release_tenure(registry.endpoint, "p", 0, (now << 20) | 1)
    for back in (1000, 3600_000, 365 * 86400_000):
        assert not arrive(now - back)
    assert arrive(now + 1000)


def test_a_refused_seat_is_raised_not_returned(registry):
    # There is no live holder: it is the stale clock that prevents this join.
    future = (int(time.time() * 1000) + 3600_000) << 20
    assert beat(registry.endpoint, dict(pool="p", slot=0, incarnation=future))["accepted"]
    release_tenure(registry.endpoint, "p", 0, future)
    with pytest.raises(tinyray.SeatTaken, match="seat 0 of 'p' is already held or tenure .* stale"):
        tinyray.join("p", slot=0)
