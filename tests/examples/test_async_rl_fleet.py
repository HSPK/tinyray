"""Only the result of the current, unexpired dispatch may enter the training batch."""

from unittest.mock import MagicMock, Mock

import pytest

from examples import async_rl_fleet as fleet


@pytest.fixture
def clock(monkeypatch):
    clock = Mock()
    clock.monotonic.return_value = 10.0
    monkeypatch.setattr(fleet, "time", clock)
    return clock


def test_submit_checks_owner_token_and_expiry_before_reclamation(clock):
    dispatcher = fleet.Dispatcher(0, 1)
    work = dispatcher.take("worker")
    for wrong in ({"worker": "other"}, {"token": "wrong"}, {"task": "unknown"}):
        reply = dispatcher.submit(**(work | wrong), reward=9, model_version=0)
        assert not reply["accepted"]
        assert reply["collected"] == 0
    assert dispatcher.take("other") is None

    clock.monotonic.return_value += dispatcher.LEASE
    reply = dispatcher.submit(**work, reward=9, model_version=0)
    assert not reply["accepted"]
    assert reply["collected"] == 0
    assert dispatcher.take("other")["task"] == work["task"]


@pytest.mark.parametrize("old_first", [False, True], ids=["current-first", "stale-first"])
@pytest.mark.parametrize("new_owner", ["other", "same"])
def test_only_current_dispatch_counts_once(clock, old_first, new_owner):
    dispatcher = fleet.Dispatcher(2, 1)
    old = dispatcher.take("same")
    clock.monotonic.return_value += dispatcher.LEASE
    assert dispatcher.outstanding() == 1
    current = dispatcher.take(new_owner)
    assert current["task"] == old["task"]
    assert current["token"] != old["token"]

    if old_first:
        assert not dispatcher.submit(**old, reward=9, model_version=0)["accepted"]
        assert dispatcher.progress()["collected"] == 0
        assert dispatcher.outstanding() == 1
        assert dispatcher.take("another") is None
    assert dispatcher.submit(**current, reward=1, model_version=1)["accepted"]
    assert not dispatcher.submit(**old, reward=9, model_version=0)["accepted"]
    assert not dispatcher.submit(**current, reward=99, model_version=2)["accepted"]
    assert dispatcher.done == [{"task": old["task"], "reward": 1, "version": 1}]
    assert dispatcher.progress()["collected"] == 1
    assert dispatcher.outstanding() == 0
    assert dispatcher.requeued == 1


@pytest.mark.parametrize("exit_code", [0, 1], ids=["clean-exit", "python-exception"])
def test_driver_requires_the_injected_crash(monkeypatch, exit_code):
    child_fleet = MagicMock()
    child_fleet.spawn.return_value.wait.return_value = exit_code
    monkeypatch.setattr(fleet, "Fleet", MagicMock())
    fleet.Fleet.return_value.__enter__.return_value = child_fleet
    monkeypatch.setattr(fleet.sys, "argv", ["async_rl_fleet.py"])
    with pytest.raises(RuntimeError, match=f"exited {exit_code}, expected injected crash"):
        fleet.main()
    child_fleet.wait_all.assert_not_called()
