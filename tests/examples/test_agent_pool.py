"""Regression tests for the agent pool's queue, ownership and terminal states."""

from __future__ import annotations

import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tests.support.registry import ROOT

sys.path.insert(0, str(ROOT / "examples"))

import tinyray  # noqa: E402
from agent_pool import pool as pool_module  # noqa: E402
from agent_pool.pool import AgentPool, Catalog  # noqa: E402


def running_pool(monkeypatch, kill_raises: BaseException | None):
    pool = AgentPool(capacity=8, catalog=Catalog("c", "f", 1))
    pool.submit_attempt("a1", {})
    work = pool.pull_work("w1")

    class FakeHandle:
        def snapshot(self):
            return self

        def get(self, identity):
            assert identity == "w1"
            return self

        def kill(self, _attempt_id):
            if kill_raises is not None:
                raise kill_raises

    monkeypatch.setattr(tinyray, "pool", lambda _name: FakeHandle())
    return pool, work["token"]


@pytest.mark.parametrize(
    "kill_raises",
    [
        tinyray.OutcomeUnknown("我们没等到回音"),
        tinyray.NotDelivered("连接被拒"),
        tinyray.Fenced("换人了"),
        tinyray.NotFound("池子里没有"),
        None,
    ],
    ids=["outcome_unknown", "not_delivered", "fenced", "not_found", "kill_landed"],
)
def test_a_cancelled_attempt_cannot_be_finished_by_a_survivor(monkeypatch, kill_raises):
    pool, token = running_pool(monkeypatch, kill_raises)
    assert pool.cancel("a1", "用户喊停")["state"] == "cancelled"

    # worker 没死，也没收到 kill，把活干完了回来交差
    out = pool.submit_result("w1", "a1", token, {"status": "ok"})

    assert out["state"] == "cancelled"
    assert pool.attempts["a1"].state == "cancelled"
    assert pool.attempts["a1"].result == {"status": "cancelled", "detail": "用户喊停"}
    assert pool.outstanding() == 0


def test_a_completed_attempt_cannot_be_cancelled(monkeypatch):
    """反方向本来就是拦着的。两边都钉住，免得只修一半。"""
    pool, token = running_pool(monkeypatch, None)
    pool.submit_result("w1", "a1", token, {"status": "ok"})

    assert pool.cancel("a1", "太晚了")["state"] == "completed"
    assert pool.attempts["a1"].result == {"status": "ok"}


def test_a_live_attempt_still_completes(monkeypatch):
    """守卫不能顺手把正常路径也堵上。"""
    pool, token = running_pool(monkeypatch, None)
    assert pool.outstanding() == 1

    out = pool.submit_result("w1", "a1", token, {"status": "ok", "reward": 1.0})

    assert out["state"] == "completed"
    assert pool.attempts["a1"].result == {"status": "ok", "reward": 1.0}
    assert pool.outstanding() == 0


def test_a_stranger_cannot_report_for_someone_else(monkeypatch):
    pool, token = running_pool(monkeypatch, None)
    with pytest.raises(ValueError, match="belongs to w1"):
        pool.submit_result("w2", "a1", token, {"status": "ok"})
    assert pool.attempts["a1"].state == "running"


def test_cancel_pending_frees_capacity_without_dispatching():
    pool = AgentPool(1, Catalog("c", "f", 2))
    pool.submit_attempt("cancelled", {})
    assert pool.cancel("cancelled", "stop")["state"] == "cancelled"
    pool.submit_attempt("next", {"x": 1})
    work = pool.pull_work("w")
    assert (work["attempt_id"], work["payload"]) == ("next", {"x": 1})
    assert pool.pull_work("w") is None
    assert pool.attempts["cancelled"].result == {"status": "cancelled", "detail": "stop"}


@pytest.mark.parametrize("second_payload", [{"x": 1}, {"x": 2}], ids=["same", "different"])
def test_duplicate_ids_cannot_overwrite_or_redispatch(second_payload):
    pool = AgentPool(2, Catalog("c", "f", 1))
    pool.submit_attempt("a", {"x": 1})
    with pytest.raises(ValueError, match="duplicate attempt_id"):
        pool.submit_attempt("a", second_payload)
    work = pool.pull_work("first")
    assert (work["attempt_id"], work["payload"]) == ("a", {"x": 1})

    with pytest.raises(ValueError, match="duplicate attempt_id"):
        pool.submit_attempt("a", second_payload)
    assert pool.pull_work("second") is None
    assert pool.submit_result("first", "a", work["token"], {"x": 3})["outstanding"] == 0
    with pytest.raises(ValueError, match="duplicate attempt_id"):
        pool.submit_attempt("a", second_payload)
    assert pool.attempts["a"].result == {"x": 3}


@pytest.mark.parametrize("discovered", [False, True], ids=["never-seen", "seen-after-pull"])
def test_reclaim_waits_for_grace_after_last_evidence(monkeypatch, discovered):
    clock = Mock()
    monkeypatch.setattr(pool_module, "time", clock)
    pool = AgentPool(1, Catalog("c", "f", 1))
    pool.submit_attempt("a", {})
    clock.monotonic.return_value = 10.0
    pool.pull_work("lost")
    clock.monotonic.return_value = 11.0
    assert pool.reclaim({"lost"} if discovered else set(), grace=2) == 0
    deadline = 13.0 if discovered else 12.0
    clock.monotonic.return_value = deadline - 0.1
    assert pool.reclaim(set(), grace=2) == 0
    clock.monotonic.return_value = deadline
    assert pool.reclaim(set(), grace=2) == 1
    assert pool.reclaim(set(), grace=2) == 0
    new = pool.pull_work("new")
    assert new["attempt_id"] == "a"
    assert pool.pull_work("another") is None
    with pytest.raises(ValueError, match="belongs to new"):
        pool.submit_result("lost", "a", new["token"], {})
    assert pool.submit_result("new", "a", new["token"], {})["outstanding"] == 0


@pytest.mark.parametrize("terminal", ["completed", "cancelled"])
def test_reissue_to_same_worker_name_rejects_the_previous_dispatch(monkeypatch, terminal):
    pool, old = running_pool(monkeypatch, None)
    assert pool.reclaim(set(), grace=0) == 1
    with pytest.raises(ValueError):
        pool.submit_result("w1", "a1", old, {"dispatch": "old"})
    new = pool.pull_work("w1")["token"]
    assert new != old
    with pytest.raises(ValueError, match="stale dispatch"):
        pool.submit_result("w1", "a1", old, {"dispatch": "old"})
    assert pool.outstanding() == 1
    assert pool.attempts["a1"].result is None

    if terminal == "cancelled":
        pool.cancel("a1", "stop")
        expected = {"status": "cancelled", "detail": "stop"}
    else:
        expected = {"dispatch": "new"}
        pool.submit_result("w1", "a1", new, expected)
    with pytest.raises(ValueError, match="stale dispatch"):
        pool.submit_result("w1", "a1", old, {"dispatch": "old"})
    assert pool.submit_result("w1", "a1", new, {"retry": True}) == {
        "state": terminal,
        "outstanding": 0,
    }
    assert pool.attempts["a1"].result == expected


def test_result_can_arrive_while_cancel_waits_on_worker(monkeypatch):
    pool, token = running_pool(monkeypatch, None)
    with ThreadPoolExecutor(max_workers=1) as handler:

        def kill(attempt_id):
            reply = handler.submit(pool.submit_result, "w1", attempt_id, token, {"status": "ok"})
            assert reply.result(timeout=2)["state"] == "cancelled"

        agents = Mock()
        owner = agents.snapshot.return_value.get.return_value
        owner.kill.side_effect = kill
        monkeypatch.setattr(tinyray, "pool", lambda _: agents)
        assert pool.cancel("a1", "stop")["state"] == "cancelled"
        owner.kill.assert_called_once_with("a1")


def test_same_named_replacement_reclaims_even_without_an_empty_discovery_window(monkeypatch):
    clock = Mock()
    clock.monotonic.return_value = 0.0
    monkeypatch.setattr(pool_module, "time", clock)
    owners = [
        SimpleNamespace(identity=identity, state={"worker": "w1"})
        for identity in ("old-tenure", "replacement-tenure")
    ]
    service = None

    def join(*args, serves, **kwargs):
        nonlocal service
        service = serves
        assert service.pull_work(owners[0].identity)
        return nullcontext(Mock())

    times = iter((0, 5, 6, 7, 8))

    def snapshot():
        now = next(times)
        clock.monotonic.return_value = now
        observed = owners[int(now > 5)]
        if work := service.pull_work(observed.identity):
            assert now == 8, "work was reissued before its owner's grace expired"
            service.submit_result(observed.identity, work["attempt_id"], work["token"], {"ok": 1})
        return [observed]

    monkeypatch.setattr(tinyray, "join", join)
    monkeypatch.setattr(tinyray, "pool", lambda _: SimpleNamespace(snapshot=snapshot, all=snapshot))
    result = pool_module.serve(1, Catalog("c", "f", 1), 1)
    assert result.outstanding() == 0
    assert result.attempts["a-0"].worker == "replacement-tenure"
