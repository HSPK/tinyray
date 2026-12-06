"""One test per wire field, so no field exists without a reason anyone can see."""

from __future__ import annotations

import subprocess
import sys
import textwrap
import time

import pytest
import tinyray

from tests.support.registry_wire import OP_BEAT, RegistryWireError, debug_pools, request
from tests.support.registry_wire import beat as registry_beat


def beat(endpoint: str, *, slot: int, **kw) -> dict:
    body = {
        "pool": "f",
        "slot": slot,
        "incarnation": 100,
        "url": None,
        "state": {},
        "ready": True,
        "leaving": False,
        "methods": [],
        "watch": [],
        "seen": {},
    }
    body.update(kw)
    return registry_beat(endpoint, body)


# ---- Beat ----------------------------------------------------------------


def test_pool_and_slot_are_the_key(registry):
    beat(registry.endpoint, pool="a", slot=1)
    beat(registry.endpoint, pool="b", slot=1)  # same id, different pool
    ack = beat(registry.endpoint, pool="a", slot=2, watch=["a", "b"])
    assert len(ack["pools"]["a"]["changed"]) == 2
    assert len(ack["pools"]["b"]["changed"]) == 1


def test_slot_is_reported_as_both_slot_and_id(registry):
    ack = beat(registry.endpoint, pool="s", slot=3, watch=["s"])
    delta = ack["pools"]["s"]
    assert not {"policy", "size"}.intersection(delta)
    member = delta["changed"][0]
    assert member["slot"] == member["id"] == 3


@pytest.mark.parametrize(
    ("operation", "fields"),
    [
        ("beat", {"id": 0, "policy": "stateful", "slot": 0}),
        (OP_BEAT, {}),
        (OP_BEAT, {"id": 0}),
        (OP_BEAT, {"slot": None}),
        (OP_BEAT, {"slot": -1}),
        (OP_BEAT, {"slot": False}),
    ],
)
def test_registration_requires_v5_and_an_explicit_unsigned_slot(registry, operation, fields):
    with pytest.raises(RegistryWireError) as caught:
        request(registry.endpoint, operation, {"pool": "invalid", "incarnation": 1, **fields})
    assert caught.value.code == (
        "unknown_operation" if operation == "beat" else "malformed_request"
    )
    assert "invalid" not in debug_pools(registry.endpoint)


def test_incarnation_orders_occupants(registry):
    assert beat(registry.endpoint, pool="i", slot=1, incarnation=5)["accepted"]
    assert beat(registry.endpoint, pool="i", slot=1, incarnation=5, leaving=True)["accepted"]
    assert beat(registry.endpoint, pool="i", slot=1, incarnation=4)["accepted"] is False
    assert beat(registry.endpoint, pool="i", slot=1, incarnation=6)["accepted"] is True


def test_url_and_state_and_ready_travel_to_peers(registry):
    beat(registry.endpoint, pool="u", slot=1, url="h:1", state={"v": 7}, ready=False)
    m = beat(registry.endpoint, pool="u", slot=2, watch=["u"])["pools"]["u"]["changed"]
    mine = [x for x in m if x["id"] == 1][0]
    assert mine["url"] == "h:1" and mine["state"] == {"v": 7}
    assert mine["ready"] is False


def test_leaving_frees_the_record_at_once(registry):
    beat(registry.endpoint, pool="l", slot=1)
    beat(registry.endpoint, pool="l", slot=1, leaving=True)
    ack = beat(registry.endpoint, pool="l", slot=2, watch=["l"])
    assert [x["id"] for x in ack["pools"]["l"]["changed"]] == [2]


def test_only_the_occupant_can_renew_and_publish(registry):
    owner = dict(pool="x", slot=0, incarnation=10)
    assert beat(registry.endpoint, **owner)["accepted"]
    assert not beat(registry.endpoint, pool="x", slot=0, incarnation=11)["accepted"]
    ack = beat(registry.endpoint, **owner, state={"renewed": True}, watch=["x"])
    assert ack["accepted"]
    (member,) = ack["pools"]["x"]["changed"]
    assert member["incarnation"] == 10 and member["state"] == {"renewed": True}


def test_obsolete_wire_option_cannot_disable_ownership(registry):
    owner = dict(pool="x", slot=0, incarnation=1)
    assert beat(registry.endpoint, **owner)["accepted"]
    # Unknown fields may be ignored or rejected, but cannot opt out of ownership.
    try:
        contender = beat(registry.endpoint, pool="x", slot=0, incarnation=2, exclusive=False)
    except RegistryWireError as exc:
        assert exc.code == "malformed_request"
    else:
        assert not contender["accepted"]
    assert beat(registry.endpoint, **owner)["accepted"]


def test_methods_are_stored_once_per_pool(registry):
    beat(registry.endpoint, pool="m", slot=1, methods=["a", "b"])
    ack = beat(registry.endpoint, pool="m", slot=2, watch=["m"])
    assert ack["pools"]["m"]["methods"] == ["a", "b"]
    # Not repeated on every member.
    assert all("methods" not in x for x in ack["pools"]["m"]["changed"])


def test_watch_decides_what_comes_back(registry):
    beat(registry.endpoint, pool="w1", slot=1)
    beat(registry.endpoint, pool="w2", slot=1)
    assert set(beat(registry.endpoint, pool="w1", slot=2, watch=["w2"])["pools"]) == {"w2"}
    assert beat(registry.endpoint, pool="w1", slot=2, watch=[])["pools"] == {}


def test_seen_turns_a_snapshot_into_a_delta(registry):
    beat(registry.endpoint, pool="d", slot=1)
    first = beat(registry.endpoint, pool="d", slot=2, watch=["d"])["pools"]["d"]
    assert first["full"] is True and len(first["changed"]) == 2

    caught_up = beat(registry.endpoint, pool="d", slot=2, watch=["d"], seen={"d": first["version"]})
    assert "d" not in caught_up["pools"], "nothing changed, so nothing should be sent"

    beat(registry.endpoint, pool="d", slot=3)
    delta = beat(registry.endpoint, pool="d", slot=2, watch=["d"], seen={"d": first["version"]})[
        "pools"
    ]["d"]
    assert delta["full"] is False
    assert [x["id"] for x in delta["changed"]] == [3]


# ---- BeatAck -------------------------------------------------------------


def test_ttl_ms_tells_the_client_how_often_to_beat(registry):
    assert beat(registry.endpoint, pool="t", slot=1)["ttl_ms"] == registry.ttl_ms


def test_accepted_distinguishes_the_holder_from_an_older_contender(registry):
    assert beat(registry.endpoint, pool="g", slot=1, incarnation=9)["accepted"] is True
    contender = beat(registry.endpoint, pool="g", slot=1, incarnation=8)
    assert contender["accepted"] is False and "refused" not in contender


def test_removed_carries_departures(registry):
    beat(registry.endpoint, pool="r", slot=1)
    first = beat(registry.endpoint, pool="r", slot=2, watch=["r"])["pools"]["r"]
    beat(registry.endpoint, pool="r", slot=1, leaving=True)
    delta = beat(registry.endpoint, pool="r", slot=2, watch=["r"], seen={"r": first["version"]})[
        "pools"
    ]["r"]
    assert delta["removed"] == [1]


def test_version_and_roster_answer_different_questions(registry):
    beat(registry.endpoint, pool="n", slot=1, state={"step": 1})
    a = beat(registry.endpoint, pool="n", slot=2, watch=["n"])["pools"]["n"]
    beat(registry.endpoint, pool="n", slot=1, state={"step": 2})  # same person, new state
    b = beat(registry.endpoint, pool="n", slot=2, watch=["n"], seen={"n": a["version"]})["pools"][
        "n"
    ]
    assert b["version"] > a["version"], "peers must learn about the new state"
    assert b["roster"] == a["roster"], "the same people are still here"

    beat(registry.endpoint, pool="n", slot=3)  # a new person
    c = beat(registry.endpoint, pool="n", slot=2, watch=["n"], seen={"n": b["version"]})["pools"][
        "n"
    ]
    assert c["roster"] != b["roster"]


def test_full_says_to_drop_what_you_had(registry):
    """Two ways to get a whole roster: never having seen the pool, or falling
    so far behind that the change log no longer reaches back to you.

    什么时候要紧，是可以量的：让一个成员在你走神期间离场，再把它的离场记录挤出
    日志。拿旧位置回来的时候，只有"整份重发"能让你知道它走了。实测把日志窗口那
    条判断拆掉：答复是 `full=False changed=[1]`，观察者**永远以为它还在**。
    """
    beat(registry.endpoint, pool="F", slot=1)
    fresh = beat(registry.endpoint, pool="F", slot=2, watch=["F"])["pools"]["F"]
    assert fresh["full"] is True

    # Still inside the log: a delta is enough.
    beat(registry.endpoint, pool="F", slot=3)
    near = beat(registry.endpoint, pool="F", slot=2, watch=["F"], seen={"F": fresh["version"]})[
        "pools"
    ]["F"]
    assert near["full"] is False

    # slot=3 走了，然后把它的离场挤出日志的另一头。
    beat(registry.endpoint, pool="F", slot=3, leaving=True)

    # Past the end of it: the registry gives up on catching us up piecemeal.
    # LOG_CAP is 4096 entries, and each state change is one entry.
    for i in range(4200):
        beat(registry.endpoint, pool="F", slot=1, state={"i": i})
    far = beat(registry.endpoint, pool="F", slot=2, watch=["F"], seen={"F": fresh["version"]})[
        "pools"
    ]["F"]
    assert far["full"] is True
    left = sorted(m["id"] for m in far["changed"])
    assert left == [1, 2], f"整份名册应该只剩 1 和 2，拿到的是 {left}"
    assert 3 not in left, "3 号的离场掉出了日志，观察者却还以为它在"


def test_expires_at_never_crosses_the_wire(registry):
    ack = beat(registry.endpoint, pool="e", slot=1, watch=["e"])
    member = ack["pools"]["e"]["changed"][0]
    assert set(member) <= {"id", "slot", "incarnation", "url", "state", "ready"}
    assert "expires_at" not in member


# ---- local objects -------------------------------------------------------

SERVER = textwrap.dedent(
    """
    import sys, tinyray
    class S:
        def echo(self, x: int) -> int: return x
    with tinyray.join("h", slot=0, serves=S()) as me:
        me.publish(dict(k="v"), ready=True)
        print("READY", flush=True)
        sys.stdin.readline()
    """
)


@pytest.fixture
def peer(registry):
    p = subprocess.Popen(
        [sys.executable, "-c", SERVER], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    assert p.stdout.readline().strip() == "READY"
    me = tinyray.join("obs", slot=0)
    me.publish(ready=True)
    tinyray.pool("h").wait(count=1, timeout=15)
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


def test_every_handle_field_is_populated(peer):
    h = tinyray.pool("h").slot(0)
    for field in ("pool", "id", "slot", "incarnation", "url", "state", "ready"):
        assert getattr(h, field) is not None, field
    assert h.state == {"k": "v"}
    assert h.identity and h.label


def test_every_snapshot_field_is_populated(peer):
    snap = tinyray.pool("h").snapshot()
    assert snap.pool == "h"
    assert isinstance(snap.revision, int) and snap.revision > 0
    assert [h.state for h in snap.members] == [{"k": "v"}]


def test_a_departure_stops_mattering_once_its_lease_would_have_run_out(registry):
    """说过再见的任期要记住一阵子，但**只是一阵子**。

    记住是为了挡住迟到的心跳：调用方那边已经超时放弃，请求却还在路上，说着
    `leaving=false`、带着刚刚告别的那个任期，一到就能把成员塞回去，白占一个租约。

    离场记录有期限，而座位的任期水位留下：租约过完，同任期可以回来，
    更早的任期仍不能回来。
    """
    assert beat(registry.endpoint, pool="G", slot=77, incarnation=500)["accepted"] is True
    assert beat(registry.endpoint, pool="G", slot=77, incarnation=500, leaving=True)["accepted"]

    # 迟到的心跳：同一个任期，刚说完再见就回来，不能复活它。
    late = beat(registry.endpoint, pool="G", slot=77, incarnation=500)
    assert late["accepted"] is False, "刚告别的任期被一个迟到的心跳原地复活了"

    # 租约过完之后，这条记录就没有意义了。
    time.sleep(registry.ttl_ms / 1000 + 1.5)
    assert not beat(registry.endpoint, pool="G", slot=77, incarnation=499)["accepted"]
    again = beat(registry.endpoint, pool="G", slot=77, incarnation=500)
    assert again["accepted"] is True, "过了一整个租约，同一个任期还是被挡着"
