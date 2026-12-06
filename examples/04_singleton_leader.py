"""Leader election.

The first candidate to take seat 0 wins. While it renews, the standby gets
SeatTaken. Here the leader crashes without saying goodbye, so the standby
must wait for TTL expiry. A new registry lease does not prove that a
partitioned leader has stopped doing work outside tinyray.

    python examples/04_singleton_leader.py
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import tinyray  # noqa: E402
from _harness import Fleet, role_main  # noqa: E402


def run_candidate(argv: list[str]) -> None:
    name, die_after = argv[0], float(argv[1])

    class Controller:
        def whoami(self) -> str:
            return name

    started = time.monotonic()
    while True:
        try:
            me = tinyray.join("controller", slot=0, serves=Controller())
        except tinyray.SeatTaken:
            time.sleep(0.1)
            if time.monotonic() - started > 20:
                raise
            continue
        me.publish({"leader": name}, ready=True)
        # A disconnected holder learns it was replaced only after reconnecting.
        if me.accepted:
            print(f"[{name}] elected after {time.monotonic() - started:.1f}s", flush=True)
        # A leader that is never challenged holds the seat forever, so the
        # example needs its own end. A real controller would run until stopped.
        term = time.monotonic() + 12
        while me.accepted and time.monotonic() < term:
            if die_after and time.monotonic() - started > die_after:
                print(f"[{name}] dying while leader", flush=True)
                os._exit(0)  # no farewell: only the lease can notice
            time.sleep(0.05)
        if die_after:
            raise RuntimeError(f"{name} lost its seat before its planned crash")
        print(f"[{name}] {'lost the seat' if not me.accepted else 'stepping down'}", flush=True)
        me.leave()
        return


def run_watcher(_: list[str]) -> None:
    with tinyray.join("watcher", slot=0) as me:
        me.publish(ready=True)
        pool = tinyray.pool("controller")
        seen: list[str] = []
        deadline = time.monotonic() + 9
        while time.monotonic() < deadline:
            for h in pool.all():
                who = h.state.get("leader")
                if who and (not seen or seen[-1] != who):
                    seen.append(who)
                    print(f"[watcher] leader is now {who} ({h.label})", flush=True)
            time.sleep(0.05)
        print(f"[watcher] leadership sequence: {seen}", flush=True)
        assert len(seen) >= 2, "the standby never took over"
        assert len(set(seen)) == len(seen), "a leader came back after being replaced"


def driver() -> int:
    with Fleet(ttl_ms=1500) as fleet:
        fleet.spawn(__file__, "watcher", label="watcher")
        time.sleep(0.3)
        fleet.spawn(__file__, "candidate", "alice", 2.0, label="alice")
        time.sleep(0.6)
        fleet.spawn(__file__, "candidate", "bob", 0, label="bob")
        return fleet.wait_all(timeout=90)


if __name__ == "__main__":
    raise SystemExit(role_main({"candidate": run_candidate, "watcher": run_watcher}, driver))
