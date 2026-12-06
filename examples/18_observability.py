"""What to look at when something is wrong.

Everything here is either a native registry probe, a native RPC endpoint, or a
number the client already tracks. There is no dashboard and no event stream,
because a phone book that needed its own observability stack would be the
wrong size.

    python examples/18_observability.py
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))
import tinyray  # noqa: E402
from _harness import Fleet, role_main  # noqa: E402

from tests.support.registry_wire import debug_pools  # noqa: E402


def run_engine(argv: list[str]) -> None:
    index = int(argv[0])

    class Engine:
        def generate(self, p: str) -> str:
            return f"answer({p})"

    with tinyray.join("engine", slot=index, serves=Engine()) as me:
        me.publish({"index": index, "model_version": 7}, ready=True)
        time.sleep(7)


def run_inspector(argv: list[str]) -> None:
    registry = argv[0]
    with tinyray.join("inspector", slot=0) as me:
        me.publish(ready=True)
        engines = tinyray.pool("engine")
        engines.wait(count=2, timeout=20)

        print("--- what this process knows about itself ---", flush=True)
        print(f"  identity   {me!r}", flush=True)
        print(f"  accepted   {me.accepted}   (false after a definitive refusal)", flush=True)
        print(f"  silence_ms {me.silence_ms}   (since the registry last answered)", flush=True)
        print(f"  stats      {me.stats()}", flush=True)

        print("--- what it knows about a pool ---", flush=True)
        revision, roster, methods = engines._c.pool_info("engine")
        print(f"  revision {revision}   bumped by anything a peer should learn", flush=True)
        print(f"  roster  {roster}   changes only when the occupants change", flush=True)
        print(f"  methods {methods}", flush=True)
        for h in engines.all():
            print(
                f"  member  {h.label:<18} ready={h.ready} state={h.state} url={h.url}", flush=True
            )

        print("--- and from outside, with no client at all ---", flush=True)
        for name, info in sorted(debug_pools(registry).items()):
            print(f"  {name:<12} {info}", flush=True)

        print("--- the two numbers, and why there are two ---", flush=True)
        inspectors = tinyray.pool("inspector")
        inspectors.wait(count=1, timeout=5)
        before_v, before_r, _ = inspectors._c.pool_info("inspector")
        me.publish({"note": "progress"}, ready=True)
        inspectors.wait(count=1, note="progress", timeout=5)
        insp_v, insp_r, _ = inspectors._c.pool_info("inspector")
        assert insp_v != before_v and insp_r == before_r
        print(f"  state update: inspector revision {before_v} -> {insp_v}", flush=True)
        print(f"  but its roster stayed {insp_r}: the same people are still here", flush=True)


def driver() -> int:
    with Fleet() as fleet:
        for i in range(2):
            fleet.spawn(__file__, "engine", i, label=f"engine{i}")
        time.sleep(0.6)
        fleet.spawn(__file__, "inspector", fleet.endpoint, label="inspector")
        return fleet.wait_all(timeout=60)


if __name__ == "__main__":
    raise SystemExit(role_main({"engine": run_engine, "inspector": run_inspector}, driver))
