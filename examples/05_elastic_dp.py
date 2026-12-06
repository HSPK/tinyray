"""Rebuilding a round instead of abandoning it.

Each rank compares the ready trainers it sees with the ones it started with.
If the list changes, this application regroups with whoever is left.

    python examples/05_elastic_dp.py
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import tinyray  # noqa: E402
from _harness import Fleet, role_main  # noqa: E402

WORLD = 4
MIN_WORLD = 3
STEPS = 40


def run_rank(argv: list[str]) -> None:
    rank, die_at = int(argv[0]), int(argv[1])
    with tinyray.join("trainer", slot=rank) as me:
        me.publish({"step": 0}, ready=True)
        trainers = tinyray.pool("trainer")
        rounds = 0
        step = 0
        while step < STEPS:
            # Wait for all launched ranks at first; after a loss we accept fewer.
            # A real collective must also agree on these identities across ranks.
            members = trainers.all(wait=True, min=MIN_WORLD if rounds else WORLD, timeout=30)
            rounds += 1
            slots = sorted(h.slot for h in members)
            if rank == slots[0]:
                print(f"[rank {rank}] round {rounds} with {slots}", flush=True)
            while step < STEPS and trainers.all() == members:
                if die_at and step >= die_at:
                    print(f"[rank {rank}] leaving mid-round at step {step}", flush=True)
                    os._exit(0)
                step += 1
                me.publish({"step": step}, ready=True)
                time.sleep(0.12)  # slow enough that the lease can expire mid-run
            if step < STEPS:
                # Not an error: somebody joined or left, so regroup.
                time.sleep(0.2)
        print(f"[rank {rank}] finished {step} steps across {rounds} rounds", flush=True)
        assert rounds >= 2 or die_at, "the round never had to be rebuilt"
        time.sleep(0.5)


def driver() -> int:
    with Fleet(ttl_ms=1500) as fleet:
        for r in range(WORLD):
            # Losing an interior rank leaves a valid, noncontiguous second round.
            fleet.spawn(__file__, "rank", r, 8 if r == 2 else 0, label=f"rank{r}")
        return fleet.wait_all(timeout=120)


if __name__ == "__main__":
    raise SystemExit(role_main({"rank": run_rank}, driver))
