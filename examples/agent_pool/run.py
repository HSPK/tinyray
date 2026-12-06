"""Run the ported agent tier: one pool, N workers, one killed mid-flight."""

from __future__ import annotations

import sys
import time
from pathlib import Path

import tinyray

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "examples"))
from _harness import Fleet  # noqa: E402

CAPABILITY, FINGERPRINT, TASKS = "tmax", "sha256:abc", 40


def main() -> int:
    from agent_pool import pool, worker

    if len(sys.argv) > 1:
        if sys.argv[1] == "pool":
            svc = pool.serve(64, pool.Catalog(CAPABILITY, FINGERPRINT, TASKS), TASKS)
            done = sum(1 for a in svc.attempts.values() if a.state == "completed")
            print(f"[pool] completed {done}/{TASKS}", flush=True)
            if done != TASKS:
                return 1
        else:
            n = worker.run(
                int(sys.argv[2]), 2, CAPABILITY, FINGERPRINT, TASKS, crash=sys.argv[1] == "crash"
            )
            print(f"[w{sys.argv[2]}] finished {n} attempts", flush=True)
        return 0

    with Fleet() as fleet:
        fleet.spawn(__file__, "pool")
        t0 = time.monotonic()
        victim = fleet.spawn(__file__, "crash", 1, label="w1")
        if (code := victim.wait(timeout=45)) != worker.CRASH_EXIT:
            raise RuntimeError(f"w1 exited {code}, expected injected crash {worker.CRASH_EXIT}")
        # Process exit is not a registry goodbye. Reuse w1's slot only once
        # its lease is gone; the new worker will have a different identity.
        with tinyray.join("supervisor", slot=0, registry_url=fleet.endpoint):
            agents = tinyray.pool("agent")
            agents.until(lambda s: s.slot(1) is None, timeout=15, describe="slot 1 to be free")
        for slot in (1, 2, 3):
            fleet.spawn(__file__, "worker", slot, label=f"live-w{slot}")
        rc = fleet.wait_all(timeout=90, expect_nonzero=("w1",))
        print(f"[run] done in {time.monotonic() - t0:.1f}s")
        return rc


if __name__ == "__main__":
    raise SystemExit(main())
