"""Why every identity carries a tenure number.

A machine stalls long enough to lose its lease. A replacement starts, then
the old process wakes up with the same address. TTL expiry did not kill it:
it must hear back from the registry before it knows to refuse stale calls.

    python examples/06_fencing.py
"""

from __future__ import annotations

import signal
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import tinyray  # noqa: E402
from _harness import Fleet, role_main  # noqa: E402


def run_worker(argv: list[str]) -> None:
    generation = argv[0]
    shutdown = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: shutdown.set())

    class Worker:
        def whoami(self) -> str:
            return generation

    with tinyray.join("worker", slot=0, serves=Worker()) as me:
        me.publish({"generation": generation}, ready=True)
        print(f"[{generation}] holding seat 0 as {me!r}", flush=True)
        if generation == "gen-1":
            if not me.wait_fenced(timeout=30):
                raise TimeoutError("the resumed worker never learned it lost its lease")
            print("[gen-1] still listening, but no longer the holder", flush=True)
        if not shutdown.wait(timeout=30):
            raise TimeoutError("driver did not finish")


def driver() -> int:
    with Fleet(ttl_ms=1200) as fleet, tinyray.join("client", slot=0, registry_url=fleet.endpoint):
        old = fleet.spawn(__file__, "worker", "gen-1", label="gen1")
        pool = tinyray.pool("worker")
        first = pool.wait(count=1, timeout=20)[0]
        if first.whoami() != "gen-1":
            raise AssertionError("the first handle did not reach the original worker")
        print(f"[client] pausing {first.identity}, including its heartbeat", flush=True)
        old.send_signal(signal.SIGSTOP)
        pool.until(lambda s: s.get(first.identity) is None, timeout=15, describe="old lease expiry")

        new = fleet.spawn(__file__, "worker", "gen-2", label="gen2")
        second = pool.wait(count=1, timeout=20, generation="gen-2")[0]
        if second.incarnation <= first.incarnation or second.whoami() != "gen-2":
            raise AssertionError("the successor did not serve under a newer tenure")
        print(f"[client] seat 0 is now {second.identity}; resuming its old holder", flush=True)
        old.send_signal(signal.SIGCONT)

        # The old listener can still answer until its heartbeat is refused.
        # Probe with a read-only call: a timeout or a dead port is not fencing.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                if first.whoami() != "gen-1":
                    raise AssertionError("the old handle reached the wrong generation")
            except tinyray.Fenced as exc:
                print(f"[client] stale handle refused: {exc}", flush=True)
                break
            time.sleep(0.05)
        else:
            raise AssertionError("the resumed worker kept serving its stale tenure")
        resolved = pool.slot(0).whoami()
        if resolved != "gen-2":
            raise AssertionError(f"re-lookup reached {resolved!r}")
        print(f"[client] after re-lookup: {resolved}", flush=True)
        old.terminate()
        new.terminate()
        return fleet.wait_all(timeout=10)


if __name__ == "__main__":
    raise SystemExit(role_main({"worker": run_worker}, driver))
