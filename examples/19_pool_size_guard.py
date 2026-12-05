"""What a big pool costs, and who pays.

Memory is not about how many members exist. It is about members multiplied by
the number of processes that look them up, because each new subscriber gets the
whole roster copied once. A thousand processes watching eight members is free;
four processes watching a hundred thousand is a gigabyte and a half.

    python examples/19_pool_size_guard.py
"""

from __future__ import annotations

import json
import select
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(HERE))
from _harness import Fleet, role_main  # noqa: E402

from tests.support.registry_wire import debug_pools  # noqa: E402

LOADGEN = ROOT / "target" / "release" / "loadgen"


def rss_mb(pid: int) -> float:
    with open(f"/proc/{pid}/status") as fh:
        for line in fh:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024
    raise RuntimeError(f"VmRSS unavailable for registry {pid}")


def check_load(report: dict, members: int, watchers: int, total: int) -> None:
    if (
        report["members_registered"] != members
        or report["watchers_ready"] != watchers
        or (watchers and report["watcher_saw"] != total)
        or any(report[k] for k in ("beats_failed", "beats_refused", "beats_unfinished"))
    ):
        raise RuntimeError(f"incomplete load ({members} members, {watchers} watchers): {report}")


def measure(members: int, watchers: int, seconds: int = 30) -> tuple[float, int]:
    if members < 1 or not 0 <= watchers <= members or seconds < 1:
        raise ValueError("need a positive duration and 0 <= watchers <= members, members >= 1")
    # Hold the sample until every generator is ready, well within the lease.
    with ExitStack() as pipes, Fleet(ttl_ms=(seconds + 15) * 2000) as fleet:
        assert fleet.registry is not None
        base = rss_mb(fleet.registry.pid)
        procs = min(4, members)
        loads = []
        offset = 0
        deadline = time.monotonic() + seconds + 10
        for i in range(procs):
            per = members // procs + (i < members % procs)
            subs = watchers // procs + (i < watchers % procs)
            load = subprocess.Popen(
                [
                    str(LOADGEN),
                    "--endpoint",
                    fleet.endpoint,
                    "--members",
                    str(per),
                    "--seconds",
                    str(seconds),
                    "--interval-ms",
                    "250",
                    "--watchers",
                    str(subs),
                    "--sample-roster",
                    str(members),
                    "--offset",
                    str(offset),
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )
            fleet.procs.append((f"loadgen {i}", load))
            assert load.stdout is not None and load.stdin is not None
            pipes.enter_context(load.stdout)
            pipes.enter_context(load.stdin)
            loads.append((load, per, subs))
            offset += per
        for load, per, subs in loads:
            assert load.stdout is not None
            if not select.select([load.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
                raise TimeoutError("load generator did not confirm the sample")
            check_load(json.loads(load.stdout.readline()), per, subs, members)

        def census() -> int:
            return debug_pools(fleet.endpoint).get("load", {}).get("members", 0)

        seen = census()
        if seen != members:
            raise RuntimeError(f"only {seen}/{members} members present before RSS sample")
        used = rss_mb(fleet.registry.pid) - base
        if census() != seen or any(load.poll() is not None for load, _, _ in loads):
            raise RuntimeError("load changed during RSS sample")
        for load, _, _ in loads:
            assert load.stdin is not None
            load.stdin.close()
        if fleet.wait_all(timeout=60):
            raise RuntimeError("load generator failed")
        return used, seen


def driver() -> int:
    if not LOADGEN.exists():
        print(f"build the load generator first: cargo build --release ({LOADGEN} missing)")
        return 1

    print(f"{'members':>9} {'watchers':>9} {'product':>10} {'registry MB':>12} {'B/member':>10}")
    rows = [(2000, 0), (2000, 4), (20000, 0), (20000, 4)]
    results = []
    for members, watchers in rows:
        mb, seen = measure(members, watchers)
        per = mb * 1024 * 1024 / seen
        results.append((members, watchers, mb, per))
        print(
            f"{seen:>9} {watchers:>9} {seen * watchers:>10} {mb:>12.0f} {per:>10.0f}",
            flush=True,
        )

    unwatched = [r for r in results if r[1] == 0]
    watched = [r for r in results if r[1] > 0]
    print(flush=True)
    print(
        f"storage alone is about {sum(r[3] for r in unwatched) / len(unwatched):.0f} "
        f"bytes a member",
        flush=True,
    )
    print(
        f"with four subscribers it is about {sum(r[3] for r in watched) / len(watched):.0f}",
        flush=True,
    )
    print("the difference is the full roster each new subscriber is sent once", flush=True)
    print(flush=True)
    print("rule of thumb: members x subscribers past ~100,000 deserves a look,", flush=True)
    print("and the fix is usually to reverse who subscribes rather than add memory.", flush=True)
    assert watched[-1][3] > unwatched[-1][3], "subscribers should cost something"
    return 0


if __name__ == "__main__":
    raise SystemExit(role_main({}, driver))
