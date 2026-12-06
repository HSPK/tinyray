"""A small async-RL fleet, shaped like a real one.

Four roles in four pools, spread over two simulated nodes:

    node 0                          node 1
    trainer ranks 0,1               trainer ranks 2,3
    dispatcher 0                    dispatcher 1
    engine 0                        engine 1
    agent workers 0,1,2             agent workers 3,4,5

The agents pull work rather than having it pushed at them: whoever is free
takes the next attempt, which caps the queue at one and keeps a task from
ageing against a model version while it waits.

Run it:  python examples/async_rl_fleet.py
"""

from __future__ import annotations

import os
import random
import sys
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from uuid import uuid4

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "examples"))
from _harness import Fleet  # noqa: E402

CRASH_WORKER = "n1-w0"
CRASH_EXIT = 73  # Distinguish the demo crash from a Python exception (exit 1).


# --------------------------------------------------------------------------
# The dispatcher: one per data-parallel group, addressed by seat, never by
# "any of them". Sending DP 3's work to DP 5 silently corrupts a batch.
# --------------------------------------------------------------------------
@dataclass(frozen=True)
class Lease:
    worker: str
    token: str
    deadline: float


class Dispatcher:
    """Work is leased, not given away.

    An agent that dies holding an attempt would otherwise strand it forever.
    Only the application knows what a lost lease means for the work it held.
    """

    LEASE = 3.0

    def __init__(self, dp_rank: int, total_tasks: int) -> None:
        self.queue = [f"dp{dp_rank}-task-{i}" for i in range(total_tasks)]
        self.leased: dict[str, Lease] = {}
        self.done: list[dict] = []
        self.reclaimed_from: Counter[str] = Counter()
        self._lock = Lock()

    @property
    def requeued(self) -> int:
        return self.reclaimed_from.total()

    def take(self, worker: str) -> dict | None:
        """An idle agent asks for work. Nothing is handed out in advance."""
        with self._lock:
            now = time.monotonic()
            self._reclaim(now)
            if not self.queue:
                return None
            task = self.queue.pop(0)
            lease = Lease(worker, uuid4().hex, now + self.LEASE)
            self.leased[task] = lease
            return {"task": task, "worker": worker, "token": lease.token}

    def submit(self, task: str, worker: str, token: str, reward: float, model_version: int) -> dict:
        with self._lock:
            lease = self.leased.get(task)
            accepted = (
                lease is not None
                and lease.worker == worker
                and lease.token == token
                and time.monotonic() < lease.deadline
            )
            if accepted:
                del self.leased[task]
                self.done.append({"task": task, "reward": reward, "version": model_version})
            return {"accepted": accepted, **self._progress()}

    def progress(self) -> dict:
        with self._lock:
            return self._progress()

    def _progress(self) -> dict:
        return {"remaining": len(self.queue), "collected": len(self.done)}

    def _reclaim(self, now: float) -> None:
        for task, lease in list(self.leased.items()):
            if lease.deadline <= now:
                del self.leased[task]
                self.queue.append(task)
                self.reclaimed_from[lease.worker] += 1

    def outstanding(self) -> int:
        with self._lock:
            self._reclaim(time.monotonic())
            return len(self.queue) + len(self.leased)


def run_dispatcher(dp_rank: int, total_tasks: int, expect_reclaim_from: str | None = None) -> None:
    import tinyray

    svc = Dispatcher(dp_rank, total_tasks)
    expected_tasks = set(svc.queue)
    with tinyray.join("dispatcher", slot=dp_rank, serves=svc) as me:
        me.publish({"dp_rank": dp_rank}, ready=True)
        while svc.outstanding():
            time.sleep(0.05)
        if len(svc.done) != total_tasks or {d["task"] for d in svc.done} != expected_tasks:
            raise RuntimeError(f"dispatcher/{dp_rank}: missing or duplicate completions")
        if expect_reclaim_from and not svc.reclaimed_from[expect_reclaim_from]:
            raise RuntimeError(
                f"dispatcher/{dp_rank}: no lease reclaimed from {expect_reclaim_from}"
            )
        me.publish({"finished": True}, ready=True)
        rewards = [d["reward"] for d in svc.done]
        print(
            f"[dispatcher/{dp_rank}] collected {len(svc.done)}/{total_tasks} "
            f"requeued={svc.requeued} mean_reward={sum(rewards) / len(rewards):.3f}",
            flush=True,
        )
        time.sleep(0.5)


# --------------------------------------------------------------------------
# The engine: interchangeable, but only once it holds the right weights.
# Readiness here is a claim about state, not just a pulse.
# --------------------------------------------------------------------------
def run_engine(index: int, versions: int) -> None:
    import tinyray

    class Engine:
        version = 0

        def generate(self, prompt: str) -> dict:
            return {"text": f"answer({prompt})", "version": self.version, "engine": index}

    svc = Engine()
    with tinyray.join("engine", slot=index, serves=svc) as me:
        dispatchers = tinyray.pool("dispatcher")
        dispatchers.wait(count=1, timeout=30)
        for v in range(versions):
            # While loading weights the engine is present but not eligible:
            # pick() must not route to it.
            me.publish(ready=False)
            time.sleep(0.15)
            svc.version = v
            me.publish({"model_version": v}, ready=True)
            time.sleep(1.2)
        # The last weights must remain routable until even a reclaimed lease finishes.
        while any(not h.state.get("finished") for h in dispatchers.all()):
            time.sleep(0.1)


# --------------------------------------------------------------------------
# Any free agent can pull work. Losing one costs only its current attempt.
# --------------------------------------------------------------------------
def run_agent(worker_id: str, slot: int, dp_groups: int, crash_on: int = 0) -> None:
    import tinyray

    with tinyray.join("agent", slot=slot) as me:
        me.publish({"worker": worker_id}, ready=True)
        dispatchers = tinyray.pool("dispatcher")
        engines = tinyray.pool("engine")
        engines.wait(count=1, timeout=30)

        # An empty pool means two opposite things -- "not started yet" and
        # "finished and went home" -- and the phone book cannot tell them
        # apart, because job lifecycle is not its business. So remember
        # whether we ever saw them: that one bit is what distinguishes the
        # two, and it has to live here.
        met_dispatchers = False
        startup_deadline = time.monotonic() + 30

        handled = 0
        while True:
            alive = dispatchers.all()
            if alive:
                met_dispatchers = True
            elif met_dispatchers:
                break  # they finished and left
            elif time.monotonic() > startup_deadline:
                info = tinyray.pool("dispatcher")._c.pool_info("dispatcher")
                print(
                    f"[agent {worker_id}] DEBUG no dispatcher: pool_info={info} "
                    f"stats={me.stats()} raw={tinyray.pool('dispatcher')._members({}, False)}",
                    flush=True,
                )
                break
            else:
                time.sleep(0.05)
                continue

            work = None
            for dp in random.sample(range(dp_groups), dp_groups):
                try:
                    work = dispatchers.slot(dp).take(worker_id)
                except (tinyray.NotFound, tinyray.Unreachable, tinyray.Fenced):
                    continue
                if work:
                    break
            if work is None:
                if all(h.state.get("finished") for h in alive):
                    break
                time.sleep(0.05)
                continue

            if crash_on and handled + 1 == crash_on:
                print(f"[agent {worker_id}] dying while holding {work['task']}", flush=True)
                os._exit(CRASH_EXIT)  # No submit or farewell; only lease expiry releases this task.

            try:
                engine = engines.pick()
                out = engine.generate(work["task"])
                time.sleep(0.05)  # pretend the rollout took a moment
            except (tinyray.NotFound, tinyray.Unreachable, tinyray.Fenced):
                # A stale address is normal. Look it up again next round; the
                # attempt is simply retried.
                time.sleep(0.05)
                continue

            try:
                reply = dispatchers.slot(dp).submit(
                    task=work["task"],
                    worker=worker_id,
                    token=work["token"],
                    reward=random.random(),
                    model_version=out["version"],
                )
            except (tinyray.NotFound, tinyray.Unreachable, tinyray.Fenced):
                # The dispatcher may already be gone by the time a late agent reports.
                continue
            if not reply["accepted"]:
                continue
            handled += 1
        print(f"[agent {worker_id}] finished {handled} attempts", flush=True)


# --------------------------------------------------------------------------
# The trainer: a seat is a rank, and every rank must agree on the same list
# before a collective can be built.
# --------------------------------------------------------------------------
def run_trainer(rank: int, world: int) -> None:
    import tinyray

    with tinyray.join("trainer", slot=rank) as me:
        me.publish({"step": 0}, ready=True)
        peers = tinyray.pool("trainer").wait(count=world, timeout=30)
        assert len(peers) == world
        if rank == 0:
            seats = sorted(h.slot for h in peers)
            print(f"[trainer/0] all {world} ranks present: {seats}", flush=True)
        for step in range(1, 4):
            tinyray.pool("trainer").all(step=step)
            time.sleep(0.4)
            me.publish({"step": step}, ready=True)
        time.sleep(1.0)

    print(f"[trainer/{rank}] finished", flush=True)


ROLES = {
    "dispatcher": lambda a: run_dispatcher(int(a[0]), int(a[1]), *a[2:]),
    "engine": lambda a: run_engine(int(a[0]), int(a[1])),
    "agent": lambda a: run_agent(a[0], int(a[1]), int(a[2]), int(a[3])),
    "trainer": lambda a: run_trainer(int(a[0]), int(a[1])),
}


def main() -> int:
    if len(sys.argv) > 1 and sys.argv[1] in ROLES:
        ROLES[sys.argv[1]](sys.argv[2:])
        return 0

    dp_groups, world, engines, agents_per_node = 2, 4, 2, 3
    with Fleet(ttl_ms=3000) as fleet:
        print(f"registry on {fleet.endpoint}; starting fleet\n", flush=True)
        t0 = time.monotonic()
        for dp in range(dp_groups):
            fleet.spawn(__file__, "dispatcher", dp, 40, CRASH_WORKER if dp == 0 else "")
        for rank in range(world):
            fleet.spawn(__file__, "trainer", rank, world)
        for e in range(engines):
            fleet.spawn(__file__, "engine", e, 3)

        # Give this agent DP 0's first lease before starting its competitors.
        seats = {
            f"n{node}-w{i}": node * agents_per_node + i
            for node in range(2)
            for i in range(agents_per_node)
        }
        victim = fleet.spawn(
            __file__, "agent", CRASH_WORKER, seats[CRASH_WORKER], 1, 1, label=CRASH_WORKER
        )
        code = victim.wait(timeout=45)
        if code != CRASH_EXIT:
            raise RuntimeError(
                f"{CRASH_WORKER} exited {code}, expected injected crash {CRASH_EXIT}"
            )
        for worker, slot in seats.items():
            if worker != CRASH_WORKER:
                fleet.spawn(__file__, "agent", worker, slot, dp_groups, 0)
        rc = fleet.wait_all(timeout=120, expect_nonzero=(CRASH_WORKER,))
        print(f"\nfleet finished in {time.monotonic() - t0:.1f}s")
        return rc


if __name__ == "__main__":
    raise SystemExit(main())
