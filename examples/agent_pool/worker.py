"""The worker side. Its whole liveness story is `join` plus `ready`."""

from __future__ import annotations

import os
import time

import tinyray

CRASH_EXIT = 73


class Worker:
    """Exposed so the pool can reach in and stop an attempt promptly."""

    def __init__(self, worker_id: str) -> None:
        self.worker_id = worker_id
        self.active: dict[str, bool] = {}

    def kill(self, attempt_id: str) -> dict:
        self.active.pop(attempt_id, None)
        return {"killed": attempt_id}


def run(
    slot: int,
    slots: int,
    capability: str,
    fingerprint: str,
    num_tasks: int,
    *,
    crash: bool = False,
) -> int:
    worker_id = f"w{slot}"
    me_svc = Worker(worker_id)
    done = 0
    with tinyray.join("agent", slot=slot, serves=me_svc) as me:
        me.publish({"worker": worker_id, "slots": slots}, ready=True)
        pool = tinyray.pool("agent_pool")
        pool.wait(count=1, timeout=30)
        pool.slot(0).announce(capability=capability, fingerprint=fingerprint, num_tasks=num_tasks)

        while True:
            handles = pool.all()
            if not handles or handles[0].state.get("finished"):
                break
            work = pool.slot(0).pull_work(worker=me.identity)
            if work is None:
                time.sleep(0.05)
                continue
            attempt_id = work["attempt_id"]
            me_svc.active[attempt_id] = True
            if crash:
                print(f"[{worker_id}] dying while holding {attempt_id}", flush=True)
                os._exit(CRASH_EXIT)
            time.sleep(0.02)  # the attempt itself
            if not me_svc.active.pop(attempt_id, False):
                continue  # cancelled while we ran
            reply = pool.slot(0).submit_result(
                worker=me.identity,
                attempt_id=attempt_id,
                token=work["token"],
                result={"status": "ok", "reward": 1.0},
            )
            if reply["state"] == "completed":
                done += 1
    return done
