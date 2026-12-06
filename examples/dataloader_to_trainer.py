"""Data workers feeding a data-parallel trainer.

The point of this one is the split between the two planes. Batches are tens of
megabytes, so they never touch tinyray: workers write them to shared storage
and hand over a path. Only the handover note -- a few hundred bytes -- goes
over the control plane.

    dataworker x 4   read shards, produce batches
    trainer    x 4   wait for the full count, consume their own shard

Run it:  python examples/dataloader_to_trainer.py
"""

from __future__ import annotations

import os
import pickle
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import ExitStack
from pathlib import Path

import tinyray

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import Fleet  # noqa: E402

WORLD = 4
WORKERS = 4
STEPS = 12
BATCH_BYTES = 4 << 20


# --------------------------------------------------------------------------
# This launcher assigns one worker per shard. Trainers route by the shard
# it advertises, not by its membership identity.
# --------------------------------------------------------------------------
def run_dataworker(worker_id: str, shard: int, spool: str) -> None:
    class DataWorker:
        def __init__(self) -> None:
            self.served = 0

        def next_batch(self, step: int) -> dict:
            """Return where the batch is without copying its contents over RPC."""
            path = os.path.join(spool, f"shard{shard}-step{step}.pkl")
            with open(path, "wb") as fh:
                pickle.dump({"shard": shard, "step": step, "data": b"\0" * BATCH_BYTES}, fh)
            self.served += 1
            return {"path": path, "bytes": BATCH_BYTES, "shard": shard, "step": step}

        def served_count(self) -> int:
            return self.served

        def inline_batch_size(self, batch: bytes) -> int:
            return len(batch)

    svc = DataWorker()
    with tinyray.join("dataworker", slot=shard, serves=svc) as me:
        me.publish({"worker": worker_id, "shard": shard}, ready=True)
        trainers = tinyray.pool("trainer")
        # An empty pool means two opposite things -- not started yet, and
        # finished and gone home -- and the phone book cannot tell them apart,
        # because job lifecycle is not its business. Remembering that we saw
        # them is the one bit that separates the two, and it lives here.
        met = False
        deadline = time.monotonic() + 60
        while True:
            alive = trainers.all()
            if alive:
                met = True
                if all(h.state.get("done") for h in alive):
                    break
            elif met or time.monotonic() > deadline:
                break
            time.sleep(0.05)
        print(f"[dataworker {worker_id}] served {svc.served} batches", flush=True)


# --------------------------------------------------------------------------
# This launcher runs one fixed set of ranks. A real collective also needs
# a rendezvous to agree on the exact identities before building the group.
# --------------------------------------------------------------------------
def run_trainer(rank: int, spool: str) -> None:
    with tinyray.join("trainer", slot=rank) as me, ExitStack() as cleanup:
        me.publish({"step": 0}, ready=True)

        trainers = tinyray.pool("trainer")
        members = trainers.all(wait=True, min=WORLD, timeout=30)
        if rank == 0:
            print(f"[trainer/0] ready ranks: {sorted(h.slot for h in members)}", flush=True)

        # A rank blocked in a real collective cannot check membership itself.
        # Its watchdog could also abort the collective when the identities change.
        broken = threading.Event()

        def watchdog() -> None:
            try:
                while not broken.wait(0.05):
                    if trainers.all() != members:
                        break
            finally:
                broken.set()

        thread = threading.Thread(target=watchdog)
        thread.start()
        cleanup.callback(thread.join)
        cleanup.callback(broken.set)

        workers = tinyray.pool("dataworker")
        workers.wait(shard=rank, count=1, timeout=30)

        consumed = 0
        for step in range(STEPS):
            if broken.is_set() or trainers.all() != members:
                raise RuntimeError(f"[trainer/{rank}] round broke after {consumed}/{STEPS} batches")
            # Each rank takes its own shard: a data-parallel rank that reads
            # someone else's shard silently trains on the wrong data.
            note = workers.pick(shard=rank).next_batch(step=step)
            with open(note["path"], "rb") as fh:
                batch = pickle.load(fh)
            assert batch["shard"] == rank and len(batch["data"]) == note["bytes"]
            os.unlink(note["path"])
            consumed += 1
            me.publish({"step": step + 1}, ready=True)
            time.sleep(0.02)  # stands in for forward/backward

        if consumed != STEPS or broken.is_set() or trainers.all() != members:
            raise RuntimeError(f"[trainer/{rank}] could not finish this round")
        # Persistent acknowledgements: a fast rank may leave as soon as the
        # last rank finishes without racing a slow rank's final registry read.
        # Each launch has its own spool. A successor cannot acknowledge for
        # a previous occupant of its slot.
        markers = [Path(spool) / f"done-{h.slot}-{h.incarnation}" for h in members]
        (Path(spool) / f"done-{rank}-{me.incarnation}").touch()
        deadline = time.monotonic() + 30
        while not all(marker.exists() for marker in markers):
            if broken.is_set() or trainers.all() != members or time.monotonic() >= deadline:
                # Check once more: a peer may have passed the barrier and
                # left between our scan and the membership check.
                if all(marker.exists() for marker in markers):
                    break
                raise RuntimeError(f"[trainer/{rank}] round broke before all ranks finished")
            time.sleep(0.02)
        me.publish({"done": True}, ready=True)
        print(f"[trainer/{rank}] consumed {consumed} batches", flush=True)


def compare_batch_transfers() -> None:
    """Compare a small handover note with sending the same batch inline."""
    with tinyray.join("prober", slot=0) as me:
        me.publish(ready=True)
        worker = tinyray.pool("dataworker").wait(count=1, timeout=30)[0]
        note = worker.next_batch(step=999)
        os.unlink(note["path"])
        print(
            f"[probe] handover note is {len(str(note))} bytes for a "
            f"{note['bytes'] // (1 << 20)} MB batch",
            flush=True,
        )
        batch = b"\0" * BATCH_BYTES
        received = worker.inline_batch_size(batch=batch)
        assert received == len(batch), "the worker received the wrong number of bytes"
        print(f"[probe] inline batch delivered: {received} bytes", flush=True)


ROLES = {
    "dataworker": lambda a: run_dataworker(a[0], int(a[1]), a[2]),
    "trainer": lambda a: run_trainer(int(a[0]), a[1]),
    "probe": lambda _: compare_batch_transfers(),
}


def main() -> int:
    if len(sys.argv) > 1 and sys.argv[1] in ROLES:
        ROLES[sys.argv[1]](sys.argv[2:])
        return 0

    with tempfile.TemporaryDirectory(prefix="tinyray-batches-") as spool, Fleet() as fleet:

        def role(name: str, *args: str) -> subprocess.Popen:
            return fleet.spawn(__file__, name, *args, spool)

        def wait_role(child: subprocess.Popen, timeout: int) -> int:
            code = child.wait(timeout=timeout)
            if code:
                print(f"{child.args[2]} exited {code}", file=sys.stderr)
            return code if code >= 0 else 128 - code

        workers = [role("dataworker", f"dw{i}", str(i)) for i in range(WORKERS)]
        if code := wait_role(role("probe"), timeout=60):
            return code

        t0 = time.monotonic()
        trainers = [role("trainer", str(r)) for r in range(WORLD)]
        for child in trainers + workers:
            if code := wait_role(child, timeout=120):
                return code
        assert fleet.registry is not None
        if fleet.registry.poll() is not None:
            print(f"registry exited {fleet.registry.returncode}", file=sys.stderr)
            return 1
        print(f"\nfinished in {time.monotonic() - t0:.1f}s")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
