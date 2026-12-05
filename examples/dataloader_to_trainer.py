"""Data workers feeding a data-parallel trainer.

The point of this one is the split between the two planes. Batches are tens of
megabytes, so they never touch tinyray: workers write them to shared storage
and hand over a path. Only the handover note -- a few hundred bytes -- goes
over the control plane.

    dataworker x 4   (churn)      read shards, produce batches
    trainer    x 4   (collective) form a round, consume their own shard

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
import warnings
from pathlib import Path

import tinyray

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import Fleet  # noqa: E402

WORLD = 4
WORKERS = 4
STEPS = 12
BATCH_BYTES = 4 << 20  # 4 MB: four times the size the control plane is for


# --------------------------------------------------------------------------
# Data worker: interchangeable, so it has no seat. Trainers reach it by the
# shard it advertises, which is what published state is for.
# --------------------------------------------------------------------------
def run_dataworker(worker_id: str, shard: int, spool: str) -> None:
    class DataWorker:
        def __init__(self) -> None:
            self.served = 0

        def next_batch(self, step: int) -> dict:
            """Returns where the batch is, not the batch.

            Handing back the array itself would still work, but would warn
            about sending a large payload over the control plane.
            """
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
    with tinyray.join("dataworker", "churn", serves=svc) as me:
        me.ready(worker=worker_id, shard=shard)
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
# Trainer: a seat is a rank, and every rank must agree on the same list before
# a collective can be built.
# --------------------------------------------------------------------------
def run_trainer(rank: int, spool: str) -> None:
    with tinyray.join("trainer", "collective", slot=rank, size=WORLD) as me:
        me.ready(step=0)

        ep = tinyray.pool("trainer").epoch(timeout=30)
        if rank == 0:
            print(f"[trainer/0] round open with ranks {sorted(h.slot for h in ep)}", flush=True)

        # Checking ep.valid inside the loop would be useless: a rank stuck in a
        # collective never reaches the check. A separate thread can, because
        # NCCL releases the GIL while it blocks.
        broken = threading.Event()

        def watchdog() -> None:
            while ep.valid and not broken.is_set():
                time.sleep(0.05)
            broken.set()

        threading.Thread(target=watchdog, daemon=True).start()

        workers = tinyray.pool("dataworker")
        workers.wait(shard=rank, count=1, timeout=30)

        consumed = 0
        for step in range(STEPS):
            if broken.is_set() or not ep.valid:
                raise RuntimeError(f"[trainer/{rank}] round broke after {consumed}/{STEPS} batches")
            # Each rank takes its own shard: a data-parallel rank that reads
            # someone else's shard silently trains on the wrong data.
            note = workers.pick(shard=rank).next_batch(step=step)
            with open(note["path"], "rb") as fh:
                batch = pickle.load(fh)
            assert batch["shard"] == rank and len(batch["data"]) == note["bytes"]
            os.unlink(note["path"])
            consumed += 1
            me.ready(step=step + 1)
            time.sleep(0.02)  # stands in for forward/backward

        if consumed != STEPS or not ep.valid:
            raise RuntimeError(f"[trainer/{rank}] could not finish this round")
        # Persistent acknowledgements: a fast rank may leave as soon as the
        # last rank finishes without racing a slow rank's final registry read.
        markers = [Path(spool) / f"done-{ep.roster}-{r}" for r in range(WORLD)]
        markers[rank].touch()
        deadline = time.monotonic() + 30
        while not all(marker.exists() for marker in markers):
            if not ep.valid or time.monotonic() >= deadline:
                # Check once more: a peer may have passed the barrier and
                # left between our scan and the validity check.
                if all(marker.exists() for marker in markers):
                    break
                raise RuntimeError(f"[trainer/{rank}] round broke before all ranks finished")
            time.sleep(0.02)
        me.ready(done=True)
        print(f"[trainer/{rank}] consumed {consumed} batches", flush=True)


def show_the_nudge_is_real(spool: str) -> None:
    """The rule comes from the machinery, not from a line in a document.

    It nudges rather than refuses: the batch would go through. A payload that
    crept from 900 KB to 1.1 MB should get slower and say so, not take the job
    down -- but the saying so is what stops it becoming the habit.
    """
    with tinyray.join("prober", "churn") as me:
        me.ready()
        worker = tinyray.pool("dataworker").wait(count=1, timeout=30)[0]
        note = worker.next_batch(step=999)
        os.unlink(note["path"])
        print(
            f"[probe] handover note is {len(str(note))} bytes for a "
            f"{note['bytes'] // (1 << 20)} MB batch",
            flush=True,
        )
        batch = b"\0" * BATCH_BYTES
        with warnings.catch_warnings(record=True) as heard:
            warnings.simplefilter("always", tinyray.OversizeWarning)
            received = worker.inline_batch_size(batch=batch)
        assert received == len(batch), "the worker received the wrong number of bytes"
        nudge = next(
            (w.message for w in heard if issubclass(w.category, tinyray.OversizeWarning)), None
        )
        if nudge is None:
            raise AssertionError("the payload nudge did not fire")
        said = str(nudge)[:60]
        print(f"[probe] oversized payload warned about: {said}...", flush=True)


ROLES = {
    "dataworker": lambda a: run_dataworker(a[0], int(a[1]), a[2]),
    "trainer": lambda a: run_trainer(int(a[0]), a[1]),
    "probe": lambda a: show_the_nudge_is_real(a[0]),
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
