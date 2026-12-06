"""The pool side of an agent tier from a real async RL framework, ported onto tinyray.

Only the domain is left here. Who exists, who is still alive, and how to reach
them are no longer this file's problem.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from threading import Lock
from typing import Any, Literal
from uuid import uuid4

import tinyray

State = Literal["pending", "running", "completed", "cancelled"]


@dataclass
class Attempt:
    attempt_id: str
    payload: dict[str, Any]
    state: State = "pending"
    worker: str | None = None
    result: dict[str, Any] | None = None
    token: str | None = None


@dataclass
class Catalog:
    """Agreed once by the first worker; later disagreement is a real bug."""

    capability: str
    fingerprint: str
    num_tasks: int


@dataclass
class AgentPool:
    capacity: int
    catalog: Catalog
    queue: list[str] = field(default_factory=list)
    attempts: dict[str, Attempt] = field(default_factory=dict)
    stopping: bool = False
    # Both a pull and a live membership observation are evidence of life.
    last_seen: dict[str, float] = field(default_factory=dict)
    _lock: Lock = field(default_factory=Lock, init=False, repr=False, compare=False)

    # ---- domain API, callable from any worker ----------------------------
    def announce(self, capability: str, fingerprint: str, num_tasks: int) -> dict:
        c = self.catalog
        if (capability, fingerprint, num_tasks) != (c.capability, c.fingerprint, c.num_tasks):
            raise ValueError(
                f"catalog mismatch: pool has {c}, worker has "
                f"{Catalog(capability, fingerprint, num_tasks)}"
            )
        return {"num_tasks": c.num_tasks}

    def submit_attempt(self, attempt_id: str, payload: dict[str, Any]) -> dict:
        """IDs are single-use, even for an identical payload or a finished attempt."""
        with self._lock:
            if attempt_id in self.attempts:
                raise ValueError(f"duplicate attempt_id: {attempt_id}")
            if self.stopping:
                raise RuntimeError("pool is stopping")
            if len(self.queue) >= self.capacity:
                raise RuntimeError(f"queue is full at {self.capacity}")
            self.attempts[attempt_id] = Attempt(attempt_id, payload)
            self.queue.append(attempt_id)
            return {"queued": len(self.queue)}

    def pull_work(self, worker: str) -> dict | None:
        """Claim work with the caller's exact membership identity, not its name."""
        with self._lock:
            if self.stopping or not self.queue:
                return None
            record = self.attempts[self.queue.pop(0)]
            self.last_seen[worker] = time.monotonic()
            record.state, record.worker = "running", worker
            record.token = uuid4().hex
            return {
                "attempt_id": record.attempt_id,
                "payload": record.payload,
                "token": record.token,
            }

    def submit_result(
        self, worker: str, attempt_id: str, token: str, result: dict[str, Any]
    ) -> dict:
        with self._lock:
            record = self.attempts[attempt_id]
            if record.worker is None or record.worker != worker:
                raise ValueError(f"{attempt_id} belongs to {record.worker}, not {worker}")
            if token != record.token:
                raise ValueError(f"stale dispatch for {attempt_id}")
            # Even if kill never landed, the record decides, not the survivor.
            if record.state == "running":
                record.state, record.result = "completed", result
            return {"state": record.state, "outstanding": self._outstanding()}

    def cancel(self, attempt_id: str, detail: str) -> dict:
        with self._lock:
            record = self.attempts[attempt_id]
            if record.state in ("completed", "cancelled"):
                return {"state": record.state}
            if record.state == "pending":
                self.queue.remove(attempt_id)
            record.state = "cancelled"
            record.result = {"status": "cancelled", "detail": detail}
            worker = record.worker
        # Reaching the worker directly rather than waiting for it to poll: a
        # worker at capacity is not asking for anything. Target the tenure
        # that took this dispatch, not a replacement on the same seat.
        if worker is not None:
            try:
                owner = tinyray.pool("agent").snapshot().get(worker)
                if owner is not None:
                    owner.kill(attempt_id)
            except tinyray.NotDelivered:
                pass  # it never left, and the worker it was for is gone
            except (tinyray.NotFound, tinyray.OutcomeUnknown, tinyray.Fenced):
                pass  # we do not know whether it landed; submit_result refuses
                # the attempt either way, so a survivor cannot finish it
        return {"state": "cancelled"}

    def outstanding(self) -> int:
        with self._lock:
            return self._outstanding()

    def _stop_if_idle(self) -> bool:
        with self._lock:
            if not self._outstanding():
                self.stopping = True
            return self.stopping

    def _outstanding(self) -> int:
        return sum(1 for a in self.attempts.values() if a.state in ("pending", "running"))

    # ---- the one thing tinyray cannot decide -----------------------------
    def reclaim(self, live: set[str], grace: float) -> int:
        """A worker vanished. tinyray reports that; what happens to the work it
        held is domain knowledge, so it lives here.

        Start the grace period at dispatch, even if discovery has not yet
        caught up, and extend it whenever we see the worker again.
        """
        with self._lock:
            now = time.monotonic()
            lost = 0
            owners = set()
            for record in self.attempts.values():
                worker = record.worker
                if record.state != "running" or worker is None:
                    continue
                if worker in live:
                    self.last_seen[worker] = now
                if worker in live or now - self.last_seen[worker] < grace:
                    owners.add(worker)
                    continue
                record.state = "pending"
                record.worker = None
                record.token = None
                self.queue.append(record.attempt_id)
                lost += 1
            self.last_seen = {owner: self.last_seen[owner] for owner in owners}
            return lost


def serve(capacity: int, catalog: Catalog, total: int) -> AgentPool:
    svc = AgentPool(capacity=capacity, catalog=catalog)
    for i in range(total):
        svc.submit_attempt(f"a-{i}", {"task": i})

    with tinyray.join("agent_pool", slot=0, serves=svc) as me:
        me.publish({"capability": catalog.capability, "num_tasks": catalog.num_tasks}, ready=True)
        agents = tinyray.pool("agent")
        grace = 2.0
        while not svc._stop_if_idle():
            svc.reclaim({h.identity for h in agents.snapshot()}, grace)
            time.sleep(0.1)
        me.publish({"finished": True}, ready=True)
        time.sleep(0.5)
    return svc
