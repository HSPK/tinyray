# Getting started

Ten minutes, from install to two processes finding and calling each other.

*[中文](../getting-started.md)*

## Install

```bash
pip install tinyray
```

The registry ships in the wheel; there is no second thing to install. This API
uses registry protocol v5: upgrade the registry and all Python and Rust clients
together. Older versions do not interoperate.
If the installed wheel predates v5, run `maturin develop --release` from this
checkout in a virtual environment instead.

### Embedded Rust service

Workspace and source users can embed the supported `tinyray` crate without
Python or PyO3:

```rust
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tinyray::{MemberBuilder, Router};

#[derive(Deserialize, Serialize)]
struct Job { step: u64 }

let mut router = Router::new();
router.typed_arg("run", |context, job: Job| async move {
    println!("request {} from {}", context.request_id, context.caller);
    Ok(Job { step: job.step + 1 })
})?;

let member = MemberBuilder::new("127.0.0.1:8760", "workers", 0)
    .router(router)
    .join(Duration::from_secs(15))?;
member.publish(Some(&serde_json::json!({"language": "rust"})), false, Some(true))?;
member.flush(Duration::from_secs(5))?;
```

The member advertises the same method metadata as `join(serves=...)`; Python
and Rust handles call it through the same framed MessagePack protocol.

Ordinary `bytes` travel in the MessagePack frame. For large objects such as
model weights, put the data in storage accessible to the receiver and pass the
object key or URI in the call.

```bash
tinyray --listen 127.0.0.1:8760 --ttl-ms 20000
```

It has no config file, no data directory and never writes to disk. Every piece
of state is re-asserted by its owner on each heartbeat, so **if it dies, just
start it again** -- it refills itself within one heartbeat interval.

!!! tip "In a cluster"
    There is **one** registry, started by a supervisor. Not replicating it is
    deliberate: its state is soft, so losing it is a gap in discovery, not
    lost data.

## Four concepts

| Concept | In one line |
|---|---|
| **member** | A process. After `join()` it is on the roster; when its heartbeats stop it is out. |
| **pool** | A group of like processes. Found by name. |
| **slot** | A numbered seat within a pool. A replacement takes the same seat for a new tenure. |
| **incarnation** | One process lifetime. When a seat changes hands, the tenure number changes. |

One process joins one pool. If you need several roles, start several
processes; do not register logical components as members.

## Reporting in

```python
import tinyray

me = tinyray.join("collector", slot=0)
me.publish({"model_version": 17}, ready=True)
```

`join()` **blocks until the first beat lands**, so returning means the registry
really has you. If it cannot be reached you get `Unreachable`; it does not
pretend to have succeeded.

Give concurrent workers in one pool distinct slots; 2 and 9 are fine.
Pass `slot=` explicitly or set a launcher variable such as `TINYRAY_SLOT` or
`RANK`. Without either, registration fails. Under torchrun, `RANK` is already
set, so a trainer can simply call `tinyray.join("trainer")`. TinyRay does not
read `WORLD_SIZE`; the application can use it when waiting for peers.

`publish(..., ready=True)` hangs out the sign: what you pass goes into your state, where others
can see it.

## Letting others call you

Hand an ordinary object to `serves=` and its public methods become the
interface -- no decorators, no IDL.

```python
import threading

import tinyray


class Collector:
    def __init__(self):
        self.slots = threading.Semaphore(64)

    def assign(self, task: str) -> dict:
        with self.slots:
            return {"took": task}


with tinyray.join("collector", slot=0, serves=Collector()) as me:
    me.publish({"model_version": 17}, ready=True)
    ...
```

Methods own their concurrency control. This semaphore limits only concurrent
`assign()` executions, leaving other methods independent. Async methods can use
`asyncio.Semaphore` with `async with` in the application's event loop.

The advertised address is a native `host:port` endpoint. Calls use persistent
TCP, with a big-endian `u32` frame length and a MessagePack envelope:

```text
{v: 1, id, from, to, op: "call", method, body: <MessagePack bytes>}
```

There is no HTTP listener or JSON fallback. Use the normal Python API for
calls, or `examples/15_native_rpc.py` when inspecting frames by hand.

## Finding someone, then calling them

```python
import tinyray

me = tinyray.join("driver", slot=0)
me.publish(ready=True)

pool = tinyray.pool("collector")
engine = pool.wait(count=1, timeout=20)[0]

engine.assign("task-7")  # {'took': 'task-7'}
pool.pick(model_version=17)  # filter on state, pick one at random
pool.slot(0)  # by seat number; an empty seat raises NotFound
```

**A lookup reads the local cache and never touches the network.** So looking a
thousand times adds no load to the registry and cannot time out. The cache
trails the truth by about one round trip (21 ms measured with the defaults) --
the registry sends the answer when the change happens, rather than waiting for
your next beat to ask.

## Who is calling me

Annotate a parameter as `CallContext` and the library fills it in:

```python
class Collector:
    def assign(self, task: str, ctx: tinyray.CallContext) -> dict:
        # ctx.identity / ctx.pool / ctx.slot / ctx.incarnation
        return {"took": task, "for": ctx.identity}
```

The caller writes nothing.

!!! warning "This is not authentication"
    Identity is **self-declared** -- in this system a member picks its own
    tenure number too. What it buys is that the caller cannot forget to send
    it or send the wrong one, not that it cannot be forged. Do not use it as a
    permission boundary.

## The call failed -- can I retry?

This is the one that matters most. **Only "definitely not delivered" may be
retried as-is.**

```python
try:
    engine.assign("task-7")
except tinyray.NotDelivered:
    # It never reached the far side, so the method certainly did not run.
    # Retry against someone else; no request id needed.
    ...
except tinyray.OutcomeUnknown:
    # It may have run. Reconcile first unless the operation is idempotent
    # or the application deduplicates attempts using the same request ID.
    ...
except tinyray.Fenced:
    # That seat changed hands. Look the address up again.
    ...
except tinyray.RemoteError as e:
    # It arrived and the method itself raised. tinyray never retries this.
    print(e.type, e.message, e.traceback)
```

The first two are subclasses of `Unreachable`, so existing
`except Unreachable` keeps working.

| Exception | Did it arrive? | What to do |
|---|---|---|
| `NotDelivered` | **Definitely not** | Retry directly |
| `OutcomeUnknown` | **Unknown** | Check the outcome before replaying a non-idempotent operation |
| `Fenced` | Yes | Look the address up again |
| `RemoteError` | Yes | Your own problem to decide |

## Wait for changes; do not poll

```python
snap = pool.snapshot(include_unready=True)

for snap in pool.watch(since=snap.revision):
    print(snap.revision, len(snap), len(snap.ready()))
```

`watch()` blocks on an event. While the pool is still it does not return and
**burns no CPU**. The async form is `AsyncPool.awatch()`.

The loop ending quietly means the timeout ran out or somebody called
`close()` -- both fine. But if **this process is superseded** it raises
`Fenced`: that is not "you have seen everything", it is the seat being gone
and the cache frozen from here on. Stop what you are holding and `join()`
again.

```python
try:
    for snap in pool.watch():
        ...
except tinyray.Fenced:
    ...  # the seat is gone
```

The difference between `snapshot()` and `all()` is worth remembering:

- `all()` answers "**who can I use**" -- only members that are ready
- `snapshot()` answers "**who holds a seat**" -- including one that has taken a
  seat and not yet said it is ready

The usual trap is during setup: a member has taken the seat (so nobody else
may have it) but has not said it is ready, and `all()` reports it missing.
`snapshot()` is the answer to that question. Every entry carries its own
`incarnation` and `ready`, so comparing two snapshots tells apart "still there
but not ready", "the one that was there left" and "the same seat changed
hands".

## Being superseded

A restart that joins before the old lease expires gets `SeatTaken`. A newer
tenure can take the seat after the holder says goodbye or stops renewing for
a full TTL. The old process might still be running: a network partition looks
just like a crash to the registry. When it reconnects, it can learn that it
must release its GPU or stop its inference server:

```python
if me.wait_fenced(timeout=60):
    shutdown_my_inference_server()  # tinyray only stops calls that go through it
```

The async form is `await me.await_fenced()`.

!!! warning "It does not protect against a split brain"
    Learning that you were replaced needs **contact with the registry**.
    During a partition the old holder cannot know whether it has been
    replaced. A wait with a timeout can return `False` even then.

## Publishing state, and confirming it

```python
me.publish({"weights": "v9"}, replace=True, ready=True)  # replaces the whole map, does not merge
me.flush(timeout=10)  # wait until the registry really has it
```

`publish()` merges top-level keys by default. Pass `replace=True` to replace
the whole map. `flush()` saves you from
publishing and then looking yourself up to find out.

## Roll call together

When every rank needs the **same list** to build a communication group, first
wait for enough ready trainers, then have the ranks compare identities:

```python
import os

RANK = int(os.environ["RANK"])
WORLD_SIZE = int(os.environ["WORLD_SIZE"])
me = tinyray.join("trainer", slot=RANK)
me.publish(ready=True)

trainers = tinyray.pool("trainer")
members = trainers.all(wait=True, min=WORLD_SIZE)
identities = [h.identity for h in members]
# Pseudocode: the launcher's independent rendezvous gathers one value per
# distinct rank for this attempt; every rank gets the same result or times out.
votes = rendezvous.all_gather(round_id, RANK, identities, timeout=30)
if len(votes) != WORLD_SIZE or any(vote != identities for vote in votes):
    raise RuntimeError("ranks did not agree on the training roster")
pg = build_process_group(members)
```

`all(wait=True, min=WORLD_SIZE)` checks a local count, not freshness or agreement. Its ordinary
list does not track later changes. A watchdog can compare the ready identities
it sees now with the ones the group used. Handle equality includes incarnation,
so a replacement in the same seat is a change, but a progress update is not.

```python
def watchdog():  # run separately: a rank blocked in NCCL cannot check
    try:
        while trainers.all() == members:
            time.sleep(0.5)
    finally:
        pg._abort()
```

## Before you go

```python
me.leave()
```

A normal exit calls `leave()` for you, which frees the seat at once instead of
waiting for the lease to expire. A SIGKILL falls back to lease expiry. Both
work; they differ only in how fast.

## Next

- [API reference](api.md) -- the whole surface
- The design notes are Chinese only: [为什么](../01-why.md) (the problem and
  why existing tools do not fit) and [是什么](../02-design.md) (seats,
  boundaries, scale and guarantees)
