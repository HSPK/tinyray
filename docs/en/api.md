# API reference

Written against the implementation, not against a plan. Every signature is the
one in `python/tinyray/`.

*[中文](../api.md)*

---

## Module

| Name | What it is |
|---|---|
| `tinyray.join(...)` | Report in; returns a `Member` |
| `tinyray.pool(name)` | Get a `Pool` |
| `tinyray.apool(name)` | Get an `AsyncPool` (its methods return awaitables) |
| `tinyray.Call(method, args=(), kwargs=None)` | Describe one item in an RPC batch |
| `tinyray.batch(handle, calls, timeout=30.0)` | Execute an ordered batch on one member |
| `tinyray.abatch(handle, calls, timeout=30.0)` | Await the same batch operation |
| `tinyray.__version__` | The installed version |
| `tinyray.MAX_STATE` | The hard cap on state, 16 KB |
| `tinyray.FIRST_BEAT_S` | The default for `join(timeout=)`, 30 seconds |

---

## `join()`

```python
tinyray.join(
    pool: str,
    *,
    slot: int | None = None,
    url: str | None = None,
    serves: Any = None,
    timeout: float = FIRST_BEAT_S,
    registry_url: str | None = None,
    coalesce_ms: int = 50,
) -> Member
```

Blocks until the first beat lands. Raises `Unreachable` if the registry cannot
be reached, `SeatTaken` if the seat is held or the tenure is stale, and
`PolicyError` if no slot is supplied or the slot number is out of range.
**One process joins one pool.**

If joining fails, its heartbeat and method server are closed before the error
escapes, so the process can retry without leaving a service behind. A `join()`
while another thread is joining or leaving raises `RuntimeError` rather than
starting a second member. `timeout` is in seconds and must be finite and nonnegative.

### Choosing a seat

Every member needs a nonnegative integer slot. Pass `slot=` explicitly, or
Python reads the first set variable in `TINYRAY_SLOT`, `RANK`, `SLURM_PROCID`,
`OMPI_COMM_WORLD_RANK`. Without either, `join()` raises `PolicyError`.
Use distinct slots for concurrent workers in the same pool. Slots may be
sparse: 2 and 9 are two valid seats, not a declaration of ten members.
TinyRay does not read a worker count from the launcher. If you need a given
number of ready members, pass that count to `pool.all(wait=True, min=n)`.
Use `pick()` when any worker will do, or `slot(k)` for a specific seat.

Only the current incarnation can renew a live `(pool, slot)` lease. A
different incarnation gets `SeatTaken`, even if it is newer and the holder
is not ready. A newer incarnation can join as soon as the registry receives
the holder's goodbye or the TTL expires; it need not wait for a sweep.

Once a seat has been registered, the registry retains its tenure high-water
mark even after the pool empties. Names that were only watched, never
registered, can be reclaimed after the watches expire.

### The other parameters

- **`serves=`** -- hand over an object; its public methods (not starting with
  `_`) become the interface, and their optional type hints are the schema.
  If a parameter or return annotation cannot be resolved, `join()` raises
  `TypeError` naming the method before registering the service. The address
  is registered for you. Discovery advertises one method list per pool, not
  per member (see [`Handle`](#handle)).
- **`coalesce_ms=`** -- coalescing delay for rapidly changing membership
  traffic, in milliseconds. The default remains 50; smaller values reduce
  burst notification latency at the cost of more requests. Zero opts out of
  this spacing. Values must be nonnegative integers; the effective spacing
  is capped by the registry's lease/4 so a large setting cannot prevent renewal.
  Local publications may wake a resting client early.
- **`url=`** -- set the advertised native method endpoint (`host:port`) by
  hand. By default the host is probed from the routing table and the native
  listener's chosen port is added; on a multi-homed machine use
  `TINYRAY_ADVERTISE`.
- **`registry_url=`** -- which registry to report in to, overriding
  `TINYRAY_REGISTRY`. **Not to be confused with `url=` above**: that one is
  where others reach you, this one is who you go to. The environment stays the
  normal channel (a launcher sets it once for every rank); this parameter is
  for the caller that cannot use it -- a library inside somebody else's
  process, where assigning to `os.environ` to configure one call is a
  process-wide side effect that outlives the call. It picks a registry, it
  does not add one: one process is one member with one registry, and `pool()`
  and `apool()` follow whatever `join()` used. A list of addresses is
  **refused on the spot**.

    !!! warning "TINYRAY_ADVERTISE is a hostname only"
        The listener's port is added to this value. Schemes, paths, and ports
        are rejected. To advertise a different native TCP endpoint, use
        `join(url="host:port")`. Old `http://...` method addresses are rejected
        explicitly; there is no compatibility fallback.

---

## `Member`

This process's own registration.

### Attributes

| Attribute | What it is |
|---|---|
| `identity` | `"pool/seat#tenure"`, the same string peers hold on a Handle |
| `pool` / `slot` / `incarnation` | The same thing, taken apart |
| `state` | The state currently published (a copy) |
| `ready` | Read-only local readiness, updated immediately by `publish(ready=...)`; not a registry acknowledgment |
| `accepted` | `False` means the registry refused this tenure |
| `silence_ms` | Milliseconds since the last successful beat. While it climbs everything still works; only failure detection gets slower |
| `last_error` | Why the last beat failed, kept after recovery |
| `stats()` | Counters; see below |

### `stats()`

| Key | Meaning |
|---|---|
| `beats_ok` / `beats_failed` | Beats answered, and beats not |
| `interval_ms` / `silence_ms` | The current interval; time since the last success |
| `coalesce_ms` / `effective_coalesce_ms` | Requested coalescing delay; the delay capped by the current lease/4 |
| `watch_wakeups` | Times the local cache moved and woke a waiter |
| `short_polls` | Times a beat waited on a **timer** rather than on the registry. Only the path before the first ack should do this; a number that keeps climbing means this client is polling and not getting what long polling buys |
| `state_bytes` | How large this member's published state is |
| `pool_revision` | This member's own pool version, as last heard |
| `watched_pools` | How many pools are subscribed |

**Only a member that passed `serves=`** has these as well:

| Key | Meaning |
|---|---|
| `calls` / `failed` | Calls handled, and how many raised |
| `in_flight` / `peak_in_flight` | How many are running now, and the high-water mark |
| `busy_ms` | Total time spent inside handlers |

Use `in_flight`, `peak_in_flight`, and `busy_ms` to observe serving load.
Applications control concurrency inside their RPC methods, for example with
a semaphore; tinyray adds no handler concurrency limit. Client in-flight and
transport resource limits still apply.

### Publishing state

```python
me.publish(state=None, *, replace=False, ready=None) -> Member
me.flush(timeout=10.0) -> Member     # block until the registry really has it
```

By default, state is merged by top-level key, not recursively. `replace=True`
replaces the whole state and removes omitted keys; `publish(replace=True)`
clears it. Omitting `ready` or passing `None` preserves readiness.

```python
me.publish({"step": 5})                         # report progress without lifting a pause
me.publish(ready=False)                         # pause without releasing state or seat
me.publish({"model": "v2"}, replace=True, ready=True)  # switch state and readiness together
```

Republishing the same thing costs nothing: when **both** the state and the
readiness bit are unchanged, nothing nudges the heartbeat and the pool version
does not move. The comparison is on parsed values, not bytes -- `{"b": 2,
"a": 1}` and `{"a": 1, "b": 2}` are the same thing, and comparing bytes would
spend a round trip calling them two changes. Resuming a paused member with
`ready=True` is a change even if the state stays the same.

!!! note "Ordering under concurrent publishes comes from a lock, not the GIL"
    `publish()` does read-merge-write under the same `Member` lock, and the
    write itself under a lock on the Rust side. So two threads publishing are
    serialised, and whichever takes the lock first takes effect first.

    The GIL cannot promise this: it only stops single bytecodes running in
    parallel, and says nothing about the order sends complete in.

    What goes out is the **current value**, not a log. Protocol 2 attaches a
    publication sequence to state, readiness and URL together. The registry
    ignores older payloads, even when a canceled request arrives late, while
    still renewing the lease. Two publishes closer together than a beat may
    mean the middle value never goes out at all -- that is soft state, not a
    defect. If every step has to leave a trace, that belongs on the data plane.

`flush()` waits for acknowledgment of the latest local publication, not just
for another heartbeat. It raises `TimeoutError` if the registry cannot be
reached, and `SeatTaken` if the seat was taken. The v5 registry enforces
publication ordering so that a delayed request cannot roll back that update.

!!! note "State has a hard cap"
    The registry's compact UTF-8 JSON encoding must fit in 16 KiB
    (`tinyray.MAX_STATE` bytes). It is not the same as the RPC size limit:
    state is copied to **every subscriber**, measured at 6 MB reaching 20
    subscribers as 120 MB. This limit protects other people.

State must be valid JSON: `NaN` and infinities raise `ValueError`. A rejected
publication leaves the previous state and readiness unchanged.

### Learning that you were superseded

```python
me.wait_fenced(timeout: float | None = None) -> bool
await me.await_fenced(timeout=None) -> bool
```

Returns `True` when this member learns it no longer holds the seat; returns `False`
on timeout. Event-driven, never polling.
Local `leave()` is not a takeover: it wakes waiters, and both forms raise `RuntimeError`.
After a confirmed refusal, publishing state, calling `flush()`, or making a fresh lookup
(including `pool.snapshot()`) raises `SeatTaken`. Previously frozen snapshots remain
readable as history. The SDK does not terminate the process; the application owns shutdown.

**It needs contact with the registry.** TTL expiry means no renewal arrived,
not that the process died. During a partition the old holder cannot know
whether it was replaced; an unbounded wait may never return.

### Leaving

```python
me.leave() -> None
with tinyray.join(...) as me: ...   # the same thing
```

A normal exit calls it for you. The goodbye is best-effort: the registry frees
the seat on receipt, or when the lease expires if the goodbye is lost.
Returning from `leave()` does not confirm release. The initiating call drains
in-flight RPC handlers; concurrent duplicate calls can return earlier. If you
need to know local cleanup is complete, wait for the initiating call. Calling it from the
member's own handler (including an async handler) raises `RuntimeError`
without changing membership. Signal the owner to leave and return from the
handler; do not wait there for shutdown to finish.
When the owner runs on the service's asyncio loop, use
`await asyncio.to_thread(me.leave)`. Synchronous `leave()` on that loop raises
`RuntimeError` if a handler is active, so the loop remains free to finish it.

---

## `Pool` / `AsyncPool`

```python
pool = tinyray.pool("engine")
apool = tinyray.apool("engine")  # returns async handles and provides async waits
```

**Queries read the local cache**, without a registry request per lookup.
The cache trails the truth by about one
round trip (21 ms measured with the defaults), because the registry sends the
answer when the change happens rather than waiting for your next beat to ask.
The first lookup of a pool waits for the first answer to arrive (constructing
a `Pool` *is* subscribing, so building the pools you will need at startup
removes that wait).

### Queries

```python
pool.all(wait=False, min=None, timeout=60, **filt) -> list[Handle]
pool.pick(**filt) -> Handle                   # one ready member at random, else NotFound
pool.slot(k, require_ready=False) -> Handle   # by seat; an empty seat raises NotFound
pool.wait(count=1, timeout=30.0, **filt) -> list[Handle]
len(pool)                                     # how many are ready
```

`slot(k, require_ready=True)` filters for readiness; it raises `NotFound` if
the slot is empty or its occupant is not ready. It does not wait for readiness.

`all()` returns an ordinary Python list of all ready matches. By default it
does not wait for a particular count. With `wait=True`, it returns all matches
once there are **at least** `min`, or raises `TimeoutError` on expiry. `min`
is required with `wait=True` and must be omitted or `None` otherwise.
Waiting without an explicit minimum raises `TypeError` immediately.
For example, `pool.all(wait=True, min=2, shard=3)` waits for two ready members
advertising shard 3, not just two members anywhere in the pool.
`wait`, `min`, and `timeout` are reserved parameters of `all()`, not state
filters. To match state fields with those names, test `h.state` on the results.

This tests a local count, not freshness, rank coverage, or agreement between
observers. The list does not update or signal validity. Compare it with a
later `pool.all()` using the same filters to detect changed ready identities
(Handle equality includes incarnation). For a collective, agree on the exact
identities through your own rendezvous before building the group.

`**filt` matches keys in the state by **equality**. Numbers compare by value
(`shard=6/2` finds a member publishing `shard=3`), booleans strictly (`free=1`
does not match `free=True`).

The number rule goes all the way down: `cfg={"shard": 6/2}` also finds a member
publishing `cfg={"shard": 3}`, and the same holds inside arrays. Shape stays
exact -- nested objects need the same keys, arrays the same order and length --
and only the numbers themselves are relaxed.
Large integers are never rounded to floats to decide equality.

Repeated filters made only of top-level scalar fields (`null`, booleans,
strings, integers, and finite floats) use a bounded native result index.
Nested objects, arrays, oversized keys, and filters outside the limits fall
back to the same scan and therefore keep identical semantics. The per-pool
cache holds at most 32 filters, 8 fields and 4 KiB of key data per filter,
8,192 matching IDs per entry, and 1 MiB in total. Any member/state/readiness
change, removal, full resync, or registry restart invalidates affected cached
results. The index stores wire IDs only, not Handles or state copies.

`slot()` uses a native slot index and `pick()` selects one eligible member
before serialization; neither constructs a full Python roster just to return
one handle. `all()`, `snapshot()`, and the built-in waits take
immutable Rust roster views directly instead of encoding a whole roster as
MessagePack for Python to decode. Each pool caches at most an all-members and
a ready-members view, containing only `Arc<Member>` references and indexes,
not copies of potentially large state. On the first state read across a
roster, Rust encodes one bounded MessagePack state array and Python decodes it
once, then gives each Handle its indexed, independent object. Encodings below
1 MiB are cached with the immutable roster view and naturally disappear when
member data changes. Mutating one result still cannot affect a later lookup
or another snapshot.

### Snapshots and changes

```python
pool.snapshot(include_unready=True) -> Snapshot
pool.watch(since=None, timeout=None, fields=None) -> Watch         # iterates Snapshots
apool.awatch(since=None, timeout=None, fields=None) -> AsyncWatch  # async iteration
```

Creating a watch does not wait on the network. Without `since`, the cached roster
is the baseline; if there is none, the first roster observed during iteration
sets the baseline without yielding. The stream then yields changes and **never polls**.
The timeout starts at creation, includes waiting for the first roster, and ends
iteration normally even while changes keep arriving.
Use `since=snapshot.revision` to resume on the same client and pool, including
after a registry restart. Revisions are local cursors, not registry versions;
do not transfer one to another observer or pool.

A stream ends in three ways, and **one of them raises**:

| Why it ended | What you see |
|---|---|
| `timeout` ran out | The loop exits normally |
| Somebody called `close()` | The loop exits normally |
| **This process was superseded** | Raises `Fenced` |

The first two mean "nothing to see"; the third means "something happened": the
seat is gone and the local cache is **frozen** from here on, so every later
lookup is stale without saying so. If all three ended quietly, losing the seat
would look exactly like "the timeout ran out, all is well" -- leaving you to
check `Member.accepted` afterwards, which is precisely what a caller should
not have to guess.

### Watching only a few fields

```python
pool.watch(fields=["role", "ready"])
apool.awatch(fields=["role", "ready"])
```

For one field, `fields="step"` is equivalent to `fields=["step"]`.
With `fields` given, a snapshot is produced only when one of those fields
really moved (or a member came or went, or a seat changed hands). `ready` and
`url` are part of the member itself and can be named; anything else is looked
up in the state.

The comparison happens **in the Rust cache**, before anything is serialised.
Creating a `Snapshot` now only creates a shared native view; Python Handles
are built when `members` is first accessed or iteration starts. Consequently
`len(snapshot)`, repr, `slot()`, `get()`, and field digests do not pay for
whole-roster materialization.

**Identity always counts.** A seat changing hands produces a snapshot even when
the new tenure publishes exactly the fields the old one did -- otherwise you
would go on talking to a dead incarnation.

### `Watch` / `AsyncWatch`

What `watch()` and `awatch()` return: iterable, closeable, and a context
manager:

```python
with pool.watch() as w:  # closed on leaving the with
    for snap in w:
        ...

w = pool.watch()
w.close()  # can also be closed from another thread or task
```

**`close()` is the only way to stop a blocked watcher.** It waits on an event
rather than sitting at a `yield`, so a generator cannot be closed and a flag
cannot be seen. `close()` rings the bell on the way out, which drags it back
to somewhere the flag is visible.

`leave()` closes every watcher still alive -- otherwise a watcher in a
non-daemon thread keeps the process from ever exiting.

!!! note "The async side does not hold a thread"
    `awatch()` waits on a pipe written only for cache/lifecycle changes,
    selected by the event loop, and **borrows no executor thread**. Empty
    heartbeat acknowledgements do not write the pipe, so a quiet pool is not
    repeatedly woken at heartbeat cadence. Cancellation is immediate, and
    cancelling any number of watchers affects nothing else.

    An earlier implementation used `asyncio.to_thread`: cancelling the
    awaitable does not stop the thread underneath. On a 24-core machine, after
    cancelling 40 watchers the next `asyncio.to_thread` waited 3,092 ms --
    all 28 workers of the default executor were stuck inside them.

!!! info "Why a stream of snapshots and not a stream of events"
    The client samples at its heartbeat rate, and the registry folds several
    changes within one interval into "that member's current state". So
    promising "no lost events" is something the protocol cannot deliver;
    "no lost state" it can deliver honestly. An event is one diff away --
    every record carries its `incarnation` and `ready`.

### Waiting for a condition

```python
pool.until(predicate, since=None, timeout=None, describe="") -> Snapshot
await apool.auntil(predicate, since=None, timeout=None, describe="")
```

Blocks until `predicate(snapshot)` is true and returns that snapshot; raises
`TimeoutError` on expiry, with `describe` as the phrase in the error saying
what was being waited for.
If the observer leaves while waiting, the wait raises `RuntimeError`, not
`TimeoutError`. You do not need to close its internal watch; a plain watch
iterator still ends normally when its observer leaves.

**Every hand-written wait loop has to get the same four things right**, so it
is written once: check whether it already holds, hand the revision over with
no gap, stop when `close()`d, and let `Fenced` out instead of treating it as
"not satisfied yet". The second is the hardest to notice: if the pool moves
between the first look and the subscription, the wait burns the whole timeout
on a condition that was already true.

The first roster must arrive within the same timeout. The predicate is never
called on an unknown pool, but it does see a confirmed empty roster.

Arbitrary Python predicates still use this generic path; they cannot move into
Rust. The built-in conditions below no longer run as Python predicate loops:
`all(wait=True, min=n)` and `wait()` hand count and
timeout checks to Rust on the same
revision/condition-variable handoff. Their async forms reuse the event-loop
pipe, with no executor worker and no sleep/poll loop.

Heartbeat outcomes, publication acknowledgements, and discovery revisions use
separate notification domains. A successful renewal with no roster change
wakes registration/publication waiters only, not discovery. First registration
also waits directly to one absolute deadline instead of waking every 100 ms.

### Waiting for members to be ready (async)

```python
await apool.await_ready(count=1, timeout=30.0, **filt) -> list[Handle]
```

The event-loop form of `Pool.wait()`.

!!! warning "Do not use blocking count waits on an event loop"
    `all(wait=True, min=n)` also blocks; use `await_ready(count=...)` on the loop.
    `AsyncPool` inherits the synchronous `wait()`, and on a loop that is not
    merely inelegant, it **stops the whole loop**: a one-second
    `apool.wait()` let through 5 ticks of a 10 ms ticker where there should
    have been a hundred.

    Wrapping it in `asyncio.to_thread` is not right either -- cancelling that
    does not stop the thread underneath, which holds a worker of the default
    executor for the whole wait.

### Waiting for a tenure to leave

```python
pool.until(lambda s: s.get(identity) is None, timeout=15)
await apool.auntil(lambda s: s.get(identity) is None, timeout=15)
```

Returns the snapshot in which that **tenure** is no longer in the pool, or
raises `TimeoutError`. Leaving, lease expiry and the seat changing hands all
count; becoming unready does not.

Departure does not mean a successor is present. If you need a new occupant
of a particular seat, use `until()` (async: `auntil()`) with a snapshot
predicate that checks the seat is occupied and its identity differs from the
previous holder's. Include readiness in the predicate if it matters.

---

## `Snapshot`

One pool as it stood at a revision, **unready members included**.

| Member | What it is |
|---|---|
| `revision` | Monotonic for this observer and pool across registry restarts. Pass it to that pool's `watch(since=)` to carry on |
| `members` | Everyone holding a seat |
| `ready()` | The ones that are ready |
| `slot(k)` | Who holds seat k, or `None` |
| `get(identity)` | That exact tenure, or `None` |
| `len()` / iteration | By member |

`members` remains an immutable tuple, but it is lazy: constructing a snapshot
creates no Handles. The first `members` access or iteration materializes and
caches them once; `ready()` materializes only ready members. The view owns the
old `Arc<Member>` references, so later publications, departures, and registry
restarts cannot rewrite it.

`get()` lives on the snapshot and not on the pool on purpose: "is that
incarnation still there?" asks about **one moment**, and asking a live pool
twice may reach two.

---

## `Handle`

Use `h["ready"]()` to call an advertised method shadowed by a field;
`h.ready` still reads readiness. `pool`, `id`, `slot`, and `incarnation` are
read-only, so a handle can safely be used as a dictionary key.

A reference to one member. RPC attributes proxy names from the pool's advertised
method list.

!!! warning "Method discovery is pool-wide"
    While the pool stays populated, the registry keeps the first nonempty method
    list advertised. Later members may serve different methods or none at all;
    joining neither replaces nor merges the list. `hasattr(h, "assign")` checks
    that shared list, not the target: it can be true even if this member cannot
    serve `assign`, or false for a method that only a newer member implements.

    For a rolling upgrade, keep the advertised interface compatible across
    serving members. To select a capability behind a shared method, publish it
    in member state (e.g. `me.publish({"api_version": 2}, ready=True)`) and filter with
    `pool.pick(api_version=2)`. This does not add method names to handles;
    use separate versioned pools for incompatible interfaces.

| Attribute | What it is |
|---|---|
| `identity` | `"pool/seat#tenure"`, and also the fencing token |
| `label` | The short form, for humans |
| `pool` / `id` / `slot` / `incarnation` / `url` / `state` / `ready` | The record itself |

Handles returned by Pool/Snapshot retain a native `Arc<Member>`
reference. Constructing thousands of Handles does not copy state; pool,
identity, slot, incarnation, URL, readiness, identity/label, and method
proxying read the native reference directly. The first `state` access decodes
the published value. Python members publish objects, but values published by
Rust, including `false`, `0`, empty arrays and `null`, retain their types. Handles from
one roster share a single batch decode; later reads avoid both a property and
a native call. Mutating the value cannot affect another Handle, the cache, or
a frozen snapshot. The manual
`Handle(pool, raw, methods)` constructor and writable-field compatibility
remain unchanged.

```python
h.assign("task")  # call it
h.assign.timeout(5.0)("task")  # this call's timeout; 30 seconds by default
h.pull_job.returns(AgentJob)()  # restore the MessagePack result as an AgentJob
```

`url` is a bare `host:port`. Method connections are persistent and
multiplexed: one connection has one serialized frame writer, one reply reader,
and up to 128 correlated requests in flight. Replies may arrive in any order.
An endpoint admits at most 256 local calls across at most four connections;
the process admits 512 calls and 256 client connections in total, with at most
64 idle connections retained. Selection is least-loaded, and another endpoint
connection is opened when every existing connection already has two reserved
calls, until the four-connection cap. This keeps shallow writer/reader queues
at ordinary concurrency without reverting to one socket per call. Every frame
is a big-endian `u32` length followed by one MessagePack map:

Python and embedded Rust calls use this same public `tinyray::Client`
implementation. The PyO3 layer only adapts Python values, completion delivery,
and cancellation; it does not maintain a second connection pool, socket
reader/writer, or reply-routing state machine.

```text
call  = {v: 1, id, from, to, op: "call", method, body: bytes}
batch = {v: 1, id, from, to, op: "batch", batch: count, body: bytes}
reply = {v: 1, id, status, body: bytes, error?, batch_index?, completed?}
```

`body` is opaque to Rust and contains one separately encoded application
value. Reply statuses are `success`, `method_not_found`, `fenced`,
`caller_fault`, `concurrency_refused`, `remote_error`,
`malformed_protocol`, and `internal`. Malformed, truncated, oversized,
duplicate, or unknown reply IDs poison that connection and fail every
remaining request according to whether its frame completed. A timed-out or
cancelled request whose complete frame was written removes only its waiter;
its known late reply is discarded without poisoning unrelated calls. There
is no HTTP/JSON listener or compatibility fallback. Method frames have a hard
32 MiB cap, checked from the length prefix before body allocation. Connection
and in-flight frame counts have process-global and per-server limits.
Concurrent request and reply frames have no aggregate byte limit.
Receive slots are released after decoding, not held for the handler lifetime,
so the 128 per-server and 512 process-wide receive slots do not cap handler
concurrency. Native `frames_in_flight` counts frames being received/decoded;
`in_flight` counts handlers. A full reply queue waits asynchronously, interrupted
by server or connection shutdown, instead of disconnecting multiplexed calls.
RPC methods own their concurrency control. Methods within one batch remain
sequential without blocking independent calls or other batches.

Client pools reuse a connection for at most 10 idle seconds. The server closes
a connection after 15 idle seconds when no calls are active, and gives a
started frame one absolute 15-second prefix/body deadline. The five-second
margin lets the client discard stale pool entries first while ensuring a
silent peer never owns a server task forever.

Standard dataclasses can be passed and returned directly:

```python
from dataclasses import dataclass

@dataclass(frozen=True)
class Request:
    prompt: str
    max_tokens: int

@dataclass(frozen=True)
class Reply:
    text: str
    tokens: int

class Worker:
    def infer(self, request: Request) -> Reply:
        return Reply("done", request.max_tokens)

reply = h.infer.returns(Reply)(Request(prompt="hello", max_tokens=32))
```

The caller turns a dataclass into a MessagePack map and the callee restores it
directly from the method parameter annotation. A method may return a dataclass
directly. Without `.returns(T)` the caller receives ordinary dictionaries and
lists; with it, the result is restored as the locally declared type.
Dataclasses may nest and may appear inside `list[T]`, `dict[K, V]`,
Optional/Union, tuples, and sets. `NamedTuple`, `TypedDict`, Enum, datetime,
date/time/timedelta, UUID, Decimal, and those containers restore recursively.

0.18 **intentionally removes Pydantic integration**. There is no
`tinyray[pydantic]` extra, no special BaseModel/Pydantic-dataclass encoding,
and no alias, validator, serializer, or strict-shape marker machinery.
Passing a Pydantic object raises `TypeError` before sending;
`.returns(PydanticType)` is also rejected before the call. Convert explicitly
to a standard dataclass, TypedDict, or ordinary MessagePack value instead.

Every successful native reply already carries the result as its opaque
application payload; there is no `/_result/` path, HTTP status, or fallback
request. Model arguments are constructed directly from `msgspec.Raw`
MessagePack slices where the target type permits, avoiding a generic
intermediate object graph.

MessagePack arrays do not retain whether an ordinary input was a list, tuple,
or set. `.returns(T)` declares the type to restore on the calling side:

Untyped values follow `msgspec.msgpack`: bytes and datetime stay native; UUID
and Enum become their wire values; tuple and set become arrays; integer and
tuple map keys are retained; NaN and infinities remain floats. Python integers
outside MessagePack's signed/unsigned 64-bit range use reserved extension code
121. Codes 122, 123, 125, and 126 preserve large-integer mapping/set shapes
and composite tuple/frozenset keys. These codes carry no Python class name;
applications should not use raw `msgspec.msgpack.Ext` values with those codes.
Unrecognized extension codes remain opaque `msgspec.msgpack.Ext` values.

```python
class AgentJob(NamedTuple):
    attempt: AttemptKey
    proxy_url: str

job = h.pull_job.returns(AgentJob)()
jobs = await ah.pull_jobs.returns(list[AgentJob])()
```

A conversion failure raises a local `TypeError` naming the remote member,
method, and failing path. The remote method has already completed successfully
at that point; only result restoration failed. The protocol never sends Python
class names. Standard dataclasses and the typed containers above are the
explicit model boundary; other arbitrary Python objects are rejected.

`.returns()` and `.timeout()` are per-call modifiers and compose in either
order:

```python
h.pull_job.timeout(5).returns(AgentJob)()
h.pull_job.returns(AgentJob).timeout(5)()
```

Modifiers are not keyword arguments so that they cannot collide with a
parameter of the same name on the far side.

`AsyncHandle` is its async twin: produced by `apool()`, its methods return
awaitables, and it is otherwise identical.

---

## `RegistryInfo`

The registry is **another process**. `tinyray.__version__` describes the local
package; `me.registry` describes the registry that accepted the member:

```python
me.registry  # -> RegistryInfo
me.registry.protocol  # at least 5 for a joined member
me.registry.version  # the far side's version, to put in a log line
me.registry.supports("long_poll") -> bool
me.registry.supports("publication_ordering") -> bool
me.registry.supports("native_registry") -> bool
me.registry.supports("paged_rosters") -> bool
me.registry.supports("slotted_membership") -> bool
```

`RegistryInfo.FEATURES` records the first protocol version for each feature.
An unknown feature name raises `ValueError`. This is a feature history, not
a negotiation to join older registries.

Deployment probes can look without joining by connecting to `host:port` and
sending a `health` frame. Each frame is a big-endian `u32` length followed by
one MessagePack map:

```text
request  = {request_id: 7, operation: "health", payload: nil}
response = {request_id: 7, operation: "health_ack",
            payload: {status: "ok", version: "<package version>", protocol: 5}}
```

This is not an HTTP endpoint and there is no curl compatibility listener.

| protocol | Meaning |
|---|---|
| 0 | Before long polling (earlier than 0.7.0) |
| 1 | Understands `hold_ms`: park the answer while there is nothing to say, and return the moment a watched pool moves |
| 2 | Understands `publication`: older payloads cannot undo newer state, readiness or URL |
| 3 | Uses the native length-prefixed MessagePack registry transport |
| 4 | Supports `paged_rosters`: full rosters can be synchronized across multiple beats |
| 5 | `slotted_membership`: every registration has a slot; the heartbeat operation is `beat_v5` |

!!! warning "Upgrade the registry and clients together"
    A v5 registry rejects the old `beat` operation even if it includes a slot.
    A v5 client rejects a `beat_ack` reporting `protocol < 5`; it does not
    downgrade. The `health` and `debug_pools` probes are unchanged.

---

## `CallContext`

The caller's identity, on the serving side. Annotate a parameter with the type
and the library fills it in:

```python
def pull_job(self, ctx: tinyray.CallContext) -> dict:
    ctx.identity  # "worker/3#1874..."
    ctx.pool  # "worker"
    ctx.slot  # 3 for this registered caller
    ctx.incarnation  # the tenure number
    ctx.request_id  # what the caller named this attempt
```

`ctx.pool` keeps the full name (e.g. `jobs/blue`). A registered caller's
identity is `pool/slot#incarnation`; the request ID identifies a call, not a
member.

Context can be a regular, positional-only or keyword-only parameter. The
other parameters retain Python's binding rules, including `*args`, `**kwargs`,
defaults and rejection of duplicate arguments.

**Self-declared identity, not authentication.** In this system a member picks
its own tenure number anyway. What it buys is that the caller cannot forget to
send it or send the wrong one, and nothing more.

`request_id` differs per call by default, so logs on both sides can point at
the same attempt. If the caller identity is long, TinyRay keeps a readable
prefix, adds the identity SHA-256 and exact sequence, and remains within 200
bytes. Explicit `request_id()` values retain their existing length validation.

To give retries one name for application-level reconciliation or deduplication,
wrap the whole retry loop:

```python
with tinyray.request_id(f"commit-{batch}"):
    for _ in range(3):
        try:
            return h.commit(rows)
        except tinyray.NotDelivered:
            continue
```

A block rather than a per-call argument, because a retry is already shaped
like a block, and because a keyword would collide with the callee's own
parameter names. It is a ContextVar, so it follows `await` into tasks started
inside the block and does not leak into the one next door.

!!! note "tinyray does not do idempotence caching"
    It gives you a name; it does not deduplicate by it. The callee cannot know
    whether replaying a call is safe -- how long to keep a result, and what
    counts as "the same call", are application questions. That decision
    belongs to the caller, and the split between `NotDelivered` (definitely
    not delivered, safe to retry) and `OutcomeUnknown` (it may have run) is
    what makes it possible. If you want idempotence, use this id as the key
    and implement it.

---

## RPC batches

```python
calls = [
    tinyray.Call("assign", args=("task-1",)),
    tinyray.Call("assign", kwargs={"task": "task-2"}),
]
results = tinyray.batch(handle, calls)
results = await tinyray.abatch(handle, calls)
```

A batch contains at most 128 calls to one member. Calls run sequentially and
stop at the first failure. An empty batch is a local no-op. This amortizes one
framed TCP exchange across several operations; it is **not a transaction**.

`BatchError` contains `failed_index` (zero-based), `completed_results`, and
`cause` (`RemoteError`, `TypeError`, `AttributeError`, or `Fenced`). Earlier
items completed; the failing method may already have had side effects before
raising; later items were not invoked. Each return value is serialized before
the next item runs. Fencing is rechecked between items.

The transport timeout applies to the batch exchange, not separately to every
item. `OutcomeUnknown` means an unknown prefix, or the whole batch, may have
run. Async cancellation stops waiting, not remote execution. Nothing is
automatically retried. Old HTTP peers are rejected as incompatible endpoints;
the batch is never replayed as individual requests.

Each item receives a distinct, stable `CallContext.request_id` derived from
the batch ID and its index. Short IDs use `<batch-id>:<index>`; long IDs retain
a deterministic hash and stay within 200 characters. Pin the batch ID with
`request_id()` when the application needs to reconcile retries. Deduplication
remains the application's responsibility.

A batch occupies one concurrency slot and counts as one request in `calls`;
it is counted as failed if any item fails.

## Rust SDK

The public workspace crate `tinyray` has no Python/PyO3 dependency. Its main
types are:

- `MemberBuilder::new(registry, pool, slot)` / `Member`: join, publish state/readiness, watch, flush, and
  leave.
- `DiscoveryPool` / `Snapshot` / `MemberRef`: read the Arc-backed roster
  without copying member state, with count waits. `all(wait: bool,
  minimum: Option<usize>, timeout: Duration, filter: &T) -> Result<Vec<MemberRef>, MemberError>`
  returns ready matches; pass `Some(n)` when waiting and `None` otherwise.
- `Service` / `Router`: advertise named methods and dispatch opaque
  MessagePack payloads.
- `CallContext`: caller identity, request ID, fencing target, and a
  cancellation token that fires when the connection or server closes.
- `Client` / `Target`: raw and serde-typed synchronous/asynchronous calls with
  caller-controlled request IDs and no automatic retry.
- `RpcRuntime`: lets multiple `Client` and `Server` values share one Tokio
  worker pool. `MemberBuilder` places its client and server on the same
  four-worker runtime by default.
- `ReceivedRawReply`: use `as_bytes()` to inspect the raw payload or
  `decode<T>()` to deserialize it. Low-level requests return `ReceivedRpcReply`.
- `Server` / `ServerConfig`: standalone listener lifecycle, admission limits,
  counters, and explicit shutdown.

`Router::raw` does not deserialize application payloads. `typed` decodes the
whole payload, while `typed_arg` and `typed_no_args` use the Python-compatible
argument envelope. Batches remain one admitted request and run items
sequentially, stopping at the first failure with `batch_index`, `completed`,
and the encoded successful prefix.

The generic listener is shared with Python. A Rust `Service` future runs
directly on Tokio and never acquires the GIL or enters `spawn_blocking`.
Python `serves=` installs a `PythonService` adapter on the same listener; only
that adapter enters `spawn_blocking` and acquires the GIL.

## Exceptions

```text
TinyrayError
├── Unreachable          no answer came back
│   ├── NotDelivered     definitely not delivered -- it did not run, retry it
│   └── OutcomeUnknown   it may have run -- reconcile before replay
├── Fenced               delivered, but that seat changed hands
├── RemoteError          delivered, and the method raised (.type/.message/.traceback)
├── BatchError           an item failed; exposes its index, earlier results, and cause
├── Stale                out of contact with the registry; the roster is not trustworthy
└── SeatTaken            another tenure holds the lease or this tenure is stale

NotFound(LookupError)    nobody matched
TypeError                invalid arguments before execution, or a .returns(T) mismatch
                         after successful execution
PolicyError(ValueError)  the seat number is missing or out of range
OversizeWarning(UserWarning)     retained for existing warning filters; no longer emitted
```

**Only `NotDelivered` may be retried blindly.** `OutcomeUnknown` means the far
side may already have done it. A stable request ID helps only if the application
uses it to reconcile or deduplicate. tinyray never retries `RemoteError` for
you; only you know whether it can be redone.

`NotDelivered` needs evidence that the method could not have run, such as a
failed connect, a confirmed incomplete request write, or an explicit refusal
before dispatch. A timeout alone does not provide that evidence.

Arguments that do not fit the signature (too many positional, a required one
missing, an unknown keyword, the same parameter twice, a type mismatch) did
not run either, but that is **the caller's mistake**, so it is `TypeError`
rather than `Unreachable`: retrying the same call cannot end differently.

`NotDelivered` and `OutcomeUnknown` are both subclasses of `Unreachable`, so
existing `except Unreachable` is unaffected.

---

## Environment variables

| Variable | What it does |
|---|---|
| `TINYRAY_REGISTRY` | The registry address, `127.0.0.1:8760` by default. Exactly **one** address; `join(registry_url=)` overrides it |
| `TINYRAY_ADVERTISE` | The advertised **hostname or IP**, and nothing else. Required on a multi-homed machine, or the wrong interface may be registered |
| `TINYRAY_SLOT` / `RANK` / `SLURM_PROCID` / `OMPI_COMM_WORLD_RANK` | The seat number |

---

## The registry

```bash
tinyray --listen 127.0.0.1:8760 --ttl-ms 20000
```

`--ttl-ms` is the lease length, with a floor of 200 ms (clients beat at ttl/4,
and anything shorter expires between two beats).

**It decides two things only: how long before a member is declared gone, and
how much heartbeat traffic there is. It does not decide how quickly a change
becomes visible.** Those three used to be tied to one number -- the interval
was `ttl/4`, and that was also the upper bound on discovery latency, so "do
not declare people dead too early" fought directly with "notice things
quickly".

Now the registry **parks the answer** while it has nothing to say and returns
the moment the pool moves. A client asks to be parked for exactly the interval
it would otherwise have slept, so the number of requests is unchanged while
the answer goes from "returns on a timer" to "returns when something happens":

| ttl | Old upper bound | Measured discovery latency | Beats/s |
|---|---|---|---|
| 2 s | 500 ms | 21 ms | 2.06 |
| 8 s | 2,000 ms | 19 ms | 0.75 |
| 20 s (default) | 5,000 ms | 21 ms | 0.44 |

Publishing your own state is unaffected and always immediate (0.6 ms
measured) -- when there is something to send, the parked request in flight is
cancelled and replaced.

A caller that does not ask to be parked still gets an answer at once.

Production heartbeat connections are persistent but strictly serial: exactly
one `beat_v5` is in flight, and the next is sent only after a complete,
correlated `beat_ack`. Publication cancellation, timeout, EOF, malformed or
mis-correlated replies, registry restart, and refusal discard the connection;
the following beat connects lazily, so a late reply cannot be consumed by a
new request. The server closes a connection idle for 35 seconds. `health` and
`debug_pools` remain one-request probes.

Requests are capped at 512 KiB and replies at 64 MiB, with the declared length
checked before allocating the body. Every reply echoes `request_id`. Health
also reports cumulative accepts, active connections, and received frames for
benchmarks and diagnosis.

When both the client and the registry support paging, a full roster can span
several beats on the same connection. The registry pins one roster version;
the client exposes it only after the last page and discards a partial snapshot
on disconnect.
Paging bounds frame size, not the memory needed to store the complete roster.

| operation | reply | What it is for |
|---|---|---|
| `health` | `health_ack` | Liveness, version and protocol probe |
| `debug_pools` | `debug_pools_ack` | Each pool's version / roster / member count |
| `beat_v5` | `beat_ack` | Heartbeats, long polls and `leaving=true` goodbye |

For example, `{request_id: 8, operation: "beat_v5", payload: {pool: "jobs",
slot: 7, incarnation: 1}}` registers one seat. The `Beat` payload requires
`slot` and has no `id` or `policy`; pool deltas have no `policy` either. Member
records in a roster still carry both `id` and `slot`, with `id == slot`.

Unknown operations and malformed frames return a structured
`operation="error"` reply. A seat refusal returns a normal
`beat_ack` with `accepted=false`. A `beat_v5` for another incarnation cannot
renew or release a live holder's slot.
