# tinyray

*[中文](README.zh-CN.md)*

**A phone book and a roll call.** A membership layer for asynchronous ML jobs.

It starts no processes, allocates no GPUs and moves no tensors. It answers
three questions: **who is here, are they still alive, and who should I talk
to?**

```python
import tinyray

me = tinyray.join("engine", slot=0)
me.publish({"model_version": 17}, ready=True)

engine = tinyray.pool("engine").pick(model_version=17)
print(engine.identity)
```

Every member has a numbered seat. Give concurrent workers in the same pool
different slots; gaps are fine. Python can also read the slot from a launcher
(`TINYRAY_SLOT`, `RANK`, etc.). No policy is needed to serve methods or form a round.
A restart cannot displace an unexpired lease. A newer tenure can join once
the holder says goodbye or its lease expires. Expiry means the registry did
not receive a renewal, not that the process is dead.

## What it does

Reporting in, leases, a local roster cache and lookup -- plus a call layer:

```python
class Collector:
    def assign(self, task: str) -> dict:
        return {"took": task}


me = tinyray.join("collector", slot=0, serves=Collector())
me.publish(ready=True)

# in another process
caller = tinyray.join("driver", slot=0)
tinyray.pool("collector").slot(0).assign("task-7")
await tinyray.apool("collector").slot(0).assign("task-7")
```

From 0.18, both method calls and registry traffic use native persistent TCP.
Endpoints are bare `host:port`; every message is a big-endian `u32` length
followed by MessagePack. There is no HTTP/JSON compatibility listener.
Registry protocol v5 is a hard cut: upgrade the registry and all workers
together. A v5 client cannot join an older registry, or vice versa.

```text
call  = {v: 1, id, from, to, op: "call", method, body: <MessagePack bytes>}
batch = {v: 1, id, from, to, op: "batch", batch: count, body: <MessagePack bytes>}
reply = {v: 1, id, status, body: <MessagePack bytes>, error?, batch_index?, completed?}
```

Rust owns framing, persistent connection pooling, correlation and admission;
Python owns standard dataclass and typed-container conversion. See
[`examples/15_native_rpc.py`](examples/15_native_rpc.py) for a raw socket probe.
Method frames are capped at 32 MiB each. Connection and in-flight frame counts
are bounded, but concurrent frames do not share a byte budget.

The launcher supplies `RANK` and `WORLD_SIZE`. Only the rank identifies a seat;
the application uses its worker count to wait for trainers and agree on a group:

```python
me = tinyray.join("trainer", slot=RANK)
me.publish(ready=True)

trainers = tinyray.pool("trainer")
members = trainers.all(wait=True, min=WORLD_SIZE)
# Launcher-provided rendezvous: fail unless all ranks agree for this attempt.
require_agreed_roster(round_id, RANK, [h.identity for h in members], WORLD_SIZE)
pg = build_process_group(members)
```

`members` is an ordinary list, not a freshness or validity check. Comparing
`trainers.all()` with it later detects changes in the ready identities this
process sees, including a new incarnation in the same seat.

## Documentation

**<https://hspk.github.io/tinyray/>**

| Document | What is in it |
|---|---|
| [Getting started](docs/en/getting-started.md) | Ten minutes, from install to two processes calling each other |
| [API reference](docs/en/api.md) | The whole surface, written against the implementation |
| [Benchmarks](docs/en/bench.md) | What it costs, measured, and the traps in measuring it |

The design notes -- the problem, why existing tools do not fit, and the
reasoning behind the API -- are in Chinese only:
[为什么](docs/01-why.md) and [是什么](docs/02-design.md).

## Install

```bash
pip install tinyray                    # the registry ships in the wheel
tinyray --listen 127.0.0.1:8760
```

If the installed wheel predates registry v5, build from this checkout as
shown below before trying these examples.

## Development

```bash
cargo build --release          # needs rustup's rustc; the system one is too old
maturin develop --release
pytest tests/ -q               # the default set
pytest tests/ -q -m examples   # the examples, a few minutes
cargo test --workspace         # the registry and the wire types
python bench.py                # the benchmark suite
python bench.py --check        # compare against the recorded baseline
python mutation_check.py       # put each bug back and prove a test goes red
mkdocs serve                   # the docs site, needs pip install mkdocs-material
```

Python tests are grouped by subsystem:

| Directory | Coverage |
|---|---|
| `tests/membership/` | Joining, readiness, seats, identity, cleanup and fork ownership |
| `tests/discovery/` | Cached lookups, filters, subscriptions and waiting |
| `tests/collectives/` | Registry roster fingerprints |
| `tests/registry/` | Wire contracts, admission, leases, ordering and network recovery |
| `tests/rpc/` | Calling, validation, framed transport, payloads, concurrency and call statistics |
| `tests/examples/` | Example programs and their domain logic |
| `tests/project/` | Public API, documentation and CI contracts |

Shared fixtures live in `tests/conftest.py`; registry processes and network
proxies live in `tests/support/`. Regression cases belong beside the feature
they protect, not in milestone or review-specific files. Select a subsystem
with, for example, `pytest tests/rpc/ -q`. Rust tests remain in their crates.

## How it is built

The Rust workspace is split into fork-safe runtime primitives (`tinyray-core`),
shared wire types (`tinyray-proto`), native membership/cache machinery
(`tinyray-membership`), the registry (`tinyray-registry`), the public Rust SDK
(`tinyray`), and a thin PyO3 adapter (`tinyray-client`). The ergonomic Python
API and Python-specific type semantics live in `python/tinyray/`.

Rust applications can also embed the public `tinyray` crate directly. Its
`MemberBuilder`, `DiscoveryPool`, `Snapshot`, `Router`, `Service`,
`Client`, and `Target` APIs use the same registry, Arc-backed discovery cache,
event-driven waits, and multiplexed MessagePack transport without Python or PyO3; see
[`crates/tinyray/examples/rust_service.rs`](crates/tinyray/examples/rust_service.rs).

Every behaviour in here was measured before it was changed, and every one of
them has an entry in `mutation_check.py` -- put the bug back, and a named test
goes red. A test that cannot fail is not a test.
