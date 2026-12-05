# Examples

Every file runs on its own with no arguments. Its registry binds an ephemeral
port and reports the address before any roles start. The restart example reuses
that address. Each driver cleans up its own child processes.

```bash
maturin develop --release      # the registry ships in the wheel
python examples/01_hello_world.py
```

The Rust-only embedded service/client example uses the same registry and
method wire protocol:

```bash
cargo run --release -p tinyray --example rust_service -- \
  127.0.0.1:8760 rust-workers 0 1
```

## Start here

| | What it shows |
|---|---|
| [01_hello_world](01_hello_world.py) | The smallest thing that works: one process serves a method, another finds it and calls it |
| [09_error_taxonomy](09_error_taxonomy.py) | Six different failures told apart, and the retry rule for each |
| [15_native_rpc](15_native_rpc.py) | Inspect method and registry frames directly with sockets and MessagePack |
| [21_blobref](21_blobref.py) | Explicit same-host 16 MiB memfd payload, read-only mapping, and retention after sender close |

## The four kinds of member

| | What it shows |
|---|---|
| [02_weight_rollout](02_weight_rollout.py) | Readiness routes requests; the handler checks installed weights even for calls through an old handle |
| [03_shard_router](03_shard_router.py) | `stateful`: reaching the wrong seat corrupts data, so an empty seat raises |
| [04_singleton_leader](04_singleton_leader.py) | Election with `exclusive=True`, and why the default is the opposite |
| [17_two_layer_dp](17_two_layer_dp.py) | `collective` inside `stateful`: losing a rank ends one group, not the job |

## Failure, and what it costs

| | What it shows |
|---|---|
| [06_fencing](06_fencing.py) | The process that came back, still listening, and why tenure numbers exist |
| [07_registry_restart](07_registry_restart.py) | The registry killed: lookups and calls carry on, the roster refills itself |
| [08_leaving_vs_dying](08_leaving_vs_dying.py) | 456 ms to notice a goodbye, 1,664 ms to notice a kill |
| [14_gil_heartbeat](14_gil_heartbeat.py) | What actually starves a Python heartbeat, measured — the one reason for Rust |
| [20_restart_supervisor](20_restart_supervisor.py) | Restart policy is per pool, because the three groups die differently |

## Calling

| | What it shows |
|---|---|
| [11_async_collector](11_async_collector.py) | asyncio on both sides, coroutines on the loop that was already there |
| [12_typed_payloads](12_typed_payloads.py) | Annotations are the schema, nested containers included |
| [13_timeouts](13_timeouts.py) | Per-call budgets, and why the modifier is not a keyword argument |

## Rounds

| | What it shows |
|---|---|
| [05_elastic_dp](05_elastic_dp.py) | Rebuilding with `epoch(min=)`, and why the first round must be strict |
| [dataloader_to_trainer](dataloader_to_trainer.py) | A 4 MB batch and a short handover note. Ranks acknowledge all steps in shared storage before anyone leaves the round. |

## Shape and scale

| | What it shows |
|---|---|
| [10_backpressure](10_backpressure.py) | Refusing work instead of queueing it into staleness |
| [16_cross_node](16_cross_node.py) | Advertising an address peers can reach, with no loopback fallback |
| [18_observability](18_observability.py) | Everything worth looking at when something is wrong |
| [19_pool_size_guard](19_pool_size_guard.py) | Registry RSS at a verified load: every member has registered and every watcher has observed the full roster before sampling |

## Whole systems

| | What it shows |
|---|---|
| [async_rl_fleet](async_rl_fleet.py) | One agent crashes holding DP 0's first lease. The fleet verifies that the dispatcher reclaims it and every task contributes exactly one result. |
| [agent_pool/](agent_pool/) | Ownership and reclaim use the worker's membership identity, not its display name. Each dispatch also has its own token, so a late result cannot win. |

## Notes

`_harness.py` is shared plumbing so no example repeats forty lines of process
bookkeeping. It is not part of the API.

Several examples deliberately keep a hazard visible rather than tidying it
away — a round that must not be opened with `min=`, an empty pool that means
two opposite things, a lease that also sets how fast a change propagates. Those
comments are the point of the file.
