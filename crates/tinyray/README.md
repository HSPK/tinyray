# tinyray Rust SDK

`tinyray` embeds the native registry membership and multiplexed method RPC
protocol without Python or PyO3.

```rust
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tinyray::{Client, MemberBuilder, Router};

#[derive(Deserialize, Serialize)]
struct Job {
    step: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut router = Router::new();
    router.typed_arg("run", |context, job: Job| async move {
        println!("{} {}", context.caller, context.request_id);
        Ok(Job { step: job.step + 1 })
    })?;

    let member = MemberBuilder::new("127.0.0.1:8760", "workers", 0)
        .router(router)
        .join_async(Duration::from_secs(15))
        .await?;
    member.publish(Some(&serde_json::json!({"language": "rust"})), false, Some(true))?;
    member.flush_async(Duration::from_secs(5)).await?;

    let client = Client::from_current()?;
    let target = client
        .target(member.endpoint().unwrap(), member.identity())
        .caller("driver/0#1");
    let answer: Job =
        target.call_arg_async("run", "job-1", &Job { step: 4 }, Duration::from_secs(2)).await?;
    assert_eq!(answer.step, 5);

    member.leave_async().await?;
    Ok(())
}
```

`Router::raw` receives the opaque application MessagePack bytes as
`Arc<[u8]>`. `typed`, `typed_arg`, and `typed_no_args` opt into serde decoding.
Requests are never retried automatically; callers own request IDs and retry
policy. A member-backed router checks ownership before each batch item; a
confirmed loss of ownership stops the batch and returns `Fenced` with the
already completed prefix.

`Server::start_on` borrows the runtime, not the listener. Dropping that server
initiates shutdown without blocking the runtime thread. To wait for active
handlers to drain, explicitly call `close()` on a blocking thread while the
runtime is still running.

Every registered member has a slot, including slot zero. Slots can have gaps;
registration does not declare a worker count. While a member's lease is
live, only the current incarnation can renew it. A newer incarnation can join
after an orderly goodbye or TTL expiry, without waiting for a registry sweep.
Expiry is not proof of process death: a partitioned holder can still be running.
When using
`member.rpc()`, pass `member.identity()` as the caller to set
`CallContext.caller_seated` to `Some(true)`. String-only callers leave it
unset. Neither the caller string nor the request ID is rewritten.

`DiscoveryPool::all(wait: bool, minimum: Option<usize>, timeout: Duration,
filter: &T) -> Result<Vec<MemberRef>, MemberError>` returns all ready matches.
For example, `pool.all(true, Some(2), Duration::from_secs(30), &filter)?`
waits until at least two match. With `true`, an explicit `Some(n)` is
required. With `false`, pass `None` to read without
waiting for a count. The vector reflects the local cache; it does not track
later changes, certify freshness, or establish agreement among participants.

`member.publish(Some(&state), replace, ready)` publishes state and readiness
atomically. Use `false` to merge top-level object keys or `true` to replace the
entire serializable value. `ready: None` preserves readiness; for a readiness-only
change use `member.publish::<()>(None, false, Some(false))?`.

Method RPC frames are limited to 32 MiB. For larger objects, pass a storage
key or URI and let the application fetch the data separately.
