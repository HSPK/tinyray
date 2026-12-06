use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(target_os = "linux")]
use std::io::{Read, Write};
use tinyray::{CallError, Client, ClientRequestCancellation, MemberBuilder, Router, ServiceError};
use tinyray_proto::rpc::{RpcReply, RpcRequest};
use tinyray_proto::wire::{decode_message, encode_message};
use tinyray_registry::state::Registry;
use tokio::net::TcpListener;

#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, FromRawFd};

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Job {
    name: String,
    step: u64,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct ContextSeen {
    caller: String,
    caller_seated: Option<bool>,
    request_id: String,
}

fn router() -> Router {
    let mut router = Router::new();
    router
        .typed_arg("echo", |_context, value: Job| async move { Ok(value) })
        .unwrap()
        .typed_no_args("context", |context| async move {
            Ok(ContextSeen {
                caller: context.caller.to_string(),
                caller_seated: context.caller_seated,
                request_id: context.request_id.to_string(),
            })
        })
        .unwrap()
        .typed_arg("sleep", |context, millis: u64| async move {
            tokio::select! {
                _ = context.cancellation.cancelled() => Err(ServiceError::Cancelled),
                _ = tokio::time::sleep(Duration::from_millis(millis)) => Ok(millis),
            }
        })
        .unwrap()
        .raw(
            "raw",
            |_context, payload| async move { Ok(payload.to_vec()) },
        )
        .unwrap()
        .typed_no_args::<(), _, _>("fail", |_context| async move {
            Err(ServiceError::remote("RustError", "expected"))
        })
        .unwrap();
    router
}

async fn registry() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let registry = Arc::new(Registry::new(Duration::from_secs(10)));
    let task = tokio::spawn(tinyray_registry::server::serve(listener, registry));
    (endpoint, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn membership_rejects_invalid_publications_without_losing_the_last_good_state() {
    use tinyray_proto::{limits::MAX_STATE, MAX_VALUE_DEPTH};

    let (registry, task) = registry().await;
    let timeout = Duration::from_secs(3);
    let member = MemberBuilder::new(registry, "valid-publication", 0)
        .join_async(timeout)
        .await
        .unwrap();
    // Escaping doubles each quote, with two more bytes for the delimiters.
    let good = "\"".repeat((MAX_STATE - 2) / 2);
    assert!(member.publish(Some(&good), true, Some(true)).unwrap());
    member.flush_async(timeout).await.unwrap();
    let version = member.stats().published_version;
    let nested = (0..=MAX_VALUE_DEPTH).fold(serde_json::Value::Null, |v, _| {
        serde_json::Value::Array(vec![v])
    });
    for (invalid, reason) in [
        (serde_json::Value::String(format!("{good}x")), "byte"),
        (nested, "depth"),
    ] {
        assert!(matches!(
            member.publish(Some(&invalid), true, Some(false)),
            Err(tinyray::MemberError::Invalid(message)) if message.contains(reason)
        ));
        assert_eq!(member.stats().published_version, version);
        assert!(!member.publish(Some(&good), true, Some(true)).unwrap());
        assert_eq!(member.members("valid-publication", true)[0].state, good);
    }
    assert!(member.publish(Some(&"new"), true, Some(true)).unwrap());
    member.flush_async(timeout).await.unwrap();
    assert_eq!(member.members("valid-publication", true)[0].state, "new");
    member.leave_async().await.unwrap();
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_merges_replaces_and_toggles_readiness_independently() {
    use serde_json::json;
    let (registry, task) = registry().await;
    let timeout = Duration::from_secs(3);
    let member = MemberBuilder::new(registry, "publisher", 0)
        .join_async(timeout)
        .await
        .unwrap();
    member
        .publish(
            Some(&json!({"cfg": {"old": 1}, "ready": false})),
            false,
            Some(true),
        )
        .unwrap();
    member
        .publish(Some(&json!({"cfg": {"new": 2}})), false, None)
        .unwrap();
    member.flush_async(timeout).await.unwrap();
    assert_eq!(
        member.members("publisher", true)[0].state,
        json!({"cfg": {"new": 2}, "ready": false})
    );
    member
        .publish(Some(&json!({"paused": true})), true, Some(false))
        .unwrap();
    member.flush_async(timeout).await.unwrap();
    assert!(member.members("publisher", true).is_empty());
    assert_eq!(
        member.members("publisher", false)[0].state,
        json!({"paused": true})
    );
    member.publish::<()>(None, false, Some(true)).unwrap();
    member.flush_async(timeout).await.unwrap();
    assert_eq!(
        member.members("publisher", true)[0].state,
        json!({"paused": true})
    );
    member.leave_async().await.unwrap();
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn membership_watch_batches_are_atomic_and_names_are_bounded_in_bytes() {
    use tinyray_proto::{limits::MAX_NAME, MAX_WATCH};

    let (registry, task) = registry().await;
    let timeout = Duration::from_secs(3);
    let member = MemberBuilder::new(registry, "watcher", 0)
        .join_async(timeout)
        .await
        .unwrap();
    let boundary = "é".repeat(MAX_NAME / 2);
    member.pool(boundary.clone()).unwrap();
    assert!(matches!(
        member.pool("a".repeat(MAX_NAME + 1)),
        Err(tinyray::MemberError::Invalid(_))
    ));
    assert!(matches!(
        member.watch(["unwanted".into(), format!("{boundary}é")]),
        Err(tinyray::MemberError::Invalid(_))
    ));
    assert!(matches!(
        member.watch((0..MAX_WATCH - 1).map(|id| format!("rejected-{id}"))),
        Err(tinyray::MemberError::Invalid(_))
    ));
    // All remaining slots are still available, and repeats use no slots.
    member
        .watch((0..MAX_WATCH - 2).flat_map(|id| [format!("kept-{id}"), format!("kept-{id}")]))
        .unwrap();
    member.watch([boundary, "watcher".into()]).unwrap();
    assert!(member.pool("one-too-many").is_err());
    member.publish(Some(&"healthy"), true, Some(true)).unwrap();
    member.flush_async(timeout).await.unwrap();
    assert_eq!(member.members("watcher", true)[0].state, "healthy");
    member.leave_async().await.unwrap();
    task.abort();
}

#[test]
fn membership_registration_cannot_spend_its_join_budget_twice() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    // The TCP handshake succeeds, but nothing replies on these connections.
    let builder = MemberBuilder::new(listener.local_addr().unwrap().to_string(), "silent", 0);
    let started = Instant::now();
    let budget = Duration::from_secs(1);
    assert!(matches!(
        builder.join(budget),
        Err(tinyray::MemberError::Timeout(_))
    ));
    let elapsed = started.elapsed();
    assert!(
        elapsed >= budget && elapsed < budget + Duration::from_millis(700),
        "{elapsed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn membership_registration_retries_with_the_remaining_join_budget() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let task = tokio::spawn(async move {
        // The one-shot beat and the loop's first beat both connect but fail.
        let first = listener.accept().await.unwrap();
        let second = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop((first, second));
        tinyray_registry::server::serve(listener, Arc::new(Registry::new(Duration::from_secs(4))))
            .await;
    });
    let member = MemberBuilder::new(endpoint, "retry", 0)
        .join_async(Duration::from_secs(3))
        .await
        .unwrap();
    assert!(member.stats().accepted);
    member.leave_async().await.unwrap();
    task.abort();
}

#[cfg(target_os = "linux")]
fn socket_links(fds: &[i32]) -> Vec<String> {
    fds.iter()
        .filter_map(|fd| std::fs::read_link(format!("/proc/self/fd/{fd}")).ok())
        .map(|path| path.to_string_lossy().into_owned())
        .filter(|path| path.starts_with("socket:["))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn member_calls_preserve_the_callers_seat_including_zero() {
    let (registry, task) = registry().await;
    for slot in [0, 3] {
        let builder = MemberBuilder::new(&registry, "jobs/blue", slot).router(router());
        let member = builder.join_async(Duration::from_secs(5)).await.unwrap();
        let target = member
            .rpc()
            .target(member.endpoint().unwrap(), member.identity());
        let who: ContextSeen = target
            .caller(member.identity())
            .call_no_args("context", "same-attempt", Duration::from_secs(2))
            .unwrap();
        assert_eq!(
            who,
            ContextSeen {
                caller: member.identity().into(),
                caller_seated: Some(true),
                request_id: "same-attempt".into(),
            }
        );
        member.leave_async().await.unwrap();
    }
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rust_member_serves_typed_raw_context_errors_and_batches() {
    let (registry, registry_task) = registry().await;
    let member = tokio::task::spawn_blocking(move || {
        MemberBuilder::new(registry, "rust-sdk", 0)
            .router(router())
            .join(Duration::from_secs(5))
            .unwrap()
    })
    .await
    .unwrap();
    member
        .publish(
            Some(&serde_json::json!({"kind": "rust"})),
            false,
            Some(true),
        )
        .unwrap();
    member.flush(Duration::from_secs(5)).unwrap();

    let client = Client::default();
    let endpoint = member.endpoint().unwrap();
    let target = member.identity().to_owned();
    let job = Job {
        name: "rollout".into(),
        step: 7,
    };
    let echoed: Job = client
        .call_arg(
            &endpoint,
            &target,
            "echo",
            "caller/3#9",
            "typed-1",
            &job,
            Duration::from_secs(2),
        )
        .unwrap();
    assert_eq!(echoed, job);
    let context: ContextSeen = client
        .call_no_args(
            &endpoint,
            &target,
            "context",
            "caller/3#9",
            "context-1",
            Duration::from_secs(2),
        )
        .unwrap();
    assert_eq!(
        context,
        ContextSeen {
            caller: "caller/3#9".into(),
            caller_seated: None,
            request_id: "context-1".into(),
        }
    );

    let raw = rmp_serde::to_vec_named(&serde_json::json!({"opaque": [1, 2, 3]})).unwrap();
    assert_eq!(
        client
            .call_raw(
                &endpoint,
                &target,
                "raw",
                "caller",
                "raw-1",
                raw.clone(),
                Duration::from_secs(2),
            )
            .unwrap(),
        raw
    );

    assert!(matches!(
        client.call_no_args::<()>(
            &endpoint,
            &target,
            "fail",
            "caller",
            "fail-1",
            Duration::from_secs(2),
        ),
        Err(CallError::Remote(error)) if error.type_name == "RustError"
    ));
    assert!(matches!(
        client.call_no_args::<()>(
            &endpoint,
            "rust-sdk/0#0",
            "context",
            "caller",
            "fenced-1",
            Duration::from_secs(2),
        ),
        Err(CallError::Fenced(_))
    ));

    #[derive(Serialize)]
    struct Batch<'a> {
        calls: Vec<BatchCall<'a>>,
    }
    #[derive(Serialize)]
    struct BatchCall<'a> {
        method: &'a str,
        args: Vec<serde_json::Value>,
        kwargs: HashMap<String, serde_json::Value>,
    }
    let batch = Batch {
        calls: vec![
            BatchCall {
                method: "echo",
                args: vec![serde_json::to_value(&job).unwrap()],
                kwargs: HashMap::new(),
            },
            BatchCall {
                method: "context",
                args: vec![],
                kwargs: HashMap::new(),
            },
        ],
    };
    let reply = client
        .request(
            RpcRequest::batch(
                "batch-1",
                "caller/3#9",
                &target,
                2,
                rmp_serde::to_vec_named(&batch).unwrap(),
            ),
            endpoint.clone(),
            Duration::from_secs(2),
        )
        .unwrap();
    assert_eq!(reply.status, tinyray::RpcStatus::Success);
    let values: Vec<serde_json::Value> = rmp_serde::from_slice(&reply.payload).unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(values[0]["name"], "rollout", "{values:?}");
    assert_eq!(values[1]["caller"], "caller/3#9", "{values:?}");

    let failed_batch = Batch {
        calls: vec![
            BatchCall {
                method: "echo",
                args: vec![serde_json::to_value(&job).unwrap()],
                kwargs: HashMap::new(),
            },
            BatchCall {
                method: "fail",
                args: vec![],
                kwargs: HashMap::new(),
            },
            BatchCall {
                method: "echo",
                args: vec![serde_json::to_value(&job).unwrap()],
                kwargs: HashMap::new(),
            },
        ],
    };
    let failed = client
        .request(
            RpcRequest::batch(
                "batch-fail",
                "caller/3#9",
                &target,
                3,
                rmp_serde::to_vec_named(&failed_batch).unwrap(),
            ),
            endpoint.clone(),
            Duration::from_secs(2),
        )
        .unwrap();
    assert_eq!(failed.status, tinyray::RpcStatus::RemoteError);
    assert_eq!((failed.batch_index, failed.completed), (Some(1), Some(1)));
    assert_eq!(
        rmp_serde::from_slice::<Vec<rmpv::Value>>(&failed.payload)
            .unwrap()
            .len(),
        1
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let members = member.members("rust-sdk", true);
        if members.len() == 1 {
            assert_eq!(
                member.pool_methods("rust-sdk"),
                vec!["context", "echo", "fail", "raw", "sleep"]
            );
            break;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    member.leave();
    registry_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rust_client_multiplexes_out_of_order_and_refuses_overload() {
    let mut config = tinyray::ServerConfig::new("127.0.0.1:0", "service/0#1");
    config.max_concurrency = Some(2);
    let mut server = tinyray::Server::start(config, Arc::new(router())).unwrap();
    let client = Client::from_current().unwrap();

    let slow = client.call_arg_async::<_, u64>(
        server.endpoint(),
        "service/0#1",
        "sleep",
        "caller",
        "slow",
        &100,
        Duration::from_secs(2),
    );
    let fast = client.call_arg_async::<_, u64>(
        server.endpoint(),
        "service/0#1",
        "sleep",
        "caller",
        "fast",
        &1,
        Duration::from_secs(2),
    );
    let (slow, fast) = tokio::join!(slow, fast);
    assert_eq!(slow.unwrap(), 100);
    assert_eq!(fast.unwrap(), 1);
    assert_eq!(client.stats().connections, 1);

    let first = client.call_arg_async::<_, u64>(
        server.endpoint(),
        "service/0#1",
        "sleep",
        "caller",
        "hold-1",
        &200,
        Duration::from_secs(2),
    );
    let second = client.call_arg_async::<_, u64>(
        server.endpoint(),
        "service/0#1",
        "sleep",
        "caller",
        "hold-2",
        &200,
        Duration::from_secs(2),
    );
    let refused = client.call_arg_async::<_, u64>(
        server.endpoint(),
        "service/0#1",
        "sleep",
        "caller",
        "refused",
        &1,
        Duration::from_secs(2),
    );
    let (first, second, refused) = tokio::join!(first, second, refused);
    assert_eq!(first.unwrap(), 200);
    assert_eq!(second.unwrap(), 200);
    assert!(matches!(refused, Err(CallError::ConcurrencyRefused(_))));
    assert_eq!(server.stats().refused, 1);

    let timed_out = client
        .call_arg_async::<_, u64>(
            server.endpoint(),
            "service/0#1",
            "sleep",
            "caller",
            "timeout",
            &100,
            Duration::from_millis(10),
        )
        .await;
    assert!(matches!(timed_out, Err(CallError::OutcomeUnknown(_))));
    tokio::time::sleep(Duration::from_millis(120)).await;
    let context: ContextSeen = client
        .call_no_args_async(
            server.endpoint(),
            "service/0#1",
            "context",
            "caller",
            "after-timeout",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(context.request_id, "after-timeout");

    let cancelled_client = client.clone();
    let cancelled_endpoint = server.endpoint().to_owned();
    let cancelled = tokio::spawn(async move {
        cancelled_client
            .call_arg_async::<_, u64>(
                cancelled_endpoint,
                "service/0#1",
                "sleep",
                "caller",
                "cancelled",
                &200,
                Duration::from_secs(2),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());
    tokio::time::sleep(Duration::from_millis(220)).await;
    assert_eq!(client.stats().in_flight, 0);
    server.close();
}

#[tokio::test(flavor = "current_thread")]
async fn cancelling_a_connect_wakes_the_next_call_on_the_same_endpoint() {
    let mut server = tinyray::Server::start(
        tinyray::ServerConfig::new("127.0.0.1:0", "cancel/0#1"),
        Arc::new(router()),
    )
    .unwrap();
    let client = Client::from_current().unwrap();
    let call = |id| {
        client.call_no_args_async::<ContextSeen>(
            server.endpoint(),
            "cancel/0#1",
            "context",
            "caller",
            id,
            Duration::from_secs(2),
        )
    };
    let mut owner = Box::pin(call("owner"));
    let mut waiter = Box::pin(call("waiter"));
    // Poll both calls before the single-threaded I/O driver can report connect readiness.
    tokio::select! {
        biased;
        _ = &mut owner => panic!("the connecting call completed on its first poll"),
        _ = &mut waiter => panic!("the waiting call completed on its first poll"),
        () = std::future::ready(()) => {}
    }
    assert_eq!(client.stats().connections_opened, 0);
    #[cfg(unix)]
    assert_eq!(client.debug_fds().len(), 1);
    drop(owner);

    assert_eq!(waiter.await.unwrap().request_id, "waiter");
    assert_eq!(call("next").await.unwrap().request_id, "next");
    server.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_client_cancellation_removes_the_waiter_synchronously() {
    let mut server = tinyray::Server::start(
        tinyray::ServerConfig::new("127.0.0.1:0", "cancel/0#1"),
        Arc::new(router()),
    )
    .unwrap();
    let client = Client::from_current().unwrap();
    let cancellation = ClientRequestCancellation::new();
    let request = RpcRequest::call(
        "external-cancel",
        "caller",
        "cancel/0#1",
        "sleep",
        rmp_serde::to_vec_named(&serde_json::json!({
            "args": [200],
            "kwargs": {},
        }))
        .unwrap(),
    );
    let calling = client.clone();
    let endpoint = server.endpoint().to_owned();
    let request_cancellation = cancellation.clone();
    let pending = tokio::spawn(async move {
        calling
            .request_cancellable_async(
                request,
                endpoint,
                Duration::from_secs(2),
                request_cancellation,
            )
            .await
    });
    let deadline = Instant::now() + Duration::from_secs(1);
    while server.stats().in_flight == 0 {
        assert!(Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    cancellation.cancel();
    assert_eq!(client.stats().in_flight, 0);
    assert!(pending.await.unwrap().is_err());
    tokio::time::sleep(Duration::from_millis(220)).await;
    let context: ContextSeen = client
        .call_no_args_async(
            server.endpoint(),
            "cancel/0#1",
            "context",
            "caller",
            "after-external-cancel",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(context.request_id, "after-external-cancel");
    server.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_transport_preserves_128_concurrent_raw_calls() {
    const CALLERS: usize = 128;
    const CALLS_PER_CALLER: usize = 64;
    const MAX_CONNECTIONS_PER_ENDPOINT: usize = 4;

    let mut server = tinyray::Server::start_on(
        &tokio::runtime::Handle::current(),
        tinyray::ServerConfig::new("127.0.0.1:0", "stress/0#1"),
        Arc::new(router()),
    )
    .unwrap();
    let client = Client::from_current().unwrap();

    let endpoint = server.endpoint().to_owned();
    let gate = Arc::new(tokio::sync::Barrier::new(CALLERS + 1));
    let mut calls = tokio::task::JoinSet::new();
    for caller in 0..CALLERS {
        let client = client.clone();
        let endpoint = endpoint.clone();
        let gate = gate.clone();
        calls.spawn(async move {
            gate.wait().await;
            for call in 0..CALLS_PER_CALLER {
                let request_id = format!("raw-{caller}-{call}");
                let mut payload = vec![caller as u8; 4096];
                payload[..8].copy_from_slice(&(call as u64).to_be_bytes());
                match client
                    .call_raw_async(
                        &endpoint,
                        "stress/0#1",
                        "raw",
                        "caller",
                        request_id.clone(),
                        payload.clone(),
                        Duration::from_secs(5),
                    )
                    .await
                {
                    Ok(reply) if reply.as_bytes() == payload => {}
                    Ok(reply) => {
                        return Err(format!(
                            "{request_id} received {} bytes for a {}-byte payload",
                            reply.len(),
                            payload.len()
                        ));
                    }
                    Err(error) => return Err(format!("{request_id}: {error}")),
                }
            }
            Ok(())
        });
    }
    gate.wait().await;
    let mut failures = Vec::new();
    while let Some(result) = calls.join_next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => failures.push(error),
            Err(error) => failures.push(format!("caller task failed: {error}")),
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");

    let stats = client.stats();
    assert!(
        stats.connections <= MAX_CONNECTIONS_PER_ENDPOINT,
        "live connections exceeded the endpoint bound: {stats:?}"
    );
    assert!(
        stats.connections_opened <= MAX_CONNECTIONS_PER_ENDPOINT as u64,
        "connection churn exceeded the endpoint bound: {stats:?}"
    );
    server.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_raw_128_way_multiplexing_keeps_frame_boundaries() {
    let pong = Arc::new(rmp_serde::to_vec_named("pong").unwrap());
    let mut router = Router::new();
    router
        .raw("ping_raw", {
            let pong = pong.clone();
            move |_context, _payload| {
                let pong = pong.clone();
                async move {
                    tokio::task::yield_now().await;
                    Ok(pong.as_ref().clone())
                }
            }
        })
        .unwrap();
    let mut server = tinyray::Server::start_on(
        &tokio::runtime::Handle::current(),
        tinyray::ServerConfig::new("127.0.0.1:0", "frame-race/0#1"),
        Arc::new(router),
    )
    .unwrap();
    let client = Client::from_current().unwrap();
    let endpoint = server.endpoint().to_owned();
    let gate = Arc::new(tokio::sync::Barrier::new(129));
    let sequence = Arc::new(AtomicU64::new(1));
    let no_args = Arc::new(
        rmp_serde::to_vec_named(&serde_json::json!({
            "args": [],
            "kwargs": {},
        }))
        .unwrap(),
    );
    let mut callers = Vec::new();
    for _ in 0..128 {
        let client = client.clone();
        let endpoint = endpoint.clone();
        let gate = gate.clone();
        let sequence = sequence.clone();
        let no_args = no_args.clone();
        let expected = pong.clone();
        callers.push(tokio::spawn(async move {
            gate.wait().await;
            for _ in 0..64 {
                let request_id = sequence.fetch_add(1, Ordering::Relaxed);
                let reply = client
                    .call_raw_async(
                        &endpoint,
                        "frame-race/0#1",
                        "ping_raw",
                        "caller",
                        format!("frame-{request_id}"),
                        no_args.as_ref().clone(),
                        Duration::from_secs(5),
                    )
                    .await
                    .unwrap();
                assert_eq!(reply.as_bytes(), expected.as_slice());
            }
        }));
    }
    gate.wait().await;
    for caller in callers {
        caller.await.unwrap();
    }
    assert!(client.stats().connections <= 4);
    server.close();
}

#[test]
#[cfg(target_os = "linux")]
fn fork_closes_a_connect_in_progress_rust_client_socket() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    assert_eq!(unsafe { libc::listen(listener.as_raw_fd(), 0) }, 0);
    listener
        .set_nonblocking(false)
        .expect("blocking accept for the test");
    let endpoint = listener.local_addr().unwrap().to_string();
    let filler = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let client = Client::default();
    let calling = client.clone();
    let endpoint_for_call = endpoint.clone();
    let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
    let caller = std::thread::spawn(move || {
        let result = calling.call_no_args::<String>(
            endpoint_for_call,
            "pending/0#1",
            "ping",
            "caller",
            "pending-connect",
            Duration::from_secs(10),
        );
        let _ = result_tx.send(result);
    });

    let deadline = Instant::now() + Duration::from_secs(3);
    let inherited = loop {
        let links = socket_links(&client.debug_fds());
        if !links.is_empty() {
            break links;
        }
        assert!(
            Instant::now() < deadline,
            "pending connect fd was never tracked"
        );
        std::thread::sleep(Duration::from_millis(5));
    };
    assert!(
        !caller.is_finished(),
        "connect completed before backlog saturation"
    );

    let mut result_pipe = [0; 2];
    assert_eq!(
        unsafe { libc::pipe2(result_pipe.as_mut_ptr(), libc::O_CLOEXEC) },
        0
    );
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0);
    if pid == 0 {
        unsafe {
            libc::close(result_pipe[0]);
        }
        let child_result = client.call_no_args::<String>(
            &endpoint,
            "pending/0#1",
            "ping",
            "child",
            "child-after-fork",
            Duration::from_millis(10),
        );
        assert!(matches!(child_result, Err(CallError::NotDelivered(_))));
        let leaked = inherited
            .iter()
            .filter(|inode| {
                std::fs::read_dir("/proc/self/fd")
                    .unwrap()
                    .filter_map(Result::ok)
                    .filter_map(|entry| std::fs::read_link(entry.path()).ok())
                    .any(|path| path.to_string_lossy() == inode.as_str())
            })
            .cloned()
            .collect::<Vec<_>>();
        let encoded = format!("{leaked:?}");
        let mut writer = unsafe { std::fs::File::from_raw_fd(result_pipe[1]) };
        writer.write_all(encoded.as_bytes()).unwrap();
        writer.flush().unwrap();
        unsafe { libc::_exit(0) };
    }
    unsafe {
        libc::close(result_pipe[1]);
    }
    let mut reader = unsafe { std::fs::File::from_raw_fd(result_pipe[0]) };
    let mut child_result = String::new();
    reader.read_to_string(&mut child_result).unwrap();
    let mut status = 0;
    unsafe {
        libc::waitpid(pid, &mut status, 0);
    }
    assert_eq!(child_result, "[]");
    assert!(inherited
        .iter()
        .all(|inode| std::path::Path::new("/proc/self/fd")
            .read_dir()
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|entry| std::fs::read_link(entry.path()).ok())
            .any(|path| path.to_string_lossy() == inode.as_str())));

    let (first, _) = listener.accept().unwrap();
    drop(first);
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut connection = loop {
        match listener.accept() {
            Ok((connection, _)) => break connection,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "parent pending connect did not finish"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("accept failed: {error}"),
        }
    };
    let mut prefix = [0u8; 4];
    connection.read_exact(&mut prefix).unwrap();
    let mut body = vec![0; u32::from_be_bytes(prefix) as usize];
    connection.read_exact(&mut body).unwrap();
    let request: RpcRequest = decode_message(&body).unwrap();
    let reply = RpcReply::success(request.request_id, rmp_serde::to_vec_named("pong").unwrap());
    let body = encode_message(&reply, tinyray_proto::rpc::MAX_RPC_FRAME_BYTES).unwrap();
    connection
        .write_all(&(body.len() as u32).to_be_bytes())
        .unwrap();
    connection.write_all(&body).unwrap();
    assert_eq!(
        result_rx
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap(),
        "pong"
    );
    caller.join().unwrap();
    drop(connection);
    drop(filler);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rust_service_shutdown_cancels_handlers_and_client_reconnects_after_restart() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut router = Router::new();
    router
        .typed_no_args("wait", {
            let cancelled = cancelled.clone();
            move |context| {
                let cancelled = cancelled.clone();
                async move {
                    context.cancellation.cancelled().await;
                    cancelled.store(true, Ordering::Release);
                    Err::<(), _>(ServiceError::Cancelled)
                }
            }
        })
        .unwrap()
        .typed_no_args("ping", |_context| async move { Ok("pong") })
        .unwrap();
    let mut server = tinyray::Server::start(
        tinyray::ServerConfig::new("127.0.0.1:0", "restart/0#1"),
        Arc::new(router),
    )
    .unwrap();
    let endpoint = server.endpoint().to_owned();
    let client = Client::from_current().unwrap();
    let waiting_client = client.clone();
    let waiting_endpoint = endpoint.clone();
    let waiting = tokio::spawn(async move {
        waiting_client
            .call_no_args_async::<()>(
                waiting_endpoint,
                "restart/0#1",
                "wait",
                "caller",
                "wait-1",
                Duration::from_secs(5),
            )
            .await
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while server.stats().in_flight == 0 {
        assert!(Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    tokio::task::spawn_blocking(move || server.close())
        .await
        .unwrap();
    assert!(cancelled.load(Ordering::Acquire));
    assert!(matches!(
        waiting.await.unwrap(),
        Err(CallError::OutcomeUnknown(_)) | Err(CallError::Internal(_))
    ));

    let mut replacement_router = Router::new();
    replacement_router
        .typed_no_args("ping", |_context| async move { Ok("pong") })
        .unwrap();
    let mut replacement = tinyray::Server::start(
        tinyray::ServerConfig::new(endpoint.clone(), "restart/0#1"),
        Arc::new(replacement_router),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut attempt = 0;
    loop {
        attempt += 1;
        match client
            .call_no_args_async::<String>(
                &endpoint,
                "restart/0#1",
                "ping",
                "caller",
                format!("restart-{attempt}"),
                Duration::from_millis(200),
            )
            .await
        {
            Ok(response) => {
                assert_eq!(response, "pong");
                break;
            }
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(10)).await
            }
            Err(error) => panic!("client did not reconnect after restart: {error}"),
        }
    }
    replacement.close();
}

#[test]
fn concurrent_member_leaves_wait_for_handler_cleanup() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (registry, task) = runtime.block_on(registry());
    let budget = Duration::from_secs(3);
    for handler_initiates in [false, true] {
        let owner = Arc::new(std::sync::Mutex::new(
            std::sync::Weak::<tinyray::Member>::new(),
        ));
        let release = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(AtomicBool::new(false));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (left_tx, left_rx) = std::sync::mpsc::channel();
        let (cancelled_tx, cancelled_rx) = std::sync::mpsc::channel();
        let mut router = Router::new();
        router
            .raw("hold", {
                let owner = owner.clone();
                let release = release.clone();
                let finished = finished.clone();
                move |context, _| {
                    let owner = owner.clone();
                    let release = release.clone();
                    let finished = finished.clone();
                    let entered = entered_tx.clone();
                    let left = left_tx.clone();
                    let cancelled = cancelled_tx.clone();
                    async move {
                        entered.send(()).unwrap();
                        if !handler_initiates {
                            context.cancellation.cancelled().await;
                        }
                        let member = owner.lock().unwrap().upgrade().unwrap();
                        member.leave();
                        left.send(()).unwrap();
                        context.cancellation.cancelled().await;
                        cancelled.send(()).unwrap();
                        release.notified().await;
                        finished.store(true, Ordering::Release);
                        Ok(vec![])
                    }
                }
            })
            .unwrap();
        let member = Arc::new(
            MemberBuilder::new(&registry, "concurrent-leave", 0)
                .router(router)
                .join(budget)
                .unwrap(),
        );
        *owner.lock().unwrap() = Arc::downgrade(&member);
        let call = std::thread::spawn({
            let member = member.clone();
            move || {
                Client::default().call_raw(
                    member.endpoint().unwrap(),
                    member.identity(),
                    "hold",
                    "caller",
                    "held",
                    vec![],
                    budget,
                )
            }
        });
        entered_rx.recv_timeout(budget).unwrap();
        if handler_initiates {
            left_rx.recv_timeout(budget).unwrap();
        }
        let leave = |member: Arc<tinyray::Member>| {
            let (done, returned) = std::sync::mpsc::channel();
            let thread = std::thread::spawn(move || {
                member.leave();
                done.send(()).unwrap();
            });
            (thread, returned)
        };
        let (first, first_rx) = leave(member.clone());
        if !handler_initiates {
            left_rx.recv_timeout(budget).unwrap();
        }
        cancelled_rx.recv_timeout(budget).unwrap();
        let (second, second_rx) = leave(member);
        let first_returned = first_rx.recv_timeout(Duration::from_millis(100)).is_ok();
        let second_returned = second_rx.recv_timeout(Duration::from_millis(100)).is_ok();
        release.notify_one();
        first.join().unwrap();
        second.join().unwrap();
        assert!(call.join().unwrap().is_err());
        assert!(finished.load(Ordering::Acquire));
        assert!(
            !first_returned,
            "first leave returned before handler cleanup"
        );
        assert!(
            !second_returned,
            "second leave returned before handler cleanup"
        );
    }
    task.abort();
}

#[test]
fn handler_can_initiate_its_own_server_shutdown() {
    let owner = Arc::new(std::sync::Mutex::new(None::<tinyray::Server>));
    let (returned, result) = std::sync::mpsc::channel();
    let mut router = Router::new();
    router
        .typed_no_args("stop", {
            let owner = Arc::downgrade(&owner);
            move |_| {
                let owner = owner.upgrade().unwrap();
                let returned = returned.clone();
                async move {
                    owner.lock().unwrap().as_mut().unwrap().close();
                    returned.send(()).unwrap();
                    Ok(())
                }
            }
        })
        .unwrap();
    let server = tinyray::Server::start(
        tinyray::ServerConfig::new("127.0.0.1:0", "self-shutdown"),
        Arc::new(router),
    )
    .unwrap();
    let endpoint = server.endpoint().to_string();
    *owner.lock().unwrap() = Some(server);
    let client = Client::new(Default::default()).unwrap();
    let _ = client.call_no_args::<()>(
        &endpoint,
        "self-shutdown",
        "stop",
        "test",
        "stop-1",
        Duration::from_secs(2),
    );
    result.recv_timeout(Duration::from_secs(2)).unwrap();
    owner.lock().unwrap().take().unwrap().close();
    std::net::TcpListener::bind(endpoint).unwrap();
}
