use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tinyray::{Client, MemberBuilder, MemberError, Router};
use tinyray_proto::rpc::{RpcRequest, RpcStatus};
use tinyray_registry::state::Registry;
use tokio::net::TcpListener;
use tokio::sync::Notify;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn member_takeover_fences_remaining_batch_items_and_returns_completed_results() {
    let timeout = Duration::from_secs(5);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let registry = tokio::spawn(tinyray_registry::server::serve(
        listener,
        Arc::new(Registry::new(timeout)),
    ));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut router = Router::new();
    router
        .typed_no_args("work", {
            let entered = entered.clone();
            let release = release.clone();
            let calls = calls.clone();
            move |_| {
                let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
                let entered = entered.clone();
                let release = release.clone();
                async move {
                    if first {
                        entered.notify_one();
                        tokio::time::timeout(timeout, release.notified())
                            .await
                            .unwrap();
                    }
                    Ok("done")
                }
            }
        })
        .unwrap();
    let seat = || {
        MemberBuilder::new(&endpoint, "workers")
            .policy("stateful")
            .slot(0)
    };
    let old = seat()
        .incarnation(1)
        .router(router)
        .join_async(timeout)
        .await
        .unwrap();
    let item = json!({"method": "work", "args": [], "kwargs": {}});
    let request = RpcRequest::batch(
        "one",
        "caller",
        old.identity(),
        2,
        rmp_serde::to_vec_named(&json!({"calls": [item, item]})).unwrap(),
    );
    let target = old.endpoint().unwrap();
    let batch = tokio::spawn(async move {
        Client::from_current()
            .unwrap()
            .request_async(request, target, timeout)
            .await
    });
    tokio::time::timeout(timeout, entered.notified())
        .await
        .unwrap();
    let new = seat().incarnation(2).join_async(timeout).await.unwrap();
    old.set_ready(true);
    assert!(matches!(
        old.flush_async(timeout).await,
        Err(MemberError::Refused(_))
    ));
    release.notify_one();

    let reply = batch.await.unwrap().unwrap();
    assert_eq!(reply.status, RpcStatus::Fenced);
    assert_eq!(reply.batch_index, Some(1));
    assert_eq!(reply.completed, Some(1));
    assert_eq!(
        rmp_serde::from_slice::<Vec<String>>(&reply.payload).unwrap(),
        ["done"]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    old.leave_async().await.unwrap();
    new.leave_async().await.unwrap();
    registry.abort();
}
