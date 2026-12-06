use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tinyray::{MemberBuilder, MemberError};
use tinyray_registry::state::Registry;
use tokio::net::TcpListener;

async fn registry() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let registry = Arc::new(Registry::new(Duration::from_secs(10)));
    let task = tokio::spawn(tinyray_registry::server::serve(listener, registry));
    (endpoint, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_discovery_views_filter_freeze_wait_and_track_replacements() {
    let (endpoint, registry) = registry().await;
    let observer = MemberBuilder::new(&endpoint, "observer", 0)
        .join_async(Duration::from_secs(5))
        .await
        .unwrap();
    let workers = observer.pool("workers").unwrap();

    let first = MemberBuilder::new(&endpoint, "workers", 0)
        .join_async(Duration::from_secs(5))
        .await
        .unwrap();
    first
        .publish(Some(&json!({"role": "gpu", "step": 1})), false, Some(true))
        .unwrap();
    first.flush_async(Duration::from_secs(5)).await.unwrap();

    let frozen = workers
        .wait_count_async(1, &json!({"role": "gpu"}), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(frozen.len(), 1);
    let first_ref = frozen.slot(0).unwrap();
    let first_identity = first_ref.identity();
    assert_eq!(first_ref.state, json!({"role": "gpu", "step": 1}));
    assert_eq!(
        frozen.get(&first_identity).unwrap().identity(),
        first_identity
    );
    assert!(matches!(
        workers.all(true, None, Duration::ZERO, &json!({})),
        Err(MemberError::Invalid(_))
    ));
    assert!(matches!(
        workers.all(true, Some(1), Duration::ZERO, &json!({"role": "cpu"})),
        Err(MemberError::Timeout(_))
    ));
    assert_eq!(
        workers
            .all(true, Some(1), Duration::ZERO, &json!({"role": "gpu"}))
            .unwrap()[0]
            .identity(),
        first_identity
    );
    assert_eq!(workers.count(&json!({"role": "gpu"}), true).unwrap(), 1);
    assert_eq!(workers.count(&json!({"role": "cpu"}), true).unwrap(), 0);
    assert_eq!(
        workers
            .snapshot_where(&json!({"step": 999}), true)
            .unwrap()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        workers
            .pick(&json!({"role": "gpu"}), true)
            .unwrap()
            .unwrap()
            .identity(),
        first_identity
    );

    first.leave_async().await.unwrap();
    assert_eq!(frozen.len(), 1);
    assert_eq!(frozen.slot(0).unwrap().identity(), first_identity);

    let waiting_pool = workers.clone();
    let replacement = tokio::spawn(async move {
        waiting_pool
            .wait_count_async(1, &json!({"step": 2}), Duration::from_secs(5))
            .await
    });
    let second = MemberBuilder::new(&endpoint, "workers", 0)
        .join_async(Duration::from_secs(5))
        .await
        .unwrap();
    let updated = json!({"role": "gpu", "step": 2});
    second.publish(Some(&updated), false, Some(true)).unwrap();
    second.flush_async(Duration::from_secs(5)).await.unwrap();
    let ready = replacement.await.unwrap().unwrap();
    assert_eq!(ready.get(second.identity()).unwrap().state, updated);
    assert!(ready.get(&first_identity).is_none());
    let members = workers.all(false, None, Duration::ZERO, &updated).unwrap();
    assert_eq!(members.len(), 1);
    let second_identity = members[0].identity();
    assert_eq!(second_identity, second.identity());
    assert_ne!(second_identity, first_identity);
    second.leave_async().await.unwrap();
    assert_eq!(members[0].identity(), second_identity);
    observer.leave_async().await.unwrap();
    registry.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observer_leave_closes_pending_and_future_discovery_waits() {
    let (endpoint, registry) = registry().await;
    let budget = Duration::from_secs(5);
    let observer = MemberBuilder::new(&endpoint, "observer", 0)
        .join_async(budget)
        .await
        .unwrap();
    let peer = MemberBuilder::new(&endpoint, "workers", 0)
        .join_async(budget)
        .await
        .unwrap();
    peer.publish(Some(&json!({})), false, Some(true)).unwrap();
    let pool = observer.pool("workers").unwrap();
    let filter = json!({});
    let frozen = pool.wait_count_async(1, &filter, budget).await.unwrap();
    assert!(matches!(
        pool.all(true, None, Duration::ZERO, &filter),
        Err(MemberError::Invalid(_))
    ));

    let pending_pool = pool.clone();
    let (starting, started) = tokio::sync::oneshot::channel();
    let sync = tokio::task::spawn_blocking(move || {
        starting.send(()).unwrap();
        pending_pool.wait_count(2, &json!({}), budget)
    });
    started.await.unwrap();
    let pending = pool.wait_count_async(2, &filter, budget);
    tokio::pin!(pending);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut pending)
            .await
            .is_err()
    );
    observer.leave_async().await.unwrap();
    let (blocked, asynchronous) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(sync, pending)
    })
    .await
    .expect("leaving must wake both waiters");
    assert!(matches!(blocked.unwrap(), Err(MemberError::Closed)));
    assert!(matches!(asynchronous, Err(MemberError::Closed)));

    // The target did not leave: frozen views stay readable, but even an
    // already-satisfied condition cannot start a new wait on the old observer.
    assert_eq!(frozen.get(peer.identity()).unwrap().slot, Some(0));
    assert!(matches!(
        pool.wait_count(1, &filter, Duration::ZERO),
        Err(MemberError::Closed)
    ));
    assert!(matches!(
        pool.all(true, Some(1), Duration::ZERO, &filter),
        Err(MemberError::Closed)
    ));
    peer.leave_async().await.unwrap();
    registry.abort();
}

#[test]
fn unconfirmed_flush_wakes_closed_on_leave() {
    let budget = Duration::from_secs(5);
    let registry_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (endpoint, _) = registry_rt.block_on(registry());
    let member = Arc::new(
        MemberBuilder::new(endpoint, "worker", 0)
            .join(budget)
            .unwrap(),
    );
    member.flush(budget).unwrap();
    drop(registry_rt); // No publication after this point can be acknowledged.
    member
        .publish(Some(&json!({"step": 2})), false, Some(true))
        .unwrap();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let waiter = member.flush_async(budget);
        tokio::pin!(waiter);
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut waiter)
            .await
            .is_err());
        let leaving = member.clone();
        let leave = tokio::task::spawn_blocking(move || leaving.leave());
        let result = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .unwrap();
        assert!(matches!(result, Err(MemberError::Closed)));
        leave.await.unwrap();
    });
    assert!(matches!(
        member.flush(Duration::ZERO),
        Err(MemberError::Closed)
    ));
}
