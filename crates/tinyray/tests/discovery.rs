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
    let observer = MemberBuilder::new(&endpoint, "observer")
        .join_async(Duration::from_secs(5))
        .await
        .unwrap();
    let workers = observer.pool("workers").unwrap();

    let first = MemberBuilder::new(&endpoint, "workers")
        .policy("stateful")
        .slot(0)
        .size(1)
        .join_async(Duration::from_secs(5))
        .await
        .unwrap();
    first.ready(&json!({"role": "gpu", "step": 1})).unwrap();
    first.flush_async(Duration::from_secs(5)).await.unwrap();

    let frozen = workers
        .wait_count_async(1, &json!({"role": "gpu"}), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(frozen.len(), 1);
    assert_eq!(frozen.fingerprint(), frozen.roster());
    let first_ref = frozen.slot(0).unwrap();
    let first_identity = first_ref.identity();
    assert_eq!(first_ref.state, json!({"role": "gpu", "step": 1}));
    assert_eq!(
        frozen.get(&first_identity).unwrap().identity(),
        first_identity
    );
    assert!(matches!(
        workers.wait_replacement(0, Some("other/0#1"), Duration::ZERO),
        Err(MemberError::Invalid(_))
    ));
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
    assert!(workers
        .wait_departure_async(&first_identity, Duration::from_secs(5))
        .await
        .unwrap());
    assert!(workers.snapshot(true).unwrap().is_empty());
    assert_eq!(frozen.len(), 1);
    assert_eq!(frozen.slot(0).unwrap().identity(), first_identity);

    let waiting_pool = workers.clone();
    let previous = first_identity.clone();
    let replacement = tokio::spawn(async move {
        waiting_pool
            .wait_replacement_async(0, Some(&previous), Duration::from_secs(5))
            .await
    });
    let second = MemberBuilder::new(&endpoint, "workers")
        .policy("stateful")
        .slot(0)
        .size(1)
        .join_async(Duration::from_secs(5))
        .await
        .unwrap();
    let second_ref = replacement.await.unwrap().unwrap().unwrap();
    assert_ne!(second_ref.identity(), first_identity);
    assert_eq!(second_ref.identity(), second.identity());

    let updated = json!({"role": "gpu", "step": 2});
    second.ready(&updated).unwrap();
    second.flush_async(Duration::from_secs(5)).await.unwrap();
    let ready = workers
        .wait_count_async(1, &updated, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(ready.get(second.identity()).unwrap().state, updated);

    let epoch_pool = workers.clone();
    let epoch =
        tokio::task::spawn_blocking(move || epoch_pool.epoch(Some(1), Duration::from_secs(5)))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(epoch.len(), 1);
    assert!(epoch.valid());
    assert_eq!(epoch.slot(0).unwrap().identity(), second_ref.identity());

    let second_identity = second_ref.identity();
    second.leave_async().await.unwrap();
    assert!(workers
        .wait_departure_async(&second_identity, Duration::from_secs(5))
        .await
        .unwrap());
    assert!(!epoch.valid());
    observer.leave_async().await.unwrap();
    registry.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observer_leave_closes_pending_and_future_discovery_waits() {
    let (endpoint, registry) = registry().await;
    let budget = Duration::from_secs(5);
    let observer = MemberBuilder::new(&endpoint, "observer")
        .join_async(budget)
        .await
        .unwrap();
    let peer = MemberBuilder::new(&endpoint, "workers")
        .slot(0)
        .join_async(budget)
        .await
        .unwrap();
    peer.ready(&json!({})).unwrap();
    let pool = observer.pool("workers").unwrap();
    let filter = json!({});
    let frozen = pool.wait_count_async(1, &filter, budget).await.unwrap();

    let pending_pool = pool.clone();
    let (starting, started) = tokio::sync::oneshot::channel();
    let sync = tokio::task::spawn_blocking(move || {
        starting.send(()).unwrap();
        pending_pool.wait_count(2, &json!({}), budget)
    });
    started.await.unwrap();
    let identity = peer.identity().to_owned();
    let pending = pool.wait_departure_async(&identity, budget);
    tokio::pin!(pending);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut pending)
            .await
            .is_err()
    );
    observer.leave_async().await.unwrap();
    let (blocked, departure) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(sync, pending)
    })
    .await
    .expect("leaving must wake both waiters");
    assert!(matches!(blocked.unwrap(), Err(MemberError::Closed)));
    assert!(matches!(departure, Err(MemberError::Closed)));

    // The target did not leave: frozen views stay readable, but even an
    // already-satisfied condition cannot start a new wait on the old observer.
    assert_eq!(frozen.get(peer.identity()).unwrap().slot, Some(0));
    assert!(matches!(
        pool.wait_count(1, &filter, Duration::ZERO),
        Err(MemberError::Closed)
    ));
    assert!(matches!(
        pool.wait_replacement_async(0, Some("workers/0#0"), Duration::ZERO)
            .await,
        Err(MemberError::Closed)
    ));
    assert!(matches!(
        pool.epoch(Some(1), Duration::ZERO),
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
    let member = Arc::new(MemberBuilder::new(endpoint, "worker").join(budget).unwrap());
    member.flush(budget).unwrap();
    drop(registry_rt); // No publication after this point can be acknowledged.
    member.ready(&json!({"step": 2})).unwrap();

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
