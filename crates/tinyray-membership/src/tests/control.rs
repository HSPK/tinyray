use super::*;
use tinyray_proto::{
    sync::{PageAssembly, PoolPage, SyncReply, SyncRequest},
    wire::read_frame,
};
use tinyray_registry::{server::serve, state::Registry};
use tokio::net::TcpListener;

#[test]
fn actual_lease_deadline_fences_only_new_epochs() {
    let mut s = shared();
    s.started = Instant::now() - Duration::from_millis(210);
    let (beat, showing) = s.compose();
    let mut ack = successful_ack(1);
    ack.ttl_ms = 203;
    ack.pools.insert(
        "p".into(),
        delta(1, true, vec![member(1, Some(1), true)], vec![]),
    );
    record_ack(&s, &ack, &beat, showing, 0);
    let roster = ack.pools["p"].roster;
    assert!(s.epoch_valid("p", roster));
    assert_eq!(
        s.wait_epoch("p", Some(1), Duration::ZERO).status,
        WaitStatus::Stale
    );
    record_ack(&s, &ack, &beat, showing, 210);
    assert_eq!(
        s.wait_epoch("p", Some(1), Duration::ZERO).status,
        WaitStatus::Ready
    );
}

#[test]
fn leave_wakes_flush_and_goodbye_cannot_confirm_unpublished_state() {
    let s = Arc::new(shared());
    let ack = successful_ack(1);
    let (beat, showing) = s.compose();
    record_ack(&s, &ack, &beat, showing, 0);
    s.published.lock().unwrap().version += 1;
    let waiter = s.clone();
    let (result, waiting) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        result
            .send(waiter.wait_publication(1, Duration::from_secs(5)))
            .unwrap()
    });
    s.begin_leave();
    assert_eq!(
        waiting.recv_timeout(Duration::from_secs(1)).unwrap(),
        WaitStatus::Closed
    );
    thread.join().unwrap();
    let (goodbye, unpublished) = s.compose();
    assert!(goodbye.leaving);
    record_ack(&s, &ack, &goodbye, unpublished, 0);
    assert_eq!(s.publication_status(unpublished), WaitStatus::Closed);
    assert_eq!(s.publication_status(showing), WaitStatus::Ready);
}

async fn start_registry(reg: Arc<Registry>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    (addr, tokio::spawn(serve(listener, reg)))
}

#[tokio::test]
async fn a_member_without_size_recovers_a_sized_pool_when_it_returns_first() {
    let reg = Arc::new(Registry::new(Duration::from_secs(10)));
    let mut founder = shared().compose().0;
    founder.policy = "collective".into();
    founder.id = 0;
    founder.slot = Some(0);
    founder.size = Some(2);
    assert!(reg.beat(&founder).accepted);
    let (address, server) = start_registry(reg).await;
    let mut rank = shared();
    rank.policy = "collective".into();
    rank.slot = Some(1);
    rank.endpoint = address;
    let rank = Arc::new(rank);
    // Admission conveys shape independently of whether a roster fits in this reply.
    let (join, showing) = rank.compose();
    let (ack, _) = post(rank.clone(), &join, Duration::from_secs(1), None)
        .await
        .unwrap();
    assert!(ack.accepted && ack.pools.is_empty());
    record_ack(&rank, &ack, &join, showing, 0);
    server.abort();
    let replacement = Registry::new(Duration::from_secs(10));
    let rejoin = rank.compose().0;
    assert_eq!(rejoin.size, Some(2));
    assert!(replacement.beat(&rejoin).accepted);
    assert!(replacement.beat(&founder).accepted);
    founder.size = Some(3);
    assert!(!replacement.beat(&founder).accepted);
}

#[tokio::test]
async fn pages_publish_immediately_but_install_only_complete_pinned_snapshots() {
    let reg = Arc::new(Registry::new(Duration::from_secs(10)));
    let mut record = shared().compose().0;
    for (name, count) in [
        ("large-a", 18),
        ("large-b", 18),
        ("small-a", 6),
        ("small-b", 6),
    ] {
        record.pool = name.into();
        for id in 0..count {
            record.id = id;
            record.state = json!({"value": "x".repeat(12_000)});
            assert!(reg.beat(&record).accepted);
        }
    }
    let (address, server) = start_registry(reg.clone()).await;
    let mut watcher = shared();
    watcher.endpoint = address;
    watcher
        .watch_pools(["large-a", "large-b", "small-a", "small-b"].map(str::to_string))
        .unwrap();
    let watcher = Arc::new(watcher);
    watcher.published.lock().unwrap().version = 1;
    let mut connection = None;
    let mut saw_pinned_version = false;
    for round in 0..12 {
        let (mut beat, version) = watcher.compose();
        beat.hold_ms = 0;
        let (ack, next) = post(
            watcher.clone(),
            &beat,
            Duration::from_secs(2),
            connection.take(),
        )
        .await
        .unwrap();
        assert!(ack.accepted);
        record_ack(&watcher, &ack, &beat, version, 0);
        if round == 0 {
            assert_eq!(watcher.publication_status(1), WaitStatus::Ready);
            assert!(watcher.cache.read().unwrap().contains_key("small-a"));
            assert!(
                !watcher.cache.read().unwrap().contains_key("small-b"),
                "aggregate budget"
            );
            record.pool = "large-a".into();
            record.id = 1;
            record.leaving = true;
            assert!(reg.beat(&record).accepted);
        }
        let cache = watcher.cache.read().unwrap();
        for (pool, size) in [("large-b", 18), ("small-a", 6), ("small-b", 6)] {
            if let Some(c) = cache.get(pool) {
                assert_eq!(
                    c.members.len(),
                    size,
                    "partially visible {pool} in round {round}"
                );
            }
        }
        if round == 0 {
            assert!(!cache.contains_key("large-a"));
        }
        if let Some(c) = cache.get("large-a") {
            if c.members.contains_key(&1) {
                assert_eq!(c.members.len(), 18, "must finish the original version");
                saw_pinned_version = true;
            } else {
                assert!(saw_pinned_version);
                assert_eq!(c.members.len(), 17, "removal follows the pinned version");
            }
        }
        if cache.len() == 4 && cache["large-a"].members.len() == 17 {
            assert_eq!(watcher.registry_connects.load(Ordering::Relaxed), 1);
            server.abort();
            return;
        }
        connection = Some(next);
    }
    panic!("both large and aggregate cold watches must finish");
}

#[test]
fn incomplete_or_cross_epoch_pages_never_replace_a_roster() {
    let m0 = member(0, None, true);
    let m1 = member(1, None, true);
    let roster = m0.roster_hash() ^ m1.roster_hash();
    let page = |epoch, offset, m: Member| {
        let mut d = delta(5, true, vec![m], vec![]);
        d.roster = roster;
        SyncReply {
            request_id: 0,
            operation: OP_BEAT_ACK.into(),
            payload: successful_ack(epoch),
            member_size: None,
            page: Some(PoolPage {
                pool: "p".into(),
                offset,
                total: 2,
                last: offset == 1,
                delta: d,
            }),
        }
    };
    let mut beat = shared().compose().0;
    beat.watch.push("p".into());
    let mut assembly = PageAssembly::default();
    let mut first = page(1, 0, m0.clone());
    assembly.accept(&beat, &mut first).unwrap();
    assert!(first.payload.pools.is_empty());
    let mut wrong_epoch = page(2, 1, m1.clone());
    assert!(assembly.accept(&beat, &mut wrong_epoch).is_err());
    assert!(wrong_epoch.payload.pools.is_empty());
    let mut fresh_socket = PageAssembly::default();
    let mut missing_first = page(2, 1, m1.clone());
    assert!(fresh_socket.accept(&beat, &mut missing_first).is_err());
    fresh_socket.accept(&beat, &mut page(2, 0, m0)).unwrap();
    let mut last = page(2, 1, m1);
    fresh_socket.accept(&beat, &mut last).unwrap();
    assert_eq!(last.payload.pools["p"].changed.len(), 2);
}

#[test]
fn short_lease_join_replaces_the_unanswered_background_startup_request() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut s = shared();
    s.endpoint = listener.local_addr().unwrap().to_string();
    let s = Arc::new(s);
    let rt = spawn(s.clone());
    let (listener, _unanswered) = rt.block_on(async {
        let listener = TcpListener::from_std(listener).unwrap();
        let (mut startup, _) = listener.accept().await.unwrap();
        read_frame(&mut startup, MAX_REQUEST_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        (listener, startup)
    });
    let peer = rt.spawn(async move {
        let (mut join, _) = listener.accept().await.unwrap();
        let raw = read_frame(&mut join, MAX_REQUEST_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        let request: RegistryEnvelopeHeader = decode_message(&raw).unwrap();
        let mut ack = successful_ack(1);
        ack.ttl_ms = 200;
        write_frame(
            &mut join,
            &RegistryEnvelope::new(request.request_id, OP_BEAT_ACK, &ack),
            MAX_RESPONSE_FRAME_BYTES,
        )
        .await
        .unwrap();
        let (mut renewal, _) = tokio::time::timeout(Duration::from_millis(190), listener.accept())
            .await
            .expect("lease expired before renewal")
            .unwrap();
        let raw = read_frame(&mut renewal, MAX_REQUEST_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            decode_message::<SyncRequest<Beat>>(&raw)
                .unwrap()
                .payload
                .hold_ms,
            50
        );
    });
    assert!(beat_once(&rt, &s, Duration::from_secs(1), true));
    rt.block_on(peer).unwrap();
    s.begin_leave();
}

#[test]
fn zero_coalescing_still_backs_off_after_transport_failures() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut s = shared();
    s.coalesce_ms = 0;
    s.endpoint = listener.local_addr().unwrap().to_string();
    let s = Arc::new(s);
    let rt = spawn(s.clone());
    rt.block_on(async {
        let listener = TcpListener::from_std(listener).unwrap();
        let (mut stream, _) = listener.accept().await.unwrap();
        answer_one(&mut stream, 1, 0).await;
        // The reused stream fails too, then each new connection fails immediately.
        read_frame(&mut stream, MAX_REQUEST_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        drop(stream);
        let start = tokio::time::Instant::now();
        for _ in 0..5 {
            let (mut stream, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
                .await
                .unwrap()
                .unwrap();
            read_frame(&mut stream, MAX_REQUEST_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
        }
        assert!(
            start.elapsed() >= Duration::from_millis(100),
            "transport failures spun with coalesce_ms=0"
        );
    });
    s.begin_leave();
}
