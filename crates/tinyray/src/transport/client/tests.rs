use super::*;

async fn queue(call: &mut (impl Future + Unpin)) {
    tokio::select! {
        biased;
        _ = call => panic!("expected the call to be queued"),
        () = std::future::ready(()) => {}
    }
}

#[tokio::test(flavor = "current_thread")]
async fn reusing_a_wire_id_never_reuses_an_attempt() {
    let mut router = crate::Router::new();
    router
        .raw("echo", |_, body| async move { Ok(body.to_vec()) })
        .unwrap();
    let mut server =
        Server::start(ServerConfig::new("127.0.0.1:0", "peer"), Arc::new(router)).unwrap();
    let client = Client::from_current().unwrap();
    let timeout = Duration::from_secs(3);
    let call = |value, cancel| {
        client.request_with_blob_owners_cancellable_async(
            RpcRequest::call("pinned", "caller", "peer", "echo", vec![value]),
            server.endpoint().into(),
            timeout,
            vec![],
            cancel,
        )
    };
    assert_eq!(call(0, Default::default()).await.unwrap().payload, [0]);

    // The writer cannot run until this single-threaded runtime yields.
    let mut old = Box::pin(call(1, Default::default()));
    queue(&mut old).await;
    assert_eq!(client.stats().in_flight, 1);
    drop(old);
    let cancellation = ClientRequestCancellation::new();
    let mut first = Box::pin(call(2, cancellation.clone()));
    queue(&mut first).await;
    tokio::time::timeout(timeout, async {
        while client.stats().in_flight != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // The reply is routed but first hasn't consumed it or cleared its
    // cancellation target. A late cancellation must leave next alone.
    assert!(matches!(
        call(4, cancellation.clone()).await,
        Err(CallError::NotDelivered(_))
    ));
    let mut next = Box::pin(call(3, Default::default()));
    queue(&mut next).await;
    cancellation.cancel();
    assert_eq!(first.await.unwrap().payload, [2]);
    assert_eq!(next.await.unwrap().payload, [3]);
    assert_eq!(client.stats().connections_opened, 1);
    assert_eq!(server.stats().calls, 3);
    server.close();
}

async fn listener() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    (listener, endpoint)
}

async fn peer_request(peer: &mut TcpStream) -> RpcRequest {
    decode_message(
        &read_frame(peer, MAX_RPC_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap()
}

async fn peer_reply(peer: &mut TcpStream, reply: RpcReply) {
    let bytes = encode_message(&reply, MAX_RPC_FRAME_BYTES).unwrap();
    write_frame_bytes(peer, &bytes, MAX_RPC_FRAME_BYTES)
        .await
        .unwrap();
}

#[tokio::test]
async fn only_the_writer_can_classify_an_in_progress_write_at_deadline() {
    let (_listener, endpoint) = listener().await;
    let client = Client::from_current().unwrap();
    let pool = client.inner.pool(&endpoint);
    for (id, complete) in [("committed-before-mark", true), ("partial", false)] {
        let id: Arc<str> = id.into();
        let reservation = pool
            .reserve(
                &client.inner,
                &id,
                TokioInstant::now() + Duration::from_secs(2),
            )
            .await
            .unwrap();
        let connection = reservation.connection;
        let (send, receive) = oneshot::channel();
        assert!(connection.register(
            id.clone(),
            send,
            ClientAdmission {
                _base: try_admit_client(&client.inner, &pool, 100).unwrap(),
                _connection: reservation.permit,
            },
            RpcBlobOwners::track(vec![]).unwrap()
        ));
        assert!(connection.mark_writing(&id));

        if complete {
            // The final syscall succeeded, but the writer hasn't published
            // Written. An independently running timer must not promise a retry.
            let result = finish_at_deadline(&connection, &id, &endpoint, receive).await;
            connection.mark_written(&id);
            assert!(matches!(result, Err(CallError::OutcomeUnknown(_))));
        } else {
            connection.waiting_for_socket(&id);
            let result = finish_at_deadline(&connection, &id, &endpoint, receive).await;
            assert!(matches!(result, Err(CallError::NotDelivered(_))));
            assert!(!connection.resume_write(&id));
        }
    }
}

#[tokio::test]
async fn retiring_before_the_first_io_poll_releases_the_connection_slot() {
    let (listener, endpoint) = listener().await;
    let client = Client::from_current().unwrap();
    let pool = client.inner.pool(&endpoint);
    let deadline = TokioInstant::now() + Duration::from_secs(2);
    let _reservation = pool.reserve(&client.inner, "one", deadline).await.unwrap();
    client.drop_endpoint(&endpoint);
    drop(pool);
    let (mut peer, _) = listener.accept().await.unwrap();
    tokio::time::timeout_at(deadline, async {
        assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        while client.stats().tracked_connections != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown before the reader/writer started was lost");
    assert_eq!(
        client.inner.connection_admission.available_permits(),
        MAX_CLIENT_CONNECTIONS
    );
}

#[tokio::test]
async fn retiring_interrupts_a_stalled_socket_write() {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(1).unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let client = Client::from_current().unwrap();
    let call = client.request_async(
        RpcRequest::call("slow", "caller", "peer", "call", vec![0; 8 << 20]),
        endpoint.clone(),
        Duration::from_secs(60),
    );
    let peer = async {
        let (mut peer, _) = listener.accept().await.unwrap();
        // The writer is active; nobody will drain the body.
        let mut prefix = [0; 4];
        peer.read_exact(&mut prefix).await.unwrap();
        let pool = client.inner.pool(&endpoint);
        let conn = pool.state.lock().unwrap().connections[0].clone();
        conn.poison(
            CallError::NotDelivered("closed".into()),
            CallError::OutcomeUnknown("closed".into()),
            None,
        );
        while client.stats().tracked_connections != 0 {
            tokio::task::yield_now().await;
        }
        drop(peer);
    };
    let (result, _) =
        tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(call, peer) })
            .await
            .expect("writer kept waiting for its 60s timeout");
    assert!(matches!(result, Err(CallError::NotDelivered(_))));
}

#[tokio::test]
async fn correlated_malformed_reply_retires_multiplexed_calls() {
    let (listener, endpoint) = listener().await;
    let client = Client::from_current().unwrap();
    let call = |id| {
        client.request_async(
            RpcRequest::call(id, "caller", "peer", "call", vec![]),
            endpoint.clone(),
            Duration::from_secs(30),
        )
    };
    let peer = async {
        let (mut peer, _) = listener.accept().await.unwrap();
        let first = peer_request(&mut peer).await;
        let _second = peer_request(&mut peer).await;
        peer_reply(
            &mut peer,
            RpcReply::error(
                first.request_id,
                RpcStatus::MalformedProtocol,
                "ProtocolError",
                "bad envelope",
            ),
        )
        .await;
        assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    };
    let (a, b, _) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(call("one"), call("two"), peer)
    })
    .await
    .expect("other call waited for its own deadline");
    match (a, b) {
        (Ok(reply), Err(CallError::OutcomeUnknown(_)))
        | (Err(CallError::OutcomeUnknown(_)), Ok(reply)) => {
            assert_eq!(reply.status, RpcStatus::MalformedProtocol)
        }
        _ => panic!("missing correlated error or incorrect sibling outcome"),
    }
    assert_eq!(client.stats().connections, 0);
}

#[tokio::test]
async fn last_ordinary_response_rearms_client_idle_timeout() {
    let (listener, endpoint) = listener().await;
    let client = Client::from_current().unwrap();
    let call = client.request_async(
        RpcRequest::call("one", "caller", "peer", "call", vec![]),
        endpoint,
        Duration::from_secs(3),
    );
    let peer = async {
        let (mut peer, _) = listener.accept().await.unwrap();
        let request = peer_request(&mut peer).await;
        tokio::task::yield_now().await;
        peer_reply(&mut peer, RpcReply::success(request.request_id, vec![])).await;
        peer
    };
    let (reply, mut peer) = tokio::join!(call, peer);
    reply.unwrap();
    assert_eq!(client.stats().idle_connections, 1);
    tokio::time::pause();
    tokio::time::advance(CLIENT_IDLE_TIMEOUT + Duration::from_secs(1)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(2), async {
        assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    })
    .await
    .expect("ordinary reply left the idle monitor asleep");
}

#[test]
fn sync_rpc_never_starves_its_executor_and_works_on_blocking_threads() {
    for multi in [false, true] {
        let (done, receive) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let mut builder = if multi {
                let mut builder = tokio::runtime::Builder::new_multi_thread();
                builder.worker_threads(1);
                builder
            } else {
                tokio::runtime::Builder::new_current_thread()
            };
            builder.enable_all().build().unwrap().block_on(async {
                let mut router = crate::Router::new();
                router
                    .raw("echo", |_, body| async move { Ok(body.to_vec()) })
                    .unwrap();
                let server = Server::start_on(
                    &tokio::runtime::Handle::current(),
                    ServerConfig::new("127.0.0.1:0", "peer"),
                    Arc::new(router),
                )
                .unwrap();
                let client = Client::from_current().unwrap();
                let endpoint = server.endpoint().to_owned();
                let sync = move |id| {
                    client.call_raw(
                        endpoint.clone(),
                        "peer",
                        "echo",
                        "caller",
                        id,
                        vec![7],
                        Duration::from_secs(30),
                    )
                };
                if multi {
                    let blocking = sync.clone();
                    let worker = tokio::spawn(async move { sync("worker") });
                    let blocking = tokio::task::spawn_blocking(move || blocking("blocking"));
                    assert_eq!(worker.await.unwrap().unwrap().as_bytes(), [7]);
                    assert_eq!(blocking.await.unwrap().unwrap().as_bytes(), [7]);
                } else {
                    let err = sync("one").unwrap_err();
                    assert!(
                        matches!(err, CallError::NotDelivered(ref msg) if msg.contains("async"))
                    );
                    assert_eq!(server.stats().connections, 0);
                    let blocking = tokio::task::spawn_blocking(move || sync("blocking"));
                    assert_eq!(blocking.await.unwrap().unwrap().as_bytes(), [7]);
                }
            });
            done.send(()).unwrap();
        });
        receive
            .recv_timeout(Duration::from_secs(2))
            .expect("synchronous call blocked its own executor");
        thread.join().unwrap();
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn raw_blob_guard_outlives_both_client_and_evicted_pool() {
    let mut router = crate::Router::new();
    router
        .typed_no_args("fresh", |_| async {
            BlobRef::from_bytes(b"held").map_err(|e| crate::ServiceError::Internal(e.to_string()))
        })
        .unwrap();
    let server = Server::start_on(
        &tokio::runtime::Handle::current(),
        ServerConfig::new("127.0.0.1:0", "peer"),
        Arc::new(router),
    )
    .unwrap();
    let (raw, runtime, pool) = {
        let client = Client::default();
        let raw = client
            .call_raw_async(
                server.endpoint(),
                "peer",
                "fresh",
                "caller",
                "one",
                rmp_serde::to_vec_named(&NoArgsRef {
                    args: vec![],
                    kwargs: HashMap::new(),
                })
                .unwrap(),
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        let pool = Arc::downgrade(&client.inner.pool(server.endpoint()));
        client.drop_endpoint(server.endpoint());
        (raw, Arc::downgrade(client.runtime_owner().unwrap()), pool)
    };
    assert!(runtime.upgrade().is_some() && pool.upgrade().is_some());
    assert_eq!(
        raw.decode::<BlobRef>().unwrap().as_slice().unwrap(),
        b"held"
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.stats().unacked_blob_refs != 0
            || runtime.upgrade().is_some()
            || pool.upgrade().is_some()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
