use super::*;
use crate::Router;
use tokio::io::AsyncWriteExt;

#[tokio::test]
async fn transport_slots_do_not_limit_handler_concurrency() {
    let count = 640usize;
    let release = Arc::new(Semaphore::new(0));
    let (entered, mut entering) = mpsc::unbounded_channel();
    let mut router = Router::new();
    router
        .raw("hold", {
            let release = release.clone();
            move |_, body| {
                let entered = entered.clone();
                let release = release.clone();
                async move {
                    entered.send(()).unwrap();
                    let _permit = release.acquire().await.unwrap();
                    Ok(body.to_vec())
                }
            }
        })
        .unwrap();
    let config = ServerConfig::new("127.0.0.1:0", "concurrent");
    let server =
        Server::start_on(&tokio::runtime::Handle::current(), config, Arc::new(router)).unwrap();
    let clients: Vec<_> = (0..count.div_ceil(MAX_INFLIGHT_PER_CONNECTION))
        .map(|_| Client::from_current().unwrap())
        .collect();
    let mut calls = JoinSet::new();
    for id in 0..count {
        let client = clients[id % clients.len()].clone();
        let endpoint = server.endpoint().to_owned();
        calls.spawn(async move {
            let reply = client
                .request_async(
                    RpcRequest::call(
                        id.to_string(),
                        "caller",
                        "concurrent",
                        "hold",
                        id.to_le_bytes().to_vec(),
                    ),
                    endpoint,
                    Duration::from_secs(10),
                )
                .await;
            (id, reply)
        });
    }
    let admitted = tokio::time::timeout(Duration::from_secs(5), async {
        for _ in 0..count {
            entering.recv().await.unwrap();
        }
    })
    .await;
    let stats = server.stats();
    release.add_permits(count);
    admitted.expect("transport admission imposed a hidden handler limit");
    assert_eq!(stats.in_flight, count);
    assert_eq!(stats.frames_in_flight, 0);
    while let Some(call) = calls.join_next().await {
        let (id, reply) = call.unwrap();
        let reply = reply.unwrap();
        assert_eq!(reply.status, RpcStatus::Success);
        assert_eq!(reply.payload, id.to_le_bytes());
    }
    let opened = clients[0].stats().connections_opened;
    let reply = clients[0]
        .request_async(
            RpcRequest::call("after", "caller", "concurrent", "hold", vec![7]),
            server.endpoint().to_owned(),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(reply.payload, [7]);
    assert_eq!(clients[0].stats().connections_opened, opened);
    assert_eq!(server.stats().small_frame_bytes, 0);
}

#[test]
fn rpc_runtime_owns_one_worker_pool_for_client_and_server() {
    let runtime = RpcRuntime::new(2).unwrap();
    let client = runtime.client();
    let mut server = runtime
        .start_server(
            ServerConfig::new("127.0.0.1:0", "shared-runtime/0#1"),
            Arc::new(Router::new()),
        )
        .unwrap();

    let client_runtime = client.runtime_owner().unwrap();
    let server_runtime = server.runtime.as_ref().unwrap();
    assert!(Arc::ptr_eq(&runtime.owner, client_runtime));
    assert!(Arc::ptr_eq(&runtime.owner, server_runtime));
    server.close();
}

#[tokio::test]
async fn dropping_a_borrowed_runtime_server_releases_its_listener() {
    let server = Server::start_on(
        &tokio::runtime::Handle::current(),
        ServerConfig::new("127.0.0.1:0", "borrowed"),
        Arc::new(Router::new()),
    )
    .unwrap();
    let endpoint = server.endpoint().to_owned();
    let (done, dropped) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(server);
        let _ = done.send(());
    });
    // Drop must return even while this (single-threaded) runtime is not polling.
    dropped.recv_timeout(Duration::from_secs(2)).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while std::net::TcpListener::bind(&endpoint).is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("dropped Server kept its listener");
}

#[tokio::test]
async fn waiting_for_the_next_frame_does_not_time_out_an_active_call() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut router = Router::new();
    router
        .typed_no_args("long", {
            let entered = entered.clone();
            let release = release.clone();
            move |_| {
                let entered = entered.clone();
                let release = release.clone();
                async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok("done")
                }
            }
        })
        .unwrap();
    let server = Server::start_on(
        &tokio::runtime::Handle::current(),
        ServerConfig::new("127.0.0.1:0", "long"),
        Arc::new(router),
    )
    .unwrap();
    let endpoint = server.endpoint().to_owned();
    let call = tokio::spawn(async move {
        Client::from_current()
            .unwrap()
            .call_no_args_async::<String>(
                endpoint,
                "long",
                "long",
                "caller",
                "one",
                Duration::from_secs(60),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    assert_eq!(
        server.stats().frames_in_flight,
        0,
        "handler retained a receive slot after decoding"
    );
    assert!(server.stats().small_frame_bytes > 0);
    tokio::time::pause();
    tokio::time::sleep(SERVER_FRAME_TIMEOUT + Duration::from_secs(1)).await;
    tokio::time::resume();
    release.notify_one();
    assert_eq!(call.await.unwrap().unwrap(), "done");
    assert_eq!(server.stats().frames_in_flight, 0);
}

#[tokio::test]
async fn partial_frame_cannot_extend_the_idle_read_deadline() {
    let server = Server::start_on(
        &tokio::runtime::Handle::current(),
        ServerConfig::new("127.0.0.1:0", "partial"),
        Arc::new(Router::new()),
    )
    .unwrap();
    let mut peer = TcpStream::connect(server.endpoint()).await.unwrap();
    while server.stats().connections == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::pause();
    tokio::time::sleep(SERVER_FRAME_TIMEOUT - Duration::from_secs(1)).await;
    peer.write_all(&4u32.to_be_bytes()).await.unwrap();
    let started = Instant::now();
    while server.stats().frames_in_flight == 0 {
        assert!(started.elapsed() < Duration::from_secs(2));
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    tokio::time::resume();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), peer.read(&mut [0]))
            .await
            .expect("partial body received a fresh frame timeout")
            .unwrap(),
        0
    );
}

async fn test_connection() -> (Server, ServerConnection, TcpStream) {
    let server = Server::start_on(
        &tokio::runtime::Handle::current(),
        ServerConfig::new("127.0.0.1:0", "test"),
        Arc::new(Router::new()),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_send_buffer_size(4096).unwrap();
    let stream = socket
        .connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (peer, _) = listener.accept().await.unwrap();
    let writer = stream.into_split().1;
    let mut connection = ServerConnection::new(&server.state, writer);
    connection.global_replies = Arc::new(Semaphore::new(GLOBAL_FRAME_LIMIT));
    (server, connection, peer)
}

#[tokio::test]
async fn a_partial_reply_timeout_discards_the_writer_before_the_next_response() {
    let (_server, connection, mut peer) = test_connection().await;
    let connection = Arc::new(connection);
    connection
        .requests
        .lock()
        .unwrap()
        .insert("first".into(), CancellationToken::default());
    let first = tokio::spawn({
        let connection = connection.clone();
        async move {
            let frame = connection
                .prepare(&RpcReply::success("first", vec![0; 4 << 20]))
                .await;
            connection.write_prepared(frame, Some("first")).await;
        }
    });
    let length = peer.read_u32().await.unwrap();
    assert!(
        !connection.request_active("first"),
        "active ID outlived the first visible bytes"
    );
    let second = tokio::spawn({
        let connection = connection.clone();
        async move {
            connection
                .write(RpcReply::error(
                    "second",
                    RpcStatus::Fenced,
                    "Fenced",
                    "another response",
                ))
                .await;
        }
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while connection.replies.available_permits() != SERVER_FRAME_LIMIT - 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::pause();
    tokio::time::advance(SERVER_WRITE_TIMEOUT + Duration::from_secs(1)).await;
    first.await.unwrap();
    second.await.unwrap();
    tokio::time::resume();
    let mut body = vec![];
    tokio::time::timeout(Duration::from_secs(2), peer.read_to_end(&mut body))
        .await
        .unwrap()
        .unwrap();
    assert!(body.len() < length as usize);
    assert!(!body
        .windows(b"second".len())
        .any(|bytes| bytes == b"second"));
    assert!(connection.closed.load(Ordering::Acquire));
    assert!(connection.writer.lock().await.is_none());
    assert_eq!(connection.replies.available_permits(), SERVER_FRAME_LIMIT);
}

#[tokio::test]
async fn waiting_output_holds_a_slot_and_request_id_retires_at_the_writer() {
    let (_server, mut connection, mut peer) = test_connection().await;
    connection.replies = Arc::new(Semaphore::new(10));
    let reply = RpcReply::success("same", vec![1; 900 << 10]);
    // Keep nine frames queued: the tenth crosses the former 8 MiB byte limit.
    let mut queued = Vec::new();
    for _ in 0..9 {
        queued.push(connection.prepare(&reply).await.unwrap());
    }
    connection
        .requests
        .lock()
        .unwrap()
        .insert("same".into(), CancellationToken::default());
    let connection = Arc::new(connection);
    let lock = connection.writer.lock().await;
    let task = tokio::spawn({
        let connection = connection.clone();
        let reply = reply.clone();
        async move {
            let frame = connection.prepare(&reply).await;
            connection.write_prepared(frame, Some("same")).await;
        }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while connection.replies.available_permits() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(connection.request_active("same"));
    let mut waiting = Box::pin(connection.prepare(&reply));
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("a full reply queue must wait"),
        _ = std::future::ready(()) => {}
    }
    drop(lock);
    let bytes = read_frame(&mut peer, MAX_RPC_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decode_message::<RpcReply>(&bytes).unwrap(), reply);
    assert!(!connection.request_active("same"));
    task.await.unwrap();
    assert!(waiting.await.is_some());
    assert!(!connection.closed.load(Ordering::Acquire));
}

#[tokio::test]
async fn closing_interrupts_reply_admission_and_releases_partial_permits() {
    for (server_shutdown, global_full) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        let (server, mut connection, _peer) = test_connection().await;
        connection.replies = Arc::new(Semaphore::new(1));
        connection.global_replies = Arc::new(Semaphore::new(1));
        let blocked = if global_full {
            &connection.global_replies
        } else {
            &connection.replies
        };
        let held = blocked.clone().acquire_owned().await.unwrap();
        let reply = RpcReply::success("waiting", vec![]);
        let mut waiting = Box::pin(connection.prepare(&reply));
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("a full reply queue must wait"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(connection.replies.available_permits(), 0);
        assert_eq!(
            connection.global_replies.available_permits(),
            usize::from(!global_full)
        );
        if server_shutdown {
            server.begin_close();
        } else {
            connection.close();
        }
        assert!(tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .is_none());
        drop(held);
        assert_eq!(connection.replies.available_permits(), 1);
        assert_eq!(connection.global_replies.available_permits(), 1);
        assert!(connection.prepare(&reply).await.is_none());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn transient_accept_errors_back_off_and_terminal_errors_withdraw() {
    let (server, _, _) = test_connection().await;
    // Use an independent listener to inject ordinary accept errors without
    // changing this process's fd limits or invalidating a live descriptor.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap();
    let withdrawn = Arc::new(AtomicBool::new(false));
    server.on_listener_failure({
        let withdrawn = withdrawn.clone();
        move || withdrawn.store(true, Ordering::Release)
    });
    let finish = Arc::new(Notify::new());
    let mut attempt = 0;
    let retry = listener::accept_with(&server.state, || {
        attempt += 1;
        let finish = finish.clone();
        let listener = &listener;
        let turn = attempt;
        async move {
            match turn {
                1 => Err(std::io::Error::from_raw_os_error(libc::EMFILE)),
                2 => listener.accept().await,
                _ => {
                    finish.notified().await;
                    Err(std::io::Error::from_raw_os_error(libc::EINVAL))
                }
            }
        }
    });
    let check = async {
        let reply = Client::from_current()
            .unwrap()
            .request_async(
                RpcRequest::call("one", "caller", "test", "missing", vec![]),
                endpoint.to_string(),
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(reply.status, RpcStatus::MethodNotFound);
        assert!(!withdrawn.load(Ordering::Acquire));
        finish.notify_one();
    };
    let started = Instant::now();
    tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(retry, check) })
        .await
        .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(10));
    assert!(withdrawn.load(Ordering::Acquire));
    let late = Arc::new(AtomicBool::new(false));
    server.on_listener_failure({
        let late = late.clone();
        move || late.store(true, Ordering::Release)
    });
    assert!(late.load(Ordering::Acquire));
}
