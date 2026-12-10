use super::*;
use crate::Router;
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;

#[tokio::test]
async fn one_client_can_run_more_than_512_handlers_on_one_connection() {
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
    let client = Client::from_current().unwrap();
    let mut calls = JoinSet::new();
    for id in 0..count {
        let client = client.clone();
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
    let opened = client.stats().connections_opened;
    assert_eq!(opened, 1);
    let reply = client
        .request_async(
            RpcRequest::call("after", "caller", "concurrent", "hold", vec![7]),
            server.endpoint().to_owned(),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(reply.payload, [7]);
    assert_eq!(client.stats().connections_opened, opened);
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
async fn a_call_without_an_explicit_deadline_can_outlive_30_seconds() {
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
            .request_async(
                RpcRequest::call(
                    "one",
                    "caller",
                    "long",
                    "long",
                    rmp_serde::to_vec_named(&serde_json::json!({"args": [], "kwargs": {}}))
                        .unwrap(),
                ),
                endpoint,
                None,
            )
            .await
            .and_then(|reply| reply.decode::<String>())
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
    tokio::time::sleep(Duration::from_secs(31)).await;
    tokio::time::resume();
    release.notify_one();
    assert_eq!(call.await.unwrap().unwrap(), "done");
    assert_eq!(server.stats().frames_in_flight, 0);
}

#[tokio::test]
async fn idle_and_partial_frames_have_no_fixed_read_deadline() {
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
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    let request = RpcRequest::call("slow-frame", "caller", "partial", "missing", vec![]);
    let bytes = encode_message(&request, usize::MAX).unwrap();
    peer.write_all(&(bytes.len() as u32).to_be_bytes())
        .await
        .unwrap();
    let started = Instant::now();
    while server.stats().frames_in_flight == 0 {
        assert!(started.elapsed() < Duration::from_secs(2));
        tokio::task::yield_now().await;
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    peer.write_all(&bytes).await.unwrap();
    let bytes = tokio::time::timeout(Duration::from_secs(1), read_frame(&mut peer, usize::MAX))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let reply: RpcReply = decode_message(&bytes).unwrap();
    assert_eq!(reply.request_id, "slow-frame");
    assert_eq!(reply.status, RpcStatus::MethodNotFound);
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
    let connection = ServerConnection::new(writer);
    (server, connection, peer)
}

#[tokio::test]
async fn a_stalled_reply_has_no_fixed_timeout_and_close_discards_pending_writes() {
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
            let frame = encode_message(&RpcReply::success("first", vec![0; 4 << 20]), usize::MAX);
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
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    assert!(!first.is_finished());
    assert!(!second.is_finished());
    connection.close();
    first.await.unwrap();
    second.await.unwrap();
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
}

#[tokio::test]
async fn waiting_output_retires_its_request_id_only_at_the_writer() {
    let (_server, connection, mut peer) = test_connection().await;
    let reply = RpcReply::success("same", vec![1; 900 << 10]);
    connection
        .requests
        .lock()
        .unwrap()
        .insert("same".into(), CancellationToken::default());
    let lock = connection.writer.lock().await;
    let mut waiting =
        Box::pin(connection.write_prepared(encode_message(&reply, usize::MAX), Some("same")));
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("the locked writer must wait"),
        _ = std::future::ready(()) => {}
    }
    assert!(connection.request_active("same"));
    drop(lock);
    let (_, bytes) = tokio::join!(waiting, read_frame(&mut peer, usize::MAX));
    let bytes = bytes.unwrap().unwrap();
    assert_eq!(decode_message::<RpcReply>(&bytes).unwrap(), reply);
    assert!(!connection.request_active("same"));
    assert!(!connection.closed.load(Ordering::Acquire));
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
