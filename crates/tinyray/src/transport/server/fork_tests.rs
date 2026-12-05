use super::*;

#[test]
fn fork_abandons_listener_before_the_first_accept_poll() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut server = Server::start_on(
        rt.handle(),
        ServerConfig::new("127.0.0.1:0", "unpolled"),
        Arc::new(crate::service::Router::new()),
    )
    .unwrap();
    let fd = server.listener.as_ref().unwrap().as_raw_fd();
    let state = server.state.clone();
    let gate = state.fd_gate.lock().unwrap();
    let budget = server_global_blob_replies();
    let held = budget.state.lock().unwrap();
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0);
    if pid == 0 {
        unsafe { libc::alarm(3) };
        server.abandon();
        unsafe { libc::_exit(i32::from(libc::fcntl(fd, libc::F_GETFD) != -1)) };
    }
    let mut status = 0;
    assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
    drop((held, gate));
    assert_eq!(status, 0, "child failed to abandon the unpolled listener");
    std::net::TcpStream::connect(server.endpoint()).unwrap();
    rt.block_on(async {
        tokio::task::spawn_blocking(move || server.close())
            .await
            .unwrap()
    });
}
