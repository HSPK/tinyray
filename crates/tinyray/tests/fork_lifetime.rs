#![cfg(unix)]

use std::sync::Arc;
use std::time::Duration;
use tinyray::{Client, MemberBuilder, Router, RpcRuntime};
use tinyray_registry::state::Registry;

fn wait_for_child(pid: libc::pid_t) {
    let mut status = 0;
    assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
    assert_eq!(status, 0, "fork child failed or hung during cleanup");
}

#[test]
fn child_drop_leaves_the_parents_membership_and_runtime_untouched() {
    let registry_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let registry = Arc::new(Registry::new(Duration::from_secs(30)));
    let addr = registry_rt.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(tinyray_registry::server::serve(listener, registry.clone()));
        addr
    });
    let budget = Duration::from_secs(5);
    let mut router = Router::new();
    router
        .raw("echo", |_, data| async move { Ok(data.to_vec()) })
        .unwrap();
    let member = MemberBuilder::new(addr, "parent", 0)
        .router(router)
        .join(budget)
        .unwrap();
    let standalone = RpcRuntime::new(1).unwrap();
    let client = Client::new(Default::default()).unwrap();
    let endpoint = member.endpoint().unwrap();
    let echo = |client: &Client, id: &str| {
        let reply = client
            .call_raw(
                &endpoint,
                member.identity(),
                "echo",
                "caller/1#1",
                id,
                vec![1],
                budget,
            )
            .unwrap();
        assert_eq!(&*reply, &[1]);
    };
    echo(&client, "before");
    let sockets = client.debug_fds();
    assert!(!sockets.is_empty());
    let roster = registry.snapshot()["parent"];
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0);
    if pid == 0 {
        unsafe { libc::alarm(4) };
        drop(standalone);
        drop(client);
        assert!(sockets
            .iter()
            .all(|fd| unsafe { libc::fcntl(*fd, libc::F_GETFD) == -1 }));
        member.leave();
        drop(member);
        unsafe { libc::_exit(0) };
    }
    wait_for_child(pid);
    assert_eq!(registry.snapshot()["parent"], roster);
    echo(&client, "after");
    member.leave();
}
