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
    let member = MemberBuilder::new(addr, "parent")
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

#[cfg(target_os = "linux")]
#[test]
fn inherited_client_and_guard_do_not_release_child_blob_owners() {
    use tinyray::{clear_inherited_rpc_blob_owners, BlobRef, CallError, RpcBlobOwners};

    let old_client = Client::new(Default::default()).unwrap();
    let parent = BlobRef::from_bytes(b"parent").unwrap();
    let parent_fd = parent.owner_fd().unwrap();
    let parent_owners = RpcBlobOwners::track(vec![parent]).unwrap();
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0);
    if pid == 0 {
        unsafe { libc::alarm(4) };
        let child = BlobRef::from_bytes(b"child").unwrap();
        let descriptor = child.descriptor_bytes().unwrap();
        let child_fd = child.owner_fd().unwrap();
        let owners = RpcBlobOwners::track(vec![child]).unwrap();

        let result = old_client.call_raw(
            "unused",
            "peer",
            "noop",
            "caller",
            "old",
            vec![],
            Duration::from_secs(1),
        );
        assert!(
            matches!(result, Err(CallError::NotDelivered(message)) if message.contains("before fork"))
        );
        assert_eq!(unsafe { libc::fcntl(parent_fd, libc::F_GETFD) }, -1);
        drop(parent_owners);
        assert_eq!(
            BlobRef::open_descriptor(&descriptor)
                .unwrap()
                .as_slice()
                .unwrap(),
            b"child"
        );

        // A stale guard must not have removed the child's tracking entry:
        // the next fork must still be able to retire it.
        let grandchild = unsafe { libc::fork() };
        assert!(grandchild >= 0);
        if grandchild == 0 {
            unsafe { libc::alarm(4) };
            clear_inherited_rpc_blob_owners();
            unsafe { libc::_exit(i32::from(libc::fcntl(child_fd, libc::F_GETFD) != -1)) };
        }
        wait_for_child(grandchild);
        assert_ne!(unsafe { libc::fcntl(child_fd, libc::F_GETFD) }, -1);
        drop(owners);
        unsafe { libc::_exit(i32::from(libc::fcntl(child_fd, libc::F_GETFD) != -1)) };
    }
    wait_for_child(pid);
    assert_ne!(unsafe { libc::fcntl(parent_fd, libc::F_GETFD) }, -1);
}
