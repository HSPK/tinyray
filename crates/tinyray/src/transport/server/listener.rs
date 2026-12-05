use super::*;

pub(crate) struct ServerDrain {
    finished: Arc<(Mutex<bool>, Condvar)>,
    serving: usize,
}

impl ServerDrain {
    pub(crate) fn wait(&self) {
        if SERVING.try_with(|id| *id == self.serving).unwrap_or(false) {
            return;
        }
        let (lock, bell) = &*self.finished;
        let mut finished = lock.lock().unwrap();
        while !*finished {
            finished = bell.wait(finished).unwrap();
        }
    }
}

#[derive(Default)]
pub(super) struct ListenerFailure {
    failed: bool,
    callback: Option<Box<dyn FnOnce() + Send>>,
}

impl Server {
    pub(crate) fn drain_handle(&self) -> ServerDrain {
        ServerDrain {
            finished: self.state.finished.clone(),
            serving: Arc::as_ptr(&self.state) as usize,
        }
    }

    /// Withdraw this listener from discovery if it stops accepting. Normal
    /// shutdown does not fire the callback; a failure before registration does.
    #[doc(hidden)]
    pub fn on_listener_failure(&self, callback: impl FnOnce() + Send + 'static) {
        if self.pid != std::process::id() {
            return;
        }
        let mut failure = self.state.listener_failure.lock().unwrap();
        if failure.failed {
            drop(failure);
            callback();
        } else {
            failure.callback = Some(Box::new(callback));
        }
    }
}

impl ServerState {
    fn listener_failed(&self) {
        self.begin_close(None);
        let callback = {
            let mut failure = self.listener_failure.lock().unwrap();
            failure.failed = true;
            failure.callback.take()
        };
        if let Some(callback) = callback {
            callback();
        }
    }

    pub(super) fn begin_close(&self, _listener: Option<&TcpListener>) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.shutdown.notify_waiters();
            #[cfg(unix)]
            {
                if let Some(listener) = _listener {
                    unsafe { libc::shutdown(listener.as_raw_fd(), libc::SHUT_RDWR) };
                }
                let _guard = self.fd_gate.lock().unwrap();
                for fd in self.inherited_connections.snapshot() {
                    unsafe { libc::shutdown(fd, libc::SHUT_RDWR) };
                }
            }
        }
    }

    fn mark_finished(&self) {
        let (lock, bell) = &*self.finished;
        *lock.lock().unwrap() = true;
        bell.notify_all();
        self.drained.notify_waiters();
    }
}

fn unusable_listener(error: &std::io::Error) -> bool {
    // Other errors (including exhausted fds/memory and pending network
    // errors on Linux) don't invalidate the listening socket.
    #[cfg(unix)]
    {
        matches!(
            error.raw_os_error(),
            Some(libc::EBADF | libc::ENOTSOCK | libc::EINVAL)
        )
    }
    #[cfg(windows)]
    {
        matches!(error.raw_os_error(), Some(10038 | 10022))
    }
    #[cfg(not(any(unix, windows)))]
    {
        false
    }
}

pub(super) async fn accept_loop(state: Arc<ServerState>, listener: Arc<TcpListener>) {
    accept_with(&state, || listener.accept()).await;
    drop(listener);
    state.mark_finished();
}

pub(super) async fn accept_with<A, F>(state: &Arc<ServerState>, mut accept: A)
where
    A: FnMut() -> F,
    F: Future<Output = std::io::Result<(TcpStream, std::net::SocketAddr)>>,
{
    let mut connections = JoinSet::new();
    let min_backoff = Duration::from_millis(10);
    let mut backoff = min_backoff;
    loop {
        let shutdown = state.shutdown.notified();
        if state.closed.load(Ordering::Acquire) {
            break;
        }
        tokio::select! {
            _ = shutdown => break,
            accepted = accept() => match accepted {
                Ok((stream, _)) => {
                    backoff = min_backoff;
                    let Some(admission) = try_admit_connection(
                        &state.global_connections,
                        &state.connection_admission,
                    ) else {
                        state.counters.connections_refused.fetch_add(1, Ordering::Relaxed);
                        continue;
                    };
                    let _ = stream.set_nodelay(true);
                    let (reader, writer) = stream.into_split();
                    let tracked = ServerReader::new(state.clone(), reader);
                    connections.spawn(serve_connection(tracked, writer, admission));
                }
                Err(_) if state.closed.load(Ordering::Acquire) => break,
                Err(error) => {
                    eprintln!("tinyray Rust service accept failed: {error}");
                    if unusable_listener(&error) {
                        state.listener_failed();
                        break;
                    }
                    let shutdown = state.shutdown.notified();
                    if state.closed.load(Ordering::Acquire) {
                        break;
                    }
                    tokio::select! {
                        _ = shutdown => break,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(1));
                }
            },
            joined = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(error)) = joined {
                    eprintln!("tinyray Rust service connection failed: {error}");
                }
            }
        }
    }
    state.closed.store(true, Ordering::Release);
    state.shutdown.notify_waiters();
    while connections.join_next().await.is_some() {}
}
