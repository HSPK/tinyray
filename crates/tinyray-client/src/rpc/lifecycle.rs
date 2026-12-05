use super::*;

pub(super) struct PythonWork(Arc<RpcGlobal>);

impl Drop for PythonWork {
    fn drop(&mut self) {
        let mut pending = self.0.python_work.lock().unwrap();
        *pending -= 1;
        if *pending == 0 {
            self.0.idle.notify_all();
        }
    }
}

impl RpcGlobal {
    pub(super) fn abandon_after_fork(&self) {
        for server in self
            .servers
            .try_lock()
            .expect("GIL protects server list")
            .iter()
            .filter_map(Weak::upgrade)
        {
            server.close_inherited_sockets();
        }
        self.client.abandon_after_fork();
    }

    pub(super) fn python_work(self: &Arc<Self>) -> Option<PythonWork> {
        let mut pending = self.python_work.lock().unwrap();
        if !PYTHON_ALIVE.load(Ordering::Acquire) {
            return None;
        }
        *pending += 1;
        Some(PythonWork(self.clone()))
    }

    pub(super) fn shutdown_python(&self, py: Python<'_>) {
        let servers: Vec<_> = self
            .servers
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for server in &servers {
            server.begin_close();
        }
        self.client.clear_pools();
        // A callback or finalizer that has committed to acquiring the GIL
        // must finish before atexit returns and CPython starts finalizing.
        py.allow_threads(|| {
            for server in &servers {
                server.drain();
            }
            let _idle = self
                .idle
                .wait_while(self.python_work.lock().unwrap(), |pending| *pending != 0)
                .unwrap();
        });
    }

    pub(super) fn release_server(self: &Arc<Self>, server: Arc<tinyray::Server>) {
        server.begin_close();
        if self.pid != std::process::id() {
            return;
        }
        let Some(work) = self.python_work() else {
            // atexit already owns the remaining servers' drain.
            return;
        };
        // Finalization can run on the loop that the handler needs. Keep the
        // fork hook's weak reference live through teardown.
        self.runtime.spawn(async move {
            server.wait_drained().await;
            Python::with_gil(|_| drop(server));
            drop(work);
        });
    }
}
