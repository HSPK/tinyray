use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum WaitStatus {
    Pending = 0,
    Ready = 1,
    Timeout = 2,
    Fenced = 3,
    Closed = 4,
}

#[derive(Debug)]
pub struct WaitResult {
    pub status: WaitStatus,
    pub view: Option<FrozenPool>,
    pub matched: usize,
    pub total: usize,
    pub version: u64,
}

pub struct CacheWaiter {
    shared: Arc<Shared>,
    pool: String,
    filter: serde_json::Value,
    target: i128,
    closed: AtomicBool,
}

impl CacheWaiter {
    pub fn count(
        shared: Arc<Shared>,
        pool: String,
        filter: serde_json::Value,
        target: i128,
    ) -> Self {
        Self {
            shared,
            pool,
            filter,
            target,
            closed: AtomicBool::new(false),
        }
    }

    fn observe(&self) -> WaitResult {
        let cache = self.shared.cache.read().unwrap();
        let cached = cache.get(&self.pool);
        let (total, version) = cached
            .map(|pool| (pool.ids(false).len(), pool.revision))
            .unwrap_or_else(|| (0, self.shared.unseen_revision()));
        let matched = cached
            .map(|pool| pool.count(&self.filter, true))
            .unwrap_or_default();
        let ready = cached.is_some() && (matched as i128) >= self.target;
        WaitResult {
            status: if ready {
                WaitStatus::Ready
            } else {
                WaitStatus::Pending
            },
            view: cached
                .filter(|_| ready)
                .map(|pool| pool.filtered(&self.filter, true)),
            matched,
            total,
            version,
        }
    }

    fn with_status(&self, status: WaitStatus) -> WaitResult {
        let cache = self.shared.cache.read().unwrap();
        let (total, version) = cache
            .get(&self.pool)
            .map(|pool| (pool.ids(false).len(), pool.revision))
            .unwrap_or_else(|| (0, self.shared.unseen_revision()));
        WaitResult {
            status,
            view: None,
            matched: 0,
            total,
            version,
        }
    }

    pub fn check(&self, initial: bool) -> WaitResult {
        self.check_until(initial, false)
    }

    fn check_until(&self, initial: bool, expired: bool) -> WaitResult {
        if self.closed.load(Ordering::Relaxed) || self.shared.leaving.load(Ordering::Relaxed) {
            return self.with_status(WaitStatus::Closed);
        }
        if !self.shared.accepted.load(Ordering::Relaxed) {
            return self.with_status(WaitStatus::Fenced);
        }
        if !initial && expired {
            return self.with_status(WaitStatus::Timeout);
        }
        self.observe()
    }

    pub fn wait(&self, timeout: Option<Duration>, initial: bool) -> WaitResult {
        let deadline = timeout.map(|budget| Instant::now() + budget);
        let mut initial = initial;
        loop {
            let revision = self.shared.revision.lock().unwrap();
            let result = self.check_until(initial, deadline.is_some_and(|d| Instant::now() >= d));
            if result.status != WaitStatus::Pending {
                return result;
            }
            initial = false;
            match deadline {
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return self.with_status(WaitStatus::Timeout);
                    }
                    let _ = self
                        .shared
                        .bell
                        .wait_timeout(revision, deadline - now)
                        .unwrap();
                }
                None => {
                    drop(self.shared.bell.wait(revision).unwrap());
                }
            }
        }
    }

    pub async fn wait_async(&self, timeout: Option<Duration>, initial: bool) -> WaitResult {
        let deadline = timeout.map(|budget| tokio::time::Instant::now() + budget);
        let mut initial = initial;
        loop {
            let notified = self.shared.revision_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let result = self.check_until(
                initial,
                deadline.is_some_and(|d| tokio::time::Instant::now() >= d),
            );
            if result.status != WaitStatus::Pending {
                return result;
            }
            initial = false;
            match deadline {
                Some(deadline) => {
                    let _ = tokio::time::timeout_at(deadline, &mut notified).await;
                }
                None => notified.await,
            }
        }
    }

    pub fn close(&self) {
        if !self.closed.swap(true, Ordering::Relaxed) {
            self.shared.ring();
        }
    }
}
