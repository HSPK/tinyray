use super::*;

/// Everything the beat loop needs, without touching Python.
pub struct Shared {
    pub endpoint: String,
    pub pool: String,
    pub id: u64,
    pub slot: Option<u64>,
    pub incarnation: u64,
    pub policy: String,
    pub size: Option<u64>,
    pub(super) learned_size: OnceLock<u64>,
    pub methods: Vec<String>,
    /// The payload and its sequence are captured under one lock, including
    /// the URL: a sequence must never describe two different publications.
    pub published: Mutex<Published>,
    pub leaving: AtomicBool,
    pub exclusive: bool,
    pub watch: Mutex<Vec<String>>,
    pub cache: RwLock<HashMap<String, CachedPool>>,
    /// Cursor of the unseen state after a reset, and starting point for the
    /// next full answers. Written only while holding the cache write lock.
    unseen_revision: AtomicU64,
    pub accepted: AtomicBool,
    pub beats_ok: AtomicU64,
    pub beats_failed: AtomicU64,
    /// Why the last beat failed. Every failure path used to discard its error,
    /// so a refused connection, a timeout, a peer that only speaks HTTP/1.1
    /// and a malformed reply were all reported the same way: silence.
    pub last_error: Mutex<String>,
    /// Set when the registry refused because the pool's shape was disagreed
    /// with, as opposed to the seat being held by a later tenure.
    pub refused: Mutex<String>,
    /// The published version the registry has acked. Only ever moves forward:
    /// a beat composed before a change can be answered after it, and that ack
    /// says nothing about the newer state.
    pub confirmed: AtomicU64,
    pub(super) publication_acked: AtomicBool,
    pub interval_ms: AtomicU64,
    /// Conservative end of the last acknowledged lease, measured from send
    /// rather than receipt (the registry may have held its reply).
    pub(super) lease_until_ms: AtomicU64,
    pub coalesce_ms: u64,
    /// How long we let the registry sit on an answer that says nothing. Set to
    /// the interval we would otherwise have slept, so the request rate is the
    /// one the polling had and the delay before hearing about a change becomes
    /// a round trip instead of an interval.
    pub hold_ms: AtomicU64,
    /// Monotonic ms of the last successful beat. Freezing a round on a stale
    /// roster is unsafe, so epoch() needs to know when we are flying blind.
    pub last_ok_ms: AtomicU64,
    /// Which registry process the cache came from.
    pub seen_epoch: AtomicU64,
    /// What the registry last said it can do. Zero until the first ack, and
    /// zero afterwards if the registry is old enough not to say.
    pub registry_protocol: AtomicU64,
    pub registry_version: Mutex<String>,
    pub started: std::time::Instant,
    /// Rung when something we publish changes. Without it, subscribing to a
    /// pool or declaring readiness costs a full heartbeat interval of silence,
    /// which is long enough for short-lived peers to come and go unseen.
    pub wake: Notify,
    /// Rung when a beat from the loop has been acked. The synchronous first
    /// beat waits on this as well as on its own request, because either one
    /// landing means the caller is registered -- which is the only thing it
    /// was blocking for.
    pub acked: Notify,
    pub(super) negotiated: Notify,
    /// Rung after every beat outcome. Registration, publication confirmation,
    /// and transport diagnostics wait here without waking discovery callers.
    pub beat_revision: Mutex<u64>,
    pub beat_bell: Condvar,
    pub beat_notify: Notify,
    /// Rung only when cache or lifecycle state changes. Waiters block on this
    /// instead of polling: every wait in the Python layer was a sleep loop,
    /// the tightest of them turning 500 times a second per pool.
    ///
    /// A std condvar rather than a tokio one on purpose -- it is waited on
    /// from Python threads, and it has to keep working after leave() has taken
    /// the runtime away.
    pub revision: Mutex<u64>,
    pub bell: Condvar,
    pub revision_notify: Notify,
    /// How many semantic cache/lifecycle wakeups were broadcast.
    pub wakeups: AtomicU64,
    /// Timer retries before the first ACK. A successful registration uses
    /// held beats, not a polling timer. Transport failure backoff after
    /// registration is tracked by `beats_failed`, not as normal polling.
    pub short_polls: AtomicU64,
    /// Pipes written one byte at a time when the bell rings, so an event loop
    /// can wait on an fd instead of parking a thread in `wait_revision`. One
    /// per loop rather than one per client: a second loop in the same process
    /// would otherwise never be woken, and would hang rather than fail.
    /// Python owns the pipes and deregisters before closing them.
    pub wake_fds: Mutex<Vec<i32>>,
    /// Registry sockets live on the heartbeat runtime, but fork duplicates
    /// their descriptors into a child whose runtime workers no longer exist.
    pub registry_fds: FdTable,
    /// Physical registry TCP connections opened by this client. The heartbeat
    /// loop should keep this nearly constant while beats_ok keeps rising.
    pub registry_connects: AtomicU64,
    /// Beat requests sent over an already-open registry connection.
    pub registry_reuses: AtomicU64,
}

/// What this member is telling the pool about itself.
#[derive(Clone, PartialEq)]
pub struct Published {
    pub state: serde_json::Value,
    pub ready: bool,
    pub url: Option<String>,
    /// Bumped whenever the publication changes, under the same lock, so a beat
    /// composed from it carries a number that says exactly which version it is
    /// showing the registry. flush() needs that: counting beats cannot tell an
    /// ack for the state it published from an ack for the one before it.
    pub version: u64,
}

impl Shared {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        endpoint: String,
        pool: String,
        id: u64,
        incarnation: u64,
        policy: String,
        slot: Option<u64>,
        size: Option<u64>,
        url: Option<String>,
        methods: Vec<String>,
        exclusive: bool,
        coalesce_ms: u64,
    ) -> Self {
        Self {
            endpoint,
            pool,
            id,
            slot,
            incarnation,
            policy,
            size,
            learned_size: OnceLock::new(),
            methods,
            published: Mutex::new(Published {
                state: serde_json::Value::Object(Default::default()),
                ready: false,
                url,
                version: 0,
            }),
            leaving: AtomicBool::new(false),
            exclusive,
            watch: Mutex::new(Vec::new()),
            cache: RwLock::new(HashMap::new()),
            unseen_revision: AtomicU64::new(0),
            accepted: AtomicBool::new(true),
            beats_ok: AtomicU64::new(0),
            beats_failed: AtomicU64::new(0),
            last_error: Mutex::new(String::new()),
            refused: Mutex::new(String::new()),
            confirmed: AtomicU64::new(0),
            publication_acked: AtomicBool::new(false),
            interval_ms: AtomicU64::new(1000),
            lease_until_ms: AtomicU64::new(4000),
            coalesce_ms,
            hold_ms: AtomicU64::new(0),
            last_ok_ms: AtomicU64::new(0),
            seen_epoch: AtomicU64::new(0),
            registry_protocol: AtomicU64::new(0),
            registry_version: Mutex::new(String::new()),
            started: Instant::now(),
            wake: Notify::new(),
            acked: Notify::new(),
            negotiated: Notify::new(),
            beat_revision: Mutex::new(0),
            beat_bell: Condvar::new(),
            beat_notify: Notify::new(),
            revision: Mutex::new(0),
            bell: Condvar::new(),
            revision_notify: Notify::new(),
            wakeups: AtomicU64::new(0),
            short_polls: AtomicU64::new(0),
            wake_fds: Mutex::new(Vec::new()),
            registry_fds: FdTable::new(),
            registry_connects: AtomicU64::new(0),
            registry_reuses: AtomicU64::new(0),
        }
    }

    pub fn begin_leave(&self) {
        if !self.leaving.swap(true, Ordering::Relaxed) {
            self.ring();
            self.note_beat();
            self.wake.notify_one();
        }
    }

    /// One semantic cache/lifecycle tick, rung after state has been written so
    /// a waiter woken by it sees the new value rather than the old one.
    pub fn ring(&self) {
        *self.revision.lock().unwrap() += 1;
        self.wakeups.fetch_add(1, Ordering::Relaxed);
        self.bell.notify_all();
        self.revision_notify.notify_waiters();
        // One byte is enough: the reader drains and re-checks the revision it
        // actually cares about, so a full pipe is not a lost wakeup.
        // ManuallyDrop so the fds are not closed when these go out of scope:
        // Python owns them. The write ends are non-blocking, so a full pipe
        // fails here rather than stalling the beat loop, and that is the right
        // answer -- a byte already waiting says the same thing.
        #[cfg(unix)]
        {
            use std::os::fd::FromRawFd;
            for fd in self.wake_fds.lock().unwrap().iter() {
                let f = std::mem::ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(*fd) });
                let _ = (&*f).write(&[1u8]);
            }
        }
    }

    pub fn note_beat(&self) {
        *self.beat_revision.lock().unwrap() += 1;
        self.beat_bell.notify_all();
        self.beat_notify.notify_waiters();
    }

    pub fn beat_revision(&self) -> u64 {
        *self.beat_revision.lock().unwrap()
    }

    pub fn wait_beat_revision(&self, since: u64, timeout: Duration) -> u64 {
        let revision = self.beat_revision.lock().unwrap();
        if *revision != since {
            return *revision;
        }
        let (revision, _) = self.beat_bell.wait_timeout(revision, timeout).unwrap();
        *revision
    }

    pub fn wait_registered(&self, timeout: Duration) -> bool {
        let started = Instant::now();
        loop {
            let revision = self.beat_revision.lock().unwrap();
            if self.beats_ok.load(Ordering::Relaxed) > 0 {
                return true;
            }
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return false;
            }
            drop(self.beat_bell.wait_timeout(revision, remaining).unwrap());
        }
    }

    pub fn publication_status(&self, wanted: u64) -> WaitStatus {
        if self.publication_acked.load(Ordering::Acquire)
            && self.confirmed.load(Ordering::Acquire) >= wanted
        {
            WaitStatus::Ready
        } else if self.leaving.load(Ordering::Relaxed) {
            WaitStatus::Closed
        } else if !self.accepted.load(Ordering::Relaxed) {
            WaitStatus::Fenced
        } else {
            WaitStatus::Pending
        }
    }

    pub fn set_url(&self, url: Option<String>) {
        let mut published = self.published.lock().unwrap();
        if published.url != url {
            published.url = url;
            published.version += 1;
            drop(published);
            self.wake.notify_one();
        }
    }

    pub fn wait_publication(&self, wanted: u64, timeout: Duration) -> WaitStatus {
        let deadline = Instant::now() + timeout;
        loop {
            let revision = self.beat_revision.lock().unwrap();
            let status = self.publication_status(wanted);
            if status != WaitStatus::Pending {
                return status;
            }
            let now = Instant::now();
            if now >= deadline {
                return WaitStatus::Timeout;
            }
            drop(
                self.beat_bell
                    .wait_timeout(revision, deadline - now)
                    .unwrap(),
            );
        }
    }

    pub fn mark_ok(&self) {
        self.last_ok_ms
            .store(self.started.elapsed().as_millis() as u64, Ordering::Relaxed);
    }

    /// Milliseconds since the last successful beat.
    pub fn silence_ms(&self) -> u64 {
        let now = self.started.elapsed().as_millis() as u64;
        now.saturating_sub(self.last_ok_ms.load(Ordering::Relaxed))
    }

    pub fn epoch_valid(&self, pool: &str, roster: u64) -> bool {
        self.accepted.load(Ordering::Relaxed)
            && self
                .cache
                .read()
                .unwrap()
                .get(pool)
                .is_none_or(|cached| cached.roster == roster)
    }

    pub fn wait_epoch(
        &self,
        pool: &str,
        minimum: Option<i128>,
        timeout: Duration,
    ) -> EpochWaitResult {
        let deadline = Instant::now() + timeout;
        loop {
            let revision = self.revision.lock().unwrap();
            let leaving = self.leaving.load(Ordering::Relaxed);
            if leaving || !self.accepted.load(Ordering::Relaxed) {
                return EpochWaitResult {
                    status: if leaving {
                        WaitStatus::Closed
                    } else {
                        WaitStatus::Fenced
                    },
                    view: None,
                    found: 0,
                    target: minimum.unwrap_or_default(),
                    mismatched: false,
                    seen_pool: false,
                    silence_ms: self.silence_ms(),
                };
            }
            let remaining_lease = self
                .lease_until_ms
                .load(Ordering::Acquire)
                .saturating_sub(self.started.elapsed().as_millis() as u64);
            let silence_ms = self.silence_ms();
            if remaining_lease == 0 {
                return EpochWaitResult {
                    status: WaitStatus::Stale,
                    view: None,
                    found: 0,
                    target: minimum.unwrap_or_default(),
                    mismatched: false,
                    seen_pool: false,
                    silence_ms,
                };
            }

            let mut result = {
                let cache = self.cache.read().unwrap();
                match cache.get(pool) {
                    None => EpochWaitResult {
                        status: WaitStatus::Pending,
                        view: None,
                        found: 0,
                        target: minimum.unwrap_or_default(),
                        mismatched: false,
                        seen_pool: false,
                        silence_ms,
                    },
                    Some(cached) => {
                        let Some(target) = minimum.or(cached.size.map(i128::from)) else {
                            return EpochWaitResult {
                                status: WaitStatus::NoSize,
                                view: None,
                                found: 0,
                                target: 0,
                                mismatched: false,
                                seen_pool: true,
                                silence_ms,
                            };
                        };
                        let view = cached.frozen(true);
                        let found = view.members.len();
                        let mismatched = view.members.roster() != view.roster
                            || (cached.collective
                                && !view.members.valid_collective_seats(view.size));
                        let ready = (found as i128) >= target && !mismatched;
                        EpochWaitResult {
                            status: if ready {
                                WaitStatus::Ready
                            } else {
                                WaitStatus::Pending
                            },
                            view: ready.then_some(view),
                            found,
                            target,
                            mismatched,
                            seen_pool: true,
                            silence_ms,
                        }
                    }
                }
            };
            if result.status == WaitStatus::Ready {
                let status = if self.leaving.load(Ordering::Relaxed) {
                    WaitStatus::Closed
                } else if !self.accepted.load(Ordering::Relaxed) {
                    WaitStatus::Fenced
                } else if self.started.elapsed().as_millis()
                    >= self.lease_until_ms.load(Ordering::Acquire) as u128
                {
                    WaitStatus::Stale
                } else {
                    WaitStatus::Ready
                };
                if status != WaitStatus::Ready {
                    result.status = status;
                    result.view = None;
                }
                return result;
            }
            let now = Instant::now();
            if now >= deadline {
                result.status = if result.mismatched && (result.found as i128) >= result.target {
                    WaitStatus::Mismatch
                } else {
                    WaitStatus::Timeout
                };
                return result;
            }
            let stale_in = Duration::from_millis(remaining_lease);
            let wait_for = (deadline - now).min(stale_in);
            let _ = self.bell.wait_timeout(revision, wait_for).unwrap();
        }
    }

    pub(super) fn compose(&self) -> (Beat, u64) {
        let published = self.published.lock().unwrap().clone();
        let cache = self.cache.read().unwrap();
        let watch = self.watch.lock().unwrap().clone();
        let seen = watch
            .iter()
            .filter_map(|n| cache.get(n).map(|c| (n.clone(), c.version)))
            .collect();
        let beat = Beat {
            pool: self.pool.clone(),
            slot: self.slot,
            id: self.id,
            incarnation: self.incarnation,
            publication: Some(published.version),
            policy: self.policy.clone(),
            size: self.size.or_else(|| self.learned_size.get().copied()),
            url: published.url,
            state: published.state,
            ready: published.ready,
            leaving: self.leaving.load(Ordering::Relaxed),
            exclusive: self.exclusive,
            methods: self.methods.clone(),
            watch,
            seen,
            hold_ms: self.hold_ms.load(Ordering::Relaxed),
        };
        (beat, published.version)
    }

    /// Returns false once the seat has been taken by a later tenure.
    pub(super) fn note_registry(&self, ack: &BeatAck) {
        self.registry_protocol
            .store(ack.protocol as u64, Ordering::Relaxed);
        let mut v = self.registry_version.lock().unwrap();
        if *v != ack.version {
            v.clone_from(&ack.version);
        }
    }

    pub fn unseen_revision(&self) -> u64 {
        self.unseen_revision.load(Ordering::Relaxed)
    }

    pub(super) fn apply(&self, ack: &BeatAck) -> (bool, bool) {
        // A restarted registry counts from zero again. Keeping a cache built
        // against the old numbering means asking for changes since a version
        // it has never reached, being told there are none, and holding a stale
        // roster forever with nothing to show for it.
        let mut cache = self.cache.write().unwrap();
        let previous = self.seen_epoch.swap(ack.epoch, Ordering::Relaxed);
        let restarted = previous != ack.epoch && (previous != 0 || !cache.is_empty());
        let mut changed = false;
        if restarted {
            changed = !cache.is_empty();
            if let Some(last) = cache.values().map(|pool| pool.revision).max() {
                self.unseen_revision.store(last + 1, Ordering::Relaxed);
            }
            cache.clear();
        }
        if !ack.accepted {
            changed |= self.accepted.swap(false, Ordering::Relaxed);
            if let Some(why) = &ack.refused {
                *self.refused.lock().unwrap() = why.clone();
            }
            return (false, changed);
        }
        for (name, d) in &ack.pools {
            // An in-flight request may still carry the previous epoch's seen
            // version. Until a full answer arrives there is no base to patch.
            if !d.full && !cache.contains_key(name) {
                continue;
            }
            let c = cache.entry(name.clone()).or_insert_with(|| {
                changed = true; // Even an empty first answer settles a cold lookup.
                CachedPool::at_revision(self.unseen_revision())
            });
            if d.version < c.version {
                continue;
            }
            let previous = c.revision;
            c.apply(d);
            if name == &self.pool {
                if let Some(size) = d.size {
                    let _ = self.learned_size.set(size);
                }
            }
            changed |= previous != c.revision;
        }
        // An omitted pool is not an authoritative empty roster. Only a full
        // answer (including an explicitly empty one) can establish a baseline.
        (true, changed)
    }
}
