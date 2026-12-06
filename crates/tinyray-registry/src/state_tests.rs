use super::*;
use crate::delta::{CACHE_BYTES, CACHE_ENTRIES};
use serde_json::json;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};

fn beat(pool: &str, id: u64) -> Beat {
    serde_json::from_value(json!({
        "pool": pool, "slot": id, "incarnation": 1,
        "publication": 0,
    }))
    .unwrap()
}

fn registry() -> Registry {
    Registry::new(Duration::from_secs(30))
}

fn watch(pool: &str, seen: Option<u64>) -> Beat {
    let mut b = beat("observer", 999);
    b.watch.push(pool.into());
    if let Some(seen) = seen {
        b.seen.insert(pool.into(), seen);
    }
    b
}

#[test]
fn a_renewed_lease_blocks_replacement_until_its_exact_deadline_without_a_sweep() {
    let ttl = Duration::from_secs(2);
    let reg = Registry::new(ttl);
    let start = Instant::now();
    let at = |b: &Beat, offset| reg.beat_with_clock(b, || start + offset).accepted;
    let mut old = beat("p", 0);
    let mut new = old.clone();
    new.incarnation += 1;
    assert!(at(&old, Duration::ZERO));
    assert!(at(&old, ttl / 2));
    let deadline = ttl + ttl / 2;
    assert!(!at(&new, deadline - Duration::from_nanos(1)));
    assert!(at(&new, deadline));
    assert_eq!(
        delta(&reg, "p", None).changed[0].incarnation,
        new.incarnation
    );
    assert!(!at(&old, deadline));
    old.leaving = true;
    assert!(!at(&old, deadline));
}

fn delta(reg: &Registry, pool: &str, seen: Option<u64>) -> Arc<PoolDelta> {
    reg.deltas_shared_for(&watch(pool, seen))
        .remove(pool)
        .unwrap()
}

fn publish(reg: &Registry, b: &mut Beat) {
    b.publication = Some(b.publication.unwrap() + 1);
    assert!(reg.beat_shared(b).accepted);
}

fn expire(reg: &Registry, pool: &str, id: u64) {
    reg.directory
        .write()
        .unwrap()
        .pools
        .get_mut(pool)
        .unwrap()
        .members
        .get_mut(&id)
        .unwrap()
        .expires_at = Instant::now();
}

/// The pre-optimization traversal, used for result equivalence and the ignored
/// assembly microbenchmark. It deliberately scans the whole retained log.
fn reference_delta(pool: &Pool, seen: Option<u64>) -> Option<PoolDelta> {
    let mut d = PoolDelta {
        version: pool.version,
        roster: pool.roster,
        methods: pool.methods.clone(),
        changed: Vec::new(),
        removed: Vec::new(),
        full: false,
    };
    let oldest = pool.log.front().map(|(v, _)| *v).unwrap_or(0);
    match seen {
        Some(v) if v == pool.version => return None,
        Some(v) if v < pool.version && v + 1 >= oldest => {
            let mut ids: Vec<_> = pool
                .log
                .iter()
                .filter(|(version, _)| *version > v)
                .map(|(_, id)| *id)
                .collect();
            ids.sort_unstable();
            ids.dedup();
            for id in ids {
                match pool.members.get(&id) {
                    Some(r) => d.changed.push((*r.member).clone()),
                    None => d.removed.push(id),
                }
            }
        }
        _ => {
            d.full = true;
            d.changed = pool.members.values().map(|r| (*r.member).clone()).collect();
        }
    }
    Some(d)
}

#[test]
fn quiet_cursors_skip_metadata_and_do_not_populate_the_delta_cache() {
    let reg = registry();
    let mut b = beat("p", 1);
    b.methods = (0..MAX_METHODS).map(|i| format!("method_{i}")).collect();
    assert!(reg.beat_shared(&b).accepted);
    let version = reg.snapshot()["p"].0;
    assert!(reg.deltas_shared_for(&watch("p", Some(version))).is_empty());
    let quiet = reg.beat_shared(&watch("p", Some(version)));
    assert!(quiet.pools.is_empty());
    let directory = reg.directory.read().unwrap();
    assert_eq!(directory.pools["p"].cache.lock().unwrap().usage(), (0, 0));
    drop(directory);
    assert_eq!(delta(&reg, "p", None).methods, b.methods);
}

#[test]
fn suffix_replay_matches_full_scan_across_wrapping_and_resync_boundaries() {
    let reg = registry();
    let mut b = beat("p", 1);
    assert!(reg.beat_shared(&b).accepted);
    for n in 0..LOG_CAP + 17 {
        b.state = json!(n);
        publish(&reg, &mut b);
    }
    let mut removed = beat("p", 2);
    assert!(reg.beat_shared(&removed).accepted);
    removed.leaving = true;
    assert!(reg.beat_shared(&removed).accepted);

    let directory = reg.directory.read().unwrap();
    let pool = &directory.pools["p"];
    let oldest = pool.log.front().unwrap().0;
    let version = pool.version;
    for seen in [
        None,
        Some(0),
        Some(oldest - 2),
        Some(oldest - 1),
        Some(oldest),
        Some(version - 3),
        Some(version - 1),
        Some(version),
        Some(version + 1),
        Some(u64::MAX),
    ] {
        let mut deferred = Deferred::default();
        let actual = pool.delta(seen, &mut deferred);
        let expected = reference_delta(pool, seen);
        assert_eq!(
            actual.as_deref().map(|d| serde_json::to_value(d).unwrap()),
            expected.as_ref().map(|d| serde_json::to_value(d).unwrap()),
            "cursor {seen:?}"
        );
    }
    drop(directory);
    let full = delta(&reg, "p", None);
    assert!(Arc::ptr_eq(&full, &delta(&reg, "p", Some(u64::MAX))));
    assert!(Arc::ptr_eq(&full, &delta(&reg, "p", Some(oldest - 2))));
    let recent = delta(&reg, "p", Some(version - 3));
    assert_eq!(recent.removed, vec![2]);
    assert_eq!(recent.changed.len(), 1);
    assert_eq!(recent.changed[0].id, 1);
}

#[test]
fn paged_sync_counts_repeated_publications_as_one_changed_member() {
    let reg = registry();
    let mut b = beat("p", 1);
    b.state = json!("x".repeat(16_000));
    assert!(reg.beat_shared(&b).accepted);
    let mut other = b.clone();
    other.slot = 2;
    assert!(reg.beat_shared(&other).accepted);
    let seen = reg.snapshot()["p"].0;
    for step in 0..8 {
        b.state = json!(format!("{step}{}", "x".repeat(15_999)));
        publish(&reg, &mut b);
    }

    let mut sync = SyncState::default();
    let pools = reg.deltas_sync(&watch("p", Some(seen)), Some(&mut sync));
    assert!(
        sync.page.is_none(),
        "a small delta must not start a full snapshot"
    );
    let delta = &pools["p"];
    assert!(!delta.full);
    assert_eq!(delta.changed.len(), 1);
    assert_eq!(delta.changed[0].id, b.slot);
    assert_eq!(delta.changed[0].state, b.state);
    assert!(delta.removed.is_empty());
}

#[test]
fn cache_invalidation_preserves_publications_metadata_and_snapshot_ownership() {
    let reg = registry();
    let mut b = beat("p", 1);
    assert!(reg.beat_shared(&b).accepted);
    let initial = delta(&reg, "p", None);
    assert!(Arc::ptr_eq(&initial, &delta(&reg, "p", None)));
    let mut previous = initial.clone();
    for change in 0..3 {
        match change {
            0 => b.state = json!({"step": 7}),
            1 => b.ready = true,
            _ => b.url = Some("http://new".into()),
        }
        publish(&reg, &mut b);
        let current = delta(&reg, "p", None);
        assert!(!Arc::ptr_eq(&previous, &current));
        assert_eq!(current.changed[0].state, b.state);
        assert_eq!(current.changed[0].ready, b.ready);
        assert_eq!(current.changed[0].url, b.url);
        previous = current;
    }
    assert!(initial.changed[0].state.is_null());
    assert!(!initial.changed[0].ready);
    assert!(initial.changed[0].url.is_none());

    let mut delayed = b.clone();
    delayed.publication = Some(0);
    delayed.state = json!("old");
    assert!(reg.beat_shared(&delayed).accepted);
    assert!(Arc::ptr_eq(&previous, &delta(&reg, "p", None)));
    assert_eq!(delta(&reg, "p", None).changed[0].state, b.state);

    // Both a cold reader and an observer parked at the old cursor must see
    // methods learned from an otherwise unchanged member.
    let version = previous.version;
    b.methods.push("infer".into());
    assert!(reg.beat_shared(&b).accepted);
    let with_methods = delta(&reg, "p", None);
    assert_eq!(with_methods.version, version + 1);
    assert_eq!(with_methods.methods, vec!["infer"]);
    assert_eq!(
        delta(&reg, "p", Some(version)).methods,
        with_methods.methods
    );
    assert!(reg.beat_shared(&b).accepted);
    assert!(reg
        .deltas_shared_for(&watch("p", Some(with_methods.version)))
        .is_empty());
    assert!(!Arc::ptr_eq(&previous, &with_methods));

    b.leaving = true;
    assert!(reg.beat_shared(&b).accepted);
    let empty = delta(&reg, "p", None);
    assert!(empty.changed.is_empty());
    assert_eq!(delta(&reg, "p", Some(version)).removed, vec![1]);
    b.leaving = false;
    b.incarnation += 1;
    b.methods = vec!["train".into()];
    assert!(reg.beat_shared(&b).accepted);
    let relaunched = delta(&reg, "p", None);
    assert_eq!(relaunched.methods, vec!["train"]);
    assert!(!Arc::ptr_eq(&empty, &relaunched));

    expire(&reg, "p", 1);
    assert_eq!(reg.sweep(), 1);
    let expired = delta(&reg, "p", None);
    assert!(expired.changed.is_empty());
    assert!(!Arc::ptr_eq(&relaunched, &expired));
    let restarted = registry();
    assert!(restarted.beat_shared(&beat("p", 5)).accepted);
    let fresh = delta(&restarted, "p", Some(expired.version));
    assert!(fresh.full);
    assert_eq!(fresh.changed[0].id, 5);
}

#[test]
fn snapshot_size_estimates_cover_escaping_and_caches_stay_bounded() {
    let reg = registry();
    let mut b = beat("p", u64::MAX);
    b.methods = vec!["\u{0000}\\".repeat(100); MAX_METHODS];
    b.url = Some("\u{0000}\\".repeat(100));
    b.state = json!({"nested": ["☃", "\n\u{0000}", u64::MAX]});
    assert!(reg.beat_shared(&b).accepted);
    {
        let directory = reg.directory.read().unwrap();
        let (full, bytes) = directory.pools["p"].build_delta(None);
        assert!(bytes >= serde_json::to_vec(&full).unwrap().len());
    }
    for n in 0..20 {
        b.state = json!(n);
        publish(&reg, &mut b);
    }
    let version = reg.snapshot()["p"].0;
    for seen in version - 12..version {
        delta(&reg, "p", Some(seen));
        let directory = reg.directory.read().unwrap();
        let (entries, bytes) = directory.pools["p"].cache.lock().unwrap().usage();
        assert!(entries <= CACHE_ENTRIES);
        assert!(bytes <= CACHE_BYTES);
    }

    let large = registry();
    for id in 0..CACHE_BYTES / MAX_STATE + 2 {
        let mut b = beat("large", id as u64);
        b.state = json!({"blob": "x".repeat(MAX_STATE - 11)});
        assert!(large.beat_shared(&b).accepted);
    }
    let full = delta(&large, "large", None);
    assert!(!Arc::ptr_eq(&full, &delta(&large, "large", None)));
    let directory = large.directory.read().unwrap();
    assert_eq!(
        directory.pools["large"].cache.lock().unwrap().usage(),
        (0, 0)
    );
}

#[test]
fn escaped_state_over_the_limit_is_refused_before_creating_a_pool() {
    let reg = registry();
    let mut b = beat("escaped", 1);
    b.state = json!("\u{0000}".repeat(MAX_STATE / 2));
    assert!(!reg.beat_shared(&b).accepted);
    assert!(reg.snapshot().is_empty());
}

#[test]
fn subscribers_keep_their_cursor_when_empty_pools_go_dormant() {
    let reg = registry();
    let start = Instant::now();
    let tick = reg.ttl / 4;
    let send = |b: &Beat, n| reg.beat_with_clock(b, || start + tick * n);
    for name in ["job-a", "job-b"] {
        let mut b = beat(name, 1);
        b.methods.push("infer".into());
        assert!(send(&b, 0).accepted);
        let old = reg.snapshot()[name].0;
        b.leaving = true;
        assert!(send(&b, 0).accepted);
        b.leaving = false;
        assert!(!send(&b, 1).accepted, "goodbye still fences its tenure");
        let removed = send(&watch(name, Some(old)), 3);
        assert_eq!(removed.pools[name].removed, [1]);
        assert_eq!(removed.pools[name].version, old + 1);
    }

    let before_idle = reg.snapshot()["job-b"].0;
    reg.sweep_at(start + tick * 4);
    assert_eq!(delta(&reg, "job-b", None).methods, ["infer"]);
    reg.sweep_at(start + tick * 7);
    assert!(reg.directory.read().unwrap().dormant.contains_key("job-a"));
    assert!(reg.directory.read().unwrap().dormant.contains_key("job-b"));

    // This observer missed both departures and has live members cached.
    let clear = send(&watch("job-b", Some(1)), 8);
    let empty = &clear.pools["job-b"];
    assert!(empty.full && empty.changed.is_empty());
    assert_eq!(empty.methods, ["infer"]);
    assert_eq!(empty.version, before_idle);
    let idle = watch("job-b", Some(empty.version));

    let mut other = beat("other-job", 5);
    assert!(send(&other, 8).accepted);
    other.leaving = true;
    assert!(send(&other, 8).accepted);
    assert!(send(&idle, 10).pools.is_empty());
    reg.sweep_at(start + tick * 12);
    assert!(reg
        .directory
        .read()
        .unwrap()
        .dormant
        .contains_key("other-job"));
    assert!(send(&idle, 12).pools.is_empty(), "unrelated GC is quiet");

    let mut next = beat("job-b", 2);
    next.methods.push("predict".into());
    assert!(send(&next, 13).accepted);
    // Includes clients that did and did not receive the absent snapshot.
    for seen in [1, empty.version] {
        let fresh = delta(&reg, "job-b", Some(seen));
        assert!(fresh.version > seen);
        assert_eq!(fresh.changed.len(), 1);
        assert_eq!(fresh.changed[0].id, 2);
        assert_eq!(fresh.methods, ["predict"]);
    }
}

#[test]
fn a_member_can_renew_after_lease_expiry_if_no_new_tenure_took_its_seat() {
    let reg = registry();
    let start = Instant::now();
    let b = beat("job", 1);
    assert!(reg.beat_with_clock(&b, || start).accepted);
    let seen = reg.snapshot()["job"].0;
    assert_eq!(reg.sweep_at(start + reg.ttl), 1);
    let gone = delta(&reg, "job", Some(seen));
    assert_eq!(gone.removed, [1]);
    reg.sweep_at(start + 2 * reg.ttl);
    assert!(reg.directory.read().unwrap().dormant.contains_key("job"));
    assert!(reg.beat_with_clock(&b, || start + 2 * reg.ttl).accepted);
    let fresh = delta(&reg, "job", Some(seen));
    assert!(fresh.full && fresh.version > gone.version);
    assert_eq!(fresh.changed[0].incarnation, b.incarnation);
}

#[test]
fn dormant_pools_keep_methods_and_fencing_outside_the_sweep_set() {
    let reg = registry();
    let start = Instant::now();
    let mut seat = beat("rank", 0);
    seat.incarnation = 8;
    let mut trainer = beat("trainer", 1);
    trainer.methods.push("train".into());
    for b in [&mut seat, &mut trainer] {
        assert!(reg.beat_with_clock(b, || start).accepted);
        b.leaving = true;
        assert!(reg.beat_with_clock(b, || start).accepted);
    }
    let bell = Arc::new(Notify::new());
    reg.park(&["rank".into()], &bell);
    reg.sweep_at(start + reg.ttl * 10);
    assert!(reg.directory.read().unwrap().pools.is_empty());
    let declared = delta(&reg, "trainer", Some(1));
    assert!(declared.full && declared.changed.is_empty());
    assert_eq!(declared.methods, ["train"]);

    seat.leaving = false;
    seat.incarnation -= 1;
    assert!(!reg.beat(&seat).accepted);
    seat.incarnation += 2;
    assert!(reg.beat(&seat).accepted);
    let mut notified = Box::pin(bell.notified());
    assert_eq!(
        notified
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(())
    );
}

#[test]
fn absent_watch_addresses_expire_and_waiters_survive_until_the_first_join() {
    let reg = registry();
    let bell = Arc::new(Notify::new());
    for i in 0..256 {
        reg.park(&[format!("missing-{i}")], &bell);
    }
    let empty = delta(&reg, "missing-0", None);
    assert!(empty.full && empty.changed.is_empty());
    assert!(reg.snapshot().is_empty(), "a watch is not a job");
    reg.sweep_at(Instant::now() + reg.ttl * 2);
    assert!(reg.beat(&beat("missing-0", 1)).accepted);
    let mut notified = Box::pin(bell.notified());
    assert_eq!(
        notified
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(())
    );
    drop(notified);
    drop(bell);
    reg.sweep_at(Instant::now() + reg.ttl * 3);
    assert!(reg.directory.read().unwrap().waiting.is_empty());
}

struct LockProbe {
    reg: Arc<Registry>,
    wakes: AtomicUsize,
    outside: AtomicBool,
}

impl Wake for LockProbe {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.outside
            .fetch_and(self.reg.directory.try_write().is_ok(), Ordering::SeqCst);
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn change_and_expiry_wake_waiters_only_after_releasing_the_registry_lock() {
    for expiry in [false, true] {
        let reg = Arc::new(registry());
        let mut b = beat("p", 1);
        assert!(reg.beat_shared(&b).accepted);
        let bell = Arc::new(Notify::new());
        reg.park(&["p".into()], &bell);
        let probe = Arc::new(LockProbe {
            reg: reg.clone(),
            wakes: AtomicUsize::new(0),
            outside: AtomicBool::new(true),
        });
        let waker = Waker::from(probe.clone());
        let mut context = Context::from_waker(&waker);
        let mut waiting = Box::pin(bell.notified());
        assert_eq!(waiting.as_mut().poll(&mut context), Poll::Pending);
        if expiry {
            expire(&reg, "p", 1);
            assert_eq!(reg.sweep(), 1);
        } else {
            b.ready = true;
            publish(&reg, &mut b);
        }
        assert_eq!(waiting.as_mut().poll(&mut context), Poll::Ready(()));
        assert!(probe.wakes.load(Ordering::SeqCst) > 0);
        assert!(probe.outside.load(Ordering::SeqCst));
    }
}

#[test]
fn registering_before_rechecking_cannot_lose_changes_on_either_side_of_park() {
    for change_before_park in [false, true] {
        let reg = Arc::new(registry());
        let mut b = beat("p", 1);
        assert!(reg.beat_shared(&b).accepted);
        let seen = reg.snapshot()["p"].0;
        let bell = Arc::new(Notify::new());
        if change_before_park {
            b.ready = true;
            publish(&reg, &mut b);
        }
        reg.park(&["p".into()], &bell);
        if !change_before_park {
            b.ready = true;
            publish(&reg, &mut b);
        }
        let fresh = reg.deltas_shared_for(&watch("p", Some(seen)));
        assert!(fresh["p"].changed[0].ready);
        if !change_before_park {
            let probe = Arc::new(LockProbe {
                reg: reg.clone(),
                wakes: AtomicUsize::new(0),
                outside: AtomicBool::new(true),
            });
            let waker = Waker::from(probe);
            let mut context = Context::from_waker(&waker);
            let mut waiting = Box::pin(bell.notified());
            assert_eq!(waiting.as_mut().poll(&mut context), Poll::Ready(()));
        }
    }
}

#[test]
#[ignore = "microbenchmark: run only in a coordinated, idle measurement window"]
fn registry_delta_microbenchmark() {
    use std::hint::black_box;

    fn time(label: &str, iterations: usize, mut run: impl FnMut()) {
        let started = Instant::now();
        for _ in 0..iterations {
            run();
        }
        println!(
            "{label}: {:.0} ns/op ({iterations} operations)",
            started.elapsed().as_nanos() as f64 / iterations as f64
        );
    }

    let iterations = std::env::var("TINYRAY_REGISTRY_BENCH_ITERS")
        .ok()
        .map(|v| v.parse::<usize>().expect("positive iteration count"))
        .unwrap_or(2000)
        .max(1);
    let reg = registry();
    for id in 0..512 {
        let mut b = beat("p", id);
        b.state = json!({"payload": "x".repeat(256), "shard": id % 8});
        b.methods = (0..32).map(|i| format!("method_{i}")).collect();
        assert!(reg.beat_shared(&b).accepted);
    }
    let mut updating = beat("p", 0);
    for n in 0..LOG_CAP + 16 {
        updating.state = json!({"step": n});
        publish(&reg, &mut updating);
    }
    let directory = reg.directory.read().unwrap();
    let pool = &directory.pools["p"];
    let mut deferred = Deferred::default();
    time("quiet/reference_metadata_copies", iterations, || {
        black_box(reference_delta(pool, black_box(Some(pool.version))));
    });
    time("quiet/fast_cursor", iterations, || {
        black_box(pool.delta(black_box(Some(pool.version)), &mut deferred));
    });
    time("history/reference_scan_4096", iterations, || {
        black_box(reference_delta(pool, black_box(Some(pool.version - 1))));
    });
    time("history/one_entry_suffix", iterations, || {
        black_box(pool.build_delta(black_box(Some(pool.version - 1))));
    });
    let shared = pool.delta(None, &mut deferred).unwrap();
    assert!(Arc::ptr_eq(
        &shared,
        &pool.delta(None, &mut deferred).unwrap()
    ));
    time("fanout/reference_full_roster_clone", iterations, || {
        black_box(reference_delta(pool, None));
    });
    time("fanout/shared_full_roster", iterations, || {
        black_box(pool.delta(None, &mut deferred));
    });
    println!("Snapshot assembly only: no JSON encoding, network, or end-to-end latency.");
}
