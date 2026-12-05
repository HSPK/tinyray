use super::*;
use tinyray_proto::sync::PoolPage;

// Each reply can carry one page plus this much ordinary delta traffic.
// The bounds include conservative MessagePack field/container overhead.
const BATCH_BYTES: usize = 1 << 20;

pub(super) type Image = Vec<(Arc<Member>, usize)>;

struct Snapshot {
    pool: String,
    header: PoolDelta,
    image: Arc<Image>,
    offset: usize,
    metadata_bytes: usize,
}

impl Pool {
    fn metadata_bytes(&self, name: &str) -> usize {
        256 + name.len()
            + self.policy.len()
            + self.methods.iter().map(|m| m.len() + 5).sum::<usize>()
    }

    fn delta_bound(&self, name: &str, seen: Option<u64>) -> usize {
        let mut bytes = self.metadata_bytes(name);
        if let Some(v) = self.replayable(seen) {
            for id in self.changed_ids(v) {
                bytes += self.members.get(&id).map_or(9, Record::wire_bound);
                if bytes > BATCH_BYTES {
                    break;
                }
            }
            bytes
        } else {
            bytes.saturating_add(usize::try_from(self.member_bytes).unwrap_or(usize::MAX))
        }
    }

    fn pin(&self, pool: &str) -> Snapshot {
        // Pin references, not copies of all state. Multiple watchers starting
        // at the same version share the index; only changed records are COW.
        let mut cached = self.page_image.lock().unwrap();
        let image = cached.upgrade().unwrap_or_else(|| {
            let image = Arc::new(
                self.members
                    .values()
                    .map(|r| (r.member.clone(), r.wire_bound()))
                    .collect(),
            );
            *cached = Arc::downgrade(&image);
            image
        });
        Snapshot {
            pool: pool.into(),
            header: self.metadata(),
            image,
            offset: 0,
            metadata_bytes: self.metadata_bytes(pool),
        }
    }
}

impl Snapshot {
    fn next_page(&mut self) -> PoolPage {
        let offset = self.offset;
        let mut bytes = self.metadata_bytes;
        let mut delta = self.header.clone();
        delta.full = true;
        for (member, charge) in &self.image[offset..] {
            if self.offset > offset && bytes + charge > BATCH_BYTES {
                break;
            }
            bytes += charge;
            delta.changed.push((**member).clone());
            self.offset += 1;
        }
        PoolPage {
            pool: self.pool.clone(),
            offset,
            total: self.image.len(),
            last: self.offset == self.image.len(),
            delta,
        }
    }
}

/// One immutable snapshot in flight per persistent connection, released on
/// completion, unsubscribe, disconnect, idle timeout, or registry shutdown.
/// A lost connection starts a fresh snapshot; no global continuation table.
#[derive(Default)]
pub(crate) struct SyncState {
    pending: Option<Snapshot>,
    next_watch: usize,
    next_large: usize,
    pub(crate) page: Option<PoolPage>,
    pub(crate) member_size: Option<u64>,
}

impl SyncState {
    pub(super) fn deltas(
        &mut self,
        directory: &Directory,
        beat: &Beat,
        deferred: &mut Deferred,
    ) -> SharedPools {
        let names = &beat.watch;
        if self
            .pending
            .as_ref()
            .is_some_and(|s| !names.contains(&s.pool))
        {
            deferred
                .retired_images
                .push(self.pending.take().unwrap().image);
        }
        let mut out = SharedPools::new();
        let mut bytes = 0;
        let mut first_deferred = None;
        let mut large = None;
        // Advance the normal-delta and oversized-pool rotations separately:
        // a continuously changing first watch must not starve its siblings.
        for step in 0..names.len() {
            let i = (self.next_watch + step) % names.len();
            let name = &names[i];
            if self.pending.as_ref().is_some_and(|s| &s.pool == name) {
                continue;
            }
            let seen = beat.seen.get(name).copied();
            let bound = if let Some(pool) = directory
                .pools
                .get(name)
                .or_else(|| directory.dormant.get(name))
            {
                if seen == Some(pool.version) {
                    continue;
                }
                let bound = pool.delta_bound(name, seen);
                if bound > BATCH_BYTES {
                    if self.pending.is_none() {
                        let priority =
                            (i + names.len() - self.next_large % names.len()) % names.len();
                        if large.is_none_or(|(best, _, _)| priority < best) {
                            large = Some((priority, i, pool));
                        }
                    }
                    continue;
                }
                bound
            } else {
                256 + name.len()
            };
            if bytes + bound > BATCH_BYTES {
                first_deferred.get_or_insert(i);
                continue;
            }
            if let Some(delta) = directory.delta(name, seen, deferred) {
                bytes += bound;
                out.insert(name.clone(), delta);
            }
        }
        self.next_watch = first_deferred.unwrap_or(0);
        if let Some((_, i, pool)) = large {
            self.pending = Some(pool.pin(&names[i]));
            self.next_large = i + 1;
        }
        if let Some(snapshot) = &mut self.pending {
            let page = snapshot.next_page();
            if page.last {
                deferred
                    .retired_images
                    .push(self.pending.take().unwrap().image);
            }
            self.page = Some(page);
        }
        out
    }
}
