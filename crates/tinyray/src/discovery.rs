use crate::member::MemberError;
use crate::membership_core::{CacheWaiter, FrozenPool, Shared, WaitResult, WaitStatus};
use serde::Serialize;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tinyray_proto::Member as DiscoveredMember;

#[derive(Clone, Debug)]
pub struct MemberRef {
    pool: Arc<str>,
    member: Arc<DiscoveredMember>,
}

impl MemberRef {
    fn new(pool: Arc<str>, member: Arc<DiscoveredMember>) -> Self {
        Self { pool, member }
    }

    pub fn pool(&self) -> &str {
        &self.pool
    }

    pub fn identity(&self) -> String {
        format!(
            "{}/{}#{}",
            self.pool,
            self.member.slot.unwrap_or(self.member.id),
            self.member.incarnation
        )
    }
}

impl Deref for MemberRef {
    type Target = DiscoveredMember;

    fn deref(&self) -> &Self::Target {
        &self.member
    }
}

#[derive(Clone, Debug)]
pub struct Snapshot {
    pool: Arc<str>,
    frozen: FrozenPool,
}

impl Snapshot {
    fn new(pool: Arc<str>, frozen: FrozenPool) -> Self {
        Self { pool, frozen }
    }

    pub fn pool(&self) -> &str {
        &self.pool
    }

    pub fn len(&self) -> usize {
        self.frozen.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.frozen.members.is_empty()
    }

    /// Monotonic cursor for this pool on this observer, including across registry restarts.
    pub fn revision(&self) -> u64 {
        self.frozen.revision
    }

    pub fn methods(&self) -> &[String] {
        &self.frozen.methods
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = MemberRef> + '_ {
        self.frozen
            .members
            .members()
            .iter()
            .cloned()
            .map(|member| MemberRef::new(self.pool.clone(), member))
    }

    pub fn members(&self) -> Vec<MemberRef> {
        self.iter().collect()
    }

    pub fn slot(&self, slot: u64) -> Option<MemberRef> {
        self.frozen
            .members
            .slot_arc(slot)
            .cloned()
            .map(|member| MemberRef::new(self.pool.clone(), member))
    }

    pub fn get(&self, identity: &str) -> Option<MemberRef> {
        self.frozen
            .members
            .get_arc(&self.pool, identity)
            .cloned()
            .map(|member| MemberRef::new(self.pool.clone(), member))
    }
}

/// A subscription tied to its observer. Once the observer leaves, in-flight
/// and new waits return [`MemberError::Closed`]; previously frozen snapshots
/// remain readable.
#[derive(Clone)]
pub struct DiscoveryPool {
    name: Arc<str>,
    shared: Arc<Shared>,
    rng: Arc<Mutex<fastrand::Rng>>,
}

impl DiscoveryPool {
    pub(crate) fn new(name: String, shared: Arc<Shared>) -> Self {
        Self {
            name: Arc::from(name),
            shared,
            rng: Arc::new(Mutex::new(fastrand::Rng::new())),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Return all ready matches. Waiting requires an explicit `minimum`.
    pub fn all<T: Serialize>(
        &self,
        wait: bool,
        minimum: Option<usize>,
        timeout: Duration,
        filter: &T,
    ) -> Result<Vec<MemberRef>, MemberError> {
        if wait {
            let count =
                minimum.ok_or_else(|| MemberError::Invalid("wait=true requires minimum".into()))?;
            return Ok(self.wait_count(count, filter, timeout)?.members());
        }
        if minimum.is_some() {
            return Err(MemberError::Invalid("minimum requires wait=true".into()));
        }
        let result = self.count_waiter(0, filter)?.check(true);
        if result.status == WaitStatus::Pending {
            return Ok(Vec::new());
        }
        Ok(snapshot_wait_result(self, result, timeout)?.members())
    }

    pub fn snapshot(&self, include_unready: bool) -> Option<Snapshot> {
        self.shared
            .cache
            .read()
            .unwrap()
            .get(self.name())
            .map(|pool| Snapshot::new(self.name.clone(), pool.frozen(!include_unready)))
    }

    pub fn snapshot_where<T: Serialize>(
        &self,
        filter: &T,
        require_ready: bool,
    ) -> Result<Option<Snapshot>, MemberError> {
        let filter = discovery_filter(filter)?;
        Ok(self
            .shared
            .cache
            .read()
            .unwrap()
            .get(self.name())
            .map(|pool| Snapshot::new(self.name.clone(), pool.filtered(&filter, require_ready))))
    }

    pub fn count<T: Serialize>(
        &self,
        filter: &T,
        require_ready: bool,
    ) -> Result<usize, MemberError> {
        let filter = discovery_filter(filter)?;
        Ok(self
            .shared
            .cache
            .read()
            .unwrap()
            .get(self.name())
            .map(|pool| pool.count(&filter, require_ready))
            .unwrap_or_default())
    }

    pub fn pick<T: Serialize>(
        &self,
        filter: &T,
        require_ready: bool,
    ) -> Result<Option<MemberRef>, MemberError> {
        let filter = discovery_filter(filter)?;
        Ok(self
            .shared
            .cache
            .read()
            .unwrap()
            .get(self.name())
            .and_then(|pool| pool.choose_arc(&filter, require_ready, &mut self.rng.lock().unwrap()))
            .map(|member| MemberRef::new(self.name.clone(), member)))
    }

    pub fn slot(&self, slot: u64, require_ready: bool) -> Option<MemberRef> {
        self.shared
            .cache
            .read()
            .unwrap()
            .get(self.name())
            .and_then(|pool| pool.slot_owned(slot, require_ready))
            .map(|member| MemberRef::new(self.name.clone(), member))
    }

    pub fn get(&self, identity: &str) -> Option<MemberRef> {
        self.snapshot(true)?.get(identity)
    }

    pub fn wait_count<T: Serialize>(
        &self,
        count: usize,
        filter: &T,
        timeout: Duration,
    ) -> Result<Snapshot, MemberError> {
        let waiter = self.count_waiter(count, filter)?;
        snapshot_wait_result(self, waiter.wait(Some(timeout), true), timeout)
    }

    pub async fn wait_count_async<T: Serialize>(
        &self,
        count: usize,
        filter: &T,
        timeout: Duration,
    ) -> Result<Snapshot, MemberError> {
        let waiter = self.count_waiter(count, filter)?;
        snapshot_wait_result(self, waiter.wait_async(Some(timeout), true).await, timeout)
    }

    fn count_waiter<T: Serialize>(
        &self,
        minimum: usize,
        filter: &T,
    ) -> Result<CacheWaiter, MemberError> {
        Ok(CacheWaiter::count(
            self.shared.clone(),
            self.name().to_owned(),
            discovery_filter(filter)?,
            minimum as i128,
        ))
    }
}

fn discovery_filter<T: Serialize>(filter: &T) -> Result<serde_json::Value, MemberError> {
    let value =
        serde_json::to_value(filter).map_err(|error| MemberError::Invalid(error.to_string()))?;
    if !value.is_object() {
        return Err(MemberError::Invalid(
            "a discovery filter must serialize as an object".into(),
        ));
    }
    Ok(value)
}

fn snapshot_wait_result(
    pool: &DiscoveryPool,
    result: WaitResult,
    timeout: Duration,
) -> Result<Snapshot, MemberError> {
    match (result.status, result.view) {
        (WaitStatus::Ready, Some(view)) => Ok(Snapshot::new(pool.name.clone(), view)),
        (WaitStatus::Fenced, _) => Err(MemberError::Refused(format!(
            "this member lost its seat while waiting for pool {:?}",
            pool.name()
        ))),
        (WaitStatus::Closed, _) => Err(MemberError::Closed),
        _ => Err(MemberError::Timeout(format!(
            "pool {:?} matched {} of the requested members within {}ms",
            pool.name(),
            result.matched,
            timeout.as_millis()
        ))),
    }
}
