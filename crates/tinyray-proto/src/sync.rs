//! Protocol 4: optional continuation pages for persistent serial beat connections.
//! Unaware peers ignore the new envelope keys and retain the one-frame limit.
//! Each accepted non-goodbye ACK still confirms the publication on that beat.
//! `pools` contains only complete deltas. A page pins one version, even during
//! churn; the client advances `seen` only after assembling its last page.
//! Both endpoints discard continuations on disconnect. Completion therefore
//! requires a connection lasting long enough to finish the snapshot.
//!
//! The frame bound is not a cache size limit: each client needs storage for
//! its watched rosters plus one staging roster. The registry pins one index
//! of member references per in-flight snapshot version; starts at the same
//! version can share an index. Pinning the index and installing the final
//! roster still take time proportional to the pool size.

use crate::{wire::OP_BEAT, Beat, BeatAck, PoolDelta};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct SyncRequest<T> {
    pub request_id: u64,
    pub operation: String,
    pub payload: T,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paged: bool,
}

impl<T> SyncRequest<T> {
    pub fn beat(request_id: u64, payload: T, paged: bool) -> Self {
        Self {
            request_id,
            operation: OP_BEAT.into(),
            payload,
            paged,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct SyncReply<T> {
    pub request_id: u64,
    pub operation: String,
    pub payload: T,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<PoolPage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_size: Option<u64>,
}

#[derive(Serialize, Deserialize)]
pub struct PoolPage {
    pub pool: String,
    pub offset: usize,
    pub total: usize,
    pub last: bool,
    pub delta: PoolDelta,
}

#[derive(Default)]
pub struct PageAssembly {
    staged: Option<(u64, PoolPage)>,
}

impl PageAssembly {
    pub fn pending(&self) -> bool {
        self.staged.is_some()
    }

    /// Call once per correlated ACK. On an error retire the connection.
    pub fn accept(&mut self, beat: &Beat, reply: &mut SyncReply<BeatAck>) -> Result<(), String> {
        let ack = &mut reply.payload;
        if !ack.accepted || beat.leaving {
            self.staged = None;
            return Ok(());
        }
        let Some(mut page) = reply.page.take() else {
            return if self.pending() {
                Err("incomplete registry snapshot".into())
            } else {
                Ok(())
            };
        };
        let end = page.offset.checked_add(page.delta.changed.len());
        if !beat.watch.contains(&page.pool)
            || ack.pools.contains_key(&page.pool)
            || !page.delta.full
            || !page.delta.removed.is_empty()
            || end.is_none_or(|end| end > page.total || page.last != (end == page.total))
            || (!page.last && page.delta.changed.is_empty())
        {
            return Err("invalid snapshot page".into());
        }
        if let Some((epoch, mut prior)) = self.staged.take() {
            if epoch != ack.epoch
                || prior.pool != page.pool
                || prior.total != page.total
                || prior.delta.changed.len() != page.offset
                || prior.delta.version != page.delta.version
                || prior.delta.roster != page.delta.roster
                || prior.delta.methods != page.delta.methods
                || prior.delta.size != page.delta.size
                || prior.delta.policy != page.delta.policy
            {
                return Err("inconsistent registry snapshot continuation".into());
            }
            prior.delta.changed.append(&mut page.delta.changed);
            prior.last = page.last;
            page = prior;
        } else if page.offset != 0 {
            return Err("snapshot did not start at offset zero".into());
        }
        if page.last {
            if page
                .delta
                .changed
                .iter()
                .fold(0, |h, m| h ^ m.roster_hash())
                != page.delta.roster
            {
                return Err("inconsistent registry snapshot roster".into());
            }
            ack.pools.insert(page.pool, page.delta);
        } else {
            self.staged = Some((ack.epoch, page));
        }
        Ok(())
    }
}
