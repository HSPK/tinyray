use super::Shared;
use tinyray_proto::{limits::check_pool_name, MAX_WATCH};

fn watch_limit(pool: &str) -> String {
    format!("cannot watch {pool:?}: the limit is {MAX_WATCH} pools including your own")
}

impl Shared {
    /// Validate the whole batch before changing the heartbeat's watch list.
    pub fn watch_pools(&self, pools: impl IntoIterator<Item = String>) -> Result<(), String> {
        let mut additions = Vec::new();
        for pool in pools {
            check_pool_name(&pool)?;
            if !additions.contains(&pool) {
                if additions.len() == MAX_WATCH {
                    return Err(watch_limit(&pool));
                }
                additions.push(pool);
            }
        }
        let mut watched = self.watch.lock().unwrap();
        additions.retain(|name| !watched.contains(name));
        if additions.is_empty() {
            return Ok(());
        }
        if let Some(excess) = additions.get(MAX_WATCH - watched.len()) {
            return Err(watch_limit(excess));
        }
        watched.extend(additions);
        drop(watched);
        self.wake.notify_one();
        Ok(())
    }
}
