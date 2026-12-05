//! The registry, usable both as a standalone binary and from the Python
//! package, so `pip install tinyray` gives you the server too.

mod delta;
pub mod server;
pub mod state;

use std::future::{pending, Future};
use std::sync::Arc;
use std::time::Duration;
use tinyray_proto::wire::bind_tcp_listener;

/// Clients beat at ttl/4 and cannot go below 50ms, so a lease shorter than
/// this expires between beats. Measured at 40ms: a healthy member was visible
/// 20% of the time and vanished for 690ms at a stretch, with every heartbeat
/// succeeding and nothing anywhere saying why.
pub const MIN_TTL_MS: u64 = 200;

/// Bind and serve until the process ends. Returns the bound address through
/// `on_ready` first, so callers that asked for port 0 can learn it.
pub fn run(listen: &str, ttl_ms: u64, on_ready: impl FnOnce(String)) -> std::io::Result<()> {
    run_until(listen, ttl_ms, on_ready, pending())
}

/// Run the registry until the owner requests shutdown.
pub fn run_until(
    listen: &str,
    ttl_ms: u64,
    on_ready: impl FnOnce(String),
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    if ttl_ms < MIN_TTL_MS {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "--ttl-ms {ttl_ms} is below the {MIN_TTL_MS}ms floor: clients beat at \
                 ttl/4 and no faster than every 50ms, so members would expire \
                 between heartbeats and the roster would flap"
            ),
        ));
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let reg = Arc::new(state::Registry::new(Duration::from_millis(ttl_ms)));

        // Expiry runs on a timer, never on the request path: an earlier
        // version swept inside lookup and made it O(N).
        let sweeper = reg.clone();
        let every = Duration::from_millis((ttl_ms / 4).clamp(50, 1000));
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(every);
            loop {
                tick.tick().await;
                sweeper.sweep();
            }
        });

        let listener = tokio::net::TcpListener::from_std(bind_tcp_listener(listen)?)?;
        on_ready(listener.local_addr()?.to_string());
        tokio::select! {
            () = server::serve(listener, reg) => (),
            () = shutdown => (),
        }
        Ok(())
    })
}
