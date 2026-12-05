//! Drives many members against a registry from one process, so scale tests do
//! not need thousands of Python interpreters.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tinyray_proto::sync::{PageAssembly, SyncReply, SyncRequest};
use tinyray_proto::wire::{
    decode_message, read_frame, write_frame, RegistryEnvelope, RegistryEnvelopeHeader,
    RegistryProtocolError, MAX_REQUEST_FRAME_BYTES, MAX_RESPONSE_FRAME_BYTES, OP_BEAT_ACK,
    OP_ERROR,
};
use tinyray_proto::{Beat, BeatAck};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout_at, Instant};
#[path = "loadgen/latency.rs"]
mod latency;

#[derive(Default)]
struct Counters {
    ok: AtomicU64,
    failed: AtomicU64,
    refused: AtomicU64,
    unfinished: AtomicU64,
    connections: AtomicU64,
    reuses: AtomicU64,
}

async fn request_beat(
    endpoint: &str,
    body: &Beat,
    connection: Option<(TcpStream, PageAssembly)>,
    connections: &AtomicU64,
    paged: bool,
) -> Result<(BeatAck, (TcpStream, PageAssembly)), String> {
    static REQUEST_ID: AtomicU64 = AtomicU64::new(1);
    let request_id = REQUEST_ID.fetch_add(1, Ordering::Relaxed);
    let (mut stream, mut assembly) = match connection {
        Some(pair) => pair,
        None => {
            let stream = TcpStream::connect(endpoint)
                .await
                .map_err(|e| format!("connect: {e}"))?;
            stream
                .set_nodelay(true)
                .map_err(|e| format!("TCP_NODELAY: {e}"))?;
            connections.fetch_add(1, Ordering::Relaxed);
            (stream, PageAssembly::default())
        }
    };
    let request = SyncRequest::beat(request_id, body, paged);
    write_frame(&mut stream, &request, MAX_REQUEST_FRAME_BYTES)
        .await
        .map_err(|e| format!("write: {e}"))?;
    let raw = read_frame(&mut stream, MAX_RESPONSE_FRAME_BYTES)
        .await
        .map_err(|e| format!("read: {e}"))?
        .ok_or_else(|| "read: EOF before reply".to_string())?;
    let header: RegistryEnvelopeHeader =
        decode_message(&raw).map_err(|e| format!("envelope: {e}"))?;
    if header.request_id != request_id {
        return Err(format!(
            "correlation: got {}, expected {request_id}",
            header.request_id
        ));
    }
    match header.operation.as_str() {
        OP_BEAT_ACK => {
            let mut reply: SyncReply<BeatAck> =
                decode_message(&raw).map_err(|e| format!("BeatAck: {e}"))?;
            assembly.accept(body, &mut reply)?;
            Ok((reply.payload, (stream, assembly)))
        }
        OP_ERROR => {
            let reply: RegistryEnvelope<RegistryProtocolError> =
                decode_message(&raw).map_err(|e| format!("protocol error: {e}"))?;
            Err(format!("{}: {}", reply.payload.code, reply.payload.message))
        }
        operation => Err(format!("unexpected reply operation {operation:?}")),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut endpoint = "127.0.0.1:8760".to_string();
    let mut members = 1000usize;
    let mut secs = 5u64;
    let mut interval_ms = 500u64;
    let mut watchers = 1usize;
    let mut offset = 0usize;
    let mut _connections_hint = 16usize;
    let mut watch_pool = "load".to_string();
    let mut hold = 0u64;
    let mut reconnect_every_beat = false;
    let mut sample_roster: Option<usize> = None;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--endpoint" => endpoint = args.next().unwrap(),
            "--members" => members = args.next().unwrap().parse()?,
            "--seconds" => secs = args.next().unwrap().parse()?,
            "--interval-ms" => interval_ms = args.next().unwrap().parse()?,
            "--watchers" => watchers = args.next().unwrap().parse()?,
            "--offset" => offset = args.next().unwrap().parse()?,
            // Kept so existing benchmark command lines continue to parse.
            // Each synthetic member now owns one serial persistent socket.
            "--conns" => _connections_hint = args.next().unwrap().parse()?,
            "--watch-pool" => watch_pool = args.next().unwrap(),
            "--hold-ms" => hold = args.next().unwrap().parse()?,
            "--reconnect-every-beat" => reconnect_every_beat = true,
            "--sample-roster" => sample_roster = Some(args.next().unwrap().parse()?),
            o => return Err(format!("unknown argument {o}").into()),
        }
    }

    let counts = Arc::new(Counters::default());
    let lat_us = Arc::new(std::sync::Mutex::new(latency::Latency::default()));
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);

    let mut tasks = Vec::new();
    for i in 0..members {
        let counts = counts.clone();
        let ep = endpoint.clone();
        let lat = lat_us.clone();
        let watch_pool = watch_pool.clone();
        tasks.push(tokio::spawn(async move {
            // Only a few members watch: a big pool watched by everyone is
            // O(N^2) traffic, which is a design constraint, not a setting.
            let watch = if i < watchers {
                vec![watch_pool.clone()]
            } else {
                vec![]
            };
            let mut seen: HashMap<String, u64> = HashMap::new();
            let mut roster = HashSet::new();
            let mut epoch = None;
            let mut connection = None;
            let mut registered = false;
            while Instant::now() < deadline {
                let beat = Beat {
                    pool: "load".into(),
                    slot: None,
                    id: (offset + i) as u64,
                    incarnation: 1,
                    publication: Some(0),
                    policy: "churn".into(),
                    size: None,
                    url: Some(format!("http://10.0.0.1:{}", 10000 + i)),
                    state: serde_json::json!({"shard": i % 8}),
                    ready: true,
                    leaving: false,
                    exclusive: false,
                    methods: vec![],
                    watch: watch.clone(),
                    seen: seen.clone(),
                    hold_ms: hold,
                };
                let sent = Instant::now();
                let reused = connection.is_some();
                match timeout_at(
                    deadline,
                    // Paging continues on the same socket. Deliberate
                    // reconnect-per-beat tests retain the v3 one-frame path.
                    request_beat(
                        &ep,
                        &beat,
                        connection.take(),
                        &counts.connections,
                        !reconnect_every_beat,
                    ),
                )
                .await
                {
                    Ok(Ok((ack, returned))) => {
                        if reused {
                            counts.reuses.fetch_add(1, Ordering::Relaxed);
                        }
                        if !reconnect_every_beat {
                            connection = Some(returned);
                        }
                        if ack.accepted {
                            registered = true;
                            lat.lock()
                                .unwrap()
                                .record(sent.elapsed().as_micros() as u64);
                            if epoch != Some(ack.epoch) {
                                seen.clear();
                                roster.clear();
                                epoch = Some(ack.epoch);
                            }
                            if let Some(d) = ack.pools.get(&watch_pool) {
                                if d.full || seen.contains_key(&watch_pool) {
                                    if d.full {
                                        roster.clear();
                                    }
                                    roster.extend(d.changed.iter().map(|m| m.id));
                                    for id in &d.removed {
                                        roster.remove(id);
                                    }
                                    seen.insert(watch_pool.clone(), d.version);
                                }
                            }
                            counts.ok.fetch_add(1, Ordering::Relaxed);
                            if sample_roster
                                .is_some_and(|size| watch.is_empty() || roster.len() == size)
                            {
                                break;
                            }
                        } else {
                            counts.refused.fetch_add(1, Ordering::Relaxed);
                            counts.failed.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Ok(Err(_)) => {
                        counts.failed.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => {
                        // The run ended with a request still in flight, not a registry refusal.
                        counts.unfinished.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                sleep(Duration::from_millis(interval_ms).min(remaining)).await;
            }
            (registered, roster.len(), sample_roster.and(connection))
        }));
    }

    let mut watcher_saw = 0usize;
    let mut watchers_ready = 0usize;
    let mut members_registered = 0usize;
    let mut sample_sockets = Vec::new();
    for (i, t) in tasks.into_iter().enumerate() {
        let (registered, n, connection) = t.await?;
        members_registered += usize::from(registered);
        watchers_ready += usize::from(i < watchers && sample_roster == Some(n));
        if let Some(stream) = connection {
            sample_sockets.push(stream);
        }
        if i == 0 {
            watcher_saw = n;
        }
    }
    let el = t0.elapsed().as_secs_f64();
    let lat = lat_us.lock().unwrap();
    println!(
        "{{\"members\":{},\"members_registered\":{},\"watchers_ready\":{},\"watcher_saw\":{},\"beats_ok\":{},\"beats_failed\":{},\"beats_refused\":{},\"beats_unfinished\":{},\"connections\":{},\"reuses\":{},\"ops_per_s\":{:.0},\"p50_us\":{},\"p99_us\":{},\"max_us\":{}}}",
        members,
        members_registered,
        watchers_ready,
        watcher_saw,
        counts.ok.load(Ordering::Relaxed),
        counts.failed.load(Ordering::Relaxed),
        counts.refused.load(Ordering::Relaxed),
        counts.unfinished.load(Ordering::Relaxed),
        counts.connections.load(Ordering::Relaxed),
        counts.reuses.load(Ordering::Relaxed),
        counts.ok.load(Ordering::Relaxed) as f64 / el,
        lat.percentile(50), lat.percentile(99), lat.max
    );
    if sample_roster.is_some() {
        // Keep the accepted connections live until the measuring process has
        // sampled the registry. It verifies membership within the same lease.
        use std::io::Write;
        std::io::stdout().flush()?;
        std::io::stdin().read_line(&mut String::new())?;
    }
    Ok(())
}
